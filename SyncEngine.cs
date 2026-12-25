using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Text.Json;

namespace FileSync;

/// <summary>Папка синхронизации: стабильный ID (одинаков на всех компьютерах),
/// имя для UI и локальный путь (может отличаться от машины к машине).</summary>
public sealed record SyncFolder(string Id, string Name, string Path);

/// <summary>
/// Движок синхронизации: TCP-сервер принимает подключения соседей,
/// клиент подключается к найденным пирам.
///
/// Протокол (на одном соединении, full-duplex):
///   1. Инициатор шлёт HELLO (свой манифест файлов), ответчик читает его
///      и шлёт свой HELLO.
///   2. Каждая сторона по двум манифестам вычисляет план:
///      - путь пропал из снимка последнего синка с этим пиром, а вместо него
///        появился локальный файл с тем же отпечатком  -> это переименование;
///        направление известно только стороне, которая его сделала, поэтому
///        она шлет пиру команду Rename, а пир применяет её у себя;
///      - файл есть только у неё                      -> прислать;
///      - файл у обоих, но локальный новее            -> прислать локальный;
///      - файл был в снимке последнего синка с этим пиром и пропал локально
///        (и не является переименованием)             -> удалить у получателя.
///      (правила симметричны, поэтому дублей и конфликтов нет;
///       при равных датах с допуском 1 секунду — ничего не делаем)
///   3. Обе стороны шлют PLAN (файлы + удаления + переименования),
///      потом читают чужие PLAN.
///   4. Обе шлют READY, затем поток байтов: SizeMeta (размер + отпечаток) +
///      8-байтовый заголовок размера + ровно столько байт данных.
///
/// Снимок последнего синка (<c>baseline</c>) переживает перезапуск приложения:
/// он лежит в JSON-файле рядом с настройками, иначе после каждого старта
/// переименования превращались бы в дубликаты, а удалённые файлы воскресали
/// с копии соседа.
/// </summary>
public sealed class SyncEngine : IDisposable
{
    private readonly CancellationTokenSource _cts = new();
    private readonly TcpListener _listener;

    /// <summary>Гейт на пару «папка|пир»: входящее и исходящее соединение
    /// с одним пиром не должны писать в одну и ту же папку одновременно
    /// (иначе два потока дерутся за один .sync.tmp и за один снимок).</summary>
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _peerGates = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Кэш отпечатков: путь -> (размер, время изменения, hash).
    /// Переhash'им файл только если размер или дата изменились.</summary>
    private readonly ConcurrentDictionary<string, CacheRecord> _hashCache = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Снимок локальных файлов на момент последнего успешного
    /// синка с данным пиром. Нужен, чтобы отличать «файл удалили» от
    /// «файл ещё не доехал»: удаляем у соседа только то, что было в снимке.</summary>
    private readonly Dictionary<string, FileEntry[]> _baselines = new(StringComparer.OrdinalIgnoreCase);
    private readonly object _stateLock = new();

    /// <summary>Путь к JSON-файлу со снимками (пустой — снимки только в памяти).</summary>
    private readonly string? _baselineStorePath;
    private readonly object _storeLock = new();

    private sealed record CacheRecord(long Size, DateTime MtimeUtc, string Hash);

    /// <summary>Ошибки, после которых поток байтов рассинхронен: соединение
    /// нужно закрыть и пересинхронизироваться на следующем круге.</summary>
    private sealed class SyncStreamException(string message) : Exception(message);

    public string MachineId { get; }
    public string MachineName { get; }
    public int Port { get; }

    /// <summary>Папки синхронизации на этом компьютере. ID стабилен и одинаков
    /// на всех машинах, поэтому C:\Work и D:\MyWork с одним ID считаются
    /// одной папкой даже при разных путях.</summary>
    private SyncFolder[] _folders = [];
    private readonly object _foldersLock = new();

    public SyncFolder[] Folders
    {
        get { lock (_foldersLock) return _folders.ToArray(); }
    }

    public void SetFolders(SyncFolder[] folders)
    {
        lock (_foldersLock) _folders = folders.ToArray();
    }

    private SyncFolder? FindFolder(string id)
    {
        lock (_foldersLock) return _folders.FirstOrDefault(f => f.Id == id);
    }

    public event Action<string>? Log;
    public event Action<bool>? SyncStarted;
    public event Action<bool>? SyncFinished;

    public SyncEngine(string machineId, string machineName, int port, SyncFolder[] folders, string? baselineStorePath = null)
    {
        MachineId = machineId;
        MachineName = machineName;
        Port = port;
        _folders = folders.ToArray();
        _baselineStorePath = baselineStorePath;
        LoadBaselines();
        _listener = new TcpListener(System.Net.IPAddress.Any, port);
        _listener.Start();
        _ = Task.Run(AcceptLoop);
    }

    private async Task AcceptLoop()
    {
        while (!_cts.IsCancellationRequested)
        {
            try
            {
                var client = await _listener.AcceptTcpClientAsync(_cts.Token).ConfigureAwait(false);
                _ = Task.Run(() => HandleConnectionAsync(client), CancellationToken.None);
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException) { }
        }
    }

    private async Task HandleConnectionAsync(TcpClient client)
    {
        using (client)
        using (Stream stream = client.GetStream())
        {
            string gateKey = "";
            bool gateHeld = false;
            try
            {
                var remoteHello = await Framing.ReadJsonAsync<Hello>(stream, _cts.Token).ConfigureAwait(false);
                if (remoteHello is null) return;

                var folder = FindFolder(remoteHello.FolderId);
                if (folder is null)
                {
                    Log?.Invoke($"Пир просит папку «{remoteHello.FolderName}» (ID {remoteHello.FolderId}), которой у нас нет — пропускаем.");
                    return;
                }

                // Тот же гейт «папка|пир», что и у исходящего синка. Если мы сами
                // сейчас синхронизируемся с этим пиром, его входящее соединение
                // избыточно: тот же обмен уже делает наша исходящая сторона.
                // При N машинах взаимные подключения — норма, а не редкость.
                gateKey = folder.Id + "|" + remoteHello.MachineId;
                if (!await TryEnterPeerGateAsync(gateKey, ResponderGateWaitMs).ConfigureAwait(false))
                {
                    Log?.Invoke($"С «{remoteHello.MachineName}» уже идёт наш синк папки «{folder.Name}» — отбиваю входящее соединение.");
                    return;
                }
                gateHeld = true;

                // Скан делаем один раз: тот же снимок уходит пиру в HELLO и
                // участвует в нашем плане, иначе план пира считается по одному
                // состоянию папки, а наш — по другому.
                var scan = ScanFolder(folder);

                // Отвечаем своим HELLO: инициатор после своего HELLO читает
                // ответный, иначе он спутает наш PLAN с приветствием.
                await Framing.WriteJsonAsync(stream,
                    new Hello(MachineId, MachineName, folder.Id, folder.Name, scan.Files.ToArray()), _cts.Token).ConfigureAwait(false);

                await SyncWithDeadlineAsync(client, stream, remoteHello, remoteHello.MachineId, folder, scan).ConfigureAwait(false);
            }
            catch (SyncStreamException ex)
            {
                // Поток рассинхронен — соединение закрываем, следующий круг
                // синхронизации разберётся с этим заново.
                Log?.Invoke($"Соединение разорвано: {ex.Message}");
            }
            catch (EndOfStreamException) { /* сосед оборвал соединение */ }
            catch (OperationCanceledException) { }
            catch (IOException) { }
            catch (SocketException) { }
            catch (Exception ex)
            {
                Log?.Invoke($"Ошибка при обслуживании входящего соединения: {ex.Message}");
            }
            finally
            {
                if (gateHeld && _peerGates.TryGetValue(gateKey, out var gate)) gate.Release();
            }
        }
    }

    /// <summary>Синхронизировать все общие папки с конкретным пиром.
    /// Папки подбираются по ID: у пира и у нас должны быть объявлены
    /// одинаковые ID, даже если пути на машинах разные.</summary>
    public async Task SyncWithPeerAsync(PeerInfo peer)
    {
        try
        {
            NotifySync(true);

            foreach (var folder in Folders)
            {
                if (!peer.Folders.Any(f => f.Id == folder.Id)) continue;   // папка не общая — пропускаем

                try
                {
                    // Гейт на пару «папка|пир»: если с этим пиром уже идёт обмен
                    // (например, входящее соединение), не лезем параллельно.
                    if (!await TryEnterPeerGateAsync(folder.Id + "|" + peer.MachineId, InitiatorGateWaitMs).ConfigureAwait(false))
                    {
                        Log?.Invoke($"Синк папки «{folder.Name}» с {peer.MachineName} уже идёт — пропускаю этот круг.");
                        continue;
                    }

                    try
                    {
                        using var client = new TcpClient { ReceiveTimeout = 30_000, SendTimeout = 30_000 };
                        await client.ConnectAsync(peer.Ip, peer.Port, _cts.Token).ConfigureAwait(false);
                        using Stream stream = client.GetStream();

                        // Инициатор первым шлёт свой манифест (HELLO) — иначе
                        // ответчик висит на чтении и соединение встаёт намертво.
                        var scan = ScanFolder(folder);
                        await Framing.WriteJsonAsync(stream,
                            new Hello(MachineId, MachineName, folder.Id, folder.Name, scan.Files.ToArray()), _cts.Token).ConfigureAwait(false);

                        var remoteHello = await Framing.ReadJsonAsync<Hello>(stream, _cts.Token).ConfigureAwait(false);
                        if (remoteHello is null || remoteHello.FolderId != folder.Id)
                        {
                            Log?.Invoke($"Пир {peer.MachineName} не ответил на папку «{folder.Name}».");
                            continue;
                        }

                        await SyncWithDeadlineAsync(client, stream, remoteHello, peer.MachineId, folder, scan).ConfigureAwait(false);
                        Log?.Invoke($"Папка «{folder.Name}» синхронизирована с {peer.MachineName}.");
                    }
                    finally
                    {
                        if (_peerGates.TryGetValue(folder.Id + "|" + peer.MachineId, out var gate)) gate.Release();
                    }
                }
                catch (SyncStreamException ex) { Log?.Invoke($"Синк папки «{folder.Name}» прерван: {ex.Message}"); }
                catch (IOException ex) { Log?.Invoke($"Ошибка связи с {peer.MachineName}: {ex.Message}"); }
                catch (SocketException ex) { Log?.Invoke($"Сетевая ошибка ({peer.MachineName}): {ex.Message}"); }
                catch (Exception ex) { Log?.Invoke($"Синк папки «{folder.Name}» не удался ({peer.MachineName}): {ex.Message}"); }
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            NotifySync(false);
        }
    }

    private const int InitiatorGateWaitMs = 5_000;
    private const int ResponderGateWaitMs = 3_000;

    /// <summary>Максимум на один синк одной папки. Зависший на уровне протокола
    /// пир не должен держать гейт пары бесконечно: по таймауту соединение
    /// закрывается, и на следующем круге всё пройдёт заново.</summary>
    public TimeSpan SyncTimeout { get; set; } = TimeSpan.FromMinutes(5);

    private async Task SyncWithDeadlineAsync(TcpClient client, Stream stream, Hello remoteHello,
        string peerId, SyncFolder folder, ScanResult scan)
    {
        var work = SyncAsync(stream, remoteHello, peerId, folder, scan);
        var timer = Task.Delay(SyncTimeout, _cts.Token);

        if (await Task.WhenAny(work, timer).ConfigureAwait(false) != work)
        {
            Log?.Invoke($"Синк папки «{folder.Name}» не уложился в {SyncTimeout.TotalSeconds:0} с — закрываю соединение.");
            try { client.Close(); } catch { /* уже закрыт */ }
        }

        await work.ConfigureAwait(false);
    }

    private async Task<bool> TryEnterPeerGateAsync(string key, int waitMs)
    {
        var gate = _peerGates.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));
        return await gate.WaitAsync(waitMs).ConfigureAwait(false);
    }

    private async Task SyncAsync(Stream stream, Hello remoteHello, string peerId, SyncFolder folder, ScanResult scan)
    {
        string baselineKey = folder.Id + "|" + peerId;
        var localFiles = scan.Files;
        var localByPath = localFiles.ToDictionary(f => f.Path, StringComparer.OrdinalIgnoreCase);
        var remoteByPath = remoteHello.Files.ToDictionary(f => f.Path, StringComparer.OrdinalIgnoreCase);
        var baseline = ReadBaseline(baselineKey);

        // Переименования выводим из снимка последнего синка с этим пиром:
        // путь из снимка пропал локально, а вместо него появился файл с тем же
        // отпечатком — значит, переименовали ЭТУ сторону. Направление известно
        // только нам, поэтому пирy отправляется команда Rename.
        var renames = DetectRenamesFromBaseline(baseline, localByPath, remoteByPath);
        var renameTargets = renames.Select(r => r.To).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var renameSources = renames.Select(r => r.From).ToHashSet(StringComparer.OrdinalIgnoreCase);

        // Что мы отправляем. Ориентир — не часы машин, а снимок общего
        // предыдущего состояния: отправляет тот, у кого содержимое отличается
        // от снимка, а у соседа — совпадает с ним. Иначе машина с спешащими
        // часами, которая вообще ничего не меняла, выигрывала бы гонку и
        // затирала чужие правки (при N машинах такие часы неизбежны).
        var baselineByPath = baseline.ToDictionary(f => f.Path, StringComparer.OrdinalIgnoreCase);
        var toSend = new List<string>();
        foreach (FileEntry local in localFiles)
        {
            if (renameTargets.Contains(local.Path)) continue;   // новое имя — его пришлёт Rename

            if (!remoteByPath.TryGetValue(local.Path, out var remote))
            {
                toSend.Add(local.Path);
                continue;
            }

            if (local.Hash.Length > 0 && local.Hash == remote.Hash) continue;   // одно содержимое — слать нечего

            if (baselineByPath.TryGetValue(local.Path, out var was) && was.Hash.Length > 0)
            {
                bool localChanged = local.Hash.Length > 0 && local.Hash != was.Hash;
                bool remoteChanged = remote.Hash.Length > 0 && remote.Hash != was.Hash;

                if (localChanged && !remoteChanged)
                    toSend.Add(local.Path);                     // меняли только мы — правки соседа нет
                else if (localChanged && remoteChanged
                         && local.LastWriteUtc > remote.LastWriteUtc.AddSeconds(1))
                    toSend.Add(local.Path);                     // правки с обеих сторон — побеждает свежайший
                // если мы не меняли файл — не шлём, даже когда наши часы спешат
                continue;
            }

            // Общей истории по этому пути нет (файл появился недавно):
            // остаётся прежнее правило по датам.
            if (local.LastWriteUtc > remote.LastWriteUtc.AddSeconds(1))
                toSend.Add(local.Path);
        }

        // Удаления: из снимка последнего синка с этим пиром — то, что пропало
        // локально и не является половинкой переименования. Если папку вообще
        // не удалось просканировать (сетевой диск отвалился, доступ запрещён),
        // удаления не считаем вовсе: иначе одна несмонтированная папка стирала
        // бы всю копию у соседа.
        var deletes = ComputeDeletions(baseline, localByPath.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase),
            renameSources, renameTargets, scan);

        // HELLO уже обменён до SyncAsync (клиент — в SyncWithPeerAsync,
        // сервер — в HandleConnectionAsync). Отправляем PLAN, параллельно
        // читая чужой: параллельность обязательна, иначе запись может
        // заблокироваться, если другая сторона в этот момент тоже пишет.
        var writePlan = Framing.WriteJsonAsync(stream, new Plan(
            toSend.ToArray(), deletes.ToArray(),
            renames.Select(r => new Rename(r.From, r.To)).ToArray()), _cts.Token);
        var readPlanTask = Framing.ReadJsonAsync<Plan>(stream, _cts.Token);
        await Task.WhenAll(writePlan, readPlanTask).ConfigureAwait(false);
        var remotePlan = readPlanTask.Result;

        await Framing.WriteJsonAsync(stream, new Ready(), _cts.Token).ConfigureAwait(false);
        // Читаем READY соседа: непрочитанный хвост этого сообщения следующий
        // reader спутает с метаданными первого файла и поток рассинхронизируется.
        await Framing.ReadJsonAsync<Ready>(stream, _cts.Token).ConfigureAwait(false);

        // Применяем переименования от соседа.
        foreach (Rename rename in remotePlan?.Renames ?? [])
        {
            try
            {
                ApplyRemoteRename(folder, rename);
                Log?.Invoke($"Применено переименование от соседа: {rename.From} -> {rename.To}");
            }
            catch (Exception ex)
            {
                Log?.Invoke($"Не удалось применить переименование {rename.From} -> {rename.To}: {ex.Message}");
            }
        }

        // Применяем удаления от соседа.
        foreach (string relPath in remotePlan?.Deletes ?? [])
        {
            try
            {
                DeleteLocal(relPath, folder.Path);
                Log?.Invoke($"Удалён по команде соседа: {relPath}");
            }
            catch (Exception ex)
            {
                Log?.Invoke($"Не удалось удалить {relPath}: {ex.Message}");
            }
        }

        // Кандидаты на конфликт: файл изменили с последнего синка и у нас, и
        // у соседа. Соседскую версию мы всё равно примем (она новее), но свою
        // копию сохраним рядом, а не выбросим молча.
        var conflictCandidates = FindConflictCandidates(baseline, localByPath, remoteByPath);

        // Приём и отправка идут ОДНОВРЕМЕННО. Если делать их последовательно
        // («сначала принять, потом отправить»), то при встречных файлах
        // обе стороны встают на чтении и соединение висит навсегда.
        // Один писатель и один читатель на потоке — переплетения байтов нет.
        var sendTask = SendLocalFilesAsync(folder, stream, toSend);
        var receiveTask = ReceiveRemoteFilesAsync(folder, stream, remotePlan?.Files ?? [], remoteByPath, conflictCandidates);

        Exception? receiveError = null;
        try { await receiveTask.ConfigureAwait(false); }
        catch (Exception ex) { receiveError = ex; }

        Exception? sendError = null;
        try { await sendTask.ConfigureAwait(false); }
        catch (Exception ex) { sendError = ex; }

        if (receiveError is not null) throw receiveError;
        if (sendError is not null) throw sendError;

        // Обновляем снимок для этого пира. Дополнительно сохраняем пути,
        // которые остались у пира, но пропали у нас: если он ещё не успел
        // применить удаление/переименование, в следующий раз команда
        // повторится (self-healing).
        lock (_stateLock)
        {
            var union = localFiles.ToArray()
                .Concat(remoteByPath.Values.Where(f => !localByPath.ContainsKey(f.Path)))
                .ToArray();
            _baselines[baselineKey] = union;
        }
        SaveBaselines();
    }

    /// <summary>Путь из чужого плана обязан остаться внутри папки синка:
    /// «..\..\…» и абсолютные пути иначе уходят за её пределы.</summary>
    private static bool IsSafeRelativePath(string relPath)
    {
        if (string.IsNullOrWhiteSpace(relPath)) return false;
        if (Path.IsPathRooted(relPath)) return false;
        return !relPath.Split('/', '\\').Any(seg => seg == "..");
    }

    /// <summary>Пути, которые меняли с последнего синка и мы, и сосед:
    /// приняв чужую версию, свою стоит сохранить как .conflict-файл.</summary>
    private static HashSet<string> FindConflictCandidates(
        FileEntry[] baseline, Dictionary<string, FileEntry> localByPath, Dictionary<string, FileEntry> remoteByPath)
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (FileEntry entry in baseline)
        {
            if (!localByPath.TryGetValue(entry.Path, out var local)) continue;
            if (!remoteByPath.TryGetValue(entry.Path, out var remote)) continue;
            if (entry.Hash.Length == 0 || local.Hash.Length == 0 || remote.Hash.Length == 0) continue;

            bool localChanged = local.Hash != entry.Hash;
            bool remoteChanged = remote.Hash != entry.Hash;
            bool bothDiffer = local.Hash != remote.Hash;
            if (localChanged && remoteChanged && bothDiffer) result.Add(entry.Path);
        }
        return result;
    }

    /// <summary>Копия проигравшей версии: имя + «.conflict-МАШИНА-дата».</summary>
    private void WriteConflictCopy(SyncFolder folder, string relPath)
    {
        string full = SafeCombine(folder.Path, relPath);
        if (!File.Exists(full)) return;

        string dir = Path.GetDirectoryName(full) ?? folder.Path;
        string name = Path.GetFileNameWithoutExtension(full);
        string ext = Path.GetExtension(full);
        string conflict = Path.Combine(dir,
            $"{name}.conflict-{MachineName}-{DateTime.Now:yyyyMMdd-HHmmss}{ext}");

        try
        {
            File.Copy(full, conflict, overwrite: false);
            Log?.Invoke($"Конфликт версий в «{relPath}»: моя копия сохранена как {Path.GetFileName(conflict)}.");
        }
        catch (Exception ex)
        {
            Log?.Invoke($"Не удалось сохранить конфликтную копию «{relPath}»: {ex.Message}");
        }
    }

    /// <summary>Сборка пути с проверкой, что результат остался внутри папки синка.</summary>
    private static string SafeCombine(string folderPath, string relPath)
    {
        string root = Path.GetFullPath(folderPath);
        string full = Path.GetFullPath(Path.Combine(root, relPath));
        if (!full.StartsWith(root.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) + Path.DirectorySeparatorChar,
                             StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException($"Путь «{relPath}» выходит за пределы папки синхронизации.");
        return full;
    }

    /// <summary>
    /// Ищет переименования по снимку последнего синка с пиру: путь из снимка
    /// пропал локально, а вместо него появился локальный файл (которого ещё нет
    /// у пира) с тем же отпечатком содержимого. Направление известно именно
    /// нам — снимок это наша история.
    /// </summary>
    private static List<RenamePair> DetectRenamesFromBaseline(
        FileEntry[] baseline, Dictionary<string, FileEntry> localByPath, Dictionary<string, FileEntry> remoteByPath)
    {
        if (baseline.Length == 0) return [];   // пира/папки ещё не синхронизировались — истории нет

        // Кандидаты в «новые имена»: локальные файлы, которых ещё нет у пира.
        var candidatesByHash = localByPath.Values
            .Where(f => !remoteByPath.ContainsKey(f.Path) && f.Hash.Length > 0)
            .GroupBy(f => f.Hash)
            .ToDictionary(g => g.Key, g => g.Select(f => f.Path).OrderBy(p => p, StringComparer.OrdinalIgnoreCase).ToList());

        var result = new List<RenamePair>();
        foreach (FileEntry entry in baseline)
        {
            if (localByPath.ContainsKey(entry.Path)) continue;   // путь на месте — не переименование
            if (entry.Hash.Length == 0) continue;                // отпечаток неизвестен
            if (!candidatesByHash.TryGetValue(entry.Hash, out var candidates) || candidates.Count == 0) continue;

            string to = candidates[0];
            candidates.RemoveAt(0);
            result.Add(new RenamePair(entry.Path, to));
        }
        return result;
    }

    private sealed record RenamePair(string From, string To);

    /// <summary>Применение команды переименования от соседа.</summary>
    private void ApplyRemoteRename(SyncFolder folder, Rename rename)
    {
        if (!IsSafeRelativePath(rename.From) || !IsSafeRelativePath(rename.To))
            throw new InvalidDataException("Путь переименования выходит за пределы папки.");

        string from = SafeCombine(folder.Path, rename.From);
        string to = SafeCombine(folder.Path, rename.To);

        if (File.Exists(to)) return;    // у нас уже актуальное состояние
        if (!File.Exists(from)) return; // старую версию не сохранили — дошлётся на следующем синке

        string? dir = Path.GetDirectoryName(to);
        if (dir is not null) Directory.CreateDirectory(dir);
        File.Move(from, to);
    }

    private static List<string> ComputeDeletions(
        FileEntry[] baseline, HashSet<string> currentPaths,
        HashSet<string> renamePathsA, HashSet<string> renamePathsB, ScanResult scan)
    {
        // Сканирование не удалось (папка недоступна) — удалять нельзя ничего:
        // пустой список файлов означает «мы ничего не увидели», а не «файлов нет».
        if (!scan.Ok || baseline.Length == 0) return [];   // истории нет — удалять ничего нельзя

        var result = new List<string>();
        foreach (FileEntry entry in baseline)
        {
            // Файлы вне синхронизации (скрытые, .sync.tmp) мы никогда не
            // отправляли — удаление по ним тоже слать не нужно.
            if (scan.Excluded.Contains(entry.Path)) continue;

            // Удаляем только то, что было в снимке, пропало локально
            // и не участвует в переименовании.
            if (!currentPaths.Contains(entry.Path)
                && !renamePathsA.Contains(entry.Path)
                && !renamePathsB.Contains(entry.Path))
            {
                result.Add(entry.Path);
            }
        }
        return result;
    }

    private static void DeleteLocal(string relPath, string folder)
    {
        if (!IsSafeRelativePath(relPath))
            throw new InvalidDataException($"Путь «{relPath}» выходит за пределы папки синхронизации.");

        string full = SafeCombine(folder, relPath);
        if (File.Exists(full)) File.Delete(full);

        // Подчищаем опустевшие папки (до корня синхронизируемой папки).
        string root = Path.GetFullPath(folder);
        string? dir = Path.GetDirectoryName(full);
        while (dir is not null && dir.Length > root.Length)
        {
            try
            {
                if (!Directory.Exists(dir) || Directory.EnumerateFileSystemEntries(dir).Any()) break;
                Directory.Delete(dir);
            }
            catch (IOException) { break; }
            catch (UnauthorizedAccessException) { break; }
            dir = Path.GetDirectoryName(dir);
        }
    }

    /// <summary>Принимает файлы, обещанные соседом. Ошибка в середине файла
    /// = поток рассинхронен, продолжать чтение нельзя, поэтому соединение рвём.</summary>
    private async Task ReceiveRemoteFilesAsync(SyncFolder folder, Stream stream, string[] paths,
        Dictionary<string, FileEntry> remoteByPath, HashSet<string> conflictCandidates)
    {
        foreach (string relPath in paths)
        {
            if (!IsSafeRelativePath(relPath))
            {
                Log?.Invoke($"Сосед прислал недопустимый путь «{relPath}» — пропускаю.");
                continue;
            }

            // Сохраняем дату изменения оригинала: иначе у принятой копии стоит
            // «свежая» дата, она выглядит новее оригинала и на следующем синке
            // уезжает обратно — бесконечный пинг-понг между машинами.
            DateTime lastWriteUtc = DateTime.UtcNow;
            if (remoteByPath.TryGetValue(relPath, out var entry)) lastWriteUtc = entry.LastWriteUtc;

            try
            {
                await ReceiveFileAsync(folder, stream, relPath, lastWriteUtc,
                    conflictCandidates.Contains(relPath)).ConfigureAwait(false);
                Log?.Invoke($"Получен: {relPath}");
            }
            catch (Exception ex) when (ex is not SyncStreamException)
            {
                throw new SyncStreamException($"приём «{relPath}» оборвался: {ex.Message}");
            }
        }
    }

    /// <summary>Отправляет наши файлы. Любая ошибка в середине потока тоже
    /// обрывает соединение, а не «пропустили файл и идём дальше».</summary>
    private async Task SendLocalFilesAsync(SyncFolder folder, Stream stream, List<string> toSend)
    {
        foreach (string relPath in toSend)
        {
            if (!IsSafeRelativePath(relPath))
            {
                Log?.Invoke($"Локальный путь «{relPath}» недопустим для отправки — пропускаю.");
                continue;
            }

            try
            {
                await SendFileAsync(folder, stream, relPath).ConfigureAwait(false);
                Log?.Invoke($"Отправлен: {relPath}");
            }
            catch (FileNotFoundException)
            {
                // Файл успели удалить — это произошло ДО записи байтов,
                // поток не тронут, продолжаем спокойно.
                Log?.Invoke($"Пропущен (уже удалён): {relPath}");
            }
            catch (Exception ex) when (ex is not SyncStreamException)
            {
                throw new SyncStreamException($"отправка «{relPath}» оборвалась: {ex.Message}");
            }
        }
    }

    private async Task SendFileAsync(SyncFolder folder, Stream stream, string relPath)
    {
        string full = SafeCombine(folder.Path, relPath);
        var info = new FileInfo(full);
        if (!info.Exists) throw new FileNotFoundException("Файл исчез перед отправкой.", full);

        long size = info.Length;
        string hash = FingerprintWithCache(info, folder.Id, relPath);

        await Framing.WriteJsonAsync(stream, new SizeMeta(size, hash), _cts.Token).ConfigureAwait(false);

        // 8 байт: long-размер файла не влезает в int32-заголовок, и
        // TryWriteBytes в короткий span молча ничего не пишет (получали
        // пустые файлы с мусором в потоке).
        var header = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(header, size);
        await stream.WriteAsync(header, _cts.Token).ConfigureAwait(false);

        // Ровно size байт: файл могли дописать/урезать во время передачи,
        // и CopyToAsync налил бы другое количество — поток разъехался бы.
        await using FileStream fs = new(full, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        byte[] buffer = new byte[256 * 1024];
        long sent = 0;
        while (sent < size)
        {
            int read = await fs.ReadAsync(buffer.AsMemory(0, (int)Math.Min(buffer.Length, size - sent)), _cts.Token).ConfigureAwait(false);
            if (read == 0)
                throw new SyncStreamException($"файл «{relPath}» урезался во время передачи: ожидалось {size} байт, прочитано {sent}.");
            await stream.WriteAsync(buffer.AsMemory(0, read), _cts.Token).ConfigureAwait(false);
            sent += read;
        }
        await stream.FlushAsync(_cts.Token).ConfigureAwait(false);
    }

    private async Task ReceiveFileAsync(SyncFolder folder, Stream stream, string relPath, DateTime lastWriteUtc, bool keepConflictCopy)
    {
        var meta = await Framing.ReadJsonAsync<SizeMeta>(stream, _cts.Token).ConfigureAwait(false);
        if (meta is null) throw new InvalidDataException("Нет метаданных файла.");
        if (meta.Size < 0) throw new InvalidDataException($"Отрицательный размер файла: {meta.Size}");

        string full = SafeCombine(folder.Path, relPath);
        string? dir = Path.GetDirectoryName(full);
        if (dir is not null) Directory.CreateDirectory(dir);

        // Временное имя уникально на соединение: два потока (входящий и
        // исходящий синк) иначе дерутся за один и тот же файл.
        string tmp = full + ".sync-" + Guid.NewGuid().ToString("N")[..8] + ".tmp";
        try
        {
            await using (FileStream fs = new(tmp, FileMode.Create, FileAccess.Write))
            {
                var header = new byte[8];
                await Framing.ReadExactAsync(stream, header, _cts.Token).ConfigureAwait(false);
                long remaining = BitConverter.ToInt64(header);
                if (remaining < 0 || remaining > Framing.MaxFrameBytes * 4096L)
                    throw new InvalidDataException($"Недопустимый размер тела файла: {remaining}");

                byte[] buffer = new byte[256 * 1024];
                while (remaining > 0)
                {
                    int read = await stream.ReadAsync(buffer.AsMemory(0, (int)Math.Min(buffer.Length, remaining)), _cts.Token).ConfigureAwait(false);
                    if (read == 0) throw new EndOfStreamException();
                    await fs.WriteAsync(buffer.AsMemory(0, read), _cts.Token).ConfigureAwait(false);
                    remaining -= read;
                }
            }

            // Сверяем отпечаток уже записанных байтов с обещанным: обрыв или
            // порча в теле файла иначе прошли бы незамеченными.
            if (meta.Hash.Length > 0)
            {
                var tmpInfo = new FileInfo(tmp);
                string actual = Fingerprint(tmpInfo);
                if (!string.Equals(actual, meta.Hash, StringComparison.OrdinalIgnoreCase))
                {
                    File.Delete(tmp);
                    throw new SyncStreamException($"данные «{relPath}» не совпали с отпечатком соседа.");
                }
            }

            // Проигравшую локальную версию сохраняем, а не затираем молча.
            if (keepConflictCopy && File.Exists(full)) WriteConflictCopy(folder, relPath);

            ReplaceWithRetry(tmp, full, relPath);

            // Дата из манифеста соседа, а не «сейчас»: на следующем круге файл
            // не будет считаться изменённым.
            File.SetLastWriteTimeUtc(full, lastWriteUtc);
        }
        finally
        {
            if (File.Exists(tmp)) { try { File.Delete(tmp); } catch (IOException) { } }
        }
    }

    /// <summary>Атомарная замена файла с ретраями: параллельно могут идти два
    /// соединения с одним пиром (наше исходящее и входящее), и оба пишут одну и
    /// ту же копию. Содержимое идентично, поэтому побеждает последний записавший —
    /// но спотыкаться о «файл уже существует» или «занят другим процессом»
    /// никто не должен.</summary>
    private void ReplaceWithRetry(string tmp, string full, string relPath)
    {
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                if (File.Exists(full)) File.Replace(tmp, full, null);
                else File.Move(tmp, full);
                return;
            }
            catch (IOException) when (attempt <= 3) { Thread.Sleep(120 * attempt); }
            catch (UnauthorizedAccessException) when (attempt <= 3) { Thread.Sleep(120 * attempt); }
        }
    }

    /// <summary>Результат обхода папки: Ok=false означает «мы не увидели
    /// содержимое целиком» — по такому снимку нельзя считать, что файлы удалили.</summary>
    private sealed record ScanResult(bool Ok, List<FileEntry> Files, HashSet<string> Excluded);

    private ScanResult ScanFolder(SyncFolder folder)
    {
        var excluded = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (!Directory.Exists(folder.Path)) return new ScanResult(false, [], excluded);

        var currentPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        List<FileEntry> result = [];
        bool ok = true;
        try
        {
            foreach (string file in Directory.EnumerateFiles(folder.Path, "*", SearchOption.AllDirectories))
            {
                try
                {
                    var info = new FileInfo(file);
                    string rel = Path.GetRelativePath(folder.Path, file);

                    if (FingerprintName.IsSyncTemp(info.Name))
                    {
                        excluded.Add(rel);
                        continue;
                    }
                    if ((info.Attributes & FileAttributes.Hidden) != 0)
                    {
                        // Скрытые файлы не отправляем, но помним их пути:
                        // иначе файл, помеченный «скрытым», улетел бы в
                        // удаления и стёр копию у соседа.
                        excluded.Add(rel);
                        continue;
                    }

                    currentPaths.Add(rel);
                    result.Add(new FileEntry(rel, info.Length, info.LastWriteTimeUtc,
                        FingerprintWithCache(info, folder.Id, rel)));
                }
                catch (IOException) { ok = false; }   // файл занят другим приложением
                catch (UnauthorizedAccessException) { ok = false; }
            }
        }
        catch (DirectoryNotFoundException) { ok = false; }
        catch (UnauthorizedAccessException) { ok = false; }

        // Вычищаем из кэша пути, которых больше нет (в рамках этой папки).
        string prefix = folder.Id + "|";
        foreach (string key in _hashCache.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)
                                             && !currentPaths.Contains(k[prefix.Length..])).ToList())
            _hashCache.TryRemove(key, out _);

        return new ScanResult(ok, result, excluded);
    }

    private string FingerprintWithCache(FileInfo info, string folderId, string relPath)
    {
        string cacheKey = folderId + "|" + relPath;
        if (_hashCache.TryGetValue(cacheKey, out var cached)
            && cached.Size == info.Length
            && cached.MtimeUtc == info.LastWriteTimeUtc)
        {
            return cached.Hash;
        }

        string hash = Fingerprint(info);
        _hashCache[cacheKey] = new CacheRecord(info.Length, info.LastWriteTimeUtc, hash);
        return hash;
    }

    /// <summary>
    /// Отпечаток содержимого — полный SHA-256 файла, потоково (файл целиком
    /// в память не читается). Раньше для файлов больше 4 МБ брали только
    /// начало и конец: правка «в середине» большого файла давала тот же
    /// отпечаток, и изменение не уезжало соседу никогда.
    /// Пустая строка, если файл не удалось прочитать.
    /// </summary>
    internal static string Fingerprint(FileInfo info)
    {
        try
        {
            using var sha = System.Security.Cryptography.SHA256.Create();
            using var fs = info.OpenRead();
            return Convert.ToHexString(sha.ComputeHash(fs));
        }
        catch (IOException) { return ""; }
        catch (UnauthorizedAccessException) { return ""; }
    }

    /// <summary>Служебные имена, которые никогда не участвуют в синке.</summary>
    internal static class FingerprintName
    {
        public const string TempSuffixMarker = ".sync-";
        public const string TempExtension = ".tmp";

        public static bool IsSyncTemp(string name)
            => name.EndsWith(TempExtension, StringComparison.OrdinalIgnoreCase)
               && name.Contains(TempSuffixMarker, StringComparison.OrdinalIgnoreCase);
    }

    // ---------- снимки (baseline) ----------

    private FileEntry[] ReadBaseline(string key)
    {
        lock (_stateLock)
            return _baselines.TryGetValue(key, out var entry) ? entry.ToArray() : [];
    }

    /// <summary>Снимки привязаны к ID папки: при смене ID или удалении папки
    /// из списка старая история остаётся мусором — вычищаем её.</summary>
    public void DropBaselinesForFolder(string folderId)
    {
        string prefix = folderId + "|";
        lock (_stateLock)
        {
            foreach (var key in _baselines.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)).ToList())
                _baselines.Remove(key);
        }
        SaveBaselines();
    }

    private sealed class BaselineStoreEntry
    {
        public string Key { get; set; } = "";
        public FileEntry[] Files { get; set; } = [];
    }

    private void LoadBaselines()
    {
        if (_baselineStorePath is null) return;
        try
        {
            if (!File.Exists(_baselineStorePath)) return;
            var stored = JsonSerializer.Deserialize<List<BaselineStoreEntry>>(File.ReadAllText(_baselineStorePath));
            lock (_stateLock)
            {
                foreach (var entry in stored ?? [])
                    if (!string.IsNullOrEmpty(entry.Key))
                        _baselines[entry.Key] = entry.Files ?? [];
            }
        }
        catch (Exception ex)
        {
            Log?.Invoke($"Не удалось прочитать снимки синка: {ex.Message}");
        }
    }

    /// <summary>Пишем снимки на диск: иначе после каждого перезапуска приложения
    /// история синка обнулялась, переименования превращались в дубликаты, а
    /// удалённые файлы воскресали с копии соседа.</summary>
    private void SaveBaselines()
    {
        if (_baselineStorePath is null) return;
        lock (_storeLock)
        {
            try
            {
                List<BaselineStoreEntry> snapshot;
                lock (_stateLock)
                    snapshot = _baselines.Select(kv => new BaselineStoreEntry { Key = kv.Key, Files = kv.Value }).ToList();

                string? dir = Path.GetDirectoryName(_baselineStorePath);
                if (dir is not null) Directory.CreateDirectory(dir);

                string tmp = _baselineStorePath + ".tmp";
                File.WriteAllText(tmp, JsonSerializer.Serialize(snapshot,
                    new JsonSerializerOptions { WriteIndented = false }));

                if (File.Exists(_baselineStorePath)) File.Replace(tmp, _baselineStorePath, null);
                else File.Move(tmp, _baselineStorePath);
            }
            catch (Exception ex)
            {
                Log?.Invoke($"Не удалось сохранить снимки синка: {ex.Message}");
            }
        }
    }

    /// <summary>Сколько синков идёт прямо сейчас (пиры синхронизируются
    /// параллельно, поэтому флаг «идёт синк» считаю счётчиком, а не булевым:
    /// иначе индикатор гас, когда завершился первый пир из нескольких).</summary>
    private int _syncDepth;

    private void NotifySync(bool started)
    {
        int depth = started
            ? Interlocked.Increment(ref _syncDepth)
            : Interlocked.Decrement(ref _syncDepth);

        if (started && depth == 1) SyncStarted?.Invoke(true);
        if (!started && depth <= 0)
        {
            _syncDepth = 0;
            SyncStarted?.Invoke(false);
            SyncFinished?.Invoke(false);
        }
    }

    public void Dispose()
    {
        _cts.Cancel();
        _listener.Stop();
        GC.SuppressFinalize(this);
    }
}
