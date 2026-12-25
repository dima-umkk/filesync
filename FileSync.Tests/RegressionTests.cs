using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;
using Xunit.Abstractions;

namespace FileSync.Tests;

/// <summary>
/// Регрессии на найденные при разборе проекта проблемы: стирание копии соседа
/// при недоступной папке, скрытые файлы, потеря истории снимков после
/// перезапуска, обрывы соединения, конфликт версий и крупные файлы.
/// </summary>
public sealed class RegressionTests : IDisposable
{
    private readonly ITestOutputHelper _output;
    private readonly string _root;
    private readonly string _dirA;
    private readonly string _dirB;
    private readonly List<SyncEngine> _engines = [];

    public RegressionTests(ITestOutputHelper output)
    {
        _output = output;
        _root = Path.Combine(Path.GetTempPath(), "FileSyncTests", Guid.NewGuid().ToString("N")[..8]);
        _dirA = Path.Combine(_root, "machineA");
        _dirB = Path.Combine(_root, "machineB");
        Directory.CreateDirectory(_dirA);
        Directory.CreateDirectory(_dirB);
    }

    public void Dispose()
    {
        foreach (var e in _engines) e.Dispose();
        try { Directory.Delete(_root, true); } catch { /* best effort */ }
    }

    private SyncEngine MakeEngine(string id, int port, string path, string? store = null)
    {
        var engine = new SyncEngine(id, id, port, [new SyncFolder("T1", "T1", path)],
            store ?? Path.Combine(_root, "baselines-" + id + ".json"));
        engine.Log += msg => _output.WriteLine(msg);
        _engines.Add(engine);
        return engine;
    }

    private static PeerInfo PeerOf(SyncEngine engine) => new()
    {
        MachineId = engine.MachineId,
        MachineName = engine.MachineName,
        Ip = "127.0.0.1",
        Port = engine.Port,
        Folders = engine.Folders.Select(f => new FolderInfo(f.Id, f.Name)).ToArray(),
        LastSeen = DateTime.UtcNow,
    };

    private static async Task WaitForFileAsync(string path, int timeoutMs = 8000)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!File.Exists(path) && sw.ElapsedMilliseconds < timeoutMs) await Task.Delay(50);
    }

    /// <summary>Чтение с повтором: пока идут два одновременных синка, файл
    /// мог оказаться в момент замены. Содержимое оба раза одно и то же.</summary>
    private static string ReadTextRobust(string path, int timeoutMs = 5000)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (true)
        {
            try { return File.ReadAllText(path); }
            catch (IOException) when (sw.ElapsedMilliseconds < timeoutMs) { Thread.Sleep(80); }
        }
    }

    private static async Task Sync(SyncEngine from, PeerInfo to)
    {
        var work = from.SyncWithPeerAsync(to);
        var winner = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(25)));
        Assert.True(winner == work, "Синхронизация не завершилась за 25 секунд — зависание протокола.");
        await work;
    }

    /// <summary>Локальная папка недоступна (сетевой диск не примонтирован,
    /// съёмный вытащен) — соседская копия НЕ должна быть стёрта.</summary>
    [Fact]
    public async Task UnavailableLocalFolderDoesNotWipePeerCopy()
    {
        var a = MakeEngine("machineA", 41921, _dirA);
        var b = MakeEngine("machineB", 41922, _dirB);
        File.WriteAllText(Path.Combine(_dirA, "keep.txt"), "важное");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "keep.txt"));
        Assert.True(File.Exists(Path.Combine(_dirB, "keep.txt")));

        Directory.Delete(_dirA, recursive: true);   // папка «исчезла» у машины A

        await Sync(a, PeerOf(b));
        await Task.Delay(300);

        Assert.True(File.Exists(Path.Combine(_dirB, "keep.txt")),
            "Недоступная локальная папка привела к удалению копии у соседа.");
    }

    /// <summary>Пометили файл «скрытым» — он перестаёт участвовать в синке,
    /// но копия у соседа остаётся на месте.</summary>
    [Fact]
    public async Task HiddenFileDoesNotDeletePeerCopy()
    {
        var a = MakeEngine("machineA", 41923, _dirA);
        var b = MakeEngine("machineB", 41924, _dirB);
        var src = Path.Combine(_dirA, "secret.txt");
        File.WriteAllText(src, "данные");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "secret.txt"));

        File.SetAttributes(src, FileAttributes.Hidden);

        await Sync(a, PeerOf(b));
        await Task.Delay(300);

        Assert.True(File.Exists(Path.Combine(_dirB, "secret.txt")),
            "Скрытый файл улетел в удаления и стёр копию у соседа.");
    }

    /// <summary>Перезапуск приложения не должен превращать переименование
    /// в дубликат: история снимков читается с диска.</summary>
    [Fact]
    public async Task RenameSurvivesEngineRestart()
    {
        var storeA = Path.Combine(_root, "store-a.json");
        var a1 = MakeEngine("machineA", 41925, _dirA, storeA);
        var b = MakeEngine("machineB", 41926, _dirB);
        var src = Path.Combine(_dirA, "old.txt");
        File.WriteAllText(src, "переименуй меня");

        await Sync(a1, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "old.txt"));

        File.Move(src, Path.Combine(_dirA, "new.txt"));

        a1.Dispose();                                    // «перезапуск» приложения
        var a2 = MakeEngine("machineA", 41927, _dirA, storeA);

        await Sync(a2, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "new.txt"));

        Assert.True(File.Exists(Path.Combine(_dirB, "new.txt")));
        Assert.False(File.Exists(Path.Combine(_dirB, "old.txt")));
        Assert.False(File.Exists(Path.Combine(_dirA, "old.txt")),
            "После перезапуска старое имя вернулось с копии соседа (дубликат).");
    }

    /// <summary>Файл удалили, когда приложение не работало, — он не должен
    /// воскреснуть с копии соседа.</summary>
    [Fact]
    public async Task DeleteSurvivesEngineRestart()
    {
        var storeA = Path.Combine(_root, "store-a.json");
        var a1 = MakeEngine("machineA", 41928, _dirA, storeA);
        var b = MakeEngine("machineB", 41929, _dirB);
        var src = Path.Combine(_dirA, "doomed.txt");
        File.WriteAllText(src, "удали меня");

        await Sync(a1, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "doomed.txt"));

        File.Delete(src);
        a1.Dispose();
        var a2 = MakeEngine("machineA", 41930, _dirA, storeA);

        await Sync(a2, PeerOf(b));
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (File.Exists(Path.Combine(_dirB, "doomed.txt")) && sw.ElapsedMilliseconds < 5000) await Task.Delay(50);

        Assert.False(File.Exists(Path.Combine(_dirB, "doomed.txt")));
        await Task.Delay(300);
        Assert.False(File.Exists(Path.Combine(_dirA, "doomed.txt")),
            "Удалённый файл воскрес с копии соседа после перезапуска.");
    }

    /// <summary>Сосед принял соединение и сразу оборвал его (нет такой папки,
    /// файрвол по середине соединения) — приложение не падает, а пишет в лог.</summary>
    [Fact]
    public async Task PeerClosingConnectionDoesNotThrow()
    {
        var a = MakeEngine("machineA", 41931, _dirA);
        File.WriteAllText(Path.Combine(_dirA, "x.txt"), "текст");

        using var rude = new TcpListener(IPAddress.Loopback, 41932);
        rude.Start();
        var acceptTask = Task.Run(async () =>
        {
            using var client = await rude.AcceptTcpClientAsync();
            client.Close();                      // «сосед» сбросил соединение
        });

        var peer = new PeerInfo
        {
            MachineId = "rude-peer", MachineName = "Rude", Ip = "127.0.0.1", Port = 41932,
            Folders = [new FolderInfo("T1", "T1")],
        };

        // Именно этот вызов раньше уносил процесс через async void таймер.
        await a.SyncWithPeerAsync(peer);
        await acceptTask;
        rude.Stop();
    }

    /// <summary>Одновременный синк в обе стороны: два соединения с одним пиром
    /// не должны попортить друг другу файлы. Теперь лишнее входящее соединение
    /// отбивается гейтом пары «папка|пир» (тот же обмен делает наша исходящая
    /// сторона), поэтому взаимная попытка расходится со второго круга.</summary>
    [Fact]
    public async Task SimultaneousSyncBothDirectionsKeepsFilesIntact()
    {
        var a = MakeEngine("machineA", 41933, _dirA);
        var b = MakeEngine("machineB", 41934, _dirB);
        File.WriteAllText(Path.Combine(_dirA, "fromA.txt"), "привет от A");
        File.WriteAllText(Path.Combine(_dirB, "fromB.txt"), "привет от B");

        await Task.WhenAll(a.SyncWithPeerAsync(PeerOf(b)), b.SyncWithPeerAsync(PeerOf(a)));
        await WaitForFileAsync(Path.Combine(_dirB, "fromA.txt"), 3000);
        await WaitForFileAsync(Path.Combine(_dirA, "fromB.txt"), 3000);

        if (!File.Exists(Path.Combine(_dirB, "fromA.txt")) || !File.Exists(Path.Combine(_dirA, "fromB.txt")))
        {
            await Sync(a, PeerOf(b));   // второй круг: взаимный обмен уступил друг другу
        }

        await WaitForFileAsync(Path.Combine(_dirB, "fromA.txt"));
        await WaitForFileAsync(Path.Combine(_dirA, "fromB.txt"));

        Assert.Equal("привет от A", ReadTextRobust(Path.Combine(_dirB, "fromA.txt")));
        Assert.Equal("привет от B", ReadTextRobust(Path.Combine(_dirA, "fromB.txt")));
        // Временные файлы (.sync-*.tmp) обязаны исчезнуть: их подчищают даже
        // при оборванном приёме. Ждём чуть-чуть — последнее соединение может
        // ещё дописываться, когда задача инициатора уже вернулась.
        var sw2 = System.Diagnostics.Stopwatch.StartNew();
        while ((Directory.GetFiles(_dirA, "*.tmp").Length > 0 || Directory.GetFiles(_dirB, "*.tmp").Length > 0)
               && sw2.ElapsedMilliseconds < 3000) await Task.Delay(100);

        Assert.Empty(Directory.GetFiles(_dirA, "*.tmp"));
        Assert.Empty(Directory.GetFiles(_dirB, "*.tmp"));
    }

    /// <summary>Большой файл (больше прежнего 4 МБ «сниппета»): правка в середине
    /// обязана уехать соседу.</summary>
    [Fact]
    public async Task MiddleEditOfLargeFilePropagates()
    {
        var a = MakeEngine("machineA", 41935, _dirA);
        var b = MakeEngine("machineB", 41936, _dirB);

        var big = new byte[6 * 1024 * 1024];
        new Random(1234).NextBytes(big);
        var src = Path.Combine(_dirA, "big.bin");
        File.WriteAllBytes(src, big);

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "big.bin"));
        Assert.True(big.SequenceEqual(File.ReadAllBytes(Path.Combine(_dirB, "big.bin"))));

        big[3 * 1024 * 1024] ^= 0xFF;             // правка ровно в середине
        File.WriteAllBytes(src, big);
        File.SetLastWriteTimeUtc(src, DateTime.UtcNow.AddSeconds(2));

        await Sync(a, PeerOf(b));
        await Task.Delay(300);

        Assert.True(big.SequenceEqual(File.ReadAllBytes(Path.Combine(_dirB, "big.bin"))),
            "Изменение в середине большого файла не синхронизировалось.");
    }

    /// <summary>Файл поправили на обеих машинах — проигравшую версию сохраняем
    /// в .conflict-копию, а не выбрасываем молча.</summary>
    [Fact]
    public async Task ConcurrentEditsKeepBothVersions()
    {
        var a = MakeEngine("machineA", 41937, _dirA);
        var b = MakeEngine("machineB", 41938, _dirB);
        var fileA = Path.Combine(_dirA, "shared.txt");
        var fileB = Path.Combine(_dirB, "shared.txt");

        File.WriteAllText(fileA, "baseline");
        await Sync(a, PeerOf(b));
        await WaitForFileAsync(fileB);

        File.WriteAllText(fileA, "версия машины A");
        File.SetLastWriteTimeUtc(fileA, DateTime.UtcNow.AddSeconds(5));
        File.WriteAllText(fileB, "версия машины B");
        File.SetLastWriteTimeUtc(fileB, DateTime.UtcNow.AddSeconds(1));

        await Sync(a, PeerOf(b));
        await Task.Delay(300);

        Assert.Equal("версия машины A", File.ReadAllText(fileB));      // более свежая версия приехала
        var conflicts = Directory.GetFiles(_dirB, "shared*conflict*");
        Assert.NotEmpty(conflicts);                                    // проигравшую версию сохранили, а не затёрли
        Assert.Equal("версия машины B", File.ReadAllText(conflicts[0]));
    }

    /// <summary>Путь «..\evil.txt» из чужого плана не должен писать за пределы
    /// папки синхронизации.</summary>
    [Fact]
    public async Task TraversalPathFromPeerIsRejected()
    {
        var a = MakeEngine("machineA", 41939, _dirA);
        var outside = Path.Combine(_root, "outside");
        Directory.CreateDirectory(outside);

        using var evil = new TcpListener(IPAddress.Loopback, 41940);
        evil.Start();
        var serve = Task.Run(async () =>
        {
            using var client = await evil.AcceptTcpClientAsync();
            using var stream = client.GetStream();
            var hello = await Framing.ReadJsonAsync<Hello>(stream);
            await Framing.WriteJsonAsync(stream,
                new Hello("evil", "Evil", hello!.FolderId, hello.FolderName, []));
            await Framing.WriteJsonAsync(stream, new Plan(["../outside/evil.txt"], [], []));
            await Framing.ReadJsonAsync<Plan>(stream);
            await Framing.WriteJsonAsync(stream, new Ready());
            await Framing.ReadJsonAsync<Ready>(stream);
            // Тело обещанного файла не шлём и закрываем соединение.
        });

        var peer = new PeerInfo
        {
            MachineId = "evil", MachineName = "Evil", Ip = "127.0.0.1", Port = 41940,
            Folders = [new FolderInfo("T1", "T1")],
        };

        await a.SyncWithPeerAsync(peer);
        await serve;
        evil.Stop();

        Assert.False(File.Exists(Path.Combine(outside, "evil.txt")),
            "Файл из чужого плана записался за пределы папки синхронизации.");
    }

    /// <summary>Файлы летят в обе стороны по ОДНОМУ соединению: если приём и
    /// отправка идут последовательно, обе стороны встают на чтении навсегда.</summary>
    [Fact]
    public async Task FilesFlowBothWaysOnOneConnection()
    {
        var a = MakeEngine("machineA", 41943, _dirA);
        var b = MakeEngine("machineB", 41944, _dirB);
        File.WriteAllText(Path.Combine(_dirA, "a1.txt"), "один от A");
        File.WriteAllText(Path.Combine(_dirA, "a2.txt"), "два от A");
        File.WriteAllText(Path.Combine(_dirB, "b1.txt"), "один от B");
        File.WriteAllText(Path.Combine(_dirB, "b2.txt"), "два от B");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "a2.txt"));
        await WaitForFileAsync(Path.Combine(_dirA, "b2.txt"));

        Assert.Equal("один от A", File.ReadAllText(Path.Combine(_dirB, "a1.txt")));
        Assert.Equal("два от A", File.ReadAllText(Path.Combine(_dirB, "a2.txt")));
        Assert.Equal("один от B", File.ReadAllText(Path.Combine(_dirA, "b1.txt")));
        Assert.Equal("два от B", File.ReadAllText(Path.Combine(_dirA, "b2.txt")));
    }

    [Fact]
    public async Task DropBaselinesForFolderClearsHistory()
    {
        var storeA = Path.Combine(_root, "store-a.json");
        var a = MakeEngine("machineA", 41941, _dirA, storeA);
        var b = MakeEngine("machineB", 41942, _dirB);
        var src = Path.Combine(_dirA, "one.txt");
        File.WriteAllText(src, "раз");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "one.txt"));
        File.Delete(src);

        a.DropBaselinesForFolder("T1");        // как при смене ID папки

        await Sync(a, PeerOf(b));
        await Task.Delay(300);
        Assert.True(File.Exists(Path.Combine(_dirB, "one.txt")),
            "Без истории удаление не должно уходить соседу.");
    }

    /// <summary>Часы машины B спешат на два часа, но содержимое её копии не
    /// менялось. Правка машины A не должна быть затёрта «более свежей по часам»
    /// копией: решение выносится по общему снимку, а не по датам.</summary>
    [Fact]
    public async Task SkewedClockDoesNotOverwriteRealEdit()
    {
        var a = MakeEngine("machineA", 41948, _dirA);
        var b = MakeEngine("machineB", 41949, _dirB);
        var src = Path.Combine(_dirA, "clock.txt");
        File.WriteAllText(src, "исходник");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "clock.txt"));

        File.WriteAllText(src, "правка на A");                       // реальная правка
        File.SetLastWriteTimeUtc(Path.Combine(_dirB, "clock.txt"),     // копия B «новее» по часам
            DateTime.UtcNow.AddHours(2));

        await Sync(a, PeerOf(b));
        await Task.Delay(300);

        Assert.Equal("правка на A", ReadTextRobust(Path.Combine(_dirB, "clock.txt")));
        Assert.Equal("правка на A", File.ReadAllText(src));
    }

    /// <summary>Три машины. B удалил файл, а A в этот момент была офлайн и
    /// остались её копия. Удаление сходится за два круга: сначала команды
    /// расходятся, затем лишние копии добираются. Теряется лишний круг,
    /// но файлы не воскрешаются навсегда.</summary>
    [Fact]
    public async Task DeletionConvergesAcrossThreeMachines()
    {
        string dirC = Path.Combine(_root, "machineC");
        Directory.CreateDirectory(dirC);

        var a = MakeEngine("machineA", 41945, _dirA);
        var b = MakeEngine("machineB", 41946, _dirB);
        var c = MakeEngine("machineC", 41947, dirC);

        File.WriteAllText(Path.Combine(_dirA, "shared.txt"), "общее");
        await Sync(a, PeerOf(b)); await Sync(a, PeerOf(c)); await Sync(b, PeerOf(c));
        await WaitForFileAsync(Path.Combine(_dirB, "shared.txt"));
        await WaitForFileAsync(Path.Combine(dirC, "shared.txt"));

        File.Delete(Path.Combine(_dirB, "shared.txt"));   // удалили на B, A и C — офлайн

        await Sync(a, PeerOf(b));    // A «возвращает» файл на B, B команды удаляет у A
        await Sync(a, PeerOf(c));
        await Sync(b, PeerOf(c));

        await Sync(a, PeerOf(b));    // второй круг: удаление расходится по всем
        await Sync(a, PeerOf(c));
        await Sync(b, PeerOf(c));
        await Task.Delay(400);

        Assert.False(File.Exists(Path.Combine(_dirA, "shared.txt")), "файл остался на A");
        Assert.False(File.Exists(Path.Combine(_dirB, "shared.txt")), "файл вернулся на B");
        Assert.False(File.Exists(dirC + Path.DirectorySeparatorChar + "shared.txt"), "файл остался на C");
    }

    /// <summary>Адрес направленного бродкаста своей подсети: limited-broadcast
    /// не проходит роутер между сегментами, поэтому шлём ещё и на .255.</summary>
    [Fact]
    public void DirectedBroadcastAddressIsComputed()
    {
        Assert.Equal(IPAddress.Parse("192.168.1.255"),
            Discovery.DirectedBroadcast(IPAddress.Parse("192.168.1.44"), IPAddress.Parse("255.255.255.0")));
        Assert.Equal(IPAddress.Parse("10.10.5.255"),
            Discovery.DirectedBroadcast(IPAddress.Parse("10.10.5.7"), IPAddress.Parse("255.255.255.0")));
        Assert.Null(Discovery.DirectedBroadcast(IPAddress.Parse("10.0.0.5"), IPAddress.Parse("255.255.255.255")));
        Assert.Null(Discovery.DirectedBroadcast(IPAddress.Parse("10.0.0.5"), null));

        Assert.Contains(new IPEndPoint(IPAddress.Broadcast, 41230), Discovery.BuildEndpoints(41230));
    }
}
