using Xunit;
using Xunit.Abstractions;

namespace FileSync.Tests;

/// <summary>
/// Интеграционные тесты SyncEngine: два «компьютера» на loopback и временные
/// папки. Покрывают передачу файлов, переименование, удаление и синхронность
/// протокола (HELLO/PLAN/READY) — именно там вживую висла синхронизация.
/// </summary>
public sealed class SyncEngineTests : IDisposable
{
    private readonly ITestOutputHelper _output;
    private readonly string _root;
    private readonly string _dirA;
    private readonly string _dirB;
    private readonly List<SyncEngine> _engines = [];

    public SyncEngineTests(ITestOutputHelper output)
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

    private SyncEngine MakeEngine(string id, int port, string path)
        => MakeEngine(id, port, path, Path.Combine(_root, "baselines-" + id + ".json"));

    /// <summary>Движок с явным файлом снимков: одна и та же история у двух
    /// поколений движка — так проверяем переживание перезапуска.</summary>
    private SyncEngine MakeEngine(string id, int port, string path, string store)
    {
        var engine = new SyncEngine(id, id, port, [new SyncFolder("T1", "T1", path)], store);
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

    /// <summary>Ждём появления файла у получателя: задача инициатора
    /// завершается раньше, чем получатель допишет файл — без ожидания
    /// ассерты ловили бы гонку.</summary>
    private static async Task WaitForFileAsync(string path, int timeoutMs = 5000)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!File.Exists(path) && sw.ElapsedMilliseconds < timeoutMs)
            await Task.Delay(50);
    }

    /// <summary>Ждём исчезновения файла (для проверки удалений).</summary>
    private static async Task WaitForGoneAsync(string path, int timeoutMs = 5000)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (File.Exists(path) && sw.ElapsedMilliseconds < timeoutMs)
            await Task.Delay(50);
    }

    /// <summary>Синхронизация с жёстким таймаутом: если протокол рассинхронен
    /// или соединение встаёт, тест падает по таймауту, а не висит навсегда.</summary>
    private static async Task Sync(SyncEngine from, PeerInfo to)
    {
        var work = from.SyncWithPeerAsync(to);
        var winner = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(20)));
        Assert.True(winner == work, "Синхронизация не завершилась за 20 секунд — зависание протокола.");
        await work;
    }

    [Fact]
    public async Task NewFilesPropagateToPeer()
    {
        var a = MakeEngine("machineA", 41901, _dirA);
        var b = MakeEngine("machineB", 41902, _dirB);
        File.WriteAllText(Path.Combine(_dirA, "notes.txt"), "hello from A");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "notes.txt"));

        Assert.True(File.Exists(Path.Combine(_dirB, "notes.txt")));
        Assert.Equal("hello from A", File.ReadAllText(Path.Combine(_dirB, "notes.txt")));
    }

    [Fact]
    public async Task ChangesPropagateBack()
    {
        var a = MakeEngine("machineA", 41903, _dirA);
        var b = MakeEngine("machineB", 41904, _dirB);
        File.WriteAllText(Path.Combine(_dirB, "fromB.txt"), "hello from B");

        await Sync(b, PeerOf(a));
        await WaitForFileAsync(Path.Combine(_dirA, "fromB.txt"));

        Assert.True(File.Exists(Path.Combine(_dirA, "fromB.txt")));
        Assert.Equal("hello from B", File.ReadAllText(Path.Combine(_dirA, "fromB.txt")));
    }

    [Fact]
    public async Task RenameOnOneMachinePropagates()
    {
        var a = MakeEngine("machineA", 41905, _dirA);
        var b = MakeEngine("machineB", 41906, _dirB);
        var src = Path.Combine(_dirA, "old.txt");
        File.WriteAllText(src, "rename me");

        await Sync(a, PeerOf(b));                       // снимок (baseline) зафиксирован
        File.Move(src, Path.Combine(_dirA, "new.txt")); // переименование на машине A
        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "new.txt"));

        Assert.True(File.Exists(Path.Combine(_dirB, "new.txt")));
        Assert.Equal("rename me", File.ReadAllText(Path.Combine(_dirB, "new.txt")));
        Assert.False(File.Exists(Path.Combine(_dirB, "old.txt")));
    }

    [Fact]
    public async Task DeleteOnOneMachinePropagates()
    {
        var a = MakeEngine("machineA", 41907, _dirA);
        var b = MakeEngine("machineB", 41908, _dirB);
        var src = Path.Combine(_dirA, "doomed.txt");
        File.WriteAllText(src, "bye");

        await Sync(a, PeerOf(b));
        File.Delete(src);
        await Sync(a, PeerOf(b));
        await WaitForGoneAsync(Path.Combine(_dirB, "doomed.txt"));

        Assert.False(File.Exists(Path.Combine(_dirB, "doomed.txt")));
    }

    [Fact]
    public async Task SubfoldersAndNestedPathsWork()
    {
        var a = MakeEngine("machineA", 41909, _dirA);
        var b = MakeEngine("machineB", 41910, _dirB);
        Directory.CreateDirectory(Path.Combine(_dirA, "docs"));
        File.WriteAllText(Path.Combine(_dirA, "docs", "report.txt"), "nested");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "docs", "report.txt"));

        Assert.True(File.Exists(Path.Combine(_dirB, "docs", "report.txt")));
    }

    /// <summary>Регрессия пинг-понга: принятый файл обязан сохранить дату
    /// оригинала, иначе на следующем круге он «новее» и уезжает обратно —
    /// и так вечно. Ловим это счётчиком строк «Отправлен» у обоих двигателей.</summary>
    [Fact]
    public async Task ReceivedFileKeepsTimestampAndDoesNotLoop()
    {
        var a = MakeEngine("machineA", 41911, _dirA);
        var b = MakeEngine("machineB", 41912, _dirB);

        var src = Path.Combine(_dirA, "doc.txt");
        File.WriteAllText(src, "original");
        var t0 = File.GetLastWriteTimeUtc(src);

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "doc.txt"));

        // Дата оригинала сохранена (не «сейчас» на приёмнике). Допуск 50 мс —
        // Windows округляет метку времени при установке.
        var received = File.GetLastWriteTimeUtc(Path.Combine(_dirB, "doc.txt"));
        Assert.True(Math.Abs((received - t0).TotalMilliseconds) <= 50,
            $"Дата принятого файла не совпала с датой оригинала: {received:o} против {t0:o}.");

        // Второй круг, инициатор — B. Без сохранения даты копия B выглядела
        // бы новее и поехала обратно.
        var sentByB = new List<string>();
        b.Log += msg => { if (msg.StartsWith("Отправлен:")) sentByB.Add(msg); };
        await Sync(b, PeerOf(a));
        Assert.Empty(sentByB);

        // Третий круг, инициатор — A: тоже ничего не должно поехать.
        var sentByA = new List<string>();
        a.Log += msg => { if (msg.StartsWith("Отправлен:")) sentByA.Add(msg); };
        await Sync(a, PeerOf(b));
        Assert.Empty(sentByA);

        Assert.Equal("original", File.ReadAllText(Path.Combine(_dirA, "doc.txt")));
        Assert.Equal("original", File.ReadAllText(Path.Combine(_dirB, "doc.txt")));
    }

    /// <summary>Регрессия расхождения часов: у B копия «часовой давности в
    /// будущем», но содержимое идентично — по отпечатку видно, что
    /// отправлять нечего, и файл не скачет.</summary>
    [Fact]
    public async Task IdenticalContentWithSkewedClockDoesNotResend()
    {
        var a = MakeEngine("machineA", 41913, _dirA);
        var b = MakeEngine("machineB", 41914, _dirB);

        var srcA = Path.Combine(_dirA, "same.txt");
        File.WriteAllText(srcA, "identical content");

        await Sync(a, PeerOf(b));
        await WaitForFileAsync(Path.Combine(_dirB, "same.txt"));

        // Имитируем расхождение часов: копия B «на час новее», содержимое то же.
        var dstB = Path.Combine(_dirB, "same.txt");
        File.SetLastWriteTimeUtc(dstB, DateTime.UtcNow.AddHours(1));

        var sentByB = new List<string>();
        b.Log += msg => { if (msg.StartsWith("Отправлен:")) sentByB.Add(msg); };
        await Sync(b, PeerOf(a));
        Assert.Empty(sentByB);

        var sentByA = new List<string>();
        a.Log += msg => { if (msg.StartsWith("Отправлен:")) sentByA.Add(msg); };
        await Sync(a, PeerOf(b));
        Assert.Empty(sentByA);
    }
}