using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Xunit;

namespace FileSync.Tests;

/// <summary>
/// Тесты Discovery: приём DISCOVER-пакета и устойчивость цикла приёма
/// к «мусору» в сети (раньше один битый пакет ронял обнаружение навсегда).
/// </summary>
public sealed class DiscoveryTests
{
    [Fact]
    public async Task ReceivesDiscoverAndRaisesPeerFound()
    {
        using var d = new Discovery("me", "Me", 41231, [], 41950);
        var tcs = new TaskCompletionSource<PeerInfo>();
        d.PeerFound += p => tcs.TrySetResult(p);

        using var sender = new UdpClient();
        var json = JsonSerializer.SerializeToUtf8Bytes(
            new DiscoveryMessage("DISCOVER", "other-machine", "Desktop", 41231,
                [new FolderInfo("Work", "Work")]));
        await sender.SendAsync(json, new IPEndPoint(IPAddress.Parse("127.0.0.1"), 41950));

        var winner = await Task.WhenAny(tcs.Task, Task.Delay(5000));
        Assert.True(winner == tcs.Task, "DISCOVER-пакет не принят.");
        var peer = await tcs.Task;
        Assert.Equal("Desktop", peer.MachineName);
        Assert.Equal([new FolderInfo("Work", "Work")], peer.Folders);
    }

    [Fact]
    public async Task GarbagePacketDoesNotBreakDiscovery()
    {
        using var d = new Discovery("me", "Me", 41231, [], 41951);
        var tcs = new TaskCompletionSource<PeerInfo>();
        d.PeerFound += p => tcs.TrySetResult(p);

        using var sender = new UdpClient();
        await sender.SendAsync("not-json-at-all"u8.ToArray(),
            new IPEndPoint(IPAddress.Parse("127.0.0.1"), 41951));
        await Task.Delay(200); // даём циклу приёма «споткнуться» о мусор

        var json = JsonSerializer.SerializeToUtf8Bytes(
            new DiscoveryMessage("DISCOVER", "other", "Other", 41231, []));
        await sender.SendAsync(json, new IPEndPoint(IPAddress.Parse("127.0.0.1"), 41951));

        var winner = await Task.WhenAny(tcs.Task, Task.Delay(5000));
        Assert.True(winner == tcs.Task, "Один испорченный пакет убил цикл приёма.");
    }

    /// <summary>Список папок меняют в рантайме («Добавить папку…»): пакет
    /// обнаружения обязан пересобираться перед каждой отправкой, иначе пир
    /// так и не узнаёт о новой общей папке до перезапуска приложения.</summary>
    [Fact]
    public void BroadcastPayloadReflectsCurrentFolders()
    {
        using var d = new Discovery("me", "Me", 41231, [new FolderInfo("Old", "Old")], 41952);

        Assert.Equal([new FolderInfo("Old", "Old")], d.BuildBroadcastMessage().Folders);

        d.Folders = [new FolderInfo("Old", "Old"), new FolderInfo("Work", "Работа")];
        var msg = d.BuildBroadcastMessage();

        Assert.Contains(msg.Folders, f => f.Id == "Work");
        Assert.Equal("DISCOVER", msg.Kind);
        Assert.Equal("me", msg.MachineId);
        Assert.Equal(41231, msg.Port);
    }
}