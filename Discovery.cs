using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace FileSync;

public sealed class PeerInfo
{
    public required string MachineId { get; init; }
    public required string MachineName { get; init; }
    public required string Ip { get; set; }
    public int Port { get; set; }
    public FolderInfo[] Folders { get; set; } = [];
    public DateTime LastSeen { get; set; } = DateTime.UtcNow;

    public override string ToString() => $"{MachineName} ({Ip})";
}

/// <summary>
/// Обнаружение соседей в локальной сети по UDP-броадкасту.
/// Каждые BroadcastInterval секунд рассылаем DISCOVER (ID машины, имя,
/// TCP-порт, список папок). Отдельных ответов нет: каждый узел слышит
/// чужие DISCOVER и считает отправителя пиром. Пир считается пропавшим,
/// если его пакет не приходит PeerTimeout секунд.
/// </summary>
public sealed class Discovery : IDisposable
{
    public const int UdpPort = 41230;

    private readonly UdpClient _udp;
    private readonly CancellationTokenSource _cts = new();
    private readonly Dictionary<string, PeerInfo> _peers = new(StringComparer.OrdinalIgnoreCase);
    private readonly object _gate = new();
    private readonly HashSet<string> _warned = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Локальные IPv4-адреса этой машины — чтобы отличать «сосед с
    /// таким же именем» от пакетов, пришедших с нашего же адреса.</summary>
    private readonly HashSet<string> _localAddresses = new(StringComparer.OrdinalIgnoreCase);

    public event Action<PeerInfo>? PeerFound;
    public event Action<PeerInfo>? PeerLost;
    public event Action? PeersChanged;
    /// <summary>Диагностика сети: то, что мешает обнаружить соседей
    /// (битые пакеты, одинаковые имена компьютеров).</summary>
    public event Action<string>? Warn;

    public string MachineId { get; }
    public string MachineName { get; }
    public int TcpPort { get; }
    public FolderInfo[] Folders { get; set; }

    public TimeSpan BroadcastInterval { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan PeerTimeout { get; set; } = TimeSpan.FromSeconds(30);

    private readonly int _udpPort;

    public Discovery(string machineId, string machineName, int tcpPort, FolderInfo[] folders, int udpPort = UdpPort)
    {
        MachineId = machineId;
        MachineName = machineName;
        TcpPort = tcpPort;
        Folders = folders;
        _udpPort = udpPort;
        // Явный bind на порт обнаружения: без него UdpClient занимает
        // случайный эфемерный порт и входящие броадкасты на 41230 молча
        // отбрасываются Windows.
        _udp = new UdpClient(new IPEndPoint(IPAddress.Any, _udpPort));
        _udp.EnableBroadcast = true;
        try
        {
            foreach (var ip in System.Net.Dns.GetHostAddresses(Environment.MachineName))
                if (ip.AddressFamily == System.Net.Sockets.AddressFamily.InterNetwork)
                    _localAddresses.Add(ip.ToString());
        }
        catch { /* не удалось получить адреса — диагностика просто молчит */ }
        _ = Task.Run(ReceiveLoop);
        _ = Task.Run(BroadcastLoop);
        _ = Task.Run(CleanupLoop);
    }

    public IReadOnlyList<PeerInfo> Peers
    {
        get { lock (_gate) return _peers.Values.ToList(); }
    }

    private async Task ReceiveLoop()
    {
        while (!_cts.IsCancellationRequested)
        {
            try
            {
                var result = await _udp.ReceiveAsync(_cts.Token).ConfigureAwait(false);

                DiscoveryMessage? msg;
                try { msg = JsonSerializer.Deserialize<DiscoveryMessage>(result.Buffer); }
                catch (JsonException)
                {
                    // Пир со старой/несовместимой версией — пакет не разбираем,
                    // но цикл приёма это не должно ронять.
                    continue;
                }
                if (msg is null || msg.Kind != "DISCOVER")
                    continue;

                if (msg.MachineId == MachineId)
                {
                    // Сосед с таким же именем = «я сам», но только если пакет
                    // реально с чужого адреса: тогда это конфликт имён в сети.
                    string remote = result.RemoteEndPoint.Address.ToString();
                    if (!_localAddresses.Contains(remote) && _warned.Add(remote))
                        Warn?.Invoke($"В сети обнаружен компьютер с таким же именем, как у этого: «{msg.MachineName}» ({remote}). " +
                                     $"Компьютеры не видят друг друга по ID — переименуйте один из них (смена имени компьютера в Windows).");
                    continue;
                }

                var peer = new PeerInfo
                {
                    MachineId = msg.MachineId,
                    MachineName = msg.MachineName,
                    Ip = result.RemoteEndPoint.Address.ToString(),
                    Port = msg.Port,
                    Folders = msg.Folders ?? [],
                    LastSeen = DateTime.UtcNow,
                };

                bool isNew = false;
                PeerInfo created = peer;
                lock (_gate)
                {
                    isNew = !_peers.ContainsKey(msg.MachineId);
                    _peers[msg.MachineId] = peer;
                }
                if (isNew)
                {
                    PeerFound?.Invoke(created);
                    PeersChanged?.Invoke();
                }
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException) { /* шум в сети — игнорируем */ }
        }
    }

    private async Task BroadcastLoop()
    {
        while (!_cts.IsCancellationRequested)
        {
            // Сериализуем ПЕРЕД каждой отправкой: список папок меняют в
            // рантайме (добавили/переименовали папку), и за пределы цикла
            // эти изменения иначе не выходят — пир никогда не узнаёт о
            // новой папке до перезапуска приложения.
            var json = JsonSerializer.SerializeToUtf8Bytes(BuildBroadcastMessage());

            foreach (var ep in Endpoints)
            {
                try { await _udp.SendAsync(json, ep, _cts.Token).ConfigureAwait(false); }
                catch (SocketException) { }
                catch (OperationCanceledException) { break; }
            }
            try { await Task.Delay(BroadcastInterval, _cts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
        }
    }

    /// <summary>Куда слать DISCOVER: limited-broadcast плюс направленный
    /// бродкаст на свою подсеть каждого интерфейса. Один limited-broadcast не
    /// доходит до машин в другом сегменте/VLAN, а при нескольких ПК это
    /// обычная ситуация.</summary>
    private IPEndPoint[] Endpoints => BuildEndpoints(_udpPort);

    public static IPEndPoint[] BuildEndpoints(int port)
    {
        var result = new List<IPEndPoint> { new(IPAddress.Broadcast, port) };

        try
        {
            foreach (var nic in System.Net.NetworkInformation.NetworkInterface.GetAllNetworkInterfaces())
            {
                if (nic.OperationalStatus != System.Net.NetworkInformation.OperationalStatus.Up) continue;
                if (nic.NetworkInterfaceType == System.Net.NetworkInformation.NetworkInterfaceType.Loopback) continue;

                foreach (var ua in nic.GetIPProperties().UnicastAddresses)
                {
                    if (ua.Address.AddressFamily != AddressFamily.InterNetwork) continue;
                    var directed = DirectedBroadcast(ua.Address, ua.IPv4Mask);
                    if (directed is not null) result.Add(new IPEndPoint(directed, port));
                }
            }
        }
        catch { /* интерфейсы не перечислились — остаётся limited-broadcast */ }

        return result.Distinct().ToArray();
    }

    /// <summary>Адрес направленного бродкаста подсети: IP | ~маска.</summary>
    public static IPAddress? DirectedBroadcast(IPAddress ip, IPAddress? mask)
    {
        if (ip.GetAddressBytes().Length != 4) return null;
        if (mask is null || mask.GetAddressBytes().Length != 4) return null;  // маски нет — адрес подсети выдумывать нельзя

        byte[] a = ip.GetAddressBytes(), m = mask.GetAddressBytes(), r = new byte[4];
        for (int i = 0; i < 4; i++) r[i] = (byte)(a[i] | (byte)~m[i]);

        var candidate = new IPAddress(r);
        return candidate.Equals(ip) ? null : candidate;   // /32 — бродкаста нет
    }

    /// <summary>Пакет обнаружения, который мы рассылаем в сеть.</summary>
    public DiscoveryMessage BuildBroadcastMessage()
        => new("DISCOVER", MachineId, MachineName, TcpPort, Folders);

    private async Task CleanupLoop()
    {
        while (!_cts.IsCancellationRequested)
        {
            try { await Task.Delay(TimeSpan.FromSeconds(5), _cts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }

            List<PeerInfo> lost = [];
            lock (_gate)
            {
                var now = DateTime.UtcNow;
                foreach (var p in _peers.Values)
                {
                    if (now - p.LastSeen > PeerTimeout)
                    {
                        _peers.Remove(p.MachineId);
                        lost.Add(p);
                    }
                }
            }
            foreach (var p in lost)
            {
                PeerLost?.Invoke(p);
                PeersChanged?.Invoke();
            }
        }
    }

    public void Dispose()
    {
        _cts.Cancel();
        _udp.Dispose();
        GC.SuppressFinalize(this);
    }
}
