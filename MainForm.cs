using System.Drawing.Drawing2D;

namespace FileSync;

/// <summary>
/// Главное окно FileSync: список папок синхронизации (каждая со своим
/// уникальным ID), список компьютеров в сети, лог синхронизации,
/// значок в системном трее с меню, смена иконки во время синхронизации,
/// всплывающие уведомления (бабл-тумы).
/// </summary>
public sealed class MainForm : Form
{
    private const int TcpPort = 41231;

    private readonly Discovery _discovery;
    private readonly SyncEngine _engine;
    private readonly System.Windows.Forms.Timer _autoSyncTimer;

    private NotifyIcon _tray = null!;
    private ContextMenuStrip _trayMenu = null!;
    private Icon _appIcon = null!;
    private Icon _idleIcon = null!;
    private Icon _busyIcon = null!;

    private ListView _folderList = null!;
    private ListView _peerList = null!;
    private ListView _logList = null!;
    private StatusStrip _statusStrip = null!;
    private ToolStripStatusLabel _statusLabel = null!;

    private bool _syncing;
    private bool _exiting;

    private readonly string _settingsFile;
    private string _machineId = "";
    private readonly string _baselineFile;

    public MainForm()
    {
        Text = "FileSync";
        Font = new Font("Segoe UI", 10F);          // крупнее дефолтных 9pt
        MinimizeBox = true;
        MaximizeBox = true;
        StartPosition = FormStartPosition.CenterScreen;
        // Крупнее по умолчанию, но не больше рабочего экрана:
        // на больших мониторах 1280x860, на маленьких — вписываемся.
        var wa = (Screen.PrimaryScreen?.WorkingArea) ?? new Rectangle(0, 0, 1280, 860);
        Size = new Size(Math.Min(1280, wa.Width), Math.Min(860, wa.Height));
        MinimumSize = new Size(Math.Min(960, wa.Width), Math.Min(640, wa.Height));

        string settingsDir = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "FileSync");
        _settingsFile = Path.Combine(settingsDir, "settings.json");
        _baselineFile = Path.Combine(settingsDir, "baselines.json");

        var folders = LoadFolders();               // список папок с ID из настроек

        // ID машины — бессмертный GUID, а не имя компьютера. Имена в сети
        // повторяются (два «ПК-домашний» перестают видеть друг друга: пакет
        // соседа с тем же ID трактуется как «я сам»), а переименование машины
        // ломало бы всю историю синка. Имя остаётся только для отображения.
        _machineId = LoadOrCreateMachineId(Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "FileSync"));

        _engine = new SyncEngine(_machineId, Environment.MachineName, TcpPort, folders, _baselineFile);
        _discovery = new Discovery(
            _machineId, Environment.MachineName, TcpPort,
            folders.Select(f => new FolderInfo(f.Id, f.Name)).ToArray());

        // Своя иконка окна: нарисованная «папка», а не дефолтная.
        _appIcon = CreateFolderIcon(Color.FromArgb(235, 160, 45));
        Icon = _appIcon;

        _discovery.PeerFound += peer =>
        {
            AddLog($"Найден компьютер: {peer.MachineName} ({peer.Ip})", LogKind.Info);
            UpdatePeerList();
            int shared = _engine.Folders.Count(f => peer.Folders.Any(p => p.Id == f.Id));
            ShowBalloon($"Обнаружен компьютер {peer.MachineName}",
                shared > 0 ? $"Общих папок: {shared}. Начинаю синхронизацию."
                           : "Нет общих папок синхронизации.");
            _ = Task.Run(async () =>
            {
                try { await _engine.SyncWithPeerAsync(peer); }
                catch (Exception ex) { AddLog($"Синк с {peer.MachineName} не удался: {ex.Message}", LogKind.Warn); }
            });
        };
        _discovery.PeerLost += peer =>
        {
            AddLog($"Компьютер пропал: {peer.MachineName}", LogKind.Warn);
            RefreshPeerList();
        };
        _engine.Log += msg => AddLog(msg, LogKind.Sync);
        // BeginInvoke только когда окно уже создано: движок стартует раньше
        // появления ручки окна, и ранний вызов иначе кидает исключение.
        _engine.SyncStarted += started =>
        {
            if (IsHandleCreated && InvokeRequired) BeginInvoke(() => SetSyncingState(started));
            else SetSyncingState(started);
        };
        _discovery.Warn += msg => AddLog(msg, LogKind.Warn);
        _discovery.PeersChanged += UpdatePeerList;   // список компьютеров живёт в UI

        BuildUi();
        BuildTray();
        RefreshFolderList();
        RefreshPeerList();
        AddLog("Совет: если компьютеры не видят друг друга, разрешите в брандмауэре " +
               "входящие UDP 41230 и TCP 41231, либо проверьте, не совпадают ли " +
               "имена компьютеров на двух машинах.", LogKind.Info);

        // Автообновление: каждые ~30 секунд синхронизируемся со всеми пирами.
        // Разброс в несколько секунд нужен, чтобы две машины не стартовали синк
        // одновременно: встречные соединения по одной паре «папка|пир» тогда
        // мешают друг другу (один из них отбивается гейтом).
        _autoSyncTimer = new System.Windows.Forms.Timer { Interval = NextSyncDelayMs() };
        _autoSyncTimer.Tick += async (_, _) =>
        {
            _autoSyncTimer.Interval = NextSyncDelayMs();
            await SyncAllPeersAsync();
        };
        _autoSyncTimer.Start();
    }

    private static int NextSyncDelayMs() => 30_000 + Random.Shared.Next(0, 7_000);

    private void BuildUi()
    {
        // Жёсткая раскладка через TableLayoutPanel: порядок строк зафиксирован,
        // ничего не накладывается и не переезжает.
        var root = new TableLayoutPanel
        {
            Dock = DockStyle.Fill,
            ColumnCount = 1,
            RowCount = 7,
        };
        root.RowStyles.Add(new RowStyle(SizeType.AutoSize));       // кнопки
        root.RowStyles.Add(new RowStyle(SizeType.AutoSize));       // заголовок «Папки»
        root.RowStyles.Add(new RowStyle(SizeType.Absolute, 140));  // список папок
        root.RowStyles.Add(new RowStyle(SizeType.AutoSize));       // заголовок «Компьютеры»
        root.RowStyles.Add(new RowStyle(SizeType.Absolute, 150));  // список компьютеров
        root.RowStyles.Add(new RowStyle(SizeType.AutoSize));       // заголовок «Лог»
        root.RowStyles.Add(new RowStyle(SizeType.Percent, 100F));  // лог — остаток места

        // Панель кнопок — крупная, чтобы кнопки не обрезались.
        var panelButtons = new FlowLayoutPanel
        {
            Dock = DockStyle.Fill,
            Padding = new Padding(10, 8, 10, 4),
        };

        var btnAdd = new Button { Text = "Добавить папку…", AutoSize = true, Margin = new Padding(0) };
        btnAdd.Click += (_, _) => AddFolder();

        var btnRemove = new Button { Text = "Удалить выбранную", AutoSize = true, Margin = new Padding(0) };
        btnRemove.Click += (_, _) => RemoveFolder();

        var btnEdit = new Button { Text = "Изменить имя и ID…", AutoSize = true, Margin = new Padding(0) };
        btnEdit.Click += (_, _) => EditFolder();

        var btnSyncNow = new Button { Text = "Синхронизировать сейчас", AutoSize = true, Margin = new Padding(0) };
        btnSyncNow.Click += async (_, _) => await SyncAllPeersAsync();

        panelButtons.Controls.Add(btnAdd);
        panelButtons.Controls.Add(btnEdit);
        panelButtons.Controls.Add(btnRemove);
        panelButtons.Controls.Add(btnSyncNow);

        // Список папок синхронизации.
        var folderLabel = new Label
        {
            Text = "Папки синхронизации:",
            AutoSize = true,
            Margin = new Padding(10, 4, 0, 2),
        };
        _folderList = new ListView
        {
            Dock = DockStyle.Fill,
            View = View.Details,
            FullRowSelect = true,
        };
        _folderList.Columns.Add("Имя", 160);
        _folderList.Columns.Add("Путь", 420);
        _folderList.Columns.Add("ID (уникальный)", 220);

        // Список компьютеров.
        var peerLabel = new Label
        {
            Text = "Компьютеры в сети:",
            AutoSize = true,
            Margin = new Padding(10, 4, 0, 2),
        };
        _peerList = new ListView
        {
            Dock = DockStyle.Fill,
            View = View.Details,
            FullRowSelect = true,
        };
        _peerList.Columns.Add("Компьютер", 220);
        _peerList.Columns.Add("IP-адрес", 140);
        _peerList.Columns.Add("Статус", 120);
        _peerList.Columns.Add("Последняя активность", 180);
        _peerList.Columns.Add("Общие папки", 140);

        // Лог.
        var logLabel = new Label
        {
            Text = "Лог синхронизации:",
            AutoSize = true,
            Margin = new Padding(10, 4, 0, 2),
        };
        _logList = new ListView
        {
            Dock = DockStyle.Fill,
            View = View.Details,
            FullRowSelect = true,
        };
        _logList.Columns.Add("Время", 90);
        _logList.Columns.Add("Событие", 720);

        _statusStrip = new StatusStrip();
        _statusLabel = new ToolStripStatusLabel("Готов");
        _statusStrip.Items.Add(_statusLabel);

        // TableLayoutPanel сам раскладывает контролы по строкам в порядке добавления.
        root.Controls.Add(panelButtons);
        root.Controls.Add(folderLabel);
        root.Controls.Add(_folderList);
        root.Controls.Add(peerLabel);
        root.Controls.Add(_peerList);
        root.Controls.Add(logLabel);
        root.Controls.Add(_logList);

        Controls.Add(root);
        Controls.Add(_statusStrip);
    }

    private void BuildTray()
    {
        _idleIcon = CreateFolderIcon(Color.FromArgb(235, 160, 45));   // оранжевая папка — покой
        _busyIcon = CreateFolderIcon(Color.FromArgb(60, 170, 90));    // зелёная папка — идёт синхронизация

        _trayMenu = new ContextMenuStrip();
        _trayMenu.Items.Add("Показать", null, (_, _) => ShowFromTray());
        _trayMenu.Items.Add("Синхронизировать сейчас", null, async (_, _) => await SyncAllPeersAsync());
        _trayMenu.Items.Add(new ToolStripSeparator());
        _trayMenu.Items.Add("Выход", null, (_, _) => Exit());

        _tray = new NotifyIcon
        {
            Icon = _idleIcon,
            Text = "FileSync",
            Visible = true,
            ContextMenuStrip = _trayMenu,
        };
        _tray.DoubleClick += (_, _) => ShowFromTray();
    }

    /// <summary>Рисует иконку «папка» заданным цветом — вместо дефолтной иконки приложения.</summary>
    private static Icon CreateFolderIcon(Color body)
    {
        using var bmp = new Bitmap(32, 32, System.Drawing.Imaging.PixelFormat.Format32bppArgb);
        using var g = Graphics.FromImage(bmp);
        g.SmoothingMode = SmoothingMode.AntiAlias;
        g.Clear(Color.Transparent);

        Color darker = ScaleColor(body, 0.70f);
        Color lighter = ScaleColor(body, 1.18f);

        // Задняя стенка с язычком (трапеция слева вверху).
        using var backPath = new GraphicsPath();
        backPath.AddPolygon([
            new Point(3, 11), new Point(11, 11), new Point(13, 8),
            new Point(20, 8), new Point(22, 11), new Point(29, 11),
            new Point(29, 26), new Point(3, 26),
        ]);

        // Передняя стенка (светлее, перекрывает низ).
        using var frontPath = new GraphicsPath();
        frontPath.AddPolygon([
            new Point(3, 14), new Point(29, 14), new Point(29, 26), new Point(3, 26),
        ]);

        using var backBrush = new SolidBrush(darker);
        using var frontBrush = new SolidBrush(lighter);
        using var pen = new Pen(darker, 1.2f);

        g.FillPath(backBrush, backPath);
        g.FillPath(frontBrush, frontPath);
        g.DrawPath(pen, backPath);

        return Icon.FromHandle(bmp.GetHicon());
    }

    private static Color ScaleColor(Color c, float factor)
    {
        int Clamp(int v) => Math.Clamp((int)(v * factor), 0, 255);
        return Color.FromArgb(Clamp(c.R), Clamp(c.G), Clamp(c.B));
    }

    private void SetSyncingState(bool syncing)
    {
        _syncing = syncing;
        _tray.Icon = syncing ? _busyIcon : _idleIcon;
        _statusLabel.Text = syncing ? "Идёт синхронизация…" : "Готов";
    }

    private void AddLog(string message, LogKind kind)
    {
        if (InvokeRequired) { BeginInvoke(() => AddLog(message, kind)); return; }

        var item = new ListViewItem(DateTime.Now.ToString("HH:mm:ss"))
        {
            ForeColor = kind switch
            {
                LogKind.Info => Color.MediumSeaGreen,
                LogKind.Warn => Color.DarkGoldenrod,
                _ => Color.FromArgb(60, 60, 60),
            },
        };
        item.SubItems.Add(message);
        _logList.Items.Insert(0, item);

        while (_logList.Items.Count > 500)
            _logList.Items.RemoveAt(_logList.Items.Count - 1);
    }

    private void ShowBalloon(string title, string text)
    {
        _tray.ShowBalloonTip(4000, title, text, ToolTipIcon.Info);
    }

    private void RefreshFolderList()
    {
        _folderList.Items.Clear();
        foreach (var f in _engine.Folders)
        {
            var item = new ListViewItem(f.Name) { Tag = f };
            item.SubItems.Add(f.Path);
            item.SubItems.Add(f.Id);
            _folderList.Items.Add(item);
        }
    }

    /// <summary>Обновить список компьютеров; безопасно из любого потока.</summary>
    private void UpdatePeerList()
    {
        if (IsHandleCreated && InvokeRequired) { BeginInvoke(RefreshPeerList); return; }
        RefreshPeerList();
    }

    private void RefreshPeerList()
    {
        _peerList.Items.Clear();
        foreach (var peer in _discovery.Peers)
        {
            var item = new ListViewItem(peer.MachineName);
            item.SubItems.Add(peer.Ip);
            item.SubItems.Add("В сети");
            item.SubItems.Add(peer.LastSeen.ToString("HH:mm:ss"));
            item.SubItems.Add(_engine.Folders.Count(f => peer.Folders.Any(p => p.Id == f.Id)).ToString());
            _peerList.Items.Add(item);
        }
    }

    /// <summary>Добавить новую папку: путь выбираем через диалог, имя и ID
    /// задаём вручную (по умолчанию — имя папки; ID должен совпадать на всех
    /// машинах, где синхронизируется эта же папка).</summary>
    private void AddFolder()
    {
        using var dialog = new FolderBrowserDialog
        {
            Description = "Выберите папку для синхронизации",
            UseDescriptionForTitle = true,
        };
        if (dialog.ShowDialog(this) != DialogResult.OK) return;

        string path = dialog.SelectedPath;
        if (_engine.Folders.Any(f => string.Equals(f.Path, path, StringComparison.OrdinalIgnoreCase)))
        {
            AddLog($"Папка {path} уже добавлена.", LogKind.Warn);
            return;
        }

        string defaultName = string.IsNullOrWhiteSpace(Path.GetFileName(path)) ? "Корень диска" : Path.GetFileName(path);
        using var edit = new FolderEditDialog("Новая папка синхронизации", defaultName, defaultName);
        if (edit.ShowDialog(this) != DialogResult.OK) return;

        string name = edit.FolderName.Trim();
        string id = edit.FolderId.Trim();
        if (name.Length == 0 || id.Length == 0)
        {
            AddLog("Имя и ID не могут быть пустыми — папка не добавлена.", LogKind.Warn);
            return;
        }
        if (_engine.Folders.Any(f => string.Equals(f.Id, id, StringComparison.OrdinalIgnoreCase)))
        {
            AddLog($"ID «{id}» уже используется другой папкой на этом компьютере — выберите другой.", LogKind.Warn);
            return;
        }

        var folder = new SyncFolder(id, name, path);
        var folders = _engine.Folders.Concat([folder]).ToArray();
        _engine.SetFolders(folders);
        _discovery.Folders = folders.Select(f => new FolderInfo(f.Id, f.Name)).ToArray();

        SaveFolders(folders);
        RefreshFolderList();
        AddLog($"Добавлена папка «{name}» (ID {id}, путь {path}).", LogKind.Info);

        // Немедленно синхронизируем новую папку со всеми пирами.
        _ = Task.Run(() => SyncAllPeersAsync());
    }

    /// <summary>Изменить имя и/или ID существующей папки (путь не меняется).</summary>
    private void EditFolder()
    {
        if (_folderList.SelectedItems.Count == 0)
        {
            AddLog("Выберите папку в списке для редактирования.", LogKind.Warn);
            return;
        }

        var selected = (SyncFolder)_folderList.SelectedItems[0].Tag!;
        using var edit = new FolderEditDialog($"Папка «{selected.Name}»", selected.Name, selected.Id);
        if (edit.ShowDialog(this) != DialogResult.OK) return;

        string name = edit.FolderName.Trim();
        string id = edit.FolderId.Trim();
        if (name.Length == 0 || id.Length == 0)
        {
            AddLog("Имя и ID не могут быть пустыми — изменения отменены.", LogKind.Warn);
            return;
        }
        if (_engine.Folders.Any(f => f.Id != selected.Id && string.Equals(f.Id, id, StringComparison.OrdinalIgnoreCase)))
        {
            AddLog($"ID «{id}» уже используется другой папкой — изменения отменены.", LogKind.Warn);
            return;
        }

        var updated = selected with { Name = name, Id = id };
        var folders = _engine.Folders.Select(f => f.Id == selected.Id ? updated : f).ToArray();
        _engine.SetFolders(folders);
        _engine.DropBaselinesForFolder(selected.Id);   // старая история по старому ID больше не нужна
        _discovery.Folders = folders.Select(f => new FolderInfo(f.Id, f.Name)).ToArray();

        SaveFolders(folders);
        RefreshFolderList();
        AddLog($"Папка обновлена: имя «{name}», ID {id}.", LogKind.Info);
    }

    private void RemoveFolder()
    {
        if (_folderList.SelectedItems.Count == 0)
        {
            AddLog("Выберите папку в списке для удаления.", LogKind.Warn);
            return;
        }

        var selected = (SyncFolder)_folderList.SelectedItems[0].Tag!;
        var folders = _engine.Folders.Where(f => f.Id != selected.Id).ToArray();

        if (folders.Length == 0)
        {
            AddLog("Нельзя удалить последнюю папку — добавьте хотя бы одну.", LogKind.Warn);
            return;
        }

        _engine.SetFolders(folders);
        _engine.DropBaselinesForFolder(selected.Id);
        _discovery.Folders = folders.Select(f => new FolderInfo(f.Id, f.Name)).ToArray();

        SaveFolders(folders);
        RefreshFolderList();
        AddLog($"Папка «{selected.Name}» удалена из списка синхронизации.", LogKind.Info);
    }

    private bool _syncAllRunning;

    private async Task SyncAllPeersAsync()
    {
        // Таймер бьёт каждые 30 секунд; если прошлый круг ещё идёт, новый
        // круг не запускаем — иначе очередь синков растёт бесконечно.
        if (_syncAllRunning) return;
        _syncAllRunning = true;
        try
        {
            foreach (var peer in _discovery.Peers)
            {
                try { await _engine.SyncWithPeerAsync(peer); }
                catch (Exception ex) { AddLog($"Синк с {peer.MachineName} не удался: {ex.Message}", LogKind.Warn); }
            }
        }
        finally
        {
            _syncAllRunning = false;
        }
    }

    private void ShowFromTray()
    {
        WindowState = FormWindowState.Normal;
        ShowInTaskbar = true;
        ShowOrActivate();
    }

    private void ShowOrActivate()
    {
        if (WindowState == FormWindowState.Minimized)
            WindowState = FormWindowState.Normal;
        Activate();
    }

    private void Exit()
    {
        _exiting = true;
        Close();
    }

    protected override void OnFormClosing(FormClosingEventArgs e)
    {
        if (!_exiting && e.CloseReason == CloseReason.UserClosing)
        {
            // Сворачиваем в трей вместо выхода.
            e.Cancel = true;
            WindowState = FormWindowState.Minimized;
            ShowInTaskbar = false;
            ShowBalloon("FileSync свёрнут в трей", "Двойной клик по значку — открыть окно.");
            return;
        }

        _autoSyncTimer.Stop();
        _tray.Visible = false;
        _tray.Dispose();
        _engine.Dispose();
        _discovery.Dispose();
        base.OnFormClosing(e);
    }

    // ---------- настройки ----------

    private static string LoadOrCreateMachineId(string settingsDir)
    {
        string file = Path.Combine(settingsDir, "machineid.txt");
        try
        {
            if (File.Exists(file))
            {
                string existing = File.ReadAllText(file).Trim();
                if (existing.Length > 0) return existing;
            }

            Directory.CreateDirectory(settingsDir);
            string fresh = Guid.NewGuid().ToString("N");
            File.WriteAllText(file, fresh);
            return fresh;
        }
        catch { return Guid.NewGuid().ToString("N"); }
    }

    private SyncFolder[] LoadFolders()
    {
        try
        {
            if (File.Exists(_settingsFile))
            {
                var json = System.Text.Json.JsonSerializer.Deserialize<Settings>(File.ReadAllText(_settingsFile));
                var list = json?.Folders ?? [];
                if (list.Count > 0)
                    return list.Select(s => new SyncFolder(s.Id, s.Name, s.Path)).ToArray();
            }
        }
        catch { /* настройки — не критично */ }

        // Первый запуск: создаём папку по умолчанию с простым ID «FileSync»
        // (можно поменять кнопкой «Изменить имя и ID…» или в settings.json).
        string defaultPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), "FileSync");
        Directory.CreateDirectory(defaultPath);
        return [new SyncFolder("FileSync", "FileSync", defaultPath)];
    }

    private void SaveFolders(SyncFolder[] folders)
    {
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_settingsFile)!);
            var settings = new Settings
            {
                Folders = folders.Select(f => new FolderSettings { Id = f.Id, Name = f.Name, Path = f.Path }).ToList(),
            };
            File.WriteAllText(_settingsFile,
                System.Text.Json.JsonSerializer.Serialize(settings,
                    new System.Text.Json.JsonSerializerOptions { WriteIndented = true }));
        }
        catch { /* настройки — не критично */ }
    }

    /// <summary>Маленький диалог: имя папки и её ID. ID задаётся вручную —
    /// короткий и понятный («Work»), а не длинный GUID.</summary>
    private sealed class FolderEditDialog : Form
    {
        private readonly TextBox _nameBox = new() { Dock = DockStyle.Fill };
        private readonly TextBox _idBox = new() { Dock = DockStyle.Fill };

        public string FolderName => _nameBox.Text;
        public string FolderId => _idBox.Text;

        public FolderEditDialog(string title, string name, string id)
        {
            Text = title;
            Font = new Font("Segoe UI", 10F);
            FormBorderStyle = FormBorderStyle.FixedDialog;
            MaximizeBox = false;
            MinimizeBox = false;
            StartPosition = FormStartPosition.CenterParent;
            Size = new Size(460, 190);

            var grid = new TableLayoutPanel
            {
                Dock = DockStyle.Fill,
                ColumnCount = 2,
                RowCount = 3,
                Padding = new Padding(10),
            };

            var nameLabel = new Label { Text = "Имя папки:", AutoSize = true, Margin = new Padding(0, 6, 4, 0) };
            var idLabel = new Label { Text = "ID (совпадает на всех ПК):", AutoSize = true, Margin = new Padding(0, 6, 4, 0) };

            _nameBox.Text = name;
            _idBox.Text = id;

            var btnOk = new Button { Text = "ОК", AutoSize = true, DialogResult = DialogResult.OK };
            var btnCancel = new Button { Text = "Отмена", AutoSize = true, DialogResult = DialogResult.Cancel };
            var buttons = new FlowLayoutPanel { Dock = DockStyle.Fill };
            buttons.Controls.Add(btnOk);
            buttons.Controls.Add(btnCancel);

            grid.Controls.Add(nameLabel, 0, 0);
            grid.Controls.Add(_nameBox, 1, 0);
            grid.Controls.Add(idLabel, 0, 1);
            grid.Controls.Add(_idBox, 1, 1);
            grid.Controls.Add(buttons, 0, 2);
            grid.SetColumnSpan(buttons, 2);

            Controls.Add(grid);
            AcceptButton = btnOk;
            CancelButton = btnCancel;
        }
    }

    private sealed class Settings
    {
        public List<FolderSettings> Folders { get; set; } = [];
    }

    private sealed class FolderSettings
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public string Path { get; set; } = "";
    }
}

public enum LogKind { Info, Warn, Sync }