using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Drawing;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Net.NetworkInformation;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Windows.Forms;

namespace P2pDesktop
{
    internal sealed class PeerProcess : IDisposable
    {
        private readonly Process process;
        public readonly ConcurrentQueue<string> Output = new ConcurrentQueue<string>();

        public PeerProcess(string executable, string arguments)
        {
            process = new Process();
            process.StartInfo = new ProcessStartInfo(executable, arguments) {
                WorkingDirectory = Path.GetDirectoryName(executable),
                UseShellExecute = false, CreateNoWindow = true,
                RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
                StandardOutputEncoding = new UTF8Encoding(false),
                StandardErrorEncoding = new UTF8Encoding(false)
            };
            process.OutputDataReceived += (sender, e) => { if (e.Data != null) Output.Enqueue(e.Data); };
            process.ErrorDataReceived += (sender, e) => { if (e.Data != null) Output.Enqueue(e.Data); };
            try {
                process.Start();
                process.BeginOutputReadLine();
                process.BeginErrorReadLine();
            } catch {
                if (process.IdOrZero() != 0 && !process.HasExited) process.Kill();
                process.Dispose();
                throw;
            }
        }

        public bool HasExited { get { return process.HasExited; } }

        public void Send(string line)
        {
            if (line.IndexOfAny(new[] { '\r', '\n' }) >= 0) throw new ArgumentException("Enter one line at a time.");
            var bytes = Encoding.UTF8.GetBytes(line + "\n");
            var input = process.StandardInput.BaseStream;
            input.Write(bytes, 0, bytes.Length);
            input.Flush();
        }

        public void Dispose()
        {
            try {
                if (!HasExited) {
                    try { Send("/quit"); } catch (IOException) { }
                    if (!process.WaitForExit(1500)) {
                        try { process.Kill(); } catch (InvalidOperationException) { }
                        process.WaitForExit();
                    }
                }
            } finally {
                process.Dispose();
            }
        }
    }

    internal static class ProcessExtensions
    {
        public static int IdOrZero(this Process process)
        {
            try { return process.Id; } catch (InvalidOperationException) { return 0; }
        }
    }

    public sealed class PeerWindow : Form
    {
        private readonly Color background = Color.FromArgb(239, 225, 204);
        private readonly Color surface = Color.FromArgb(250, 240, 222);
        private readonly Color foreground = Color.FromArgb(53, 35, 28);
        private readonly Color muted = Color.FromArgb(111, 77, 62);
        private readonly Color accent = Color.FromArgb(255, 180, 107);
        private readonly string executable;
        private readonly TextBox port;
        private readonly TextBox endpoint;
        private readonly TextBox localIp;
        private readonly TextBox command;
        private readonly RichTextBox activity;
        private readonly RichTextBox chat;
        private readonly TabPage chatPage;
        private readonly ListBox chatTargets;
        private readonly TabControl views;
        private readonly ListView peerList;
        private readonly ListView fileList;
        private readonly ListView groupList;
        private readonly Label audience;
        private string composeGroup;
        private readonly Label status;
        private readonly Label localEndpointLabel;
        private readonly Button copyEndpoint;
        private string localEndpoint;
        private readonly Button connect;
        private readonly Button lanButton;
        private readonly List<Button> peerActions = new List<Button>();
        private readonly System.Windows.Forms.Timer timer = new System.Windows.Forms.Timer();
        private PeerProcess peer;
        private bool quitting;
        private DateTime quitDeadline;

        public PeerWindow(string executable)
        {
            this.executable = executable;
            Text = "Peer Pressure";
            StartPosition = FormStartPosition.CenterScreen;
            ClientSize = new Size(1024, 690);
            MinimumSize = new Size(920, 565);
            BackColor = background;
            ForeColor = foreground;
            Font = new Font("Segoe UI", 10);
            AutoScaleMode = AutoScaleMode.Dpi;

            var layout = new TableLayoutPanel { Dock = DockStyle.Fill, Padding = new Padding(24),
                ColumnCount = 2, RowCount = 4, BackColor = background };
            layout.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 253));
            layout.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            layout.RowStyles.Add(new RowStyle(SizeType.Absolute, 81));
            layout.RowStyles.Add(new RowStyle(SizeType.Absolute, 52));
            layout.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            layout.RowStyles.Add(new RowStyle(SizeType.Absolute, 82));
            Controls.Add(layout);

            var heading = new Panel { Dock = DockStyle.Fill, Margin = Padding.Empty };
            var title = new Label { Text = "Peer Pressure", AutoSize = true, Location = new Point(0, 1),
                Font = new Font("Segoe UI Semibold", 24), ForeColor = foreground };
            status = new Label { Text = "Offline", AutoSize = true, Location = new Point(3, 47), ForeColor = muted };
            heading.Controls.Add(title);
            heading.Controls.Add(status);
            layout.Controls.Add(heading, 0, 0);
            layout.SetColumnSpan(heading, 2);

            var sidebar = new TabControl { Dock = DockStyle.Fill, Margin = new Padding(0, 0, 18, 0) };
            var connectionTab = new TabPage("Connection") { BackColor = surface };
            var lanTab = new TabPage("LAN test") { BackColor = surface };
            sidebar.TabPages.Add(connectionTab);
            sidebar.TabPages.Add(lanTab);
            var connection = new FlowLayoutPanel { Dock = DockStyle.Fill, FlowDirection = FlowDirection.TopDown,
                WrapContents = false, AutoScroll = true, Padding = new Padding(12), BackColor = surface };
            connectionTab.Controls.Add(connection);
            layout.Controls.Add(sidebar, 0, 1);
            layout.SetRowSpan(sidebar, 3);
            connection.Controls.Add(new Label { Text = "Connection", AutoSize = true, ForeColor = foreground,
                Font = new Font("Segoe UI Semibold", 12), Margin = new Padding(0, 2, 0, 14) });
            port = Field(connection, "Local UDP port", "5000", 193);
            endpoint = Field(connection, "Entry peer IPv4:port (optional)", "", 193);
            localIp = Field(connection, "Local IPv4 (optional)", "", 193);
            connect = Action("Start / Join", ToggleConnection, true);
            connect.MinimumSize = new Size(193, 36);
            connect.Margin = new Padding(0, 5, 0, 14);
            connection.Controls.Add(connect);
            connection.Controls.Add(new Label { Text = "Leave the entry peer blank to start a new network.",
                AutoSize = true, MaximumSize = new Size(192, 0), ForeColor = muted, Margin = Padding.Empty });
            localEndpointLabel = new Label { Text = "Local endpoint: offline", AutoSize = true,
                ForeColor = muted, MaximumSize = new Size(193, 0), Margin = new Padding(0, 2, 0, 7) };
            connection.Controls.Add(localEndpointLabel);
            copyEndpoint = Action("Copy local endpoint", () => {
                Clipboard.SetText(localEndpoint);
                Append("Copied local endpoint: " + localEndpoint, muted);
            });
            copyEndpoint.Enabled = false;
            connection.Controls.Add(copyEndpoint);
            var lan = new FlowLayoutPanel { Dock = DockStyle.Fill, FlowDirection = FlowDirection.TopDown,
                WrapContents = false, AutoScroll = true, Padding = new Padding(12), BackColor = surface };
            lanTab.Controls.Add(lan);
            lan.Controls.Add(new Label { Text = "Manual LAN test", ForeColor = foreground, AutoSize = true,
                Font = new Font("Segoe UI Semibold", 12), Margin = new Padding(0, 2, 0, 8) });
            lan.Controls.Add(new Label { Text = "Select the IPv4 address on the same network as the other peers.",
                AutoSize = true, MaximumSize = new Size(190, 0), ForeColor = muted });
            var addresses = new ComboBox { Width = 190, DropDownWidth = 320, DropDownStyle = ComboBoxStyle.DropDownList,
                AccessibleName = "LAN adapter IPv4 address", Margin = new Padding(0, 5, 0, 4) };
            lan.Controls.Add(addresses);
            Button refresh = Action("Refresh addresses", () => RefreshLanAddresses(addresses));
            lan.Controls.Add(refresh);
            var lanPort = Field(lan, "Local UDP port", "5000", 190);
            var lanEntry = Field(lan, "Entry peer IPv4:port (optional)", "", 190);
            var lanConnect = Action("Start / Join LAN", () => {
                if (peer == null) {
                    localIp.Text = SelectedLanAddress(addresses);
                    port.Text = lanPort.Text;
                    endpoint.Text = lanEntry.Text;
                }
                ToggleConnection();
            }, true);
            lanButton = lanConnect;
            lan.Controls.Add(lanConnect);
            lan.Controls.Add(Action("Copy my endpoint", () => {
                var address = peer == null ? LocalEndpoint(SelectedLanAddress(addresses), lanPort.Text.Trim()) : localEndpoint;
                if (address == null || address.StartsWith("127.", StringComparison.Ordinal))
                    throw new InvalidOperationException("Start with a reachable LAN IPv4 address before sharing this endpoint.");
                Clipboard.SetText(address);
                Append("Copied LAN endpoint: " + address, muted);
            }));
            AddPeerAction(lan, "Send LAN test message", () => {
                Send("LAN test from " + Environment.MachineName);
                Append("Check that the message appears on the other computer.", muted);
            });
            RefreshLanAddresses(addresses);


            var toolbar = Row();
            AddPeerAction(toolbar, "Peers", ShowPeers);
            AddPeerAction(toolbar, "Groups", ShowGroups);
            AddPeerAction(toolbar, "Files", ShowFiles);
            AddPeerAction(toolbar, "Share file", ShareFile);
            AddPeerAction(toolbar, "Download by ID", DownloadFile);
            layout.Controls.Add(toolbar, 1, 1);

            views = new TabControl { Dock = DockStyle.Fill, Margin = new Padding(0, 0, 0, 6) };
            var activityPage = new TabPage("Activity") { BackColor = surface, Padding = new Padding(12) };
            activity = new RichTextBox { Dock = DockStyle.Fill, BackColor = surface, ForeColor = foreground,
                ReadOnly = true, BorderStyle = BorderStyle.None, DetectUrls = false,
                Font = new Font("Consolas", 10), Margin = Padding.Empty };
            activityPage.Controls.Add(activity);
            views.TabPages.Add(activityPage);
            peerList = CreateBrowser("Peers", new[] { "Peer ID", "IPv4 address", "UDP port" },
                new[] { 100, 180, 100 }, ShowPeers, "Message selected peer", ComposeToSelectedPeer);
            fileList = CreateBrowser("Files", new[] { "Filename", "Bytes", "Chunks" },
                new[] { 350, 125, 90 }, ShowFiles, "Download selected file", DownloadSelectedFile);
            groupList = CreateGroupBrowser();
            chatPage = new TabPage("Chat") { BackColor = surface, Padding = new Padding(12) };
            chat = new RichTextBox { Dock = DockStyle.Fill, BackColor = surface, ForeColor = foreground,
                ReadOnly = true, BorderStyle = BorderStyle.None, DetectUrls = false };
            var chatLayout = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 2, RowCount = 1 };
            chatLayout.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 170));
            chatLayout.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            var groupPicker = new TableLayoutPanel { Dock = DockStyle.Fill, RowCount = 2, ColumnCount = 1,
                Margin = new Padding(0, 0, 14, 0), BackColor = background, Padding = new Padding(8) };
            groupPicker.RowStyles.Add(new RowStyle(SizeType.Absolute, 30));
            groupPicker.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            groupPicker.Controls.Add(new Label { Text = "Chat with", AutoSize = true, ForeColor = muted }, 0, 0);
            chatTargets = new ListBox { Dock = DockStyle.Fill, IntegralHeight = false,
                BackColor = background, ForeColor = foreground, BorderStyle = BorderStyle.None,
                AccessibleName = "Choose everyone or a named chat group" };
            chatTargets.Items.Add("Everyone");
            chatTargets.SelectedIndex = 0;
            groupPicker.Controls.Add(chatTargets, 0, 1);
            chatLayout.Controls.Add(groupPicker, 0, 0);
            chatLayout.Controls.Add(chat, 1, 0);
            chatPage.Controls.Add(chatLayout);
            views.TabPages.Add(chatPage);
            views.SelectedTab = chatPage;
            layout.Controls.Add(views, 1, 2);

            var compose = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 2, RowCount = 2, Padding = Padding.Empty };
            compose.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            compose.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 96));
            command = Input();
            command.Dock = DockStyle.Fill;
            command.AccessibleName = "Chat message or command";
            command.KeyDown += (sender, e) => {
                if (e.KeyCode == Keys.Enter) { e.SuppressKeyPress = true; RunAction(SendInput); }
            };
            var send = Action("Send", SendInput, true);
            peerActions.Add(send);
            compose.RowStyles.Add(new RowStyle(SizeType.Absolute, 30));
            compose.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            audience = new Label { Text = "To: everyone", ForeColor = muted, AutoSize = true,
                Margin = new Padding(0, 6, 0, 0) };
            chatTargets.SelectedIndexChanged += (sender, e) => {
                if (chatTargets.SelectedIndex < 0) return;
                SetChatTarget(chatTargets.SelectedIndex == 0 ? null : chatTargets.SelectedItem.ToString().Substring(2));
            };
            var everyone = Action("Everyone", ClearGroupTarget);
            everyone.MinimumSize = new Size(80, 25);
            peerActions.Add(everyone);
            compose.Controls.Add(audience, 0, 0);
            compose.Controls.Add(everyone, 1, 0);
            compose.Controls.Add(command, 0, 1);
            compose.Controls.Add(send, 1, 1);
            layout.Controls.Add(compose, 1, 3);
            SetActions(false);
            Append("Start a network with an empty entry address, or join with an active peer's IPv4 address and port.", muted);
            Append("Use the message box for chat or commands such as /msg, /group and /g.", muted);

            timer.Interval = 60;
            timer.Tick += (sender, e) => CheckPeer();
            timer.Start();
            FormClosed += (sender, e) => {
                timer.Stop();
                timer.Dispose();
                if (peer != null) peer.Dispose();
            };
        }

        private FlowLayoutPanel Row()
        {
            return new FlowLayoutPanel { Dock = DockStyle.Fill, WrapContents = false, Margin = Padding.Empty };
        }

        private TextBox Input()
        {
            return new TextBox { BackColor = surface, ForeColor = foreground, BorderStyle = BorderStyle.FixedSingle };
        }

        private TextBox Field(FlowLayoutPanel parent, string name, string value, int width)
        {
            var panel = new Panel { Width = width, Height = 65, Margin = new Padding(0, 0, 0, 3) };
            panel.Controls.Add(new Label { Text = name, AutoSize = true, ForeColor = muted });
            var field = Input();
            field.Text = value;
            field.AccessibleName = name;
            field.SetBounds(0, 25, width, 30);
            panel.Controls.Add(field);
            parent.Controls.Add(panel);
            return field;
        }

        private Button Action(string label, Action handler, bool primary = false)
        {
            var button = new Button { Text = label, AutoSize = true, MinimumSize = new Size(88, 34),
                Margin = new Padding(0, 0, 9, 0), FlatStyle = FlatStyle.Flat,
                BackColor = primary ? accent : surface, ForeColor = foreground,
                UseVisualStyleBackColor = false };
            button.FlatAppearance.BorderSize = 0;
            button.Click += (sender, e) => RunAction(handler);
            return button;
        }

        private void AddPeerAction(FlowLayoutPanel bar, string label, Action handler)
        {
            var button = Action(label, handler);
            peerActions.Add(button);
            bar.Controls.Add(button);
        }

        private void RunAction(Action action)
        {
            try { action(); }
            catch (Exception error) { Append(error.Message, Color.FromArgb(150, 48, 35)); }
        }

        private void SetActions(bool enabled)
        {
            foreach (var button in peerActions) button.Enabled = enabled;
            command.Enabled = enabled;
            chatTargets.Enabled = enabled;
        }

        private static void AppendLine(RichTextBox box, string line, Color color)
        {
            box.SelectionStart = box.TextLength;
            box.SelectionColor = color;
            box.AppendText(line + Environment.NewLine);
            box.SelectionStart = box.TextLength;
            box.ScrollToCaret();
        }

        private void Append(string line, Color color)
        {
            AppendLine(activity, line, color);
        }

        private void DisplayPeerOutput(string line)
        {
            if (line.StartsWith("Chat from peer ", StringComparison.Ordinal)) {
                AppendLine(chat, line, foreground);
            } else {
                Append(line, muted);
            }
        }

        internal static string JoinArguments(string localPort, string remote, string address)
        {
            ushort number;
            if (!ushort.TryParse(localPort, out number) || number == 0) throw new ArgumentException("Enter a local UDP port from 1 to 65535.");
            var arguments = number.ToString();
            if (remote.Length > 0) {
                var endpoint = remote.Split(':');
                IPAddress ip;
                ushort remotePort;
                if (endpoint.Length != 2 || !TryIPv4(endpoint[0], out ip) ||
                    !ushort.TryParse(endpoint[1], out remotePort) || remotePort == 0)
                    throw new ArgumentException("Enter the peer endpoint as IPv4:port, for example 192.168.1.42:5001.");
                arguments += " " + ip + ":" + remotePort;
            }
            if (address.Length > 0) {
                IPAddress ip;
                if (!TryIPv4(address, out ip)) throw new ArgumentException("Enter a valid local IPv4 address.");
                arguments += " --ip " + ip;
            }
            return arguments;
        }

        private static void RefreshLanAddresses(ComboBox list)
        {
            var previous = list.Text;
            list.Items.Clear();
            foreach (var adapter in NetworkInterface.GetAllNetworkInterfaces()) {
                if (adapter.OperationalStatus != OperationalStatus.Up) continue;
                foreach (var binding in adapter.GetIPProperties().UnicastAddresses) {
                    var address = binding.Address;
                    if (address.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(address)) {
                        list.Items.Add(address + "  [" + adapter.Name + "]");
                    }
                }
            }
            var selected = list.Items.IndexOf(previous);
            if (list.Items.Count > 0) list.SelectedIndex = selected >= 0 ? selected : 0;
        }

        private static string SelectedLanAddress(ComboBox list)
        {
            if (list.SelectedIndex < 0) throw new InvalidOperationException("Connect to a LAN and refresh the IPv4 addresses.");
            return list.Text.Split(' ')[0];
        }

        internal static string LocalEndpoint(string address, string port)
        {
            IPAddress ip;
            ushort number;
            if (!TryIPv4(address, out ip)) throw new ArgumentException("Choose a valid LAN IPv4 address.");
            if (!ushort.TryParse(port, out number) || number == 0) throw new ArgumentException("Enter a local UDP port from 1 to 65535.");
            return ip + ":" + number;
        }

        private static bool TryIPv4(string text, out IPAddress ip)
        {
            return IPAddress.TryParse(text, out ip) && ip.AddressFamily == AddressFamily.InterNetwork &&
                text == ip.ToString();
        }

        private void ToggleConnection()
        {
            if (peer != null) {
                peer.Send("/quit");
                quitting = true;
                quitDeadline = DateTime.UtcNow.AddSeconds(2);
                status.Text = "Leaving network...";
                connect.Enabled = lanButton.Enabled = false;
                SetActions(false);
                return;
            }
            if (!File.Exists(executable)) throw new FileNotFoundException("Build the C++ peer with cpp/build.ps1 first.", executable);
            var remote = endpoint.Text.Trim();
            peer = new PeerProcess(executable, JoinArguments(port.Text.Trim(), remote, localIp.Text.Trim()));
            localEndpoint = null;
            localEndpointLabel.Text = "Local endpoint: waiting for peer";
            copyEndpoint.Enabled = false;
            status.Text = remote.Length == 0 ? "Starting network..." : "Joining " + remote + "...";
            port.Enabled = endpoint.Enabled = localIp.Enabled = false;
            connect.Text = lanButton.Text = "Disconnect";
        }

        private void ShowLocalEndpoint(string value)
        {
            localEndpoint = value;
            localEndpointLabel.Text = "Local endpoint: " + value +
                (value.StartsWith("127.", StringComparison.Ordinal) ? " (this computer only)" : "");
            copyEndpoint.Enabled = true;
        }

        private void ShowEndpointForOlderPeer()
        {
            var advertised = localIp.Text.Trim();
            var remote = endpoint.Text.Trim();
            if (advertised.Length == 0) {
                advertised = IPAddress.Loopback.ToString();
                if (remote.Length != 0) {
                    var destination = remote.Split(':');
                    try {
                        using (var probe = new UdpClient(AddressFamily.InterNetwork)) {
                            probe.Connect(IPAddress.Parse(destination[0]), int.Parse(destination[1]));
                            advertised = ((IPEndPoint)probe.Client.LocalEndPoint).Address.ToString();
                        }
                    } catch (SocketException) {
                    }
                }
            }
            ShowLocalEndpoint(LocalEndpoint(advertised, port.Text.Trim()));
        }

        private void CheckPeer()
        {
            if (peer == null) return;
            string line;
            for (var index = 0; index < 100 && peer.Output.TryDequeue(out line); ++index) {
                if (line.StartsWith("Local endpoint: ", StringComparison.Ordinal)) {
                    ShowLocalEndpoint(line.Substring("Local endpoint: ".Length));
                }
                UpdateBrowsers(line);
                DisplayPeerOutput(line);
                if (!quitting && (line.StartsWith("Joined as peer ") || line.StartsWith("Started as the first peer "))) {
                    if (localEndpoint == null) ShowEndpointForOlderPeer();
                    status.Text = line;
                    status.ForeColor = Color.FromArgb(116, 65, 30);
                    SetActions(true);
                    command.Focus();
                }
            }
            if ((peer.HasExited && peer.Output.IsEmpty) || (quitting && DateTime.UtcNow >= quitDeadline)) {
                peer.Dispose();
                peer = null;
                peerList.Items.Clear();
                fileList.Items.Clear();
                groupList.Items.Clear();
                while (chatTargets.Items.Count > 1) chatTargets.Items.RemoveAt(chatTargets.Items.Count - 1);
                ClearGroupTarget();
                quitting = false;
                SetActions(false);
                localEndpoint = null;
                localEndpointLabel.Text = "Local endpoint: offline";
                copyEndpoint.Enabled = false;
                status.Text = "Offline";
                status.ForeColor = muted;
                connect.Text = "Start / Join";
                lanButton.Text = "Start / Join LAN";
                lanButton.Enabled = true;
                connect.Enabled = port.Enabled = endpoint.Enabled = localIp.Enabled = true;
            }
        }

        private void Send(string line)
        {
            if (peer == null || peer.HasExited || quitting) throw new InvalidOperationException("Start or join a network first.");
            peer.Send(line);
            var directed = Regex.Match(line, @"^/(msg|g)[ \t]+([^ \t]+)[ \t]+(.+)$");
            if (directed.Success) {
                var target = directed.Groups[1].Value == "g" ? "group " : "peer ";
                AppendLine(chat, "You → " + target + directed.Groups[2].Value + ": " + directed.Groups[3].Value, foreground);
            } else if (!line.StartsWith("/", StringComparison.Ordinal)) {
                AppendLine(chat, "You: " + line, foreground);
            } else {
                Append("> " + line, muted);
            }
        }

        private void SendInput()
        {
            var line = command.Text.Trim();
            if (line.Length == 0) return;
            Send(composeGroup != null && !line.StartsWith("/") ? "/g " + composeGroup + " " + line : line);
            command.Clear();
        }

        private void ShareFile()
        {
            using (var dialog = new OpenFileDialog { Title = "Choose a file to share" }) {
                if (dialog.ShowDialog(this) == DialogResult.OK) Send("/index \"" + dialog.FileName + "\"");
            }
        }

        private ListView CreateGroupBrowser()
        {
            var page = new TabPage("Groups") { BackColor = surface, Padding = new Padding(10) };
            var grid = new TableLayoutPanel { Dock = DockStyle.Fill, RowCount = 2, ColumnCount = 1 };
            grid.RowStyles.Add(new RowStyle(SizeType.Absolute, 46));
            grid.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            var buttons = Row();
            AddPeerAction(buttons, "Refresh", ShowGroups);
            AddPeerAction(buttons, "New group", () => EditGroup(null));
            AddPeerAction(buttons, "Edit members", () => EditGroup(SelectedGroup()));
            AddPeerAction(buttons, "Message group", MessageGroup);
            AddPeerAction(buttons, "Delete", DeleteGroup);
            var list = new ListView { Dock = DockStyle.Fill, View = View.Details, FullRowSelect = true,
                MultiSelect = false, HideSelection = false, BorderStyle = BorderStyle.None,
                BackColor = surface, ForeColor = foreground, AccessibleName = "Named chat groups" };
            list.Columns.Add("Group name", 250);
            list.Columns.Add("Recipients", 120);
            list.ItemActivate += (sender, e) => { if (peer != null && !quitting) RunAction(MessageGroup); };
            grid.Controls.Add(buttons, 0, 0);
            grid.Controls.Add(list, 0, 1);
            page.Controls.Add(grid);
            views.TabPages.Add(page);
            return list;
        }

        private void ShowGroups()
        {
            views.SelectedIndex = 3;
            groupList.Items.Clear();
            Send("/peers");
            Send("/groups");
        }

        private ListViewItem SelectedGroup()
        {
            if (groupList.SelectedItems.Count == 0) throw new InvalidOperationException("Select a group first.");
            return groupList.SelectedItems[0];
        }

        private void EditGroup(ListViewItem existing)
        {
            var original = existing == null ? new HashSet<string>() : new HashSet<string>((string[])existing.Tag);
            using (var dialog = new Form { Text = existing == null ? "New group" : "Edit group members",
                ClientSize = new Size(470, 378), StartPosition = FormStartPosition.CenterParent,
                FormBorderStyle = FormBorderStyle.FixedDialog, MinimizeBox = false, MaximizeBox = false,
                BackColor = background, ForeColor = foreground, Font = Font }) {
                var name = Input();
                name.Text = existing == null ? "" : existing.Text;
                name.ReadOnly = existing != null;
                name.MaxLength = 32;
                name.AccessibleName = "Group name";
                name.SetBounds(18, 41, 432, 28);
                var title = new Label { Text = "Group name", AutoSize = true, Location = new Point(18, 16) };
                var label = new Label { Text = "Select active peers", AutoSize = true, Location = new Point(18, 84) };
                var choices = new CheckedListBox { CheckOnClick = true, BackColor = surface, ForeColor = foreground,
                    BorderStyle = BorderStyle.FixedSingle, AccessibleName = "Select group members" };
                choices.SetBounds(18, 112, 432, 192);
                var ids = new List<string>();
                foreach (ListViewItem member in peerList.Items) {
                    ids.Add(member.Text);
                    choices.Items.Add("Peer " + member.Text + "   " + member.SubItems[1].Text + ":" + member.SubItems[2].Text,
                        original.Contains(member.Text));
                }
                var save = Action("Save group", () => { }, true);
                save.DialogResult = DialogResult.OK;
                save.Location = new Point(344, 321);
                var cancel = Action("Cancel", () => { });
                cancel.DialogResult = DialogResult.Cancel;
                cancel.Location = new Point(244, 321);
                dialog.Controls.AddRange(new Control[] { title, name, label, choices, save, cancel });
                dialog.AcceptButton = save;
                dialog.CancelButton = cancel;
                while (dialog.ShowDialog(this) == DialogResult.OK) {
                    var group = name.Text.Trim();
                    if (!Regex.IsMatch(group, @"\A[A-Za-z0-9_-]{1,32}\z") ||
                        (existing == null && groupList.Items.ContainsKey(group))) {
                        MessageBox.Show(dialog, "Use a unique name of 1–32 letters, numbers, underscores, or hyphens.",
                            "Group name", MessageBoxButtons.OK, MessageBoxIcon.Information);
                        continue;
                    }
                    var selected = new HashSet<string>();
                    foreach (int index in choices.CheckedIndices) selected.Add(ids[index]);
                    if (existing == null) Send("/group create " + group);
                    foreach (var id in original) {
                        if (!selected.Contains(id)) Send("/group remove " + group + " " + id);
                    }
                    foreach (var id in selected) {
                        if (!original.Contains(id)) Send("/group add " + group + " " + id);
                    }
                    ShowGroups();
                    return;
                }
            }
        }

        private void DeleteGroup()
        {
            var group = SelectedGroup().Text;
            if (MessageBox.Show(this, "Delete " + group + " from your group list?", "Delete group",
                    MessageBoxButtons.YesNo, MessageBoxIcon.Question) != DialogResult.Yes) return;
            Send("/group delete " + group);
            chatTargets.Items.Remove("# " + group);
            if (composeGroup == group) ClearGroupTarget();
            ShowGroups();
        }

        private void MessageGroup()
        {
            SetChatTarget(SelectedGroup().Text);
            views.SelectedTab = chatPage;
            command.Focus();
        }

        private void ClearGroupTarget()
        {
            SetChatTarget(null);
        }

        private void SetChatTarget(string group)
        {
            composeGroup = group;
            audience.Text = group == null ? "To: everyone" : "To group: " + group;
            var item = group == null ? 0 : chatTargets.Items.IndexOf("# " + group);
            if (item >= 0 && chatTargets.SelectedIndex != item) chatTargets.SelectedIndex = item;
        }

        private ListView CreateBrowser(string title, string[] columns, int[] widths, Action refresh,
                                       string actionLabel, Action useSelection)
        {
            var page = new TabPage(title) { BackColor = surface, Padding = new Padding(10) };
            var panel = new TableLayoutPanel { Dock = DockStyle.Fill, RowCount = 2, ColumnCount = 1 };
            panel.RowStyles.Add(new RowStyle(SizeType.Absolute, 45));
            panel.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            var controls = Row();
            AddPeerAction(controls, "Refresh", refresh);
            AddPeerAction(controls, actionLabel, useSelection);
            var list = new ListView { Dock = DockStyle.Fill, View = View.Details, FullRowSelect = true,
                MultiSelect = false, HideSelection = false, BackColor = surface, ForeColor = foreground,
                BorderStyle = BorderStyle.None, AccessibleName = title };
            for (var index = 0; index < columns.Length; ++index) list.Columns.Add(columns[index], widths[index]);
            list.ItemActivate += (sender, e) => { if (peer != null && !quitting) RunAction(useSelection); };
            panel.Controls.Add(controls, 0, 0);
            panel.Controls.Add(list, 0, 1);
            page.Controls.Add(panel);
            views.TabPages.Add(page);
            return list;
        }

        private void ShowPeers()
        {
            views.SelectedIndex = 1;
            peerList.Items.Clear();
            Send("/peers");
        }

        private void ShowFiles()
        {
            views.SelectedIndex = 2;
            fileList.Items.Clear();
            Send("/files");
        }

        private void ComposeToSelectedPeer()
        {
            if (peerList.SelectedItems.Count == 0) {
                throw new InvalidOperationException("Select a peer first.");
            }
            ClearGroupTarget();
            command.Text = "/msg " + peerList.SelectedItems[0].Text + " ";
            command.SelectionStart = command.TextLength;
            views.SelectedTab = chatPage;
            command.Focus();
        }

        private void DownloadSelectedFile()
        {
            if (fileList.SelectedItems.Count == 0) {
                throw new InvalidOperationException("Select a file first.");
            }
            var entry = fileList.SelectedItems[0];
            using (var dialog = new SaveFileDialog { Title = "Save verified download", FileName = Path.GetFileName(entry.Text) }) {
                if (dialog.ShowDialog(this) == DialogResult.OK) {
                    Send("/download " + entry.Tag + " \"" + dialog.FileName + "\"");
                    views.SelectedIndex = 0;
                }
            }
        }

        private static readonly Regex PeerLine = new Regex(
            @"^Peer (\d+) \(UDP port (\d+)\)(?: IPv4 (\S+))?$", RegexOptions.CultureInvariant);
        private static readonly Regex FileLine = new Regex(
            @"^(.+): (\d+) bytes, (\d+) chunks, file_id=([0-9a-fA-F]{64})$", RegexOptions.CultureInvariant);

        private void UpdateBrowsers(string line)
        {
            var peerEntry = PeerLine.Match(line);
            if (peerEntry.Success) {
                var id = peerEntry.Groups[1].Value;
                peerList.Items.RemoveByKey(id);
                peerList.Items.Add(new ListViewItem(new[] { id, peerEntry.Groups[3].Value, peerEntry.Groups[2].Value }) {
                    Name = id
                });
                return;
            }

            var fileEntry = FileLine.Match(line);
            if (fileEntry.Success) {
                var id = fileEntry.Groups[4].Value;
                fileList.Items.RemoveByKey(id);
                fileList.Items.Add(new ListViewItem(new[] {
                    fileEntry.Groups[1].Value, fileEntry.Groups[2].Value, fileEntry.Groups[3].Value
                }) { Name = id, Tag = id });
                return;
            }

            var groupEntry = Regex.Match(line, @"^Group ([A-Za-z0-9_-]{1,32}):((?: \d+)*)$");
            if (groupEntry.Success) {
                var name = groupEntry.Groups[1].Value;
                var members = groupEntry.Groups[2].Value.Split(new[] { ' ' }, StringSplitOptions.RemoveEmptyEntries);
                groupList.Items.RemoveByKey(name);
                groupList.Items.Add(new ListViewItem(new[] { name, members.Length.ToString() }) { Name = name, Tag = members });
                var target = "# " + name;
                if (!chatTargets.Items.Contains(target)) chatTargets.Items.Add(target);
                return;
            }

            if (line.StartsWith("Deleted group ", StringComparison.Ordinal)) {
                var name = line.Substring("Deleted group ".Length);
                groupList.Items.RemoveByKey(name);
                chatTargets.Items.Remove("# " + name);
                if (composeGroup == name) ClearGroupTarget();
            }

            var departure = Regex.Match(line, @"^Peer (\d+) (?:left|timed out and was removed)$");
            if (departure.Success) peerList.Items.RemoveByKey(departure.Groups[1].Value);
        }

        private void DownloadFile()
        {
            using (var prompt = new Form { Text = "Download file", StartPosition = FormStartPosition.CenterParent,
                ClientSize = new Size(530, 110), FormBorderStyle = FormBorderStyle.FixedDialog,
                MinimizeBox = false, MaximizeBox = false, BackColor = background, ForeColor = foreground }) {
                var input = Input();
                input.AccessibleName = "File ID from the catalog";
                input.SetBounds(14, 36, 500, 27);
                var label = new Label { Text = "Paste the 64-character file ID from Files.", AutoSize = true, Location = new Point(14, 12) };
                var next = new Button { Text = "Choose location", DialogResult = DialogResult.OK, AutoSize = true, Location = new Point(390, 72) };
                prompt.Controls.AddRange(new Control[] { label, input, next });
                prompt.AcceptButton = next;
                if (prompt.ShowDialog(this) != DialogResult.OK) return;
                var id = input.Text.Trim();
                if (!Regex.IsMatch(id, @"\A[0-9a-fA-F]{64}\z")) throw new ArgumentException("Enter a valid 64-character file ID.");
                using (var dialog = new SaveFileDialog { Title = "Save verified download", FileName = "received.bin" }) {
                    if (dialog.ShowDialog(this) == DialogResult.OK) Send("/download " + id + " \"" + dialog.FileName + "\"");
                }
            }
        }

        public static void Run(string executable)
        {
            Application.EnableVisualStyles();
            Application.SetCompatibleTextRenderingDefault(false);
            Application.Run(new PeerWindow(executable));
        }

        private static ushort FreePort()
        {
            using (var socket = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0))) {
                return (ushort)((IPEndPoint)socket.Client.LocalEndPoint).Port;
            }
        }

        private static string Expect(PeerProcess peer, string text)
        {
            var wait = Stopwatch.StartNew();
            while (wait.Elapsed < TimeSpan.FromSeconds(10)) {
                string line;
                while (peer.Output.TryDequeue(out line)) {
                    if (line.Contains(text)) return line;
                }
                if (peer.HasExited) break;
                Thread.Sleep(25);
            }
            throw new InvalidOperationException("Missing peer output: " + text);
        }

        public static void SmokeTest(string executable)
        {
            using (var window = new PeerWindow(executable)) {
                window.UpdateBrowsers("Peer 123 (UDP port 5001) IPv4 127.0.0.1");
                window.UpdateBrowsers("example file.txt: 1024 bytes, 1 chunks, file_id=" + new string('a', 64));
                if (window.peerList.Items.Count != 1 || window.peerList.Items[0].SubItems[1].Text != "127.0.0.1" ||
                    window.fileList.Items.Count != 1 || (string)window.fileList.Items[0].Tag != new string('a', 64))
                    throw new InvalidOperationException("Selectable peer or file entries were not populated.");
                window.UpdateBrowsers("Peer 123 left");
                if (window.peerList.Items.Count != 0)
                    throw new InvalidOperationException("Departed peer remained in the list.");
                window.DisplayPeerOutput("Added peer 123 on UDP port 5001");
                window.DisplayPeerOutput("Chat from peer 123 (sequence 1): hello");
                if (window.chat.Text.Contains("Added peer") || !window.chat.Text.Contains(": hello") ||
                    !window.activity.Text.Contains("Added peer") || window.activity.Text.Contains(": hello"))
                    throw new InvalidOperationException("Chat and activity were not separated.");
                window.ShowEndpointForOlderPeer();
                if (window.localEndpoint != "127.0.0.1:5000" || !window.copyEndpoint.Enabled)
                    throw new InvalidOperationException("Older bootstrap endpoint was not displayed.");
                window.localIp.Text = "192.168.1.42";
                window.ShowEndpointForOlderPeer();
                if (window.localEndpoint != "192.168.1.42:5000")
                    throw new InvalidOperationException("Explicit LAN endpoint was not displayed.");
                var local = FreePort();
                if (LocalEndpoint("192.168.1.42", "5001") != "192.168.1.42:5001")
                    throw new InvalidOperationException("LAN endpoint formatting failed.");
                using (var original = new PeerProcess(executable, JoinArguments(local.ToString(), "", ""))) {
                    Expect(original, "Started as the first peer");
                    Expect(original, "Local endpoint: 127.0.0.1:" + local);
                    using (var joining = new PeerProcess(executable, JoinArguments(FreePort().ToString(), "127.0.0.1:" + local, ""))) {
                        Expect(joining, "Joined as peer");
                        joining.Send("/peers");
                        Expect(joining, "(UDP port " + local + ") IPv4 127.0.0.1");
                        joining.Send("GUI transport check café");
                        Expect(original, "GUI transport check café");
                        original.Send("GUI reply");
                        Expect(joining, "GUI reply");
                        original.Send("/peers");
                        var listing = Expect(original, " IPv4 127.0.0.1");
                        var member = PeerLine.Match(listing).Groups[1].Value;
                        original.Send("/group create lab");
                        original.Send("/group add lab " + member);
                        original.Send("/groups");
                        window.UpdateBrowsers(Expect(original, "Group lab: "));
                        if (!window.groupList.Items.ContainsKey("lab") ||
                            window.groupList.Items["lab"].SubItems[1].Text != "1")
                            throw new InvalidOperationException("Group membership was not shown in the GUI.");
                        window.chatTargets.SelectedIndex = window.chatTargets.Items.IndexOf("# lab");
                        if (window.composeGroup != "lab") throw new InvalidOperationException("Selecting a chat group did not target it.");
                        original.Send("/g " + window.composeGroup + " GUI group check");
                        window.ClearGroupTarget();
                        if (window.chatTargets.SelectedIndex != 0 || window.composeGroup != null)
                            throw new InvalidOperationException("Everyone selection did not reset the group target.");
                        Expect(joining, "[lab] GUI group check");
                    }
                    Expect(original, " left");
                }
            }
            Console.WriteLine("GUI smoke test passed: window construction, peer join, peer IPv4 listing, UTF-8 chat both ways, group membership and delivery, and graceful disconnect.");
        }
    }
}
