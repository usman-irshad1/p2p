# Instructions to Use

Follow this guide to build and run the Windows C++ peer. See the [project README](../Readme.md) for the protocol, implementation, and dependencies.

## Build and launch the GUI

Open Windows PowerShell with Git and a MinGW-w64 C++17 compiler installed.

```powershell
Set-Location $env:USERPROFILE
git clone https://github.com/usman-irshad1/p2p.git peer-pressure
Set-Location .\peer-pressure
```

From the repository root in Windows PowerShell, build with a MinGW-w64 compiler that supports C++17, then launch Peer Pressure:

```powershell
.\cpp\build.ps1
powershell.exe -NoProfile -STA -File .\cpp\run_gui.ps1
```

If the build reports missing C++17 headers, pass the full path to a compatible compiler, for example `.\cpp\build.ps1 -Compiler 'C:\Strawberry\c\bin\g++.exe'`. Rebuild after closing any running copy of the peer executable.

### Start or join a GUI network

- To start a group, choose a **Local UDP port**, leave **Entry peer IPv4:port** empty, and click **Start / Join**.
- To test locally, launch a second window with the same command. Use local port `5001` and entry endpoint `127.0.0.1:5000` if your first window is listening on port `5000`. Each additional window needs a different local port.
- The **Connection** panel displays your own IPv4 address and port under **Local endpoint**. Use **Copy local endpoint** to share it. If it shows a loopback address, use the **LAN test** sidebar to select a reachable LAN address.
- To leave, click **Disconnect** or close the window.

![A local peer joins on port 5001 through port 5000](images/gui/connect.png)

![The first peer lists the joining peer with its IPv4 address and UDP port](images/gui/peer-list.png)

#### Join through any running peer in the GUI

Use the IPv4 address and UDP port of any active member. The original peer can leave while the other peers continue to accept joiners. [Find and share an entry endpoint](JOIN_EXISTING_PEER.md)

![A third peer joins through port 5001 and discovers the other peers](images/gui/join-through-peer.png)

![Activity log for another peer joining through port 5001](images/gui/late-join.png)

### GUI chat and file sharing

- **Network-wide chat.** Type a message and press Enter or click **Send**. The **Chat** tab shows sent and received messages. Connection notices, file updates, and errors appear in **Activity**.
- **Direct message.** Open **Peers**, select a recipient, and click **Message selected peer**.

![A peer sends a message to Everyone](images/gui/broadcast-sent.png)

![Another peer receives the broadcast in Chat](images/gui/broadcast-received.png)

#### Send messages to a named GUI group

Open **Groups → New group**, name the group, and select recipients. Open **Chat** and select a group under **Chat with** to address the composer to that group. Select **Everyone** to return to network-wide chat. Use **Edit members** and **Delete** on the **Groups** tab to manage your lists.

![Group_Testing is listed with two recipients](images/gui/groups-list.png)

![Group editor with two selected recipients and one unchecked peer](images/gui/group-members.png)

![A selected peer sees the Group_Testing message](images/gui/group-received.png)

#### Share and download a file in the GUI

Click **Share file** and pick a file to index. On another peer, open **Files**, refresh if needed, select the file, and click **Download selected file**. Choose a new destination filename. The activity panel reports when the peer verifies the completed file.

![The Share file dialog with a local presentation selected](images/gui/choose-file.png)

![The Files tab lists the presentation, its size, and its chunk count](images/gui/file-catalog.png)

![The receiving peer chooses a download destination](images/gui/save-file.png)

![Activity shows chunk owners and the download request](images/gui/download-request.png)

![Activity confirms the downloaded presentation was verified](images/gui/verified-download.png)

![The Download by ID dialog accepts the full file ID](images/gui/download-by-id.png)

![The save dialog for a download requested by ID](images/gui/save-by-id.png)

![Activity records the second download request](images/gui/second-request.png)

![Activity confirms the second downloaded file was verified](images/gui/verified-by-id.png)

### Test the GUI across computers

Open the **LAN test** sidebar on each computer. Select the IPv4 address of the adapter on the shared LAN. Start the first peer with the entry field empty, then use **Copy my endpoint** and share the address with the joining computers. They paste it into **Entry peer IPv4:port** and click **Start / Join LAN**.

Click **Send LAN test message** on each computer and confirm the message appears on the others. You can then share and download a file over the same connection.

![The manual LAN test sidebar with the Wi-Fi adapter selected](images/gui/lan-test.png)

## Quick start

### Build

Install Git and a Windows MinGW-w64 compiler with C++17 support. In the commands below, replace the example compiler path with the full path to your compatible `g++.exe` if it differs. Open PowerShell and run:

```powershell
Set-Location -LiteralPath $env:USERPROFILE
git clone https://github.com/usman-irshad1/p2p.git
Set-Location -LiteralPath '.\p2p\cpp'
$compiler = 'C:\Strawberry\c\bin\g++.exe'
.\build.ps1 -Compiler $compiler
if ($?) { .\build\p2p_peer.exe --selftest }
```

`$env:USERPROFILE` points to your own Windows profile, regardless of your username. If you already cloned the repository or saved it elsewhere, skip the clone and use `Set-Location -LiteralPath 'D:\Projects\p2p\cpp'` with your actual checkout path. Run the build and test commands from that `cpp` folder.

The build uses the first `g++` on PATH. If compilation reports a missing `string_view` or `filesystem` header, select a newer MinGW-w64 compiler with C++17 library support. The example below uses the tested Strawberry Perl compiler path. Replace it with the full path to your compatible `g++.exe`. After a failed build, an executable from an earlier build may still be present. Run the self-test only after the build prints `Built`.

```powershell
.\build.ps1 -Compiler 'C:\Strawberry\c\bin\g++.exe'
.\build\p2p_peer.exe --selftest
```

The output is `cpp\build\p2p_peer.exe`. If PowerShell blocks a script under the current execution policy, run that script in a new PowerShell process with a process-only policy, for example `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\build.ps1`.

### Start four peers

In each new PowerShell window, enter the C++ folder before running a peer command.

```powershell
Set-Location -LiteralPath (Join-Path $env:USERPROFILE 'p2p\cpp')
```

If you cloned elsewhere, use the full path to your checkout's `cpp` folder.

Start the bootstrap in terminal 1. Run one join command in each remaining terminal.

| Terminal | Command |
| --- | --- |
| 1 | `.\build\p2p_peer.exe 5000` |
| 2 | `.\build\p2p_peer.exe 5001 127.0.0.1:5000` |
| 3 | `.\build\p2p_peer.exe 5002 127.0.0.1:5000` |
| 4 | `.\build\p2p_peer.exe 5003 127.0.0.1:5000` |

![Bootstrap starts on port 5000 and discovers the three joiners](images/bootstrap-chat.png)

### Join through any running peer

[Find an existing peer's IP and port and test the join](JOIN_EXISTING_PEER.md).

If you know the IPv4 address and UDP port of any peer that has already joined the group, use that peer as your entry point. For example, enter this from the C++ folder to join via the peer on port 5001.

```powershell
.\build\p2p_peer.exe 5004 127.0.0.1:5001
```

For a LAN group, replace `127.0.0.1:5001` with the reachable address and UDP port of the peer you know. If you need to set your advertised address, append `--ip YOUR_LOCAL_IPV4`. The contacted peer sends the peer list so you can communicate with the rest of the group. To join a different group from the same computer, start a separate instance on a free local port or quit the existing instance first.

### Send a group message

In the running peer on port 5003, type the message and press Enter.

```text
Hello everyone
```

![Peer on port 5003 sends the group message](images/peer-5003-send.png)

<details>
<summary>Compare the group message in the receiving terminals</summary>

![Peer on port 5001 receives the message](images/peer-5001-chat.png)

![Peer on port 5002 receives the message](images/peer-5002-chat.png)

![Peer on port 5002 still displays the same group message](images/peer-5002-chat-followup.png)

</details>

### List peers and send a direct message

In the sender's peer terminal, list the active peer IDs.

```text
/peers
```

![The sender lists three active peers and their IDs](images/peer-list.png)

Replace `PEER_ID` with the recipient's current ID from the list.

```text
/msg PEER_ID Hello
```

![The sender enters a direct message using the bootstrap peer ID](images/direct-message-sent.png)

![The recipient sees the message with the private label](images/direct-message-received.png)

Direct messages travel as plaintext over UDP. Enter `/quit` when you want a peer to leave and close.

### Send messages to a named group

Run these commands inside the peer terminal. Use `/peers` to find the current IDs and replace `PEER_ID_1` and `PEER_ID_2` with real numbers.

```text
/group create lab-team
/group add lab-team PEER_ID_1
/group add lab-team PEER_ID_2
/groups
/g lab-team Are we ready to test?
/group remove lab-team PEER_ID_1
/group delete lab-team
```

The selected peers see `[lab-team] Are we ready to test?`. Groups are recipient lists managed by the sender and kept in memory for the current session. Recipients can make their own lists to reply to the same peers. Departed peers are removed from the lists. Group messages use regular reliable chat packets and travel as plaintext.

## Share and verify a file

### Check the starting catalog

Enter `/files` in a peer terminal. A fresh session reports an empty catalog until a file is indexed.

![The peer shows an empty file catalog](images/empty-file-catalog.png)

### Index a file

With at least three peers running, pick a file of at least 2 MiB to see placement across several chunks. Replace the example path with your file's full path and enter the command in one peer.

```text
/index "C:\path\to\sample.bin"
```

![The sharing peer indexes the PowerPoint into 22 chunks](images/file-indexing.png)

### Find the file ID on another peer

In a different peer, enter `/files`. Wait for the catalog update if needed, then copy the full hexadecimal file ID.

![The receiving peer lists the file ID and chunk owners](images/chunk-replica-catalog.png)

### Download the file

In that same peer, replace `FILE_ID_HEX` with the copied ID. The output can be a filename or a full path ending in a filename. Choose a new filename to keep the original.

```text
/download FILE_ID_HEX "received.bin"
```

A folder-only destination causes the save error shown below. The retry uses a complete path and prints `Downloaded and verified file`.

![The terminal shows the folder-only error and the successful retry with a filename](images/download-verified-terminal.png)

![File Explorer shows the received PowerPoint alongside the original](images/downloaded-file-explorer.png)

### Compare file hashes

In PowerShell, run the following with the actual paths to the original and received files. Both SHA-256 hashes should match.

```powershell
Get-FileHash -Algorithm SHA256 'C:\path\to\sample.bin'
Get-FileHash -Algorithm SHA256 '.\received.bin'
```

The peer stores shared chunks under `peer_chunks\<port>` relative to its working directory by default. Set `$env:P2P_STORE_DIR` before starting the executable to choose a different storage root.

## Run across computers on a LAN

### Manual four-computer LAN walkthrough

On each Windows computer, run `ipconfig` and find **IPv4 Address** under the connected Wi-Fi or Ethernet adapter. Use the same LAN on all four computers. Replace the example IPs below with the current addresses. Every joiner uses computer 1's IP and port in its bootstrap argument.

Build the executable on each computer and run the matching command from its `cpp` folder. Start computer 1 first. If Windows Firewall blocks incoming traffic, allow the peer on the network in use or ask the computer's administrator to permit inbound UDP on that computer's selected port.

```powershell
# Computer 1
.\build\p2p_peer.exe 5000 --ip 192.168.18.127

# Computer 2
.\build\p2p_peer.exe 5001 192.168.18.127:5000 --ip 192.168.18.145

# Computer 3
.\build\p2p_peer.exe 5002 192.168.18.127:5000 --ip 192.168.18.146

# Computer 4
.\build\p2p_peer.exe 5003 192.168.18.127:5000 --ip 192.168.18.147
```

1. **Check membership and chat.** Enter `/peers` in each running peer and confirm it lists the other three. Type a different group message from each computer and check that all three recipients see it.
2. **Share files.** On each peer, run `/index "C:\path\to\file1.bin"` and `/index "C:\path\to\file2.bin"` with two distinct files of at least 2 MiB each. Run `/files` on another peer to see the catalog and chunk owners.
3. **Download.** Copy the full file ID and enter `/download FILE_ID_HEX "received.bin"` in another peer. Wait for `Downloaded and verified file`.
4. **Check failover.** Choose a sufficiently large replicated file. Start a new download with a different output filename, then stop one peer that is serving chunks while the download is still active. Close its window to simulate an abrupt exit, or enter `/quit` to test a graceful departure. If the download finishes before the source stops, repeat with a larger file. Check that the download finishes while another copy of each needed chunk remains available.
5. **Verify the result.** Run `Get-FileHash -Algorithm SHA256 'C:\path\to\original.bin'` on the source computer and `Get-FileHash -Algorithm SHA256 '.\received.bin'` on the receiving computer, using the actual paths and filenames. The hashes should match.

### Automated four-computer LAN test

Connect the four computers to the same LAN. On each computer, run:

```powershell
ipconfig
```

Find **IPv4 Address** under the connected Wi-Fi or Ethernet adapter. Substitute each computer's address for its example `-IP`. In all three join commands, replace the example `-Bootstrap` address with computer 1's IPv4 address. Allow inbound UDP on port 5000.

After building, run one command per computer from its `cpp` folder. Start computer 1 first.

```powershell
# Computer 1
..\tester\run_lan_test.ps1 -Role bootstrap -Name peer1 -IP 192.168.1.10 -Port 5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 2
..\tester\run_lan_test.ps1 -Role peer -Name peer2 -IP 192.168.1.11 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 3
..\tester\run_lan_test.ps1 -Role peer -Name peer3 -IP 192.168.1.12 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles

# Computer 4
..\tester\run_lan_test.ps1 -Role peer -Name peer4 -IP 192.168.1.13 -Port 5000 -Bootstrap 192.168.1.10:5000 -ExpectedPeers 4 -TestId cpp-lan -CheckFiles
```

Look for `C++ LAN FILE TEST PASSED` on all four computers. Omit `-CheckFiles` on all four for a chat-only run.

## Verification

See the [tester guide](../tester/README.md) for coverage and run commands.

Run these from `cpp` after building.

```powershell
.\build\p2p_peer.exe --selftest
..\tester\test_local.ps1
..\tester\test_faults.ps1
```

| Check | Coverage |
| --- | --- |
| Executable self-test | Peer routing, duplicate IDs, and exact ACK handling |
| Local integration | Chat and SHA-256-verified file transfer with three C++ peers |
| Fault integration | Retries, BUSY replies, corrupt chunks, source crashes, replica repair, and late joining |

To demonstrate failover manually, run four peers and stop a peer serving chunks during an active download. Confirm that the download finishes and the SHA-256 matches the original.

Set `$env:P2P_TEST_TRACE = '1'` before launching a peer to enable diagnostic output.

The fault suite also checks private-message isolation after ACK loss, two replicas per chunk, catalog recovery, and a late peer downloading an existing file. A complete run ends with `C++ FAULT TESTS PASSED`.

For a manual direct-message check, get the recipient's ID with `/peers` and send `/msg PEER_ID Hello`. Verify the intended recipient sees the message once and the other peers do not display it.

### Manual feature checks

Start the four localhost peers from the quick start. Use a fresh storage directory for each test run so old replicas cannot affect the result.

| Feature | What to do | Expected result |
| --- | --- | --- |
| Membership and ordered chat | Send three numbered lines from one peer, then send a reply from another. | Each recipient sees the numbered lines once and in order. |
| Distributed storage | Index a file of at least 2 MiB. Run `/files` after replication settles. | Other peers learn the file ID. The integration suite checks two stored copies per chunk and distributed ownership. |
| Download and integrity | Run `/download FILE_ID_HEX "received.bin"` on another peer. Compare the source and destination SHA-256 hashes. | The hashes match. In PowerShell use `Get-FileHash`; on Linux use `sha256sum`. |
| Late join | With the file already shared, start a fifth peer on port 5004 using the original bootstrap address. Run `/files` and download from the new peer. | The new peer discovers the existing catalog and retrieves a verified copy. |
| Graceful exit and crash | Exit one peer normally. In a separate run, terminate a peer serving chunks during a download. | The group removes the departed peer. The download can switch sources when a valid replica remains. Use the automated fault scenario to reliably time the crash. |
