# Join through an existing peer

A new peer can join through any reachable peer already in the group. Ask that person for their IPv4 address and the UDP port shown in their peer terminal.

## Join in Peer Pressure

On a connected computer, use **Copy local endpoint** in Connection or **Copy my endpoint** in LAN test. Share the IPv4 address and UDP port. On the joining computer, enter that endpoint in **Entry peer IPv4:port** and start the peer. See the [desktop connection steps](Instructions%20to%20Use.md#start-or-join-a-gui-network).

## Find the address and port

On the computer with the running peer, open a second PowerShell window and run:

```powershell
ipconfig
```

Use **IPv4 Address** under the connected Wi-Fi or Ethernet adapter. For the port, look in the running peer's terminal for a line such as `Peer is running on port 5001`. If the IPv4 address is `192.168.1.42`, the endpoint to share is `192.168.1.42:5001`.

## Join the group

On the joining computer, run this from the repository's `cpp` folder after building the app:

```powershell
.\build\p2p_peer.exe 5004 192.168.1.42:5001
```

Replace the example endpoint with the one you were given. The first number, `5004`, is a free UDP port on your own computer. Wait for `Joined as peer`, then run `/peers` and try sending a chat message. Both computers need to be reachable over UDP.

## Reproduce the localhost test

Open four PowerShell windows in the `cpp` folder. Run the first three commands in separate windows, in order:

```powershell
.\build\p2p_peer.exe 5000
.\build\p2p_peer.exe 5001 127.0.0.1:5000
.\build\p2p_peer.exe 5002 127.0.0.1:5000
```

After the peers on ports 5001 and 5002 discover each other, enter `/quit` in the original peer on port 5000. In the fourth window, join through port 5001:

```powershell
.\build\p2p_peer.exe 5004 127.0.0.1:5001
```

Send a chat message from port 5004 and check that ports 5001 and 5002 both receive it. This scenario passed in a local test.
