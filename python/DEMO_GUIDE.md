# Demo and Submission Checklist

## Localhost demonstration

1. In the project directory, run `python -m unittest discover -s tests -v`.
2. Run `python protocol_design.py` to show packet-format and checksum self-checks.
3. Run `python integration_test.py`. It launches four UDP peers and a fifth late joiner automatically, creates temporary 2.5 MB files, and exercises chat, placement, download, corruption fallback, packet loss, peer failure, and replica repair.
4. Save the final terminal output and `output/integration_metrics.csv` as current evidence. Clearly label the measurements localhost demonstration values.

## Manual interactive demo

Open four terminals in the project directory and start the bootstrap peer followed by three peers:

```powershell
python p2p_file.py 5000
python p2p_file.py 5001 127.0.0.1:5000
python p2p_file.py 5002 127.0.0.1:5000
python p2p_file.py 5003 127.0.0.1:5000
```

Type a chat message at any peer. On each of two peers, index a different file of at least 2 MB using `/index "PATH"`; use `/files` to show IDs and owners. Copy a file ID into a different peer and run `/download FILE_ID_HEX`. Compare the downloaded file hash with the original. Stop one peer during a download to demonstrate failover. Use Ctrl+C for graceful LEAVE.

## Final checklist

- [x] Unit and protocol self-checks pass.
- [x] Four-peer localhost test plus late joiner passes.
- [x] Packet-loss, multi-source, corruption fallback, crash recovery, and replica repair scenarios pass on localhost.
- [x] Three localhost measurement runs and comparison graph are recorded.
- [x] Three-computer LAN smoke test passed (bootstrap plus two peers).
- [ ] Run the LAN smoke test on four separate computers to meet the physical-peer demo target; follow the commands in [Readme.md](Readme.md).
- [ ] Capture current screenshots of successful test output and add them to the evidence PDF.
- [ ] Confirm the instructor’s required report format and export this report to that format if needed.
