"""Run one end-to-end LAN/firewall check alongside one peer per computer.

Every participating computer runs this script with the same --test-id and
--expected-peers values, but a unique --name. One computer omits --bootstrap;
the others join through that computer's reachable LAN IPv4 address.
"""

import argparse
import os
import queue
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]
MARKER_RE = re.compile(r"Chat from peer (\d+) \(sequence \d+\): LANCHK:([\w-]+):([\w-]+)")
SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def parse_args(arguments):
    parser = argparse.ArgumentParser(
        description="Check real LAN UDP reachability and P2P chat across computers."
    )
    parser.add_argument("--lan", action="store_true", help="Select LAN test mode")
    parser.add_argument("--port", type=int, required=True, help="This machine's UDP port")
    parser.add_argument("--name", required=True, help="Unique label for this computer, e.g. peer1")
    parser.add_argument("--bootstrap", help="Bootstrap LAN endpoint HOST:PORT; omit on the first machine")
    parser.add_argument("--ip", help="This machine's reachable LAN IPv4 address")
    parser.add_argument("--expected-peers", type=int, default=4, help="Total participants including this one")
    parser.add_argument("--test-id", required=True, help="Same short test label on every machine")
    parser.add_argument("--timeout", type=int, default=120, help="Seconds to wait for all peer markers")
    options = parser.parse_args(arguments)

    for value, label in ((options.name, "--name"), (options.test_id, "--test-id")):
        if not SAFE_NAME_RE.fullmatch(value):
            parser.error(f"{label} may contain only letters, numbers, '_' or '-' (up to 32 characters)")
    if not 2 <= options.expected_peers <= 32:
        parser.error("--expected-peers must be between 2 and 32")
    if not 1 <= options.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if options.bootstrap and ":" not in options.bootstrap:
        parser.error("--bootstrap must be HOST:PORT")
    return options


def read_peer_output(peer_process, output_lines):
    for line in peer_process.stdout:
        output_lines.put(line.rstrip("\r\n"))


def start_peer(options, store_directory):
    command = [sys.executable, "-u", str(PROJECT_DIR / "p2p_file.py"), str(options.port)]
    if options.bootstrap:
        command.append(options.bootstrap)
    if options.ip:
        command.extend(("--ip", options.ip))

    environment = os.environ.copy()
    environment["P2P_STORE_DIR"] = str(store_directory)
    environment["PYTHONUNBUFFERED"] = "1"
    return subprocess.Popen(
        command,
        cwd=PROJECT_DIR,
        env=environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )


def run_lan_check(options):
    output_lines = queue.Queue()
    received_names = set()
    marker = f"LANCHK:{options.test_id}:{options.name}"
    send_interval = 2.0
    settle_interval = 6.0
    started = time.monotonic()
    next_send = started
    all_peers_seen_at = None

    with tempfile.TemporaryDirectory(prefix=f"p2p-lan-{options.port}-") as store_directory:
        peer_process = start_peer(options, store_directory)
        threading.Thread(
            target=read_peer_output,
            args=(peer_process, output_lines),
            daemon=True,
        ).start()
        print(f"LAN test peer '{options.name}' starting on UDP port {options.port}.", flush=True)
        print(f"Shared test ID: {options.test_id}; expecting {options.expected_peers - 1} other machines.", flush=True)
        print("The script sends a small chat marker every two seconds until all peers reply.", flush=True)
        print("It does not change firewall rules.", flush=True)

        try:
            while time.monotonic() - started < options.timeout:
                if peer_process.poll() is not None:
                    print(f"FAIL: peer process exited with code {peer_process.returncode}.", flush=True)
                    return 1

                now = time.monotonic()
                if all_peers_seen_at is not None and now - all_peers_seen_at >= settle_interval:
                    print(
                        f"LAN FIREWALL TEST PASSED: bidirectional UDP/chat verified with "
                        f"{len(received_names)} other peers.",
                        flush=True,
                    )
                    return 0
                if now >= next_send:
                    peer_process.stdin.write(marker + "\n")
                    peer_process.stdin.flush()
                    next_send = now + send_interval

                try:
                    line = output_lines.get(timeout=0.2)
                except queue.Empty:
                    continue

                match = MARKER_RE.search(line)
                if not match:
                    print(line, flush=True)
                    continue
                sender_id, test_id, sender_name = match.groups()
                if test_id != options.test_id or sender_name == options.name:
                    continue
                if sender_name not in received_names:
                    received_names.add(sender_name)
                    print(f"PASS: received a test chat from {sender_name} (peer ID {sender_id}).", flush=True)

                if len(received_names) >= options.expected_peers - 1:
                    if all_peers_seen_at is None:
                        all_peers_seen_at = time.monotonic()
                        print(
                            "All peer markers seen; keeping the peer online briefly "
                            "so other machines can finish their checks.",
                            flush=True,
                        )

            missing = options.expected_peers - 1 - len(received_names)
            print(
                f"LAN FIREWALL TEST FAILED: received markers from {len(received_names)} of "
                f"{options.expected_peers - 1} expected peers; {missing} missing.",
                flush=True,
            )
            print("Check that every peer used the same test ID, unique name, correct LAN IP/port, and allows inbound/outbound UDP.", flush=True)
            return 1
        except (BrokenPipeError, OSError) as error:
            print(f"LAN test could not communicate with the peer process: {error}", file=sys.stderr)
            return 1
        except KeyboardInterrupt:
            print("LAN test cancelled.", flush=True)
            return 130
        finally:
            if peer_process.poll() is None:
                peer_process.terminate()
                try:
                    peer_process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    peer_process.kill()
                    peer_process.wait()


def main(arguments=None):
    options = parse_args(arguments if arguments is not None else sys.argv[1:])
    return run_lan_check(options)


if __name__ == "__main__":
    sys.exit(main())
