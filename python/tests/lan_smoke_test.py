"""Run one end-to-end LAN/firewall check alongside one peer per computer.

Every participating computer runs this script with the same --test-id and
--expected-peers values, but a unique --name. One computer omits --bootstrap;
the others join through that computer's reachable LAN IPv4 address.
"""

import argparse
import hashlib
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
FILE_MARKER_RE = re.compile(
    r"Chat from peer (\d+) \(sequence \d+\): LANFILE:([\w-]+):([\w-]+):(SOURCE|DONE):([0-9a-f]{64})$"
)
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
    parser.add_argument("--cpp-exe", type=Path, help="Run this C++ peer executable instead of Python")
    parser.add_argument("--check-files", action="store_true", help="Also verify a file transfer from the bootstrap")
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
    if options.cpp_exe:
        options.cpp_exe = options.cpp_exe.resolve()
        if not options.cpp_exe.is_file():
            parser.error("--cpp-exe must name an existing peer executable")
    if options.check_files and options.expected_peers < 3:
        parser.error("--check-files requires at least three peers for replica placement")
    return options


def read_peer_output(peer_process, output_lines):
    for line in peer_process.stdout:
        output_lines.put(line.rstrip("\r\n"))


def start_peer(options, store_directory):
    if options.cpp_exe:
        command = [str(options.cpp_exe)]
    else:
        command = [sys.executable, "-B", "-u", str(PROJECT_DIR / "p2p_file.py")]
    command.append(str(options.port))
    if options.bootstrap:
        command.append(options.bootstrap)
    if options.ip:
        command.extend(("--ip", options.ip))

    environment = os.environ.copy()
    environment["P2P_STORE_DIR"] = str(store_directory)
    environment["PYTHONUNBUFFERED"] = "1"
    environment["PYTHONIOENCODING"] = "utf-8"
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


class FileCheck:
    """Coordinate a generated-file check over the peers' existing chat channel."""

    def __init__(self, options, directory):
        self.options = options
        self.source = not options.bootstrap
        self.input_path = directory / "lan-fixture.bin"
        self.output_path = directory / "lan-download.bin"
        self.complete = set()
        self.source_name = None
        self.index_started = False
        self.verified = False
        self.next_download = 0
        self.download_pending = False
        # Distinct chunks exercise placement and rebuilding, including a short final chunk.
        fixture = b"".join(
            hashlib.shake_256(f"p2p-lan:{options.test_id}:{index}".encode()).digest(size)
            for index, size in enumerate((262144, 262144, 262144, 262144, 173))
        )
        self.digest = hashlib.sha256(fixture).hexdigest()
        if self.source:
            self.input_path.write_bytes(fixture)

    def next_command(self, now):
        if self.source and not self.index_started:
            self.index_started = True
            return f'/index "{self.input_path}"'
        if not self.source and self.source_name and not self.verified:
            if not self.download_pending and now >= self.next_download:
                self.download_pending = True
                return f'/download {self.digest} "{self.output_path}"'
        if self.verified:
            status = "SOURCE" if self.source else "DONE"
            return f"LANFILE:{self.options.test_id}:{self.options.name}:{status}:{self.digest}"
        return None

    def observe(self, line, known_names, now):
        if self.source and f"(file ID {self.digest})" in line:
            self.verified = True
            print(f"PASS: indexed generated fixture with SHA-256 {self.digest}.", flush=True)
        if not self.source and self.download_pending:
            if line.startswith("Download failed:") or line.startswith("Cannot process input:"):
                self.download_pending = False
                self.next_download = now + 3
            elif line.startswith("Downloaded and verified file:") and self.output_path.is_file():
                if hashlib.sha256(self.output_path.read_bytes()).hexdigest() != self.digest:
                    raise OSError("Downloaded fixture SHA-256 did not match")
                self.verified = True
                print(f"PASS: downloaded fixture with SHA-256 {self.digest}.", flush=True)
        match = FILE_MARKER_RE.search(line)
        if not match:
            return False
        _, test_id, name, status, digest = match.groups()
        if test_id == self.options.test_id and digest == self.digest and name in known_names:
            if status == "SOURCE" and self.source_name is None:
                self.source_name = name
                self.next_download = now + 4
            if name not in self.complete:
                self.complete.add(name)
                print(f"PASS: {name} reported fixture {status.lower()}.", flush=True)
        return True

    def passed(self):
        return self.verified and len(self.complete) >= self.options.expected_peers - 1


def run_lan_check(options):
    output_lines = queue.Queue()
    received_names = set()
    marker = f"LANCHK:{options.test_id}:{options.name}"
    send_interval = 2.0
    settle_interval = 6.0
    started = time.monotonic()
    next_send = started
    all_peers_seen_at = None
    file_check_finished_at = None

    with tempfile.TemporaryDirectory(prefix=f"p2p-lan-{options.port}-") as store_directory:
        files = FileCheck(options, Path(store_directory)) if options.check_files else None
        peer_process = start_peer(options, store_directory)
        threading.Thread(
            target=read_peer_output,
            args=(peer_process, output_lines),
            daemon=True,
        ).start()
        implementation = "C++" if options.cpp_exe else "Python"
        print(f"LAN test peer '{options.name}' starting {implementation} on UDP port {options.port}.", flush=True)
        print(f"Shared test ID: {options.test_id}; expecting {options.expected_peers - 1} other machines.", flush=True)
        print("The script sends a small chat marker every two seconds until all peers reply.", flush=True)
        print("It does not change firewall rules.", flush=True)

        try:
            while time.monotonic() - started < options.timeout:
                if peer_process.poll() is not None:
                    print(f"FAIL: peer process exited with code {peer_process.returncode}.", flush=True)
                    return 1

                now = time.monotonic()
                chat_ready = all_peers_seen_at is not None and now - all_peers_seen_at >= settle_interval
                if files and files.passed() and file_check_finished_at is None:
                    file_check_finished_at = now
                if files and file_check_finished_at is not None and now - file_check_finished_at >= settle_interval:
                    print("LAN FILE TEST PASSED: chat and SHA-256-verified fixture transfer.", flush=True)
                    return 0
                if not files and chat_ready:
                    print(
                        f"LAN FIREWALL TEST PASSED: bidirectional UDP/chat verified with "
                        f"{len(received_names)} other peers.",
                        flush=True,
                    )
                    return 0
                if now >= next_send:
                    peer_process.stdin.write(marker + "\n")
                    if files and chat_ready:
                        command = files.next_command(now)
                        if command:
                            peer_process.stdin.write(command + "\n")
                    peer_process.stdin.flush()
                    next_send = now + send_interval

                try:
                    line = output_lines.get(timeout=0.2)
                except queue.Empty:
                    continue

                if files and files.observe(line, received_names, now):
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
            if files:
                print(f"File check status: locally verified={files.verified}; "
                      f"reports from {len(files.complete)} other peers.", flush=True)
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
