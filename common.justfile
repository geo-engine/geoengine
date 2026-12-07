_default:
    @just --list

# Clear the terminal once per `just` invocation, including its modules and nested `just` calls. Does not fail in a CI.
[script("python3")]
_clear:
    import os
    import subprocess
    import sys
    import tempfile
    from typing import NamedTuple

    SHELLS = {"sh", "bash", "dash", "zsh", "ksh", "fish"}


    class Process(NamedTuple):
        parent: int
        command: str
        start: str  # distinguishes a reused PID


    def process(pid: int) -> Process | None:
        """Read `/proc` on Linux, since a `ps` call costs tens of milliseconds; use `ps` elsewhere (macOS)."""
        if sys.platform == "linux":
            try:
                with open(f"/proc/{pid}/stat", encoding="utf-8") as stat_file:
                    stat = stat_file.read()
            except OSError:
                return None
            # the command is in parentheses and may contain spaces; after it come state, ppid, …, starttime (field 22)
            fields = stat[stat.rindex(")") + 2 :].split()
            return Process(int(fields[1]), stat[stat.index("(") + 1 : stat.rindex(")")], fields[19])
        output = subprocess.run(
            ["ps", "-o", "ppid=,lstart=,comm=", "-p", str(pid)], capture_output=True, text=True, check=False
        ).stdout.split(maxsplit=6)  # `lstart` has five words, e.g. `Mon Dec  7 10:00:00 2026`
        if len(output) != 7:
            return None
        return Process(int(output[0]), output[6].strip(), "".join(c for c in "".join(output[1:6]) if c.isalnum()))


    def marker_name(pid: int, start: str) -> str:
        return f"{pid}-{start}"


    def invocation_marker(pid: int) -> str | None:
        """Modules and nested `just` calls (`just` → `sh -c` → `just`) share the outermost `just` reached through shells only."""
        current = process(pid)
        if current is None:
            return None
        marker = marker_name(pid, current.start)
        while current.parent > 1 and (parent := process(current.parent)):
            command = os.path.basename(parent.command).lstrip("-")
            if command == "just":
                marker = marker_name(current.parent, parent.start)
            elif command not in SHELLS:
                break
            current = parent
        return marker


    def remove_stale_markers(markers: str) -> None:
        for marker in os.listdir(markers):
            pid, _, start = marker.partition("-")
            try:
                running = process(int(pid))
                if running is None or running.start != start:
                    os.rmdir(os.path.join(markers, marker))
            except (OSError, ValueError):
                pass  # removed concurrently, or not ours


    try:
        markers = os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir()
        markers = os.path.join(markers, f"geoengine-just-clear-{os.getuid()}")
        os.makedirs(markers, mode=0o700, exist_ok=True)
        remove_stale_markers(markers)
        marker = invocation_marker({{ just_pid() }})
        # `mkdir` is atomic, so parallel recipes (e.g. `just run`) clear only once
        if marker is not None:
            os.mkdir(os.path.join(markers, marker))
        subprocess.run(["clear"], check=False, stderr=subprocess.DEVNULL)
    except (OSError, ValueError):
        pass  # already cleared, or no `ps`/`clear`/runtime dir, e.g. in a CI

# Check if there are uncommitted changes in the git repository. If there are, print an error message and exit with a non-zero status code. Otherwise, print a success message.
[group('ci')]
check-no-changes-in-git-repo:
    #!/usr/bin/env bash
    set -euo pipefail
    # fail if `git status` itself fails (e.g. due to the ownership check), instead of treating its empty output as clean
    changes="$(git status --porcelain)"
    if [ -n "$changes" ]; then
      echo "Error: Uncommitted changes found in git repository."
      echo "$changes"
      exit 1
    else
      echo "No uncommitted changes found in git repository."
    fi

# Wait for a port to be open. If the port is not open, wait for a specified amount of time and check again. Repeat until the port is open.
[arg("port", help="Port to wait for.")]
[arg("sleep", long="sleep", help="Time in seconds to sleep between checks.")]
[group('ci')]
[script("python3")]
wait-for-port port sleep="1.0":
    import socket
    import time
    import sys

    port = int("{{ port }}")
    sleep_time = float("{{ sleep }}")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
      s.settimeout(1)
      while True:
        try:
          s.connect(("localhost", port))
          print(f"Port {port} is open.")
          break
        except (socket.timeout, ConnectionRefusedError, ConnectionAbortedError):
          print(f"Port {port} is not open. Retrying in {sleep_time} seconds...")
          time.sleep(sleep_time)

# Run a command in the current directory and retry it after a linearly growing pause if it fails. Use it for downloads that have no retries of their own.
[arg("backoff", help="Pause in seconds after the first failed attempt, growing linearly with each further one.")]
[arg("command", help="Command and its arguments.")]
[arg("attempts", help="Maximum number of attempts.")]
[group('ci')]
[no-cd]
[positional-arguments]
retry attempts backoff +command:
    #!/usr/bin/env bash
    set -uo pipefail
    attempts="$1"
    backoff="$2"
    shift 2
    for attempt in $(seq 1 "$attempts"); do
      "$@" && exit 0
      if [ "$attempt" -lt "$attempts" ]; then
        pause=$((attempt * backoff))
        echo "Attempt $attempt/$attempts of \`$*\` failed. Retrying in ${pause}s..." >&2
        sleep "$pause"
      fi
    done
    echo "All $attempts attempts of \`$*\` failed." >&2
    exit 1
