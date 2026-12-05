"""Measure the native profile example on a Linux runner with a warm page cache."""

import statistics
import subprocess
import sys
import time
from pathlib import Path


def sample(executable):
    start = time.perf_counter_ns()
    with subprocess.Popen(
        [executable, "--hold"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as process:
        line = process.stdout.readline()
        elapsed = (time.perf_counter_ns() - start) / 1_000_000
        if not line.startswith("ready at revision "):
            raise RuntimeError(f"unexpected readiness output: {line!r}")

        totals = Path(f"/proc/{process.pid}/smaps_rollup").read_text()
        measured = {}
        for line in totals.splitlines():
            key, _, value = line.partition(":")
            if key in {"Rss", "Pss"}:
                measured[key] = int(value.split()[0])
        process.communicate(input="\n", timeout=5)
        if process.returncode:
            raise RuntimeError(f"profile returned {process.returncode}")
    return elapsed, measured["Rss"], measured["Pss"]


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: profile_sample.py <lean executable> <expanded executable>")
    print("| Profile | Binary bytes | Ready median (ms) | RSS median (KiB) | PSS median (KiB) |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for profile, file in zip(("Lean", "Expanded"), sys.argv[1:]):
        executable = Path(file).resolve(strict=True)
        sample(executable)
        latency, rss, pss = zip(*(sample(executable) for _ in range(30)))
        print(f"| {profile} | {executable.stat().st_size} | {statistics.median(latency):.3f} | "
              f"{statistics.median(rss):.0f} | {statistics.median(pss):.0f} |")


if __name__ == "__main__":
    main()
