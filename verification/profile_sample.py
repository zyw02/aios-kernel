"""Measure warmed native examples on a Linux runner."""

import select
import statistics
import subprocess
import sys
import time
from pathlib import Path


def proc_metrics(pid, name, fields):
    values = {}
    for line in Path(f"/proc/{pid}/{name}").read_text().splitlines():
        key, _, value = line.partition(":")
        if key in fields:
            values[key] = int(value.split()[0])
    return tuple(values[key] for key in fields)


def sample(command):
    start = time.perf_counter_ns()
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as process:
        try:
            readable, _, _ = select.select([process.stdout], [], [], 5)
            if not readable:
                raise TimeoutError(f"profile did not become ready: {command}")
            line = process.stdout.readline()
            elapsed = (time.perf_counter_ns() - start) / 1_000_000
            if not line.startswith("ready at revision "):
                raise RuntimeError(f"unexpected readiness output: {line!r}")

            rss, pss = proc_metrics(process.pid, "smaps_rollup", ("Rss", "Pss"))
            threads, rss_high_water = proc_metrics(
                process.pid, "status", ("Threads", "VmHWM")
            )
            process.communicate(input="\n", timeout=5)
            if process.returncode:
                raise RuntimeError(f"profile returned {process.returncode}: {command}")
        finally:
            if process.poll() is None:
                process.kill()
    return elapsed, rss, pss, threads, max(rss, rss_high_water)


def native_profiles(profiles, compact_limit=None):
    print("| Profile | Binary bytes | Ready median (ms) | RSS median (KiB) | PSS median (KiB) | RSS peak through ready (KiB) |")
    print("| --- | ---: | ---: | ---: | ---: | ---: |")
    for profile, file in profiles:
        executable = Path(file).resolve(strict=True)
        command = [executable, "--hold"]
        sample(command)
        latency, rss, pss, _, rss_high_water = zip(*(sample(command) for _ in range(30)))
        binary_bytes = executable.stat().st_size
        peak_kib = max(rss_high_water)
        print(
            f"| {profile} | {binary_bytes} | {statistics.median(latency):.3f} | "
            f"{statistics.median(rss):.0f} | {statistics.median(pss):.0f} | {peak_kib} |"
        )
        if profile == "Compact" and compact_limit is not None:
            if max(binary_bytes, peak_kib * 1024) >= compact_limit:
                raise SystemExit(f"Compact binary and startup RSS must each be below {compact_limit} bytes")


def task_scheduling(file):
    executable = Path(file).resolve(strict=True)
    count = 32
    modes = {"dedicated": count + 1, "shared": 1}
    samples = {mode: [] for mode in modes}
    for mode in modes:
        sample([executable, mode, str(count)])
    for _ in range(15):
        for mode in modes:
            samples[mode].append(sample([executable, mode, str(count)]))

    print(f"\n### {count} managed tasks waiting for cancellation\n")
    print("| Mode | Process threads | Ready median (ms) | RSS median (KiB) | PSS median (KiB) |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for mode, expected in modes.items():
        latency, rss, pss, threads, _ = zip(*samples[mode])
        if set(threads) != {expected}:
            raise RuntimeError(f"{mode} mode has unexpected process thread counts: {threads}")
        print(f"| {mode.capitalize()} | {expected} | {statistics.median(latency):.3f} | "
              f"{statistics.median(rss):.0f} | {statistics.median(pss):.0f} |")


def main():
    if len(sys.argv) != 3:
        raise SystemExit(
            "usage: profile_sample.py <lean executable> <expanded executable>\n"
            "       profile_sample.py --reference-profiles <bundle directory>\n"
            "       profile_sample.py --task-scheduling <executable>"
        )
    if sys.argv[1] == "--task-scheduling":
        task_scheduling(sys.argv[2])
    elif sys.argv[1] == "--reference-profiles":
        bundle = Path(sys.argv[2])
        native_profiles(
            [(name.capitalize(), bundle / name) for name in ("compact", "standard", "enhanced")],
            compact_limit=10_000_000,
        )
    else:
        native_profiles(zip(("Lean", "Expanded"), sys.argv[1:]))


if __name__ == "__main__":
    main()
