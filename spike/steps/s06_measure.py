"""Step 6: measure how long the stack takes to start and how much memory it uses.

Answers spike question 10.

    python steps/s06_measure.py start     from a stopped stack: start it, set it up, start Debezium
    python steps/s06_measure.py memory    memory of the running stack, and of everything in Docker
    python steps/s06_measure.py images    tag, digest and size of every image in compose.yaml

`start` replaces the first three commands of the README (compose up, s01_setup, Debezium).
"""

from __future__ import annotations

import re
import subprocess
import sys
import time
from pathlib import Path

from common import heading

SPIKE_DIR = Path(__file__).resolve().parent.parent
UNITS = {"B": 1 / 1024**2, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}


def run(*args: str, check: bool = True) -> str:
    result = subprocess.run(list(args), cwd=SPIKE_DIR, capture_output=True, text=True, encoding="utf-8")
    if check and result.returncode != 0:
        raise SystemExit(f"{' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip()


def compose(*args: str, check: bool = True) -> str:
    return run("docker", "compose", "--profile", "capture", *args, check=check)


def mebibytes(usage: str) -> float:
    """'930.1MiB / 15.41GiB' -> 930.1"""
    match = re.match(r"([\d.]+)(\w+)", usage)
    assert match is not None, usage
    return float(match.group(1)) * UNITS[match.group(2)]


def measure_start() -> None:
    if compose("ps", "-q"):
        raise SystemExit("the stack is running. Stop it first: docker compose --profile capture down -v")
    heading("start, from a stopped stack with the images already pulled")
    t0 = time.monotonic()
    run("docker", "compose", "up", "-d", "--wait")
    t1 = time.monotonic()
    setup = subprocess.run([sys.executable, str(SPIKE_DIR / "steps" / "s01_setup.py")], cwd=SPIKE_DIR)
    if setup.returncode != 0:
        raise SystemExit("s01_setup.py failed")
    t2 = time.monotonic()
    compose("up", "-d", "debezium")
    while "Starting streaming" not in compose("logs", "debezium"):  # measuring, so watching the log is the point
        if time.monotonic() - t2 > 180:
            raise SystemExit("Debezium did not start streaming within 180 s")
        time.sleep(0.5)
    t3 = time.monotonic()
    heading("start times")
    print(f"docker compose up -d --wait (six services healthy): {t1 - t0:.1f} s")
    print(f"s01_setup.py (roles, schema, slot, topics, warehouse, first rows): {t2 - t1:.1f} s")
    print(f"Debezium Server, from start to streaming: {t3 - t2:.1f} s")
    print(f"total, from nothing to a capturing stack: {t3 - t0:.1f} s")


def measure_memory() -> None:
    ids = compose("ps", "-q").split()
    if not ids:
        raise SystemExit("the stack is not running")
    heading("memory of the spike's containers")
    total = 0.0
    for line in sorted(run("docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *ids).splitlines()):
        name, usage = line.split("\t")
        total += mebibytes(usage)
        print(f"{name:<36} {usage.split(' / ')[0]}")
    print(f"{'spike stack total':<36} {total:.0f} MiB")

    heading("everything running in Docker on this machine")
    usages = run("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}").splitlines()
    limit = int(run("docker", "info", "--format", "{{.MemTotal}}")) / 1024**2
    print(f"{len(usages)} containers use {sum(mebibytes(u) for u in usages):.0f} MiB of the {limit:.0f} MiB given to Docker")


def list_images() -> None:
    heading("images in compose.yaml")
    for image in sorted(set(compose("config", "--images").split())):
        digest, size = run("docker", "image", "inspect", image, "--format", "{{index .RepoDigests 0}} {{.Size}}").split()
        print(f"{image:<44} {digest.split('@')[1][:19]}  {int(size) / 1e6:.0f} MB")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "start":
        measure_start()
    elif mode == "memory":
        measure_memory()
    elif mode == "images":
        list_images()
    else:
        raise SystemExit(__doc__)
