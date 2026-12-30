#!/usr/bin/env python3
"""Summarize top Java and native hot frames from a JFR recording."""

import re
import subprocess
import sys
from collections import Counter


def parse_event(jfr_path: str, event: str, limit: int = 15) -> None:
    out = subprocess.check_output(
        ["jfr", "print", "--events", event, jfr_path], text=True
    )
    blocks = out.split(f"{event} {{")[1:]
    top_leaf: Counter[str] = Counter()
    top_velo: Counter[str] = Counter()

    for block in blocks:
        frames = re.findall(
            r"^\s+([a-zA-Z0-9_.$]+\.[a-zA-Z0-9_$<>]+\([^)]*\))", block, re.M
        )
        if frames:
            top_leaf[frames[0]] += 1
        for frame in frames:
            if frame.startswith("io.velo."):
                top_velo[frame] += 1
                break

    total = len(blocks)
    print(f"\n=== {event}: {total} samples ===")
    if total == 0:
        return
    print("Top leaf frames:")
    for name, count in top_leaf.most_common(limit):
        print(f"  {count:5d} ({count / total * 100:5.1f}%)  {name}")
    if event == "jdk.ExecutionSample" and top_velo:
        print("Top Velo frames (first io.velo.* on stack):")
        for name, count in top_velo.most_common(limit):
            print(f"  {count:5d} ({count / total * 100:5.1f}%)  {name}")


def main() -> int:
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <profile.jfr>", file=sys.stderr)
        return 2
    jfr_path = sys.argv[1]
    parse_event(jfr_path, "jdk.ExecutionSample")
    parse_event(jfr_path, "jdk.NativeMethodSample")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
