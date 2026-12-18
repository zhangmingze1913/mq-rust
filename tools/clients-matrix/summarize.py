#!/usr/bin/env python3
"""Summarize one official-client matrix log into a JSONL row.

Usage: summarize.py CLIENT LOG COUNT EXIT_CODE
"""
import json
import re
import sys

client = sys.argv[1]
log_path = sys.argv[2]
count = int(sys.argv[3])
exit_code = int(sys.argv[4])

row = {
    "client": client,
    "count": count,
    "exit": exit_code,
    "send_ok": None,
    "send_failed": None,
    "send_ms": None,
    "send_tps": None,
    "recv_got": None,
    "recv_unique": None,
    "recv_expected": None,
    "passed": False,
}
with open(log_path, "r", encoding="utf-8", errors="replace") as handle:
    for line in handle:
        match = re.search(
            r"\b(GO|NODE|PYTHON|CSHARP|RUST)_SEND ok=(\d+) failed=(\d+) ms=(\d+) tps=(\d+)",
            line,
        )
        if match:
            row["send_ok"] = int(match.group(2))
            row["send_failed"] = int(match.group(3))
            row["send_ms"] = int(match.group(4))
            row["send_tps"] = int(match.group(5))
        match = re.search(
            r"\b(GO|NODE|PYTHON|CSHARP|RUST)_RECV got=(\d+) unique=(\d+) expected=(\d+)",
            line,
        )
        if match:
            row["recv_got"] = int(match.group(2))
            row["recv_unique"] = int(match.group(3))
            row["recv_expected"] = int(match.group(4))

row["passed"] = (
    exit_code == 0
    and row["send_ok"] == count
    and row["send_failed"] == 0
    and row["recv_got"] == count
    and row["recv_unique"] == count
    and row["recv_expected"] == count
)
print(json.dumps(row, ensure_ascii=False, sort_keys=True))
