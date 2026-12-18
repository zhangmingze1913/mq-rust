#!/usr/bin/env python3
"""Compare two clients-matrix JSONL reports (e.g. mq-rs vs RocketMQ 5.5.1).

Usage: compare.py BASELINE.jsonl CANDIDATE.jsonl
Exits non-zero when a client is missing or send/recv counts differ.
TPS differences are informational (host load varies).
"""
import json
import sys


def load(path):
    rows = {}
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            rows[row["client"]] = row
    return rows


baseline = load(sys.argv[1])
candidate = load(sys.argv[2])
ok = True
print(f"{'client':8} {'base_send':>9} {'cand_send':>9} {'base_recv':>9} "
      f"{'cand_recv':>9} {'base_tps':>9} {'cand_tps':>9} {'result':>7}")
for client in sorted(set(baseline) | set(candidate)):
    b = baseline.get(client)
    c = candidate.get(client)
    if b is None or c is None:
        ok = False
        print(f"{client:8} missing in {'candidate' if c is None else 'baseline'}")
        continue
    same = (
        b.get("send_ok") == c.get("send_ok")
        and b.get("send_failed") == c.get("send_failed")
        and b.get("recv_got") == c.get("recv_got")
        and b.get("recv_unique") == c.get("recv_unique")
        and b.get("recv_expected") == c.get("recv_expected")
        and bool(b.get("exit") == 0) == bool(c.get("exit") == 0)
    )
    ok = ok and same
    print(
        f"{client:8} {str(b.get('send_ok')):>9} {str(c.get('send_ok')):>9} "
        f"{str(b.get('recv_unique')):>9} {str(c.get('recv_unique')):>9} "
        f"{str(b.get('send_tps')):>9} {str(c.get('send_tps')):>9} "
        f"{'MATCH' if same else 'DIFF':>7}"
    )
print("RESULT:", "MATCH" if ok else "DIFF")
sys.exit(0 if ok else 1)
