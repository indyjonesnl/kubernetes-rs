#!/usr/bin/env python3
"""Coverage table for every oracle under conformance/oracle/.

Counts come from the committed files only (no Go needed):
  cases        = entries in expected.json
  divergences  = entries in known-divergences.json (pinned, each with a reason)
  non-divergent = cases - divergences (committed fixtures only; the Rust
                  tests are what actually execute and verify them)
"""
import json, os

root = os.path.dirname(os.path.abspath(__file__))
rows = []
for name in sorted(os.listdir(root)):
    d = os.path.join(root, name)
    exp = os.path.join(d, "expected.json")
    if not os.path.isfile(exp):
        continue
    data = json.load(open(exp))
    # An oracle may split cases into named lists ({"labels": [...], ...}).
    cases = sum(len(v) for v in data.values()) if isinstance(data, dict) else len(data)
    kd = os.path.join(d, "known-divergences.json")
    div = len(json.load(open(kd))) if os.path.isfile(kd) else 0
    sha = "?"
    up = os.path.join(d, "UPSTREAM")
    if os.path.isfile(up):
        for line in open(up):
            if line.startswith("commit:"):
                sha = line.split()[1][:12]
    rows.append((name, cases, cases - div, div, sha))

print(f"{'Oracle':<24}{'Cases':>8}{"Non-divergent":>14}{'Divergences':>13}  Upstream")
for n, c, p, dv, sha in rows:
    print(f"{n:<24}{c:>8}{p:>14}{dv:>13}  {sha}")
