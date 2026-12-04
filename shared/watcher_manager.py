#!/usr/bin/env python3
"""Watcher (راصد) for market-notes — read-only health check.
Reads origin/main state (never writes to the repo) and checks two ages:
- distributor heartbeat: alert if older than 35 min (2 missed cycles)
- monitor scan:          alert if run_at older than 2.5 h (cadence 90 min)
Prints "WATCHER OK ..." or one "ALERT: ..." line per problem.
Setup: same folder layout as distributor_manager.py (./repo clone),
cron every 30 min. Alerts go wherever you run it (log / channel).
"""
import json
import subprocess
import sys
import time
from datetime import datetime, timezone

import os
BASE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(BASE, "repo")


def run(cmd, check=True):
    p = subprocess.run(cmd, cwd=REPO, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {p.stderr.strip()[:200]}")
    return p.stdout


def show(path):
    out = run(["git", "show", f"origin/main:{path}"], check=False)
    return json.loads(out) if out.strip() else None


def main():
    run(["git", "fetch", "-q", "origin"])
    now = time.time()
    alerts = []

    hb = show("meta/heartbeat.json")
    if not hb:
        alerts.append("heartbeat file missing")
    else:
        age = now - datetime.fromisoformat(hb["time"]).timestamp()
        if age > 35 * 60:
            alerts.append(f"distributor heartbeat stale: {int(age/60)} min")

    mon = show("meta/monitor-status.json")
    if not mon:
        alerts.append("monitor status file missing")
    else:
        age = now - datetime.fromisoformat(mon["run_at"]).timestamp()
        if age > 2.5 * 3600:
            alerts.append(f"monitor scan stale: {age/3600:.1f} h")

    if alerts:
        for a in alerts:
            print("ALERT:", a)
        sys.exit(2)
    print(f"WATCHER OK at {datetime.now(timezone.utc).isoformat()}")


if __name__ == "__main__":
    main()
