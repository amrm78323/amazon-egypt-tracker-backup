#!/usr/bin/env python3
"""Distributor (موزّع) for market-notes — runs every ~15 min.
Adapted from the assistant's distributor for the backup repo.
Two jobs:
1) Heartbeat: write meta/heartbeat.json (time + cycle + last action ONLY)
   in its own small commit. This file is written ONLY by the distributor.
2) Missed-run trigger: if the monitor workflow is overdue (last run_at
   older than 2h15m — its cadence is 90 min), dispatch it manually.
   Same for check.yml (cadence 2h, overdue after 2h45m).
   Dedupe guards: never dispatch while a run is queued/in progress,
   and never twice within 30 minutes.
Setup: put this script in a folder next to a clone of market-notes
at ./repo, `gh` authenticated for amro10011, cron every 15 min.
Prints one summary line; never prints tokens.
"""
import json
import os
import subprocess
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(BASE, "repo")
STATE = os.path.join(BASE, "distributor-state.json")
GH_REPO = "amro10011/market-notes"
MONITOR_WORKFLOW = "monitor.yml"
CHECK_WORKFLOW = "check.yml"
MONITOR_OVERDUE_SECS = 2 * 3600 + 15 * 60
CHECK_OVERDUE_SECS = 2 * 3600 + 45 * 60
MIN_DISPATCH_GAP = 30 * 60


def run(cmd, cwd=None, check=True):
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {p.stderr.strip()[:200]}")
    return p


def load_state():
    if os.path.isfile(STATE):
        return json.load(open(STATE))
    return {"cycle": 0, "last_dispatch_epoch": 0}


def maybe_dispatch(workflow, status_path, status_key, overdue_secs,
                   state_key, state, now_epoch, label):
    """Dispatch `workflow` if the status file's timestamp is overdue."""
    overdue = True
    if os.path.isfile(status_path):
        stamp = json.load(open(status_path)).get(status_key)
        if stamp:
            age = now_epoch - datetime.fromisoformat(stamp).timestamp()
            overdue = age > overdue_secs
    if not overdue:
        return None
    if now_epoch - state.get(state_key, 0) <= MIN_DISPATCH_GAP:
        return None
    runs = run(["gh", "run", "list", "--workflow", workflow,
                "--repo", GH_REPO, "--limit", "5",
                "--json", "status"], check=False).stdout
    active = False
    try:
        active = any(r.get("status") in ("queued", "in_progress")
                     for r in json.loads(runs or "[]"))
    except Exception:
        active = False
    if active:
        return None
    r = run(["gh", "workflow", "run", workflow, "--repo", GH_REPO],
            check=False)
    if r.returncode == 0:
        state[state_key] = now_epoch
        return f"dispatched {label} (overdue)"
    return f"{label} dispatch FAILED"


def main():
    state = load_state()
    state["cycle"] += 1
    now = datetime.now(timezone.utc)
    now_epoch = now.timestamp()
    actions = []

    run(["git", "pull", "--rebase", "-q", "origin", "main"], cwd=REPO)

    a = maybe_dispatch(
        MONITOR_WORKFLOW,
        os.path.join(REPO, "meta", "monitor-status.json"), "run_at",
        MONITOR_OVERDUE_SECS, "last_monitor_dispatch_epoch",
        state, now_epoch, "monitor")
    if a:
        actions.append(a)

    # check.yml has no run_at status file of its own; use the merge
    # commit time of meta/ as its freshness signal is NOT reliable,
    # so check.yml dispatch keys off the last workflow run time instead.
    runs = run(["gh", "run", "list", "--workflow", CHECK_WORKFLOW,
                "--repo", GH_REPO, "--limit", "1",
                "--json", "createdAt,status"], check=False).stdout
    check_overdue = True
    try:
        items = json.loads(runs or "[]")
        if items:
            age = now_epoch - datetime.fromisoformat(
                items[0]["createdAt"].replace("Z", "+00:00")).timestamp()
            check_overdue = age > CHECK_OVERDUE_SECS
    except Exception:
        check_overdue = True
    if check_overdue and now_epoch - state.get(
            "last_check_dispatch_epoch", 0) > MIN_DISPATCH_GAP:
        active = False
        try:
            active = any(r.get("status") in ("queued", "in_progress")
                         for r in json.loads(runs or "[]"))
        except Exception:
            active = False
        if not active:
            r = run(["gh", "workflow", "run", CHECK_WORKFLOW,
                     "--repo", GH_REPO], check=False)
            if r.returncode == 0:
                state["last_check_dispatch_epoch"] = now_epoch
                actions.append("dispatched check (overdue)")
            else:
                actions.append("check dispatch FAILED")

    # --- heartbeat -------------------------------------------------------
    last_action = " + ".join(actions) if actions else "none"
    hb = {"time": now.isoformat(), "cycle": state["cycle"],
          "last_action": last_action}
    hb_path = os.path.join(REPO, "meta", "heartbeat.json")
    with open(hb_path, "w") as f:
        json.dump(hb, f, indent=2)
    run(["git", "add", "meta/heartbeat.json"], cwd=REPO)
    dirty = run(["git", "status", "--porcelain"], cwd=REPO).stdout.strip()
    if dirty:
        run(["git", "commit", "-q", "-m",
             f"heartbeat: cycle {state['cycle']} [skip ci]"], cwd=REPO)
        push = run(["git", "push", "-q", "origin", "main"], cwd=REPO,
                   check=False)
        if push.returncode != 0:  # one rebase + retry on a racing writer
            run(["git", "pull", "--rebase", "-q", "origin", "main"], cwd=REPO)
            run(["git", "push", "-q", "origin", "main"], cwd=REPO)

    with open(STATE, "w") as f:
        json.dump(state, f)
    print(f"distributor: cycle {state['cycle']} done, action: {last_action}")


if __name__ == "__main__":
    main()
