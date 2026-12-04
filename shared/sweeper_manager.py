#!/usr/bin/env python3
"""sweeper.py (manager edition) — monitor candidates -> alerts-outbox.

The pipeline (same system as the assistant's lane, approved 2026-12-04):
  monitor scan -> candidates (>=30% drops) in meta/monitor-status.json
  -> THIS sweeper: new candidates go to meta/alerts-outbox.json
  -> live verification (assistant's browser leg, ProxyArab):
     main buy box, NEW product only, single-offer rule, live screenshot
  -> confirmed offers publish to the offers channel IMMEDIATELY,
     no manual review in between. 24h dedupe: same ASIN + same live
     price already published <24h ago -> not published again.

This script only builds the outbox. It keeps a state file
(sweeper-state.json) of handled keys "run_at|ASIN" so a candidate is
handed over exactly once per scan; entries leave the outbox when a
newer monitor run supersedes them (the outbox always mirrors the
latest run's unhandled candidates).

Setup: same folder layout as distributor_manager.py (./repo clone of
market-notes, git push access for the clone). Cron every 30 min.
Quiet ("SWEEPER: nothing new") when there is nothing to hand over.
"""
import json
import os
import subprocess
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(HERE, "repo")
STATE = os.path.join(HERE, "sweeper-state.json")
STATUS = os.path.join(REPO, "meta", "monitor-status.json")
OUTBOX = os.path.join(REPO, "meta", "alerts-outbox.json")


def sh(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def main():
    st = {"handled": {}}
    if os.path.exists(STATE):
        st = json.load(open(STATE))
    os.chdir(REPO)
    sh(["git", "pull", "--rebase", "-q", "origin", "main"])
    if not os.path.exists(STATUS):
        print("SWEEPER SKIP: no monitor status yet")
        return 0
    status = json.load(open(STATUS))
    run_at = status.get("run_at")
    candidates = status.get("candidates", [])
    new_items = []
    for c in candidates:
        key = f"{run_at}|{c['asin']}"
        if key in st["handled"]:
            continue
        st["handled"][key] = {"at": datetime.now(timezone.utc).isoformat(),
                              "price": c["price"]}
        new_items.append({"asin": c["asin"], "name": c.get("name", ""),
                          "baseline": c["baseline"], "price": c["price"],
                          "drop_pct": c["drop_pct"], "run_at": run_at,
                          "status": "pending_verify"})
    # outbox mirrors the latest run's candidates not yet handed over
    # before this run + this run's new ones; older runs are superseded.
    outbox = {"updated_at": datetime.now(timezone.utc).isoformat(),
              "items": new_items}
    if os.path.exists(OUTBOX):
        old = json.load(open(OUTBOX))
        keep = [i for i in old.get("items", [])
                if i["run_at"] == run_at and i not in new_items]
        outbox["items"] = keep + new_items
    json.dump(outbox, open(OUTBOX, "w"), indent=2, ensure_ascii=False)
    json.dump(st, open(STATE, "w"))
    sh(["git", "add", "meta/alerts-outbox.json"])
    dirty = sh(["git", "status", "--porcelain"]).stdout.strip()
    if dirty:
        c = sh(["git", "commit", "-q", "-m",
                f"sweeper: outbox {len(outbox['items'])} pending [skip ci]"])
        if c.returncode == 0:
            p = sh(["git", "push", "-q", "origin", "main"])
            if p.returncode != 0:
                sh(["git", "pull", "--rebase", "-q", "origin", "main"])
                sh(["git", "push", "-q", "origin", "main"])
    if new_items:
        print(f"SWEEPER: {len(new_items)} new candidates -> outbox "
              f"({len(outbox['items'])} pending total)")
    else:
        print("SWEEPER: nothing new")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
