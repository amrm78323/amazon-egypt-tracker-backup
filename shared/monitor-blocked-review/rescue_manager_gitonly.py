#!/usr/bin/env python3
"""rescue.py (manager edition) — GIT-ONLY version, for review (NOT applied yet).

Rescue layer for market-notes: re-scan the Actions monitor's BLOCKED
items through the warm Scrapling session on tracker-vps, merge recovered
results into meta/monitor-status.json and push. Blocked items that stay
blocked are carried over to the next rescue (union, never dropped).

CHANGE vs the gh version (2026-12-04, manager msg 2015 — token-less):
- The blocked list is NO LONGER fetched from the monitor-results
  artifact (that needed `gh run download` + an API token).
- Instead the monitor workflow itself writes meta/monitor-blocked.json
  ({"run_id", "run_at", "blocked": [ASIN, ...]}) in the same commit as
  meta/monitor-status.json, and this script reads it from the git clone
  after `git pull` — exactly like the heartbeat. No gh, no token.
- Because the script now only sees the blocked subset (not the full
  results), status counts/candidates are adjusted by DELTA, never
  recomputed from the subset. rescue-last-full-results.json therefore
  holds the blocked subset only (same shape as before).

SETUP (adjust the two constants below if your route differs):
- Run this script on a machine with: a clone of market-notes at ./repo,
  ssh access to tracker-vps, and PRODUCTS_ENCRYPTION_KEY in the
  environment (never printed).
- rescue_scan.py must sit in REMOTE_DIR on the server, next to the
  Scrapling venv (this script uploads it every run, so just keep the
  local copy beside this file).
- Cron every 30 min. Quiet ("RESCUE SKIP") when there is no new run.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(HERE, "repo")
STATE = os.path.join(HERE, "rescue-state.json")
CARRYOVER = os.path.join(HERE, "rescue-carryover.json")
MERGED = os.path.join(HERE, "rescue-last-full-results.json")
GH_REPO = "amro10011/market-notes"  # reference only — no API calls now

# --- your lane: manager user, Scrapling --user, worker folder ------
SSH_HOST = "manager@tracker-vps"
SSH = ["ssh", SSH_HOST]
SCP = ["scp"]
REMOTE_DIR = "/home/manager/tracker/scripts"
REMOTE_PY = "python3"
# ---------------------------------------------------------------------

MAX_RESCUE = 800
DROP = 0.30


def sh(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def load_store(repo):
    """Decrypt data/store.json.enc (same openssl call as the workflow)
    and return {asin: (name, baseline)} from the products dict."""
    env = dict(os.environ)
    if "PRODUCTS_ENCRYPTION_KEY" not in env:
        raise RuntimeError("PRODUCTS_ENCRYPTION_KEY not in environment")
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
        plain_path = tf.name
    try:
        r = subprocess.run(
            ["openssl", "enc", "-d", "-aes-256-cbc", "-salt", "-pbkdf2",
             "-iter", "100000", "-a", "-pass", "env:PRODUCTS_ENCRYPTION_KEY",
             "-in", os.path.join(repo, "data", "store.json.enc"),
             "-out", plain_path],
            env=env, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"store decrypt failed: {r.stderr[:200]}")
        store = json.load(open(plain_path, encoding="utf-8"))
    finally:
        os.unlink(plain_path)
    items = {}
    for prod in store.get("products", {}).values():
        m = re.search(r"/dp/([A-Z0-9]{10})", prod.get("amazonUrl") or "")
        if not m or prod.get("baselineEgp") is None:
            continue
        try:
            base = float(prod["baselineEgp"])
        except (TypeError, ValueError):
            continue
        items[m.group(1)] = (prod.get("name") or m.group(1), base)
    return items


def main():
    st = {}
    if os.path.exists(STATE):
        st = json.load(open(STATE))
    os.chdir(REPO)
    sh(["git", "pull", "--rebase", "--autostash", "-q", "origin", "main"])
    status_path = os.path.join(REPO, "meta", "monitor-status.json")
    if not os.path.exists(status_path):
        print("RESCUE SKIP: no monitor status yet")
        return 0
    status = json.load(open(status_path))
    run_at = status.get("run_at")
    if not run_at or st.get("last_rescued_run_at") == run_at:
        print("RESCUE SKIP: no new monitor run")
        return 0
    # GIT-ONLY (2026-12-04, manager msg 2015): the blocked list comes
    # from meta/monitor-blocked.json, written by the monitor workflow
    # itself in the same commit as monitor-status.json. No gh, no token.
    blocked_path = os.path.join(REPO, "meta", "monitor-blocked.json")
    if not os.path.exists(blocked_path):
        print("RESCUE SKIP: no meta/monitor-blocked.json yet "
              "(monitor.yml change not live)")
        return 0
    bl = json.load(open(blocked_path))
    if bl.get("run_at") and bl["run_at"] != run_at:
        print(f"RESCUE SKIP: blocked list is for {bl['run_at']}, "
              f"status is {run_at}")
        return 0
    blocked = list(bl.get("blocked") or [])
    store = load_store(REPO)
    names = {a: v[0] for a, v in store.items()}
    baselines = {a: v[1] for a, v in store.items()}
    # full holds ONLY the blocked items (status from the blocked list);
    # counts/candidates below are adjusted by DELTA, never recomputed
    # from this subset.
    full = {a: {"status": "blocked", "price": None,
                "baseline": baselines[a], "route": "blocked-list"}
            for a in blocked if a in baselines}
    carry = []
    if os.path.exists(CARRYOVER):
        try:
            carry = json.load(open(CARRYOVER)).get("asins", [])
        except (ValueError, KeyError):
            carry = []
    if carry:
        seen = set(blocked)
        for a in carry:
            if a not in seen:
                blocked.append(a)
                seen.add(a)
    for a in blocked:
        if a not in full and a in baselines:
            full[a] = {"status": "blocked", "price": None,
                       "baseline": baselines[a], "route": "carryover"}
    blocked = [a for a in blocked if a in full or a in baselines]
    if not blocked:
        st["last_rescued_run_at"] = run_at
        json.dump(st, open(STATE, "w"))
        print(f"RESCUE DONE: run {run_at} had 0 blocked")
        return 0
    blocked = blocked[:MAX_RESCUE]
    with tempfile.TemporaryDirectory() as td:
        lst = os.path.join(td, "blocked.txt")
        open(lst, "w").write("\n".join(blocked) + "\n")
        sh(SCP + [os.path.join(HERE, "rescue_scan.py"),
                  f"{SSH_HOST}:{REMOTE_DIR}/rescue_scan.py"])
        sh(SCP + [lst, f"{SSH_HOST}:/tmp/rescue-blocked.txt"])
        out = sh(SSH + [f"{REMOTE_PY} {REMOTE_DIR}/rescue_scan.py "
                        "/tmp/rescue-blocked.txt"], timeout=1800)
    if out.returncode != 0:
        print(f"RESCUE FAIL: remote scan rc={out.returncode}: "
              f"{out.stderr[-300:]}")
        return 1
    recovered = 0
    priced_now = 0
    rec_by_status = {}
    reasons = {}
    for ln in out.stdout.splitlines():
        try:
            row = json.loads(ln)
        except ValueError:
            continue
        a = row["asin"]
        if a not in full or full[a]["status"] != "blocked":
            continue
        if row["status"] != "blocked":
            recovered += 1
            rec_by_status[row["status"]] = rec_by_status.get(row["status"], 0) + 1
            full[a] = {"status": row["status"], "price": row["price"],
                       "baseline": full[a]["baseline"], "route": "rescue"}
            if row["status"] == "priced":
                priced_now += 1
        else:
            r = row.get("reason", "unknown")
            reasons[r] = reasons.get(r, 0) + 1
    # Delta adjustment (full is the blocked subset only — never
    # recompute totals from it).
    for s, n in rec_by_status.items():
        key = "out_of_stock" if s == "out_of_stock" else s
        if key in status:
            status[key] = status.get(key, 0) + n
    status["blocked"] = status.get("blocked", 0) - recovered
    status["priced_rate"] = round(
        status.get("priced", 0) / max(status.get("total", 1), 1) * 100, 1)
    # New candidates from rescued items only; keep the scan's own.
    old_c = {c["asin"]: c for c in status.get("candidates", [])}
    for a, e in full.items():
        base = e["baseline"]
        if e["status"] == "priced" and e["price"] is not None \
                and e["price"] <= base * (1 - DROP):
            e["drop_pct"] = round((base - e["price"]) / base * 100, 1)
            old_c[a] = {"asin": a, "name": names.get(a, ""),
                        "baseline": base, "price": e["price"],
                        "drop_pct": e["drop_pct"]}
    candidates = sorted(old_c.values(), key=lambda c: -c["drop_pct"])
    status.update({
        "candidates": candidates,
        "rescue": {"at": datetime.now(timezone.utc).isoformat(),
                   "attempted": len(blocked), "recovered": recovered,
                   "recovered_priced": priced_now,
                   "still_blocked_reasons": reasons},
    })
    json.dump(status, open(status_path, "w"), indent=2, ensure_ascii=False)
    sh(["git", "add", "meta/monitor-status.json"])
    c = sh(["git", "commit", "-q", "-m", "monitor rescue merge [skip ci]"])
    if c.returncode == 0:
        p = sh(["git", "push", "-q", "origin", "main"])
        if p.returncode != 0:
            sh(["git", "pull", "--rebase", "--autostash", "-q", "origin", "main"])
            sh(["git", "push", "-q", "origin", "main"])
    json.dump({"run_at": run_at, "results": full}, open(MERGED, "w"))
    still = sorted(a for a, e in full.items() if e["status"] == "blocked")
    json.dump({"run_at": run_at, "asins": still}, open(CARRYOVER, "w"))
    st["last_rescued_run_at"] = run_at
    json.dump(st, open(STATE, "w"))
    print(f"RESCUE DONE: attempted {len(blocked)}, recovered {recovered} "
          f"({priced_now} priced), priced_rate now {status['priced_rate']}%, "
          f"candidates {len(candidates)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
