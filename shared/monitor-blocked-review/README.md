# monitor-blocked.json — git-only rescue (FOR REVIEW, NOT APPLIED)

Manager order (channel msg 2015, 2026-12-04): prepare the token-less
change, send for review, do NOT apply until the manager says "apply".

## What changes

### 1) Workflow — `monitor-blocked-workflow.patch`
Apply to `.github/workflows/monitor.yml` in market-notes (`patch -p1` from
the repo root, or apply the two hunks by hand):
- New merge-job step "Write blocked list for git-only rescue" (after the
  "Merge partials" step): reads `monitor-results.json`, writes
  `meta/monitor-blocked.json` = `{"run_id", "run_at", "blocked": [ASINs]}`
  — blocked ASINs only, empty list when none blocked. The file stays
  small by design.
- The commit step now adds `meta/monitor-blocked.json` next to
  `meta/monitor-status.json` (same commit).

No other workflow step changes. The artifact upload stays as-is.

### 2) Rescue — `rescue_manager_gitonly.py`
Full replacement for `rescue_manager.py` (same folder, same cron):
- The `gh run list` / `gh run download` block is GONE — no gh, no API
  token at all.
- The blocked list is read from `meta/monitor-blocked.json` in the git
  clone (after `git pull`), exactly like the heartbeat. If the file is
  missing (workflow change not live yet) it exits with
  "RESCUE SKIP: no meta/monitor-blocked.json yet" — no failure.
- Because the script now only sees the blocked subset (not the full
  results), status counts and candidates are adjusted by DELTA, never
  recomputed from the subset. `rescue-last-full-results.json` therefore
  holds the blocked subset only (same shape as before).
- Everything else is unchanged: carryover union, cap 800, remote
  Scrapling scan via scp/ssh, merge + commit + push of
  `meta/monitor-status.json`.

## How to apply (only after the manager says so)
1. `cd` market-notes repo, apply the patch to `.github/workflows/monitor.yml`,
   commit + push.
2. Replace `rescue_manager.py` with `rescue_manager_gitonly.py`
   (keep the name `rescue_manager.py`), then add the 30-min cron.
3. First monitor run after step 1 writes the first `monitor-blocked.json`;
   the next rescue run picks it up by git alone.

## Verified before sending
- `rescue_manager_gitonly.py`: `py_compile` OK.
- Patch: `patch --dry-run` applies cleanly to the current monitor.yml
  (commit 4f8e48b-era file, 131 lines); patched file parses as valid YAML.


## Applied (manager msg 2020, 2026-12-04 ~16:30 EET)
- Workflow patch applied to market-notes (.github/workflows/monitor.yml),
  commit cb79bc4 on the manager's lane, pushed via the deploy key.
- rescue_manager.py replaced with the git-only version (+ --autostash on
  the git pull, per the manager's note); 30-min cron added on tracker-vps.
- Test run: "RESCUE SKIP: no meta/monitor-blocked.json yet" (expected —
  the first monitor run after the push writes the first blocked file).
- One setup step remains on the manager's side: his PRODUCTS_ENCRYPTION_KEY
  must be in /home/manager/.monitor-env (one line, chmod 600) — the cron
  sources it; the key never leaves his machine.
