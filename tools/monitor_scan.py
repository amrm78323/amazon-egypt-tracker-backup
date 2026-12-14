#!/usr/bin/env python3
"""Monitoring-layer worker — runs inside GitHub Actions.
Scans the verified new list's product pages on amazon.eg and compares each
live buy-box price against its recorded baseline (the verified price).
Extraction is BUY-BOX-SCOPED ONLY — the same rule as the local pre-scan
(watch_prescan.py Layers 1-2): an empty buy box yields no_price, never a
price taken from elsewhere on the page. No page-level fallback exists here
(no JSON-LD, no meta price, no other-sellers prices).

Modes:
  --gate            fetch the 6 golden pages and check for false prices
  (default)         full scan; writes meta/monitor-status.json (summary +
                    >=30% drop candidates) and a full results JSON whose
                    path is given by --results (uploaded as an artifact).

Baselines come from decrypting data/newlist-verified.txt.enc with the
BACKUP_PASSPHRASE environment variable (an Actions secret locally; the
passphrase file when run by hand with BACKUP_PASSPHRASE unset).
"""
import argparse
import glob
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from enc1 import decrypt_bytes  # noqa: E402
from curl_cffi import requests as creq  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DROP_THRESHOLD = 0.30
WORKERS = 12
TIMEOUT = 30

# Warm-up pages (manager msg 2242 — TRIAL for one monitor round):
# the persistently blocked core is 94% B0H clothing (LC Waikiki), so
# each worker session warms on 2-3 pages of that same type before the
# real scan, instead of warming implicitly on the first real pages.
# Baseline for the trial comparison: run 08:43:29Z — no_price 55/4737
# (1.2%), light_pages 0. If the next run's no_price rate does not
# drop, revert this list. The three ASINs were priced identically in
# both previous runs (stable, load fine).
WARMUP_ASINS = ["B0HFPJYFJ7", "B0HFQDXV3P", "B0HFQKH5B3"]
# Extended warm-up pool for the one-variable experiment (manager
# msg 4970, 2026-12-13): --warmup-pages 8 warms on all eight;
# default stays 3. Extra five are the router's proven primers.
WARMUP_ASINS_EXTENDED = WARMUP_ASINS + ["B0GCTQ3J5W", "B0DJC76SM3",
                                        "B0H4Z7686K", "B0H68JT4HK",
                                        "B0GSMZ7M3G"]
WARMUP_PAGES = 3

BLOCK_MARKERS = (
    "Robot Check",
    "validateCaptcha",
    "Type the characters you see in this image",
    "Enter the characters you see below",
    "api-services-support@amazon.com",
    "bm-verify",
)

OOS_MARKERS = (
    "Currently unavailable",
    "currently unavailable",
    "Out of Stock",
    "out of stock",
    "غير متوفر",
    "لا يتوفر",
)

CONTAINERS = (
    "corePrice_feature_div",
    "corePriceDisplay_desktop_feature_div",
    "apex_desktop",
    "buybox",
    "desktop_buybox",
    "priceToPay",
)

GOLDEN = {
    "B08Y8VMLYL": "no_price",
    "B01MSZQ37V": "priced",   # LEGO Classic 11044 @ 2,627.27, live-verified 2026-12-06 (replaces B085JVRCW2 — buy box closed again, single offer 17,150)
    "B0DTG93673": "no_price",   # buy box empty again, live-verified 2026-12-12 (ProxyArab) — auto-flip back to priced on two consecutive priced reads
    "B0DPRBBRQL": "priced",   # was no_price — back in stock @ 39,950.00, main buy box NEW, live-verified 2026-12-04 ~22:19 EET
    "B07MVV66DH": "priced",   # Garnier Fast Bright face wash 100ml @ 104.50, live-verified 2026-12-06 (replaces B0BFF9KDL1 — same reason)
    "B0CG26X7SX": "priced",   # control — drawer-only (buy box empty); price via verify-cycle drawer fallback, first-offer rule (fixed 2026-12-06)
}

# Gate auto-flip (manager order, msg 2048, 2026-12-04): a no_price product
# that returns priced on TWO CONSECUTIVE runs at the same price (±2%) is a
# genuine restock, not an extraction error — the gate flips its expectation
# to priced (recorded in this file with price + date) instead of failing.
# A price change between the two reads resets the streak; a return to
# no_price clears it. The two reads must come from two different run ids.
# Pin rule (manager suggestion, msg 2050): a product that would flip a
# SECOND time within 7 days is pinned for manual review instead of
# auto-flipping, so a fluctuating price cannot flip back and forth.
# Shadow control (manager msgs 5129/5131, 2026-12-14): replacement
# candidate for B0DPRBBRQL (priced control returning light/no_price
# repeatedly). Fetched and logged every gate round, NEVER gating.
# Swap only after a full shadow round priced on every attempt.
SHADOW_CONTROLS = {"B00ETN6P4E": "priced"}  # priced @ 2,250 round 14:54Z (B000OCQ17K dropped: 1 left, variant mismatch live 2026-12-14)
# Drawer-only controls: buy box empty, single NEW offer in drawer,
# live-verified. Static gate can never read drawer price -> skip.
DRAWER_ONLY = {"B0CG26X7SX", "B0DPRBBRQL"}  # B0DPRBBRQL live 2026-12-14: buy box empty, drawer single NEW 27,799 ElKahraba/Amazon

GATE_WATCH_PATH = os.path.join(ROOT, "meta", "gate-watch.json")
GATE_FLIP_TOLERANCE = 0.02
GATE_PIN_WINDOW_DAYS = 7
# Light-page skip + one retry (manager-approved msg 4721, proposal 4719,
# 2026-12-11): a priced control returning a LIGHT page is a blocking
# wave, not an extraction fault, so it is skipped like a blocked
# control instead of cancelling the whole round. Real failures stay:
# false price, buybox_no_price, pinned/flip. Non-clean controls get ONE
# re-fetch after this wait before evaluation. The round is cancelled
# only on a real failure or zero priced controls passing. Manager
# conditions: report gate behaviour in the first 2-3 rounds after this
# change; if any wrong price passes, revert immediately and notify.
# Light rate remains a health indicator.
GATE_RETRY_WAIT_SECS = 25

# Arabic-Indic digits AND separators (manager order 4883 fix 2,
# 2026-12-13): ٬ thousands -> ",", ٫ decimal -> ".". Without the
# separators "١٬٢٣٤٫٥٠" parsed as 1.0 (parser-fixture
# syn_priced_arabic_digits). Eastern Arabic digits included too.
_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹٬٫",
                           "01234567890123456789,.")
_NUM_RE = re.compile(r"([0-9][0-9,]*\.?[0-9]{0,2})")
# Extra classes allowed (manager order 4883 fix 3, 2026-12-13):
# class="a-offscreen aok-hidden" used to kill the read. This regex is
# only ever applied INSIDE a bounded buy-box container scope, so the
# relaxation cannot reach a price outside the container.
_OFFSCREEN_RE = re.compile(
    r'<span class="[^"]*\ba-offscreen\b[^"]*">([^<]+)</span>')
_PRICE_BLOCK_RE = re.compile(
    r'<span class="a-price([^"]*)"[^>]*>(.*?)</span>\s*</span>', re.S)
_WHOLE_RE = re.compile(r'a-price-whole[^"]*">([0-9,\.٠-٩٬٫]+)')
_FRAC_RE = re.compile(r'a-price-fraction[^"]*">([0-9٠-٩]{1,2})')


def parse_price(raw):
    if raw is None:
        return None
    text = str(raw).translate(_AR_DIGITS)
    m = _NUM_RE.search(text)
    if not m:
        return None
    try:
        val = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    # Floor was 100 (2026-12-06): it silently dropped every buy-box price
    # under 100 EGP — 42 verified items (manager msg 2744 investigation;
    # B091CZJK32 EGP92.85 present in corePrice_feature_div, classified
    # no_price). Golden-tested 2026-12-06 (6/6 identical, 5/5 priced
    # sample identical) before this change.
    return val if 1 <= val <= 200_000 else None


def _price_in_slice(html):
    """First main (non-strikethrough) a-price inside an HTML slice."""
    # Main a-price blocks only: the regex also matches the sub-spans
    # (a-price-whole/-fraction/-decimal/-symbol, classes starting "-"),
    # which must not truncate the segment before the fraction span.
    blocks = [b for b in _PRICE_BLOCK_RE.finditer(html)
              if not b.group(1).startswith("-")]
    for i, m in enumerate(blocks):
        classes, inner = m.group(1), m.group(2)
        if "a-text-price" in classes:
            continue  # crossed-out "was" price — never the selling price
        seg_end = blocks[i + 1].start() if i + 1 < len(blocks) else len(html)
        segment = html[m.start():seg_end]
        # a-offscreen searched in the segment, not the regex inner:
        # inner truncates at the first </span></span>, which can cut
        # the offscreen span's own close (extra-class fixture).
        off = _OFFSCREEN_RE.search(segment)
        price = parse_price(off.group(1)) if off else None
        if price:
            return price
        # Whole+fraction fallback (manager order 4883 fix 2): search the
        # segment up to the NEXT a-price block, not just the regex inner
        # — the block regex truncates inner at the a-price-decimal close,
        # so the fraction span fell outside and 2,499.95 read 2499.0 when
        # a-offscreen was absent. The segment is still inside the
        # container scope the caller bounded.
        whole = _WHOLE_RE.search(segment)
        frac = _FRAC_RE.search(segment)
        if whole:
            joined = whole.group(1).strip().rstrip(".,٫٬")
            if frac:
                joined += "." + frac.group(1)
            price = parse_price(joined)
            if price:
                return price
    return None


_TAG_RE = re.compile(
    r'<(/?)([a-zA-Z][\w:-]*)((?:[^>"\']|"[^"]*"|\'[^\']*\')*?)(/?)>', re.S)


def _container_scope(html, cid):
    """The buy-box container element's own HTML, bounded by its closing
    tag (manager order 4883 fix 1, 2026-12-13). The old fixed 9,000-char
    slice from the container id was NOT bounded by the container close:
    an empty container followed within 9,000 chars by a carousel price
    read that carousel price as the product price (parser-fixture
    syn_carousel_trap). Balancing same-tag opens/closes finds the real
    end; a container with no closing tag yields None (no price — the
    safe direction, never a price from outside)."""
    idx = html.find(f'id="{cid}"')
    if idx < 0:
        return None
    start = html.rfind("<", 0, idx)
    if start < 0:
        return None
    m = _TAG_RE.match(html, start)
    if not m or m.group(1):
        return None
    if m.group(4) == "/":
        return html[start:m.end()]
    tag = m.group(2).lower()
    depth = 1
    for t in _TAG_RE.finditer(html, m.end()):
        if t.group(2).lower() != tag:
            continue
        if t.group(1) == "/":
            depth -= 1
            if depth == 0:
                return html[start:t.end()]
        elif t.group(4) != "/":
            depth += 1
    return None


def extract_price(html):
    """Buy-box-scoped extraction only (Layers 1-2 of the local pre-scan)."""
    # Layer 1 equivalents: legacy priceblock ids.
    for pid in ("priceblock_ourprice", "priceblock_dealprice"):
        m = re.search(rf'id="{pid}"[^>]*>([^<]+)<', html)
        price = parse_price(m.group(1)) if m else None
        if price:
            return price
    # Layer 2: inside buy-box containers only, bounded by each
    # container's closing tag — never a price from outside it.
    for cid in CONTAINERS:
        scope = _container_scope(html, cid)
        if scope is None:
            continue
        # No char cap inside the bounded scope (fix 3): a price
        # >9,000 chars into its own container is still the buy-box
        # price; the closing-tag bound is what keeps outside
        # (carousel/other-product) prices out.
        price = _price_in_slice(scope)
        if price:
            return price
    return None


def has_buybox_container(html):
    if any(f'id="{pid}"' in html
           for pid in ("priceblock_ourprice", "priceblock_dealprice")):
        return True
    return any(f'id="{cid}"' in html for cid in CONTAINERS)


def classify(html, status_code, final_url, asin):
    # Three-way no-price classification (manager order 4883,
    # 2026-12-13) — MEASUREMENT ONLY, no alert/gate logic reads it:
    #   container_absent — no buy-box container at all (light page or
    #     a possible Amazon selector change; the two look identical)
    #   buybox_empty — container present, buy box empty (drawer-only
    #     or unavailable)
    #   blocked — blocked page
    if status_code != 200 or any(m in html for m in BLOCK_MARKERS):
        return {"status": "blocked", "price": None,
                "no_price_class": "blocked"}
    m = re.search(r"/dp/([A-Z0-9]{10})", final_url or "")
    if m and m.group(1) != asin:
        return {"status": "no_price", "price": None, "detail": "redirect",
                "no_price_class": ("buybox_empty" if has_buybox_container(html)
                                   else "container_absent")}
    price = extract_price(html)
    if price:
        return {"status": "priced", "price": price}
    if any(mk in html for mk in OOS_MARKERS):
        return {"status": "out_of_stock", "price": None,
                "no_price_class": ("buybox_empty" if has_buybox_container(html)
                                   else "container_absent")}
    # light page: full-size 200 response but NO buy-box container at all
    # (Amazon served a stripped page). Recorded per scan in the status —
    # manager's proposal (msg 1704): a rising light rate is the early
    # warning that sessions need warming before the scan.
    light = not has_buybox_container(html)
    return {"status": "no_price", "price": None, "light": light,
            "no_price_class": "container_absent" if light else "buybox_empty"}


PROXY_URL = os.environ.get("MONITOR_PROXY_URL") or None
# Light-rate-by-minute logging (manager msg 5072, 2026-12-14): the
# 660 light pages of the 09:02Z round sat entirely in the later-run
# half, so each result is stamped with the minute (from this shard's
# scan start, warm-up included) in which it completed. Logging only —
# no routing, price, or gate behaviour reads it. Set by run_scan;
# None in gate mode, where nothing is stamped.
SCAN_T0 = None


def _stamp_minute(res):
    if SCAN_T0 is not None:
        res["minute"] = int((time.time() - SCAN_T0) // 60)
    return res


PROXY_FIRST = False  # set by --proxy-first: spare-IP proxy first, direct
# fallback. Used by the split-run second half (manager msg 2360,
# 2026-12-05): half 2 goes through the spare-egress proxy first.
_tls = threading.local()


def _session():
    """One warm curl_cffi session per worker thread (session reuse —
    cold one-shot sessions draw far more blocks). Warms on the
    WARMUP_ASINS pages first (manager msg 2242 trial)."""
    s = getattr(_tls, "session", None)
    if s is None:
        s = creq.Session()
        _tls.session = s
        for asin in WARMUP_ASINS_EXTENDED[:WARMUP_PAGES]:
            try:
                s.get(f"https://www.amazon.eg/dp/{asin}",
                      impersonate="chrome", timeout=TIMEOUT)
            except Exception:
                pass
    return s


def _fetch(url, use_proxy):
    kwargs = {"impersonate": "chrome", "timeout": TIMEOUT}
    if use_proxy and PROXY_URL:
        kwargs["proxies"] = {"http": PROXY_URL, "https": PROXY_URL}
    r = _session().get(url, **kwargs)
    return r.text, r.status_code, str(r.url)


def fetch_one(asin):
    """Route order: direct first, proxy retry — unless PROXY_FIRST is set
    (split-run second half), when the spare-egress proxy goes first and
    direct is the fallback. MONITOR_PROXY_URL is the spare-egress proxy
    on sourcing-vps, reached through an SSH tunnel. Route is recorded.
    (Manager msg 2360, 2026-12-05: split run, second half via spare-IP.)
    blocked_on (manager msg 2379): every route that returned blocked for
    this page — even when the other route later priced it. A page that
    ends blocked failed on BOTH routes, so a plain partition of the
    blocked set by final route would read 0 direct / all proxy and
    mislead; the per-route counts are the real blocking pressure per
    egress, and the priced-by-route counts show which route delivers."""
    url = f"https://www.amazon.eg/dp/{asin}"
    last = {"status": "blocked", "price": None}
    blocked_on = []
    order = (True, False) if PROXY_FIRST else (False, True)
    # Light-page route fallback (2026-12-12): a light (stripped) page on
    # the first route used to return immediately, so the fallback route
    # was never tried — during the 97%-light wave that left the gate and
    # the scan with no priced evidence. A light read now falls through
    # to the other route; if that route does worse (blocked), the light
    # read is kept as the final result.
    light_fallback = None
    for use_proxy in order:
        if use_proxy and not PROXY_URL:
            continue  # no proxy configured: fall through to direct
        route_blocked = True
        for _ in range(2):
            try:
                html, code, final = _fetch(url, use_proxy)
                last = classify(html, code, final, asin)
            except Exception:
                last = {"status": "blocked", "price": None}
            if last["status"] != "blocked":
                route_blocked = False
                break
            time.sleep(1.5)
        if route_blocked:
            blocked_on.append("proxy" if use_proxy else "direct")
        if last["status"] == "no_price" and last.get("light"):
            if light_fallback is None:
                light_fallback = dict(last)
                light_fallback["route"] = "proxy" if use_proxy else "direct"
                continue  # try the other route for a full page
            last = light_fallback
            last["blocked_on"] = blocked_on
            return asin, _stamp_minute(last)
        if last["status"] != "blocked":
            last["route"] = "proxy" if use_proxy else "direct"
            last["blocked_on"] = blocked_on
            return asin, _stamp_minute(last)
    if light_fallback is not None:
        last = light_fallback
    last["route"] = last.get("route") or ("proxy" if PROXY_URL else "direct")
    last["blocked_on"] = blocked_on
    return asin, _stamp_minute(last)


def load_baselines():
    enc_path = os.path.join(ROOT, "data", "newlist-verified.txt.enc")
    with open(enc_path, "rb") as f:
        text = decrypt_bytes(f.read()).decode("utf-8", "ignore")
    items = {}
    for line in text.splitlines():
        if not line or line.startswith("#") or "|" not in line:
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 4:
            continue
        # Titles may contain "|" (e.g. Tecno Camon 40 Pro, line 5288), so
        # fixed positions shift. Find the ASIN field instead of assuming
        # parts[2]; the baseline price is the field right after it.
        asin_idx = next((i for i, p in enumerate(parts)
                         if re.fullmatch(r"B0[0-9A-Z]{8}", p)), None)
        if asin_idx is None or asin_idx + 1 >= len(parts):
            continue
        asin = parts[asin_idx]
        try:
            # baselines are recorded facts: plain parse, NO sanity range
            # (the 100-200k range in parse_price is for extracted prices;
            # it silently dropped the 42 verified items priced under 100)
            price = float(parts[asin_idx + 1].replace(",", ""))
        except ValueError:
            price = None
        if re.fullmatch(r"[A-Z0-9]{10}", asin) and price:
            items[asin] = {"name": " | ".join(parts[1:asin_idx]), "baseline": price}
    return items


def _load_gate_watch():
    try:
        with open(GATE_WATCH_PATH) as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_gate_watch(d):
    os.makedirs(os.path.dirname(GATE_WATCH_PATH), exist_ok=True)
    with open(GATE_WATCH_PATH, "w") as f:
        json.dump(d, f, indent=1)


def _gate_run_id():
    return os.environ.get("GITHUB_RUN_ID") or datetime.now(timezone.utc).strftime("local-%Y%m%d%H%M%S")


def _flip_within_days(flip, days, today):
    try:
        d = datetime.strptime(flip.get("date", ""), "%Y-%m-%d").date()
    except ValueError:
        return False
    return 0 <= (today - d).days <= days


def _flips_in_window(watch, asin, days, today):
    return [f for f in watch.get("flips", [])
            if f.get("asin") == asin and _flip_within_days(f, days, today)]


def _flip_golden_expectation(asin, price, run1, run2):
    """Rewrite this file's GOLDEN entry no_price -> priced, recording the
    flip (new expected price + date) so a later review knows the expectation
    changed because the product came back in stock, not because of an
    extraction error. Returns True if the edit applied."""
    path = os.path.abspath(__file__)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    src = open(path).read()
    pat = re.compile(r'^(\s*"' + re.escape(asin) + r'"\s*:\s*)"no_price",.*$', re.M)

    def _repl(m):
        return (f'{m.group(1)}"priced",   # AUTO-FLIP {today}: back in stock @ {price:.2f} '
                f'— two consecutive priced reads (runs {run1}, {run2})')

    src2, n = pat.subn(_repl, src, count=1)
    if n != 1:
        return False
    open(path, "w").write(src2)
    return True


def run_gate():
    print("golden gate: fetching 6 pages")
    failures = 0
    drawer_only = False
    # primer_ok (manager msg 3365): per-page outcome for the gate result —
    # the golden gate at the start IS the monitor run's warm-up/primer
    # check (6 pages, pass/fail). "pass" = evaluated correct, "fail" =
    # evaluated wrong, "skip" = not evaluated (blocked control /
    # drawer-only control). Recorded in gate-watch.json as last_gate.
    outcome = {}
    gate_at = datetime.now(timezone.utc).isoformat()
    run_id = _gate_run_id()
    watch = _load_gate_watch()
    pending = watch.setdefault("pending", {})  # asin -> {price, run_id, at}
    flips = watch.setdefault("flips", [])      # [{asin, price, date, runs}]
    pinned = watch.setdefault("pinned", {})    # asin -> {since, price, flips_7d}
    watch_dirty = False
    today = datetime.now(timezone.utc).date()
    with ThreadPoolExecutor(max_workers=3) as ex:
        results = dict(ex.map(fetch_one, GOLDEN.keys()))
    # One retry (msg 4721): re-fetch only controls whose first read is
    # not a clean pass — priced controls that did not price (blocked /
    # light / buybox_no_price / out_of_stock / redirect; the drawer-only
    # control's expected no_price is clean and not retried) and the
    # no_price control if it priced (false-price candidate) or blocked.
    # The retry read replaces the first, and evaluation below runs once
    # on the final reads, so pending/flip side effects never double.
    def _needs_retry(asin, expected, got):
        if expected == "priced":
            if got["status"] == "priced":
                return False
            if asin in DRAWER_ONLY and got["status"] == "no_price":
                return False  # drawer-only: expected, see below
            return True
        return got["status"] != "no_price"

    # Up to 3 retry rounds (2026-12-12): during the light wave one retry
    # after 25s never caught a calm window and the gate failed 5 straight
    # runs with zero priced evidence while live checks showed the
    # controls priced. Each round re-fetches only still-non-clean
    # controls; a priced read is kept and never overwritten by a later
    # worse read.
    attempts = {a: 1 for a in GOLDEN}
    for _round in range(3):
        retry_asins = [a for a, e in GOLDEN.items()
                       if _needs_retry(a, e, results[a])]
        for a in retry_asins:
            attempts[a] += 1
        if not retry_asins:
            break
        print(f"gate: retrying {len(retry_asins)} control(s) "
              f"(round {_round + 1}/3) after {GATE_RETRY_WAIT_SECS}s: "
              f"{', '.join(retry_asins)}")
        time.sleep(GATE_RETRY_WAIT_SECS)
        with ThreadPoolExecutor(max_workers=3) as ex:
            for asin, got in ex.map(fetch_one, retry_asins):
                print(f"  retry {asin}: {results[asin]['status']} -> "
                      f"{got['status']}"
                      + (f" @ {got['price']}" if got["price"] else ""))
                if got["status"] == "priced" or \
                        results[asin]["status"] != "priced":
                    results[asin] = got
    for asin, expected in GOLDEN.items():
        got = results[asin]
        line = f"  {asin}: {got['status']}"
        # no_price reason (manager msg 4684): light page vs redirect vs
        # buy-box present but unparsed — wave vs extraction fault.
        if got["status"] == "no_price":
            reason = got.get("detail") or (
                "light" if got.get("light") else "buybox_no_price")
            line += f" ({reason})"
        if got["price"]:
            line += f" @ {got['price']}"
        if expected == "no_price":
            if got["status"] == "priced":
                if asin in pinned:
                    line += ("  <-- PINNED FOR MANUAL REVIEW "
                             f"(flipped {pinned[asin].get('flips_7d', '?')}x in 7d) — GATE FAIL")
                    outcome[asin] = "fail"
                    failures += 1
                    print(line)
                    continue
                prev = pending.get(asin)
                same_price = bool(prev and prev.get("price")
                                  and abs(got["price"] - prev["price"]) / prev["price"] <= GATE_FLIP_TOLERANCE)
                if same_price and prev.get("run_id") != run_id:
                    recent = _flips_in_window(watch, asin, GATE_PIN_WINDOW_DAYS, today)
                    if recent:
                        pinned[asin] = {"since": today.strftime("%Y-%m-%d"),
                                        "price": got["price"],
                                        "flips_7d": len(recent) + 1}
                        pending.pop(asin, None)
                        watch_dirty = True
                        line += (f"  <-- PINNED FOR MANUAL REVIEW "
                                 f"(would be flip #{len(recent) + 1} in 7d) — GATE FAIL")
                        outcome[asin] = "fail"
                        failures += 1
                    elif _flip_golden_expectation(asin, got["price"], prev["run_id"], run_id):
                        flips.append({"asin": asin, "price": got["price"],
                                      "date": today.strftime("%Y-%m-%d"),
                                      "runs": [prev["run_id"], run_id]})
                        pending.pop(asin, None)
                        watch_dirty = True
                        line += (f"  <-- AUTO-FLIP to priced @ {got['price']} "
                                 f"(two consecutive runs) — GATE PASS")
                        outcome[asin] = "pass"
                        print(line)
                        continue
                    else:
                        line += "  <-- AUTO-FLIP FAILED to edit GOLDEN — GATE FAIL"
                        outcome[asin] = "fail"
                        failures += 1
                else:
                    if prev and not same_price:
                        line += (f"  <-- price changed since last read "
                                 f"({prev['price']} -> {got['price']}) — streak reset")
                    pending[asin] = {"price": got["price"], "run_id": run_id,
                                     "at": datetime.now(timezone.utc).isoformat()}
                    watch_dirty = True
                    line += "  <-- FALSE PRICE — GATE FAIL (first priced read recorded)"
                    outcome[asin] = "fail"
                    failures += 1
            elif got["status"] == "no_price":
                outcome[asin] = "pass"
                if asin in pending:  # streak broken: back to no_price
                    pending.pop(asin)
                    watch_dirty = True
            else:  # blocked: leave any pending record as-is (unknown, not a reset)
                outcome[asin] = "skip"
        elif expected == "priced" and got["status"] == "blocked":
            outcome[asin] = "skip"
            line += "  (control blocked — not evaluated)"
        elif (expected == "priced" and got["status"] == "no_price"
              and (got.get("detail") == "light" or got.get("light"))):
            # Light page (msg 4721): blocking wave, not an extraction
            # fault — skip like a blocked control, do not cancel the
            # round. buybox_no_price (buy box present, price unparsed)
            # still falls through to GATE FAIL below.
            outcome[asin] = "skip"
            line += "  (control light — wave, not extraction — not evaluated)"
        elif expected == "priced" and got["status"] != "priced":
            if asin in DRAWER_ONLY and got["status"] == "no_price":
                # Drawer-only control (manager msgs 2541/2568/2572/2574):
                # the control's offer lives in the drawer (buy box empty),
                # and the drawer is NOT in static HTML (proven 2026-12-05)
                # so this static gate can never read its price. Under the
                # FIXED first-offer rule («مثبّتة», live re-check 2026-12-06
                # ~00:43 EET: drawer 3,549.95 = 3,549.95 MATCH) the
                # drawer-only state is EXPECTED, not a failure or a shape
                # change — the price comes from the verify cycle's browser
                # drawer fallback (step 4.5, first-offer rule). Mark it and
                # do not stop the round.
                line += ("  <-- DRAWER-ONLY (expected under fixed first-offer "
                         "rule; price via verify-cycle drawer fallback) — not counted")
                outcome[asin] = "skip"
                drawer_only = True
            else:
                line += "  <-- CONTROL NOT PRICED — GATE FAIL"
                outcome[asin] = "fail"
                failures += 1
        # Any path reaching here without an outcome set is the expected
        # priced page pricing correctly.
        outcome.setdefault(asin, "pass")
        print(line)
    # Record the gate result (manager msg 3365): true/false WITH the round
    # time; a partial gate (e.g. 5 of 6) records false WITH the count, so
    # the pattern shows in one line. Always recorded, so the gate-watch
    # file changes every run and the gate job's persist step (if: always())
    # commits it even when the gate itself fails.
    passed = sum(1 for v in outcome.values() if v == "pass")
    failed = sum(1 for v in outcome.values() if v == "fail")
    skipped = sum(1 for v in outcome.values() if v == "skip")
    # Zero-priced guard (msg 4721): light/blocked skips no longer fail
    # the gate, but a round must not proceed on no priced evidence at
    # all — at least one priced control must actually pass.
    priced_passed = sum(1 for a, e in GOLDEN.items()
                        if e == "priced" and outcome.get(a) == "pass")
    if priced_passed == 0:
        failures += 1
        print("gate: zero priced controls passed — no priced evidence")
    # Shadow isolation (manager msg 5142): catch/log only — a shadow
    # failure must never crash the gate or block saving gate-watch.
    shadow = {}
    for _sa, _se in SHADOW_CONTROLS.items():
        try:
            _got = fetch_one(_sa)[1]
            shadow[_sa] = {"expected": _se, "status": _got["status"],
                           "price": _got.get("price"),
                           "detail": _got.get("detail")}
            print(f"  shadow {_sa}: {_got['status']}"
                  + (f" @ {_got['price']}" if _got.get("price") else ""))
        except Exception as _e:  # noqa: BLE001 - isolation by design
            shadow[_sa] = {"expected": _se, "status": "error",
                           "detail": f"{type(_e).__name__}: {_e}"}
            print(f"  shadow {_sa}: ERROR {_e} (isolated, gate continues)")
    watch["last_gate"] = {
        "at": gate_at,
        "passed": passed, "failed": failed, "skipped": skipped,
        "total": len(GOLDEN),
        "priced_controls_passed": priced_passed,
        "retried": retry_asins,
        # Per-control state + attempts (manager msg 5082, 2026-12-14):
        # beside the round light rate, so wave vs extraction reads
        # directly. Logging only — gate logic unchanged.
        "controls": {a: {"expected": e, "status": results[a]["status"],
                         "detail": results[a].get("detail"),
                         "attempts": attempts.get(a, 1),
                         "outcome": outcome.get(a)}
                     for a, e in GOLDEN.items()},
        "shadow": shadow,
        "result": failures == 0,
    }
    watch_dirty = True
    if watch_dirty:
        _save_gate_watch(watch)
    if drawer_only:
        print("gate: control drawer-only noted (B0CG26X7SX) — price via verify-cycle drawer fallback — round proceeds")
    if failures:
        print(f"gate: FAIL ({failures})")
        return 1
    print(f"gate: PASS — zero false prices, {priced_passed} priced "
          f"control(s) passed, {skipped} skipped")
    return 0


def _minute_bucket():
    return {"total": 0, "light": 0, "priced": 0, "blocked": 0}


def _light_by_minute(results):
    """Light rate per minute from scan start (manager msg 5072,
    2026-12-14) — diagnostic only, no router change: minute ->
    {total, light, priced, blocked, light_rate, by_route, by_half},
    so a light wave's onset inside a round reads directly against
    route and half. Results without a minute stamp (partials from
    before this logging) are skipped, never guessed; an empty dict
    means no stamped results, stated honestly."""
    out = {}
    for res in results.values():
        minute = res.get("minute")
        if minute is None:
            continue
        slot = out.setdefault(str(minute), {
            **_minute_bucket(), "by_route": {}, "by_half": {}})
        buckets = [slot,
                   slot["by_route"].setdefault(
                       res.get("route", "direct"), _minute_bucket())]
        if res.get("half"):
            buckets.append(slot["by_half"].setdefault(
                str(res["half"]), _minute_bucket()))
        for b in buckets:
            b["total"] += 1
            if res.get("light"):
                b["light"] += 1
            if res["status"] == "priced":
                b["priced"] += 1
            elif res["status"] == "blocked":
                b["blocked"] += 1
    for slot in out.values():
        slot["light_rate"] = round(
            slot["light"] / max(slot["total"], 1) * 100, 1)
    return dict(sorted(out.items(), key=lambda kv: int(kv[0])))


def _summarize(baselines, results, run_at, duration):
    counts = {"priced": 0, "blocked": 0, "no_price": 0, "out_of_stock": 0}
    routes = {"direct": 0, "proxy": 0}
    # Blocked split by route (manager msg 2379): per-route blocking
    # pressure — pages blocked on that route during the scan. A page
    # blocked on both routes counts in both; a page priced via the
    # other route still counts as blocked on the route that failed it.
    # (A plain partition of final-blocked pages would be degenerate:
    # every blocked page failed on both routes, so it would read
    # 0 direct / all proxy.) Results without blocked_on (older format)
    # fall back to the recorded route of blocked pages.
    blocked_by_route = {"direct": 0, "proxy": 0}
    light = 0
    # Three-way no-price split (manager order 4883): measurement only.
    no_price_classes = {"container_absent": 0, "buybox_empty": 0,
                        "blocked": 0}
    candidates = []
    full = {}
    for asin, res in results.items():
        counts[res["status"]] = counts.get(res["status"], 0) + 1
        if res.get("light"):
            light += 1
        cls = res.get("no_price_class") or (
            "blocked" if res["status"] == "blocked" else
            "container_absent" if res.get("light") else
            "buybox_empty" if res["status"] in ("no_price", "out_of_stock")
            else None)
        if cls in no_price_classes:
            no_price_classes[cls] += 1
        routes[res.get("route", "direct")] = routes.get(res.get("route", "direct"), 0) + 1
        if res.get("blocked_on"):
            for r in res["blocked_on"]:
                blocked_by_route[r] = blocked_by_route.get(r, 0) + 1
        elif res["status"] == "blocked":
            r = res.get("route", "direct")
            blocked_by_route[r] = blocked_by_route.get(r, 0) + 1
        base = baselines[asin]["baseline"]
        entry = {"status": res["status"], "price": res["price"],
                 "baseline": base, "route": res.get("route", "direct")}
        # Per-half recording (manager msgs 3637/3638, 2026-12-07): the
        # split test is judged half vs half, so each result carries its
        # half (tagged in run_merge from the shard partial) and the
        # light flag (a no_price page with no buy-box container at all).
        # Both are additive — older readers ignore unknown keys.
        if res.get("half"):
            entry["half"] = res["half"]
        if res.get("minute") is not None:
            entry["minute"] = res["minute"]
        if res.get("light"):
            entry["light"] = True
        if res.get("no_price_class"):
            entry["no_price_class"] = res["no_price_class"]
        if res.get("blocked_on"):
            entry["blocked_on"] = res["blocked_on"]
        if res["status"] == "priced" and res["price"] <= base * (1 - DROP_THRESHOLD):
            drop = (base - res["price"]) / base
            entry["drop_pct"] = round(drop * 100, 1)
            candidates.append({"asin": asin, "name": baselines[asin]["name"],
                               "baseline": base, "price": res["price"],
                               "drop_pct": entry["drop_pct"]})
        full[asin] = entry
    candidates.sort(key=lambda c: -c["drop_pct"])
    # Gate flip counter (manager msg 2050): flips visible at a glance in
    # every scan summary, so a restock flip never hides in the gate log.
    _watch = _load_gate_watch()
    _today = datetime.now(timezone.utc).date()
    _recent = [f for f in _watch.get("flips", [])
               if _flip_within_days(f, GATE_PIN_WINDOW_DAYS, _today)]
    status = {
        "run_at": run_at,
        "total": len(baselines),
        "priced": counts["priced"],
        "blocked": counts["blocked"],
        "blocked_direct": blocked_by_route.get("direct", 0),
        "blocked_proxy": blocked_by_route.get("proxy", 0),
        "no_price": counts["no_price"],
        "out_of_stock": counts["out_of_stock"],
        "priced_rate": round(counts["priced"] / max(len(baselines), 1) * 100, 1),
        "light_pages": light,
        "light_rate": round(light / max(len(baselines), 1) * 100, 1),
        # Per-minute light curve (manager msg 5072): diagnostic
        # logging only; {} when no result carries a minute stamp.
        "light_by_minute": _light_by_minute(results),
        "no_price_classes": no_price_classes,
        "routes": routes,
        "duration_secs": duration,
        "candidates": candidates,
        "gate_flips_7d": len(_recent),
        "gate_flips": _recent,
        "gate_pinned": sorted(_watch.get("pinned", {}).keys()),
        # Warm-up curve baseline (manager msgs 3353/3357/3361, fixed
        # 2026-12-07): the per-batch light rates repeat in the same rising
        # shape (1.6/4.7/6.3%) across rounds 09:22-06:22. A fixed field so
        # the comparison shows in the monitoring reports, not only in the
        # round report. Written by the monitor run itself, in the same
        # status write — no new write path.
        "baseline_warmup": [1.6, 4.7, 6.3],
        # Baseline decision criteria (manager msg 3363, fixed 2026-12-07):
        # recorded in the same file so any later round is auditable from
        # the file itself — 5% deviation from the baseline, and the two
        # absolute caps (15% return alert, 10% post-rescue block) are
        # independent of it; either firing declares the alert.
        "baseline_criteria": {
            "deviation_alert_pct": 5,
            "scrapling_return_alert_pct": 15,
            "post_rescue_block_cap_pct": 10,
        },
    }
    return status, full


def _half_summary(results, half_info):
    """Per-half raw numbers (manager msgs 3637/3638, 2026-12-07): the
    split test is judged half vs half, so the merge records each half
    separately — priced/blocked/light, the blocked split by route, and
    the half's start/end times (from the shard partials). Halves with
    no results are omitted, never guessed: a skipped half 2 has no
    numbers, and the status split field already records the skip.
    half_info: {half: {started_at, ended_at, proxy_first}} from the
    partials; missing times stay None (recorded as not recorded)."""
    halves = {}
    for half in (1, 2):
        items = {a: r for a, r in results.items()
                 if r.get("half") == half}
        if not items:
            continue
        counts = {"priced": 0, "blocked": 0, "no_price": 0,
                  "out_of_stock": 0}
        blocked_by_route = {"direct": 0, "proxy": 0}
        light = 0
        no_price_classes = {"container_absent": 0, "buybox_empty": 0,
                            "blocked": 0}
        for r in items.values():
            counts[r["status"]] = counts.get(r["status"], 0) + 1
            if r.get("light"):
                light += 1
            cls = r.get("no_price_class") or (
                "blocked" if r["status"] == "blocked" else
                "container_absent" if r.get("light") else
                "buybox_empty" if r["status"] in ("no_price", "out_of_stock")
                else None)
            if cls in no_price_classes:
                no_price_classes[cls] += 1
            if r.get("blocked_on"):
                for rt in r["blocked_on"]:
                    blocked_by_route[rt] = blocked_by_route.get(rt, 0) + 1
            elif r["status"] == "blocked":
                rt = r.get("route", "direct")
                blocked_by_route[rt] = blocked_by_route.get(rt, 0) + 1
        info = half_info.get(half, {})
        halves[str(half)] = {
            "total": len(items),
            "priced": counts["priced"],
            "blocked": counts["blocked"],
            "blocked_direct": blocked_by_route.get("direct", 0),
            "blocked_proxy": blocked_by_route.get("proxy", 0),
            "no_price": counts["no_price"],
            "out_of_stock": counts["out_of_stock"],
            "priced_rate": round(counts["priced"] / max(len(items), 1)
                                 * 100, 1),
            "light_pages": light,
            "light_rate": round(light / max(len(items), 1) * 100, 1),
            "light_by_minute": _light_by_minute(items),
            "no_price_classes": no_price_classes,
            "started_at": info.get("started_at"),
            "ended_at": info.get("ended_at"),
            # route_first is None when no partial recorded which route
            # went first (old partials predate the field) — an honest
            # absence, not a defaulted guess.
            "route_first": ("proxy-first" if info.get("proxy_first")
                            else "direct-first" if info.get("route_known")
                            else None),
        }
    return halves


def _load_old_status():
    """The previous monitor status (plaintext if present, else ENC1-decrypted)."""
    old_path = os.path.join(ROOT, "meta", "monitor-status.json")
    try:
        return json.load(open(old_path))
    except Exception:
        pass
    # The status is encrypted at rest since 2026-12-06 (Meso's
    # order): a fresh checkout carries only the ENC1 copy.
    try:
        with open(old_path + ".enc", "rb") as ef:
            return json.loads(decrypt_bytes(ef.read()))
    except Exception:
        return None


def _write_outputs(status, full, results_path):
    os.makedirs(os.path.join(ROOT, "meta"), exist_ok=True)
    old = _load_old_status()
    # carry the last rescue summary forward (manager msg 1706): the
    # rescued count lives in the status next to light_rate, and a fresh
    # scan must not wipe it before the next rescue cycle runs.
    if "rescue" not in status:
        try:
            if old and old.get("rescue"):
                status["rescue"] = old["rescue"]
        except Exception:
            pass
    # primer_ok (manager msgs 3318/3322/3327/3334/3338/3365): the golden
    # gate at the start IS the monitor run's warm-up/primer check (6
    # pages, pass/fail). Record its result in a rolling window of the
    # last 5 rounds: {round time, primer, result, passed, failed,
    # total}. A partial gate (e.g. 5 of 6) records false WITH the count,
    # so the pattern shows in one line. A gate FAIL stops its round (no
    # status is written), so the window holds the last 5 rounds that
    # ran; the failed gate itself stays recorded in gate-watch.json
    # (last_gate), committed by the gate job even on failure. The
    # round-time guard skips a stale last_gate (e.g. the gate job's
    # push failed and the file still holds the previous round) and a
    # duplicate re-merge of the same round.
    try:
        gate = _load_gate_watch().get("last_gate")
    except Exception:
        gate = None
    if gate and gate.get("at"):
        elem = {"round": gate["at"], "primer": "golden-gate",
                "result": bool(gate.get("result")),
                "passed": gate.get("passed"), "failed": gate.get("failed"),
                "total": gate.get("total", len(GOLDEN))}
        window = list((old or {}).get("primer_ok", [])) or []
        if not window or elem["round"] > window[-1].get("round", ""):
            window.append(elem)
        status["primer_ok"] = window[-5:]
    # light_history (manager msg 3449, 2026-12-07): the light-pages rate
    # per round, so the trend is visible in the status file itself instead
    # of living in memory. Rolling window of the last 10 rounds that ran;
    # the round-time guard skips a duplicate re-merge of the same round.
    try:
        hist = list((old or {}).get("light_history", [])) or []
        elem = {"round": status["run_at"], "light_rate": status["light_rate"],
                "light_pages": status["light_pages"], "total": status["total"]}
        if not hist or elem["round"] > hist[-1].get("round", ""):
            hist.append(elem)
        status["light_history"] = hist[-10:]
    except Exception:
        pass
    with open(os.path.join(ROOT, "meta", "monitor-status.json"), "w") as f:
        json.dump(status, f, indent=2, ensure_ascii=False)
    if results_path:
        with open(results_path, "w") as f:
            json.dump({"run_at": status["run_at"], "results": full}, f)
    print(f"monitor scan done: priced {status['priced']}/{status['total']} "
          f"({status['priced_rate']}%), blocked {status['blocked']}, "
          f"candidates {len(status['candidates'])}, routes {status['routes']}")


def run_scan(results_path, shard=None, of=None, partial_out=None):
    baselines = load_baselines()
    asins = sorted(baselines.keys())
    if shard is not None and of:
        asins = [a for i, a in enumerate(asins) if i % of == shard]
        baselines = {a: baselines[a] for a in asins}
    print(f"monitor scan: {len(asins)} items"
          + (f" (shard {shard}/{of})" if shard is not None else ""))
    t0 = time.time()
    global SCAN_T0
    SCAN_T0 = t0  # minute stamps count from this shard's scan start
    results = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for asin, res in ex.map(fetch_one, asins):
            results[asin] = res
    if partial_out:
        # Per-half recording (manager msgs 3637/3638, 2026-12-07): the
        # shard partial carries its half (workflow split: shards 0,1 =
        # half 1, shards 2,3 = half 2), the route it scanned first, and
        # its start/end times, so the merge can record each half
        # separately. Additive keys — the gate-half2 step reads only
        # baselines/results and ignores them.
        half = None
        if shard is not None:
            half = 1 if shard < (of or 4) // 2 else 2
        with open(partial_out, "w") as f:
            json.dump({"baselines": baselines, "results": results,
                       "half": half, "of": of,
                       "proxy_first": PROXY_FIRST,
                       "started_at": datetime.fromtimestamp(
                           t0, timezone.utc).isoformat(),
                       "ended_at": datetime.now(timezone.utc).isoformat()}, f)
        print(f"shard done: {len(results)} results -> {partial_out}")
        return 0
    run_at = datetime.now(timezone.utc).isoformat()
    status, full = _summarize(baselines, results, run_at,
                              round(time.time() - t0))
    _write_outputs(status, full, results_path)
    return 0


def run_merge(partials_dir, results_path):
    baselines, results = {}, {}
    light_by_shard = {}
    # Per-half timing/route info, aggregated from the shard partials
    # (manager msgs 3637/3638, 2026-12-07).
    half_info = {}
    for path in sorted(glob.glob(os.path.join(partials_dir, "*.json"))):
        part = json.load(open(path))
        baselines.update(part["baselines"])
        # Half comes from the partial itself (written by run_scan);
        # fall back to the shard number in the filename for older
        # partials (shards 0,1 = half 1, shards 2,3 = half 2).
        shard_name = os.path.basename(path).replace("partial-", "").replace(".json", "")
        try:
            shard_n = int(shard_name)
        except ValueError:
            shard_n = None
        half = part.get("half") or (1 if shard_n is not None and shard_n < 2
                                    else 2 if shard_n is not None else None)
        if half:
            for r in part["results"].values():
                r["half"] = half
            info = half_info.setdefault(half, {"proxy_first": False,
                                               "route_known": False})
            if part.get("proxy_first") is not None:
                # OR across the half's shards: any proxy-first shard
                # means the half went proxy-first. route_known only
                # tracks that the field was recorded at all.
                info["route_known"] = True
                if part["proxy_first"]:
                    info["proxy_first"] = True
            for key in ("started_at", "ended_at"):
                val = part.get(key)
                if val:
                    if key == "started_at":
                        info[key] = min(val, info[key]) if info.get(key) else val
                    else:
                        info[key] = max(val, info[key]) if info.get(key) else val
        results.update(part["results"])
        # light rate per shard (manager msg 1706): one bad shard can
        # hide inside the overall average.
        shard = os.path.basename(path).replace("partial-", "").replace(".json", "")
        n = len(part["results"])
        l = sum(1 for r in part["results"].values() if r.get("light"))
        light_by_shard[shard] = {"light": l, "total": n,
                                 "rate": round(l / max(n, 1) * 100, 1)}
    if not results:
        print("merge: no partials found")
        return 1
    run_at = datetime.now(timezone.utc).isoformat()
    status, full = _summarize(baselines, results, run_at, None)
    status["light_by_shard"] = light_by_shard
    # Per-half raw numbers (manager msgs 3637/3638, 2026-12-07): the
    # split test is judged half vs half. The rescue enriches this
    # field later with post-rescue numbers; a fresh scan replaces it.
    halves = _half_summary(results, half_info)
    if halves:
        status["halves"] = halves
    _write_outputs(status, full, results_path)
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gate", action="store_true")
    ap.add_argument("--results", default=None)
    ap.add_argument("--shard", type=int, default=None)
    ap.add_argument("--of", type=int, default=None)
    ap.add_argument("--partial-out", default=None)
    ap.add_argument("--warmup-pages", type=int, default=3,
                    help="session warm-up pages (default 3; 8 = "
                    "first-half experiment, manager msg 4970)")
    ap.add_argument("--proxy-first", action="store_true",
                    help="spare-IP proxy first, direct fallback "
                    "(split-run second half, manager msg 2360)")
    ap.add_argument("--merge", default=None,
                    help="directory of shard partials to merge")
    args = ap.parse_args()
    global PROXY_FIRST, WARMUP_PAGES
    PROXY_FIRST = args.proxy_first
    WARMUP_PAGES = max(1, min(args.warmup_pages,
                              len(WARMUP_ASINS_EXTENDED)))
    if args.gate:
        return run_gate()
    if args.merge:
        return run_merge(args.merge, args.results)
    return run_scan(args.results, args.shard, args.of, args.partial_out)


if __name__ == "__main__":
    sys.exit(main())
