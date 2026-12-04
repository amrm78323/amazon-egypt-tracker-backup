#!/usr/bin/env python3
"""rescue_scan.py — re-scan blocked monitor items through a WARM
persistent Scrapling session on the server (tracker-vps).

Reads ASINs (one per line) from the file named by argv[1], fetches each
Amazon.eg product page with the warm session (the route proven against
Amazon's cold-session 503 waves), classifies with the SAME buy-box-scoped
extractor as the Actions monitor worker (monitor_scan.py — golden-gate
validated), and writes JSON lines {"asin", "status", "price"} to stdout.
Blocked results carry a "reason" so a 0-recovery run says WHY.

Grid prices are never involved; this is product pages only.
Identical to the assistant's scanner — no changes needed.
"""
import json
import re
import sys

AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
CONTAINERS = (
    'id="corePrice_feature_div"',
    'id="corePriceDisplay_desktop_feature_div"',
    'id="apex_desktop"',
    'id="buybox"',
    'id="desktop_buybox"',
    'id="priceToPay"',
)
BLOCK_MARKERS = (
    "Robot Check",
    "Enter the characters you see below",
    "Sorry, we just need to make sure you're not a robot",
    "Type the characters you see in this image",
    "automated access to Amazon data",
    "validateCaptcha",
)
OOS_MARKERS = (
    "Currently unavailable",
    "We don't know when or if this item will be back in stock",
    "غير متوفر",
    "غير متاح حاليا",
)


def parse_price(s):
    if not s:
        return None
    s = s.translate(AR_DIGITS).replace(",", "").replace("EGP", "").strip()
    m = re.search(r"\d+(?:\.\d{1,2})?", s)
    if not m:
        return None
    try:
        v = float(m.group(0))
    except ValueError:
        return None
    return v if 100 <= v <= 200000 else None


def _buybox_scope(html):
    best = None
    for marker in CONTAINERS:
        i = html.find(marker)
        if i != -1 and (best is None or i < best):
            best = i
    if best is None:
        return ""
    return html[best:best + 30000]


def _price_in_scope(scope):
    for m in re.finditer(
            r'<span class="a-price[^"]*"[^>]*>(.*?)</span>\s*</span>', scope, re.S):
        block = m.group(0)
        if "a-text-price" in block:
            continue
        inner = m.group(1)
        wm = re.search(r'a-price-whole">([\d,.\s]+)', inner)
        fm = re.search(r'a-price-fraction">(\d{1,2})', inner)
        if wm:
            whole = wm.group(1).translate(AR_DIGITS).replace(",", "").strip().rstrip(".")
            frac = fm.group(1) if fm else "00"
            try:
                v = float(f"{whole}.{frac}")
            except ValueError:
                continue
            if 100 <= v <= 200000:
                return v
    for pat in (r'id="priceblock_ourprice"[^>]*>([^<]+)',
                r'id="priceblock_dealprice"[^>]*>([^<]+)',
                r'id="priceblock_saleprice"[^>]*>([^<]+)'):
        m = re.search(pat, scope)
        if m:
            v = parse_price(m.group(1))
            if v is not None:
                return v
    return None


def classify(html, status_code, final_url, asin):
    if status_code in (403, 429, 503):
        return {"status": "blocked", "price": None,
                "reason": f"http_{status_code}"}
    if not html or len(html) < 20000:
        return {"status": "blocked", "price": None, "reason": "short_page"}
    head = html[:120000]
    if any(mk in head for mk in BLOCK_MARKERS):
        return {"status": "blocked", "price": None, "reason": "robot_check"}
    m = re.search(r"/dp/([A-Z0-9]{10})", final_url or "")
    if m and m.group(1) != asin:
        return {"status": "no_price", "price": None}
    price = _price_in_scope(_buybox_scope(html))
    if price is not None:
        return {"status": "priced", "price": price}
    if any(mk in html for mk in OOS_MARKERS):
        return {"status": "out_of_stock", "price": None}
    return {"status": "no_price", "price": None}


def main():
    path = sys.argv[1]
    asins = [ln.strip() for ln in open(path) if ln.strip()]
    from scrapling.fetchers import FetcherSession
    with FetcherSession(impersonate="chrome", retries=2, timeout=30) as s:
        try:
            s.get("https://www.amazon.eg/")
        except Exception:
            pass
        for asin in asins:
            try:
                r = s.get(f"https://www.amazon.eg/dp/{asin}")
                res = classify(r.text or "", r.status, str(r.url), asin)
            except Exception:
                res = {"status": "blocked", "price": None,
                       "reason": "fetch_error"}
            print(json.dumps({"asin": asin, **res}), flush=True)


if __name__ == "__main__":
    main()
