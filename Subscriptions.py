#!/usr/bin/env python3
"""
HTML-first Shopify subscription detector  (NEW, standalone)
===========================================================
Why this exists
---------------
app_detector.py decides "Has Subscription = Yes" ONLY from the per-product
`/products/{handle}.js` endpoint. That endpoint (1) 429s the hardest at scale and
(2) is capped at the first N products, so a store whose subscription product sits
deep in the catalog (e.g. product #57) is wrongly reported "No".

This detector reads the PUBLIC HTML instead. A Shopify product page embeds the
product's full `selling_plan_groups` JSON server-side, and the storefront loads the
subscription app's script on the homepage. So a handful of HTML fetches
(homepage + a spread of product pages) usually reveal the subscription WITHOUT
opening dozens of throttled .js endpoints.

Design principle (the important one)
------------------------------------
The decision is NOT built on any single display phrase like "Subscribe and Save 10%"
(that varies per store, per discount, per language). It is layered:

  1. STRUCTURAL  (primary, language/phrase independent) -> a real selling plan in the
     embedded JSON: non-empty `selling_plan_groups`, `requires_selling_plan":true`,
     or `selling_plan_allocations`.  => uses_subscription = Yes (confirmed)
  2. APP SCRIPT  (attribution / JS-injected widgets) -> a known subscription app's
     asset/host/app_id is present but no plan JSON is in the static HTML (widget
     renders client-side).  => uses_subscription = Likely (app present)
  3. TEXT/ROUTE  (weak, supporting only) -> broad set of purchase-option phrases or a
     subscription portal route, with nothing above.  => uses_subscription = Possible
  4. none of the above across every page read.  => No

So even if the display text is in German, or says "Deliver every 2 weeks", or the
discount is 15%, tiers 1 and 2 still fire. Text is only ever a tie-breaker, never
the thing we hunt for.

Usage
-----
  INPUT_CSV=in.csv OUTPUT_CSV=out.csv \
  PROXY_URL='http://user:pass@host:port' \
  python3 html_detector.py

Credentials live only in the PROXY_URL env var and are masked in logs.
"""

import csv
import os
import re
import sys
import time
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

import requests

# ============================================================
# CONFIGURATION (all overridable by environment)
# ============================================================
INPUT_CSV = os.environ.get("INPUT_CSV", "T0.csv")
OUTPUT_CSV = os.environ.get("OUTPUT_CSV", "New_T0_html.csv")
RESUME = os.environ.get("RESUME", "1") != "0"        # skip domains already in output
TIMEOUT = int(os.environ.get("TIMEOUT", "15"))
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "25"))
MAX_PRODUCT_PAGES = int(os.environ.get("MAX_PRODUCT_PAGES", "6"))  # HTML product pages per store
MAX_PRODUCT_JS = int(os.environ.get("MAX_PRODUCT_JS", "30"))  # tiny product .js probes per store
                                                              # (~3KB each -> can cover many products cheaply)
RETRY_429 = int(os.environ.get("RETRY_429", "3"))    # extra retries when a fetch 429s
RETRY_SLEEP = float(os.environ.get("RETRY_SLEEP", "0.6"))

PROXY_URL = os.environ.get("PROXY_URL", "").strip()
PROXIES = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None
if PROXY_URL:
    os.environ.setdefault("HTTP_PROXY", PROXY_URL)
    os.environ.setdefault("HTTPS_PROXY", PROXY_URL)
    print("[proxy] routing all requests via " + re.sub(r"//[^@]*@", "//***@", PROXY_URL))
else:
    print("[proxy] PROXY_URL not set - running on the direct IP")

HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# ============================================================
# APP FINGERPRINT DATABASE  (mirrors app_detector.py - keep in sync)
#   patterns -> distinctive strings in the page HTML
#   app_ids  -> value inside selling_plan_groups[].app_id (most reliable attribution)
#   routes   -> customer-portal / proxy paths that appear as links in the HTML
# ============================================================
APP_FINGERPRINTS = {
    "Loop Subscriptions": {
        "patterns": ["loopwork.co", "loop_snippets", "d217z8zw4dqir.cloudfront.net",
                     "loop-subscription-script", "loop-subscription-container",
                     "loop-selling-plan-allocation", "assets/loop-widget.js",
                     "/loop_subscriptions", "loopsubscriptions"],
        "app_ids": ["loop", "5284869"],
        "routes": ["/apps/loop_subscriptions", "/apps/loop",
                   "/a/loop_subscriptions/get-subscription-link"],
    },
    "Recharge": {
        "patterns": ["rechargeapps.com", "rechargecdn.com", "rechargepayments",
                     "recharge-subscription", "recharge_subscription", "/tools/recurring"],
        "app_ids": ["recharge", "294517"],
        "routes": ["/tools/recurring/login", "/tools/recurring"],
    },
    "Skio": {
        "patterns": ["skio.com", "skio-subscription", "skio_subscription", "skioplanpicker"],
        "app_ids": ["skio"], "routes": [],
    },
    "Appstle": {
        "patterns": ["appstle.com", "appstle_subscription", "appstle-subscription", "appstle"],
        "app_ids": ["appstle"], "routes": ["/a/subscriptions"],
    },
    "Bold Subscriptions": {
        "patterns": ["boldapps.net", "bold_subscriptions", "bold-subscriptions", "boldsubscriptions"],
        "app_ids": ["bold"], "routes": [],
    },
    "Seal Subscriptions": {
        "patterns": ["sealsubscriptions.com", "seal-subscriptions", "sealsubscriptions"],
        "app_ids": ["seal"], "routes": [],
    },
    "Smartrr": {
        "patterns": ["smartrr.com", "static.smartrr", "smartrr-"],
        "app_ids": ["smartrr", "4836205"], "routes": [],
    },
    "Awtomic": {
        "patterns": ["awtomic.com", "awtomic-", "awtomic"],
        "app_ids": ["awtomic", "bundlesubscriptions"], "routes": [],
    },
    "Stay AI": {
        "patterns": ["stay.ai", "stay-ai", "stayai"],
        "app_ids": ["stay", "5859381"], "routes": [],
    },
    "Ordergroove": {
        "patterns": ["ordergroove.com", "static.ordergroove", "ordergroove"],
        "app_ids": ["ordergroove"], "routes": [],
    },
    "Yotpo Subscriptions": {
        "patterns": ["subscriptions.yotpo.com", "yotpo-subscriptions", "yotpo_subscriptions"],
        "app_ids": ["yotpo"], "routes": [],
    },
    "PayWhirl": {
        "patterns": ["paywhirl.com", "paywhirl"],
        "app_ids": ["paywhirl"], "routes": [],
    },
    "Subify": {
        "patterns": ["subify.app", "subify-widget", "subify_"],
        "app_ids": ["subify"], "routes": [],
    },
    "Recurpay": {
        "patterns": ["recurpay.com", "recurpay"],
        "app_ids": ["recurpay"], "routes": [],
    },
    "Utterbond": {
        "patterns": ["utterbond"],
        "app_ids": ["utterbond", "18d463fb7da4ca64c4511f4aa069dc20"], "routes": [],
    },
    "Easy Subscriptions": {
        "patterns": ["easy-subscription", "easy_subscription"],
        "app_ids": ["easy_subscription"], "routes": [],
    },
    "Kaching Subscriptions": {
        "patterns": ["kaching-subscription", "kaching_subscription", "kachingbundles"],
        "app_ids": ["kaching"], "routes": [],
    },
    "Huckleberry Subscription": {
        "patterns": ["huckleberry-subscription", "huckleberry_subscription", "huckleberry.jp"],
        "app_ids": ["huckleberry"], "routes": [],
    },
    "Mikawaya Subscription": {
        "patterns": ["mikawaya-subscription", "mikawaya_subscription", "mikawaya.jp"],
        "app_ids": ["mikawaya"], "routes": [],
    },
    "Simple Subscriptions": {
        "patterns": ["simple-subscriptions", "simple_subscriptions"],
        "app_ids": ["simple-subscriptions", "simple_subscriptions"], "routes": [],
    },
    "GoSimple Subscriptions": {
        "patterns": ["gosimple.app", "subscriptions.gosimple"],
        "app_ids": ["gosimple"], "routes": [],
    },
    "Propel Subscriptions": {
        "patterns": ["propel-subscription", "propelapp", "propel_subscription"],
        "app_ids": ["propel"], "routes": [],
    },
    "Shopify Subscriptions (native)": {
        "patterns": ["subscriptions_app_block"],
        "app_ids": ["shopify_subscriptions", "shopify-subscriptions",
                    "gid://shopify/app/66228322305"],
        "routes": [],
    },
}

# app_id value -> app name (built from the DB above, for exact attribution)
APPID_TO_NAME = {}
for _name, _d in APP_FINGERPRINTS.items():
    for _aid in _d["app_ids"]:
        APPID_TO_NAME[_aid.lower()] = _name

# Broad, phrase-independent purchase-option TEXT markers (tier-3 support only).
# Deliberately covers many wordings / languages so we never rely on one phrase.
TEXT_MARKERS = [
    "subscribe and save", "subscribe & save", "subscribe and get", "subscribe to save",
    "purchase options", "one-time purchase", "one time purchase", "subscription",
    "subscribe now", "auto-renew", "auto renew", "auto-delivery", "auto delivery",
    "deliver every", "delivery every", "delivery frequency", "ships every",
    "recurring order", "recurring delivery", "save on every", "save on subscription",
    "manage subscription", "manage my subscription", "abonnement", "suscripci",  # fr / es stems
]

# Routes that only appear when a subscription/customer-portal exists.
SUB_ROUTES = ["/tools/recurring", "/apps/subscriptions", "/account/subscriptions",
              "/a/subscriptions", "/apps/loop_subscriptions", "/a/loop_subscriptions",
              "/apps/paywhirl", "/apps/recharge"]

# Hints that look subscription-y but are NOT a selling-plan app (avoid false positives).
HINT_IGNORE = ["shopify-subscription-policy", "shopify-buyer-consent", "subscription-policy",
               "newsletter-subscription", "email-subscription", "subscribe-newsletter",
               "footer-subscription", "subscription-form", "subscriptions-form",
               "/pages/subscription-policy"]

# Generic "unknown app" hunter (same idea as app_detector.py's UNKNOWN_HINT_REGEX).
UNKNOWN_HINT_REGEX = [
    re.compile(r'id="([a-z0-9_-]*subscription[a-z0-9_-]*)"', re.I),
    re.compile(r'shopify-block-[A-Za-z0-9]+__([a-z0-9_]*subscri[a-z0-9_]*)', re.I),
    re.compile(r'src="https?://([a-z0-9.-]+)/[^"]*subscri', re.I),
]

# Structural selling-plan signatures (the authoritative positive).
RE_SPG_NONEMPTY = re.compile(r'"selling_plan_groups"\s*:\s*\[\s*\{')          # non-empty array
RE_REQUIRES_SP = re.compile(r'"requires_selling_plan"\s*:\s*true')
RE_SP_ALLOC = re.compile(r'"selling_plan_allocations"\s*:\s*\[\s*\{')
RE_APPID = re.compile(r'"app_id"\s*:\s*"?([A-Za-z0-9_\-:/]+)"?')
RE_PLAN_NAME = re.compile(r'"selling_plan_groups".{0,400}?"name"\s*:\s*"([^"]{2,60})"', re.S)
RE_PRODUCT_LINK = re.compile(r'/products/([a-z0-9][a-z0-9\-_%]{1,80})', re.I)
RE_IS_SHOPIFY = re.compile(r'cdn\.shopify\.com|Shopify\.theme|myshopify\.com|/cdn/shop/', re.I)
# Any third-party asset host whose name contains "subscription" = a subscription
# app we may not have in the DB (e.g. subscriptions.gosimple.app). Strong signal.
RE_SUB_HOST = re.compile(r'https?://([a-z0-9][a-z0-9.\-]*subscription[a-z0-9.\-]*)', re.I)
SUB_HOST_IGNORE = ["klaviyo", "mailchimp", "omnisend", "newsletter", "privy", "mailmunch",
                   "email", "myshopify.com", "cdn.shopify.com"]
# Links to a dedicated subscription info / portal page on the store itself.
RE_SUB_PAGE_LINK = re.compile(r'href="(/(?:pages|a|apps)/[^"]*subscri[^"]*)"', re.I)

print_lock = Lock()


def clean_domain(raw: str) -> str:
    d = (raw or "").strip().lower()
    d = re.sub(r"^https?://", "", d)
    d = d.split("/")[0].strip().rstrip("/")
    return d


def fetch(url):
    """GET a URL through the proxy, retrying a few times when it 429s.
    Returns (status_code, text) or (None, "") on hard failure."""
    last_status = None
    for attempt in range(RETRY_429 + 1):
        try:
            r = requests.get(url, headers=HEADERS, timeout=TIMEOUT, proxies=PROXIES,
                             allow_redirects=True)
            last_status = r.status_code
            if r.status_code == 200:
                return 200, r.text
            if r.status_code == 429:
                time.sleep(RETRY_SLEEP * (attempt + 1))
                continue
            # other status: no point retrying most of them
            return r.status_code, r.text if r.status_code < 500 else ""
        except requests.exceptions.RequestException:
            time.sleep(RETRY_SLEEP)
    return last_status, ""


def scan_html(html, result):
    """Update `result` in place with every signal found in this HTML blob."""
    low = html.lower()

    # --- tier 1: structural selling-plan JSON (phrase independent) ---
    if RE_SPG_NONEMPTY.search(low) or RE_REQUIRES_SP.search(low) or RE_SP_ALLOC.search(low):
        result["structural"] = True
        # pull app_id(s) sitting next to the selling plans
        for m in RE_APPID.findall(html):
            aid = m.strip().lower()
            if aid and aid not in ("null", "none", ""):
                result["app_ids"].add(aid)
        pm = RE_PLAN_NAME.search(html)
        if pm:
            result["plan_names"].add(pm.group(1).strip())

    # --- tier 2: known app fingerprints (patterns, app_ids, routes) ---
    for name, d in APP_FINGERPRINTS.items():
        hit = None
        for p in d["patterns"]:
            if p.lower() in low and not any(ig in low for ig in HINT_IGNORE if p.lower() in ig):
                hit = p
                break
        if not hit:
            for r_ in d["routes"]:
                if r_.lower() in low:
                    hit = r_
                    break
        if not hit:
            for aid in d["app_ids"]:
                if aid.lower() in result["app_ids"]:
                    hit = "app_id:" + aid
                    break
        if hit:
            result["apps_seen"].add(name)
            result["evidence"].setdefault(name, hit)

    # --- tier 3: routes + broad text markers (weak support) ---
    for rt in SUB_ROUTES:
        if rt in low:
            result["routes_seen"].add(rt)
    for t in TEXT_MARKERS:
        if t in low:
            result["text_markers"].add(t)

    # --- unknown-app hints (names that look like a subscription app we don't know) ---
    for rx in UNKNOWN_HINT_REGEX:
        for g in rx.findall(html):
            g = (g or "").strip().lower()
            if g and not any(ig in g for ig in HINT_IGNORE) and "shopify" not in g:
                result["unknown_hints"].add(g[:60])

    # --- third-party "subscription*" asset hosts = a subscription app (maybe unknown) ---
    for host in RE_SUB_HOST.findall(html):
        host = host.lower().strip().strip("/")
        if host and not any(ig in host for ig in SUB_HOST_IGNORE):
            result["sub_hosts"].add(host[:60])

    if RE_IS_SHOPIFY.search(html):
        result["is_shopify"] = True


def scan_product_js(js_text, result):
    """Read selling plans straight from a product's tiny `.js` JSON (~3KB).
    This is the authoritative structural signal and is 250x cheaper than the
    full product-page HTML, so we can afford to probe many products per store."""
    try:
        d = json.loads(js_text)
    except (ValueError, TypeError):
        return
    spg = d.get("selling_plan_groups") or []
    if spg:
        result["structural"] = True
        for grp in spg:
            aid = grp.get("app_id")
            if aid not in (None, "", "null"):
                result["app_ids"].add(str(aid).lower())
            nm = grp.get("name")
            if nm:
                result["plan_names"].add(str(nm).strip()[:60])

    # variant-based subscriptions: some stores sell the subscription as a product
    # VARIANT / OPTION (e.g. "Monthly Auto-Ship Subscribe & Save 25%") with NO selling
    # plan and no app. The variant/option title is the only reliable public signal.
    parts = [str(v.get("title", "")) for v in (d.get("variants") or [])]
    for o in (d.get("options") or []):
        if isinstance(o, dict):
            parts.append(str(o.get("name", "")))
            parts += [str(x) for x in (o.get("values") or [])]
        else:
            parts.append(str(o))
    blob = " | ".join(parts).lower()
    if any(k in blob for k in ("subscribe", "auto-ship", "autoship", "auto ship",
                               "auto-renew", "auto renew", "auto-delivery", "subscription")):
        result["variant_sub"] = True


def resolve_app(result):
    """Pick the best app name from everything collected."""
    # exact attribution from a selling-plan app_id wins
    for aid in result["app_ids"]:
        if aid in APPID_TO_NAME:
            return APPID_TO_NAME[aid]
    # a known fingerprint seen on the site
    if result["apps_seen"]:
        # prefer one that also owns a seen app_id, else any
        return sorted(result["apps_seen"])[0] if len(result["apps_seen"]) == 1 \
            else " | ".join(sorted(result["apps_seen"]))
    # an unrecognised app_id sitting on real selling plans
    for aid in result["app_ids"]:
        if aid not in ("shopify", "shopify_subscriptions"):
            return f"Unknown (app_id: {aid})"
    # a third-party "subscription*" asset host (unknown vendor)
    if result["sub_hosts"]:
        return f"Unknown subscription app ({sorted(result['sub_hosts'])[0]})"
    if result["unknown_hints"]:
        return f"Unknown ({sorted(result['unknown_hints'])[0]})"
    return ""


def get_handles(base, home_html, coll_html=""):
    """Collect product handles from several sources (ordered, de-duplicated), so
    discovery never depends on one throttled/non-standard endpoint:
    homepage + /collections/all (already fetched) -> sitemap index + product
    sitemaps -> products.json. Stores vary: some 400 on /sitemap_products_1.xml,
    some 403 the homepage, some hide /products.json - cover all of them."""
    handles, seen = [], set()

    def add(h):
        h = (h or "").lower().strip().split("?")[0].split("#")[0]
        if h and h not in seen and "/" not in h:
            seen.add(h)
            handles.append(h)

    for h in RE_PRODUCT_LINK.findall(home_html or ""):
        add(h)
    for h in RE_PRODUCT_LINK.findall(coll_html or ""):
        add(h)

    # follow the sitemap index to the product sitemap(s)
    if len(handles) < 60:
        st, idx = fetch(base + "/sitemap.xml")
        if idx:
            sms = re.findall(r'<loc>\s*([^<]*product[^<]*\.xml[^<]*)</loc>', idx, re.I)
            for sm in sms[:4]:
                if len(handles) >= 60:
                    break
                st, xml = fetch(sm)
                for h in RE_PRODUCT_LINK.findall(xml or ""):
                    add(h)

    # direct guess + products.json fallback
    if len(handles) < MAX_PRODUCT_PAGES:
        st, xml = fetch(base + "/sitemap_products_1.xml")
        for h in RE_PRODUCT_LINK.findall(xml or ""):
            add(h)
    if len(handles) < MAX_PRODUCT_PAGES:
        st, pj = fetch(base + "/products.json?limit=250")
        if pj:
            try:
                for p in json.loads(pj).get("products", []):
                    add(p.get("handle"))
            except (ValueError, TypeError):
                pass

    return handles


def detect(domain, original_url=""):
    base = f"https://{domain}"
    result = {
        "domain": domain, "original_url": original_url,
        "structural": False, "is_shopify": False,
        "app_ids": set(), "apps_seen": set(), "evidence": {},
        "plan_names": set(), "routes_seen": set(), "text_markers": set(),
        "unknown_hints": set(), "sub_hosts": set(), "variant_sub": False,
        "pages_checked": 0, "fetched_products": 0, "listing_ok": False,
        "home_status": None, "error": "",
    }

    # homepage (do NOT bail if it 403s - other sources may still work)
    status, home = fetch(base)
    if home:
        result["pages_checked"] += 1
        result["listing_ok"] = True
        scan_html(home, result)
    else:
        result["home_status"] = status

    # /collections/all: a strong source - it lists products AND usually carries the
    # subscription app's own asset tag, so SCAN it, don't just mine handles from it.
    st, coll = fetch(base + "/collections/all")
    if coll:
        result["pages_checked"] += 1
        result["listing_ok"] = True
        scan_html(coll, result)

    # a dedicated subscription info/portal page is a strong signal and often carries
    # the app's asset host even when product pages are widget-only (e.g. GoSimple).
    for hay in (home or "", coll or ""):
        m = RE_SUB_PAGE_LINK.search(hay)
        if m and "policy" not in m.group(1).lower():
            st, sp = fetch(base + m.group(1))
            if sp:
                result["pages_checked"] += 1
                scan_html(sp, result)
            break

    # product probing (products.json / .js / selling plans) only makes sense on
    # Shopify; on a non-Shopify store skip it (we will label it "Not Shopify").
    handles = get_handles(base, home or "", coll or "") if result["is_shopify"] else []

    # Probe product selling plans via the tiny `.js` endpoint. It is ~3KB (vs ~800KB
    # for the full product page), so we spread a WIDE sample across the catalog -
    # this catches stores that put a subscription on only a few deep products with
    # no site-wide app script (e.g. caramelly.in). Stop at the first confirmed plan.
    if handles and not result["structural"]:
        if len(handles) > MAX_PRODUCT_JS:
            step = len(handles) / float(MAX_PRODUCT_JS)
            idxs = sorted(set(int(i * step) for i in range(MAX_PRODUCT_JS)))
            sample = [handles[i] for i in idxs]
        else:
            sample = handles
        for h in sample:
            if result["structural"]:
                break  # confirmed, stop spending requests
            st, js = fetch(f"{base}/products/{h}.js")
            if js:
                result["pages_checked"] += 1
                result["fetched_products"] += 1
                scan_product_js(js, result)

    if not result["listing_ok"] and result["fetched_products"] == 0:
        result["error"] = (f"HTTP {result['home_status']}"
                           if result["home_status"] else "unreachable")

    return finalize(result)


def finalize(result):
    app = resolve_app(result)
    weak = {"subscription", "one-time purchase", "one time purchase"}
    # decision tiers (positive evidence first; honest "Unknown" before a false "No")
    if result["structural"]:
        uses, conf = "Yes", "confirmed (selling plan in HTML)"
    elif result["variant_sub"]:
        uses, conf = "Yes", "variant-based subscription (Subscribe/Auto-Ship option)"
    elif result["apps_seen"] or result["sub_hosts"] or any(a in APPID_TO_NAME for a in result["app_ids"]):
        uses, conf = "Likely", "app present (widget / JS-injected)"
    elif result["listing_ok"] and not result["is_shopify"]:
        # the whole method (products.json / .js / selling_plan_groups) is Shopify-only;
        # a non-Shopify store (e.g. WooCommerce) is out of scope, not a "No"
        uses, conf = "Not Shopify", "not a Shopify store - out of scope (Shopify-only detector)"
    elif result["unknown_hints"] or result["routes_seen"]:
        uses, conf = "Possible", "subscription route/hint only"
    elif len(result["text_markers"] - weak) >= 2:
        uses, conf = "Possible", "purchase-option text only"
    elif result["error"]:
        uses, conf = "Unknown", "site unreachable - recheck"
    elif result["fetched_products"] == 0:
        # we never managed to open a single product page: a "No" would be a guess
        uses, conf = "Unknown", "no product page opened (blocked) - recheck"
    else:
        uses, conf = "No", "no signal across pages checked"

    return {
        "Domain": result["domain"],
        "Original URL": result["original_url"],
        "Shopify": "Yes" if result["is_shopify"] else "Unknown",
        "Uses Subscription": uses,
        "Confidence": conf,
        "App": app or "-",
        "App IDs": " | ".join(sorted(result["app_ids"])) or "-",
        "Apps Seen": " | ".join(sorted(result["apps_seen"])) or "-",
        "Plan Names": " | ".join(sorted(result["plan_names"])) or "-",
        "Routes": " | ".join(sorted(result["routes_seen"])) or "-",
        "Text Markers": " | ".join(sorted(result["text_markers"])) or "-",
        "Unknown Hints": " | ".join(sorted(result["unknown_hints"] | result["sub_hosts"])) or "-",
        "Pages Checked": result["pages_checked"],
        "Error": result["error"] or "-",
    }


COLUMNS = ["Domain", "Original URL", "Shopify", "Uses Subscription", "Confidence",
           "App", "App IDs", "Apps Seen", "Plan Names", "Routes", "Text Markers",
           "Unknown Hints", "Pages Checked", "Error"]


def load_done(path):
    done = set()
    if RESUME and os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8-sig", newline="") as f:
                for row in csv.DictReader(f):
                    d = (row.get("Domain") or "").strip().lower()
                    if d:
                        done.add(d)
        except Exception as e:
            print(f"[resume] could not read {path} ({e}) - starting fresh")
    return done


def read_input(path):
    rows = []
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        first = next(reader, None)
        # treat the first row as a header if it does not look like a domain
        if first and not re.search(r"\.[a-z]{2,}", (first[0] or "").lower()):
            pass  # header consumed
        elif first:
            rows.append(first)
        for r in reader:
            if r:
                rows.append(r)
    return rows


def main():
    done = load_done(OUTPUT_CSV)
    rows = read_input(INPUT_CSV)
    tasks = []
    for r in rows:
        dom = clean_domain(r[0] if r else "")
        url = r[1].strip() if len(r) > 1 else ""
        if dom and dom not in done:
            tasks.append((dom, url))

    print(f"[input] {INPUT_CSV}  ->  {len(rows)} rows, {len(tasks)} to check "
          f"({len(done)} already done)")
    print(f"[config] workers={MAX_WORKERS} product_pages={MAX_PRODUCT_PAGES} "
          f"retry_429={RETRY_429} timeout={TIMEOUT}s")
    if not tasks:
        print("[done] nothing to do")
        return

    new_file = not (RESUME and os.path.exists(OUTPUT_CSV))
    f = open(OUTPUT_CSV, "a", encoding="utf-8", newline="")
    writer = csv.DictWriter(f, fieldnames=COLUMNS)
    if new_file:
        writer.writeheader()
    write_lock = Lock()
    done_count = [0]
    total = len(tasks)

    def work(t):
        dom, url = t
        try:
            return detect(dom, url)
        except Exception as e:
            return {c: "" for c in COLUMNS} | {"Domain": dom, "Original URL": url,
                                               "Uses Subscription": "No",
                                               "Confidence": "exception",
                                               "Error": f"{type(e).__name__}: {e}"[:80]}

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(work, t): t for t in tasks}
        for fut in as_completed(futs):
            res = fut.result()
            with write_lock:
                writer.writerow(res)
                f.flush()
                done_count[0] += 1
                n = done_count[0]
            tag = {"Yes": "✅", "Likely": "🟡", "Possible": "🔵", "No": "⭕"}.get(
                res["Uses Subscription"], "❓")
            if res["Error"] not in ("-", ""):
                tag = "❌"
            with print_lock:
                print(f"[{n}/{total}] {res['Domain']} {tag} "
                      f"{res['Uses Subscription']} | {res['App']} | {res['Confidence']}"
                      + (f" | {res['Error']}" if res['Error'] not in ('-', '') else ""))

    f.close()
    print(f"\n[saved] {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
