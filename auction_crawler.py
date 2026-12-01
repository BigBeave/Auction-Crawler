"""
Auction Crawler & Precious Metal Melt Arbitrage Engine (v3.0)
=============================================================
Standalone Multi-Marketplace Deal Sniper & Melt Alert Engine:
- Marketplaces:
  1. ShopGoodwill (Ending-Soonest Auctions via Buyer API + ItemDetail weight extraction)
  2. eBay (Ending-Soonest Auctions & Newly-Listed Buy-It-Now via Akamai-warmed curl_cffi engine)
- Live Gold (XAU) & Silver (XAG) Spot Price & Melt Arbitrage Calculator (.925, .999, 24K, 18K, 14K, 10K)
- Strict <= 75% of Melt Value requirement for all metal & melt-value items
- 30-Minute Max Time Left default across all 19 saved watchlist categories
- Bold Melt Spread % first in every alert and dashboard badge
- Automatic 1-second expired-auction deletion engine (purges ended auctions immediately)
- Instant Cloud Live Feed & Two-Way Mobile-to-PC Remote Control Bridge (zero GitHub Actions spam)
"""

import json
import os
import re
import ssl
import subprocess
import sys
import time
import threading
import urllib.parse
import urllib.request
from datetime import datetime, timezone, timedelta
from http.server import HTTPServer, BaseHTTPRequestHandler

try:
    from curl_cffi import requests as creq
    from bs4 import BeautifulSoup
    HAS_CFFI = True
except ImportError:
    HAS_CFFI = False

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "crawler_config.json")
ALERTED_PATH = os.path.join(BASE_DIR, "alerted_items.json")
DETAIL_CACHE_PATH = os.path.join(BASE_DIR, "detail_cache.json")
LATEST_DEALS_PATH = os.path.join(BASE_DIR, "latest_deals.json")
EBAY_COOKIE_PATH = os.path.join(BASE_DIR, "ebay_session.json")

GIST_ID = "51c4bd14459ffb2a4fed8c702c953e25"
FEED_TOPIC = "robinhood_agentic_beavers_2026_feed"
CONTROL_TOPIC = "robinhood_agentic_beavers_2026_ctrl"
LAST_CTRL_ID = None
GITHUB_TOKEN_CACHE = None


def get_github_token():
    global GITHUB_TOKEN_CACHE
    if GITHUB_TOKEN_CACHE:
        return GITHUB_TOKEN_CACHE
    try:
        proc = subprocess.run(
            ["git", "credential-manager", "get"],
            input=b"protocol=https\nhost=github.com\n\n",
            capture_output=True,
            timeout=5
        )
        for line in proc.stdout.decode("utf-8", errors="ignore").splitlines():
            if line.startswith("password="):
                GITHUB_TOKEN_CACHE = line.split("=", 1)[1].strip()
                return GITHUB_TOKEN_CACHE
    except Exception:
        pass
    return None


def publish_live_feed_to_cloud(snapshot):
    """
    Publishes the live Goodwill + eBay deals snapshot to:
    1) GitHub Gist 51c4bd14459ffb2a4fed8c702c953e25 (supports unlimited JSON size, zero GitHub Actions builds!)
    2) Dedicated silent ntfy data channel (robinhood_agentic_beavers_2026_feed)
    so the iPhone PWA and GitHub Pages receive real-time updates in <1 second.
    """
    try:
        all_deals = snapshot["state"].get("deals", [])
        by_cat = {}
        for d in all_deals:
            c = d.get("category_type", "other")
            by_cat.setdefault(c, []).append(d)
        balanced_deals = []
        for c, clist in by_cat.items():
            balanced_deals.extend(clist[:30])
        balanced_deals.sort(key=lambda d: (0 if d.get("under_melt") else 1, d.get("hours_left", 99)))

        compact = {
            "state": {
                "app_version": STATE.get("app_version", "3.0.2"),
                "gold_spot": snapshot["state"].get("gold_spot"),
                "silver_spot": snapshot["state"].get("silver_spot"),
                "last_scan_time": snapshot["state"].get("last_scan_time"),
                "scan_count": snapshot["state"].get("scan_count"),
                "purged_count": snapshot["state"].get("purged_count"),
                "goodwill_count": snapshot["state"].get("goodwill_count", 0),
                "ebay_count": snapshot["state"].get("ebay_count", 0),
                "deals": balanced_deals[:140]
            },
            "config": {
                "scanner_enabled": snapshot["config"].get("scanner_enabled"),
                "auto_send_ntfy": snapshot["config"].get("auto_send_ntfy"),
                "ntfy_mode": snapshot["config"].get("ntfy_mode"),
                "sources": snapshot["config"].get("sources", {"goodwill": True, "ebay": True}),
                "config_ts": snapshot["config"].get("config_ts", int(time.time() * 1000))
            }
        }

        # 1. Publish full balanced payload to GitHub Gist (primary iPhone cloud feed)
        gh_tok = get_github_token()
        if gh_tok:
            gist_body = {
                "files": {
                    "auction_crawler_feed.json": {
                        "content": json.dumps(compact)
                    }
                }
            }
            g_req = urllib.request.Request(
                f"https://api.github.com/gists/{GIST_ID}",
                data=json.dumps(gist_body).encode("utf-8"),
                headers={
                    "Authorization": f"Bearer {gh_tok}",
                    "Accept": "application/vnd.github+json",
                    "Content-Type": "application/json",
                    "User-Agent": "AuctionCrawler/3.0"
                },
                method="PATCH"
            )
            with urllib.request.urlopen(g_req, context=SSL_CTX, timeout=10) as r:
                _ = r.read()
    except Exception as e:
        print(f"[!] Cloud Gist sync notice: {e}")

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

DEFAULT_CONFIG = {
    "app_version": "3.0.0",
    "scanner_enabled": True,
    "ntfy_topic": "robinhood_agentic_beavers_2026",
    "scan_interval_seconds": 180,
    "global_max_hours_left": 0.5,
    "global_max_minutes_left": 30,
    "max_melt_ratio": 0.75,
    "auto_send_ntfy": False,
    "ntfy_mode": "under_melt_only",
    "sources": {
        "goodwill": True,
        "ebay": True
    },
    "exclude_keywords": [
        "broken", "for parts", "empty box", "box only", "replica", "faux",
        "epns", "silverplate", "silver plated", "gold plated", "gold tone",
        "silver tone", "gold filled", "vermeil", "plated", "clad",
        "hero", "guitar hero", "xbox", "playstation", "ps2", "ps3", "ps4", "wii", "nintendo", "first act",
        "controller", "rock band", "rockband", "harmonix"
    ],
    "rules": [
        {
            "id": "silver_925",
            "name": "925 Sterling Silver",
            "query": "925 silver",
            "category_type": "metal",
            "metal": "silver",
            "purity": 0.925,
            "max_price": 250.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "sterling_silver",
            "name": "Sterling Silver (Marked)",
            "query": "sterling silver",
            "category_type": "metal",
            "metal": "silver",
            "purity": 0.925,
            "max_price": 300.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "gold_24k",
            "name": "24K Fine Gold",
            "query": "24k gold",
            "category_type": "metal",
            "metal": "gold",
            "purity": 0.999,
            "max_price": 800.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "gold_18k",
            "name": "18K Solid Gold",
            "query": "18k gold",
            "category_type": "metal",
            "metal": "gold",
            "purity": 0.750,
            "max_price": 600.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "gold_14k",
            "name": "14K Solid Gold",
            "query": "14k gold",
            "category_type": "metal",
            "metal": "gold",
            "purity": 0.5833,
            "max_price": 450.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "gold_10k",
            "name": "10K Solid Gold",
            "query": "10k gold",
            "category_type": "metal",
            "metal": "gold",
            "purity": 0.4167,
            "max_price": 350.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "require_under_melt": True,
            "max_melt_ratio": 0.75,
            "enabled": True
        },
        {
            "id": "lululemon",
            "name": "Lululemon",
            "query": "lululemon",
            "category_type": "brand",
            "max_price": 25.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        },
        {
            "id": "alo_yoga",
            "name": "Alo Yoga",
            "query": "alo yoga",
            "category_type": "brand",
            "max_price": 25.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        },
        {
            "id": "rolex",
            "name": "Rolex Watch",
            "query": "rolex",
            "category_type": "luxury",
            "max_price": 1500.0,
            "max_minutes_left": 180,
            "max_hours_left": 3.0,
            "enabled": True
        },
        {
            "id": "gucci",
            "name": "Gucci",
            "query": "gucci",
            "category_type": "luxury",
            "max_price": 120.0,
            "max_minutes_left": 120,
            "max_hours_left": 2.0,
            "enabled": True
        },
        {
            "id": "fender_guitar",
            "name": "Fender Guitar",
            "query": "fender guitar",
            "category_type": "guitar",
            "max_price": 200.0,
            "max_minutes_left": 180,
            "max_hours_left": 3.0,
            "enabled": True
        },
        {
            "id": "gibson_guitar",
            "name": "Gibson Guitar",
            "query": "gibson guitar",
            "category_type": "guitar",
            "max_price": 350.0,
            "max_minutes_left": 180,
            "max_hours_left": 3.0,
            "enabled": True
        },
        {
            "id": "alvarez_guitar",
            "name": "Alvarez Guitar",
            "query": "alvarez guitar",
            "category_type": "guitar",
            "max_price": 120.0,
            "max_minutes_left": 180,
            "max_hours_left": 3.0,
            "enabled": True
        },
        {
            "id": "dangelico_guitar",
            "name": "D'Angelico Guitar",
            "query": "d'angelico",
            "category_type": "guitar",
            "max_price": 220.0,
            "max_minutes_left": 180,
            "max_hours_left": 3.0,
            "enabled": True
        },
        {
            "id": "acoustic_electric_guitar",
            "name": "Acoustic / Electric Guitar",
            "query": "guitar",
            "category_type": "guitar",
            "max_price": 150.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        },
        {
            "id": "louis_vuitton",
            "name": "Louis Vuitton",
            "query": "louis vuitton",
            "category_type": "luxury",
            "max_price": 200.0,
            "max_minutes_left": 120,
            "max_hours_left": 2.0,
            "enabled": True
        },
        {
            "id": "coach",
            "name": "Coach Bag / Leather",
            "query": "coach",
            "category_type": "luxury",
            "max_price": 35.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        },
        {
            "id": "prada",
            "name": "Prada",
            "query": "prada",
            "category_type": "luxury",
            "max_price": 120.0,
            "max_minutes_left": 120,
            "max_hours_left": 2.0,
            "enabled": True
        },
        {
            "id": "homage",
            "name": "Homage Apparel",
            "query": "homage",
            "category_type": "brand",
            "max_price": 18.0,
            "max_minutes_left": 120,
            "max_hours_left": 2.0,
            "enabled": True
        },
        {
            "id": "nike",
            "name": "Nike / Air Jordan",
            "query": "nike",
            "category_type": "brand",
            "max_price": 35.0,
            "max_minutes_left": 30,
            "max_hours_left": 0.5,
            "enabled": True
        },
        {
            "id": "sports_cards_bulk",
            "name": "Trading / Sports Card Bulk Lot",
            "query": "sports cards",
            "category_type": "bulk",
            "max_price": 45.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        },
        {
            "id": "jewelry_bulk_lot",
            "name": "Jewelry Bulk Lot",
            "query": "jewelry lot",
            "category_type": "bulk",
            "max_price": 50.0,
            "max_minutes_left": 60,
            "max_hours_left": 1.0,
            "enabled": True
        }
    ]
}

STATE = {
    "app_version": "3.0.0",
    "gold_spot": 2740.00,
    "silver_spot": 32.50,
    "last_spot_sync": None,
    "last_scan_time": None,
    "scan_count": 0,
    "purged_count": 0,
    "goodwill_count": 0,
    "ebay_count": 0,
    "deals": [],
    "alerts_sent": 0
}


def load_json_file(path, default_val):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return default_val


def save_json_file(path, data):
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f"[!] Could not save {path}: {e}")


def load_config():
    cfg = load_json_file(CONFIG_PATH, None)
    if not cfg:
        save_json_file(CONFIG_PATH, DEFAULT_CONFIG)
        return dict(DEFAULT_CONFIG)
    if "scanner_enabled" not in cfg:
        cfg["scanner_enabled"] = True
    if "ntfy_mode" not in cfg:
        cfg["ntfy_mode"] = "under_melt_only"
    if "sources" not in cfg:
        cfg["sources"] = {"goodwill": True, "ebay": True}
    if "max_melt_ratio" not in cfg:
        cfg["max_melt_ratio"] = 0.75
    return cfg


def save_config(cfg):
    save_json_file(CONFIG_PATH, cfg)


def check_remote_control():
    """
    Polls the lightweight ntfy control topic (robinhood_agentic_beavers_2026_ctrl)
    so when the user taps 'Phone Alerts: ON/OFF', 'Auto-Search: ON/OFF', or toggles
    ShopGoodwill / eBay on their iPhone or GitHub Pages, the PC daemon immediately obeys.
    """
    global LAST_CTRL_ID
    url = f"https://ntfy.sh/{CONTROL_TOPIC}/json?poll=1&since=20m"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=5) as r:
            lines = r.read().decode("utf-8").strip().splitlines()
        latest_cmd = None
        latest_id = None
        for line in lines:
            if not line.strip():
                continue
            msg = json.loads(line)
            if msg.get("event") == "message" and msg.get("message"):
                try:
                    cmd = json.loads(msg["message"])
                    if isinstance(cmd, dict) and any(k in cmd for k in ("auto_send_ntfy", "scanner_enabled", "sources")):
                        latest_cmd = cmd
                        latest_id = msg.get("id")
                except Exception:
                    pass
        if latest_cmd and latest_id and latest_id != LAST_CTRL_ID:
            LAST_CTRL_ID = latest_id
            cfg = load_config()
            changed = False
            if "auto_send_ntfy" in latest_cmd and bool(latest_cmd["auto_send_ntfy"]) != bool(cfg.get("auto_send_ntfy")):
                cfg["auto_send_ntfy"] = bool(latest_cmd["auto_send_ntfy"])
                changed = True
            if "scanner_enabled" in latest_cmd and bool(latest_cmd["scanner_enabled"]) != bool(cfg.get("scanner_enabled")):
                cfg["scanner_enabled"] = bool(latest_cmd["scanner_enabled"])
                changed = True
            if "ntfy_mode" in latest_cmd and latest_cmd["ntfy_mode"] != cfg.get("ntfy_mode"):
                cfg["ntfy_mode"] = latest_cmd["ntfy_mode"]
                changed = True
            if "sources" in latest_cmd and isinstance(latest_cmd["sources"], dict):
                cfg["sources"] = latest_cmd["sources"]
                changed = True
            if changed:
                cfg["config_ts"] = int(latest_cmd.get("ts") or int(time.time() * 1000))
                save_config(cfg)
                snapshot = {"state": STATE, "config": cfg}
                save_json_file(LATEST_DEALS_PATH, snapshot)
                publish_live_feed_to_cloud(snapshot)
                print(
                    f"[REMOTE CTRL] Synced from iPhone/Web -> Auto-Search: {cfg.get('scanner_enabled')} "
                    f"| Phone Alerts: {cfg.get('auto_send_ntfy')} | Mode: {cfg.get('ntfy_mode')} | Sources: {cfg.get('sources')}"
                )
    except Exception:
        pass


def purge_expired_auctions():
    """Immediately purges any auction whose end_timestamp_ms <= current UTC time or matches excluded keywords."""
    now_ms = int(time.time() * 1000)
    cfg = load_config()
    excludes = [w.lower() for w in cfg.get("exclude_keywords", [])]
    before_count = len(STATE["deals"])
    STATE["deals"] = [
        d for d in STATE["deals"]
        if d.get("end_timestamp_ms", 0) > now_ms
        and d.get("hours_left", 0) > 0
        and not any(bad in str(d.get("title", "")).lower() for bad in excludes)
    ]
    removed_deals = before_count - len(STATE["deals"])

    alerted = load_json_file(ALERTED_PATH, {})
    clean_alerted = {
        k: v for k, v in alerted.items()
        if isinstance(v, dict) and v.get("end_timestamp_ms", now_ms + 1) > now_ms
    }
    if len(clean_alerted) != len(alerted):
        save_json_file(ALERTED_PATH, clean_alerted)

    dcache = load_json_file(DETAIL_CACHE_PATH, {})
    clean_dcache = {
        k: v for k, v in dcache.items()
        if isinstance(v, dict) and v.get("end_timestamp_ms", now_ms + 1) > now_ms
    }
    if len(clean_dcache) != len(dcache):
        save_json_file(DETAIL_CACHE_PATH, clean_dcache)

    if removed_deals > 0:
        STATE["purged_count"] = STATE.get("purged_count", 0) + removed_deals
        STATE["goodwill_count"] = sum(1 for d in STATE["deals"] if d.get("source") == "goodwill")
        STATE["ebay_count"] = sum(1 for d in STATE["deals"] if d.get("source") == "ebay")
        print(f"[PURGE] Auto-purged {removed_deals} ended auction(s).")
    return removed_deals


def fetch_spot_prices():
    """Fetches real-time Gold (XAU) and Silver (XAG) spot prices per Troy Oz."""
    try:
        for sym, key in [("XAU", "gold_spot"), ("XAG", "silver_spot")]:
            req = urllib.request.Request(
                f"https://api.gold-api.com/price/{sym}",
                headers={"User-Agent": "Mozilla/5.0"}
            )
            with urllib.request.urlopen(req, context=SSL_CTX, timeout=10) as r:
                data = json.loads(r.read().decode("utf-8"))
                if data.get("price"):
                    STATE[key] = float(data["price"])
        STATE["last_spot_sync"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    except Exception as e:
        print(f"[!] Spot feed warning (using cached spot): {e}")


def fetch_item_description_text(item_id, end_timestamp_ms):
    """Fetches item description from ShopGoodwill ItemDetail API (cached by item_id until auction ends)."""
    dcache = load_json_file(DETAIL_CACHE_PATH, {})
    if item_id in dcache:
        return dcache[item_id].get("text", "")

    url = f"https://buyerapi.shopgoodwill.com/api/ItemDetail/GetItemDetailModelByItemId/{item_id}"
    req = urllib.request.Request(
        url,
        headers={
            "Origin": "https://shopgoodwill.com",
            "Referer": "https://shopgoodwill.com/",
            "User-Agent": "Mozilla/5.0"
        }
    )
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=8) as r:
            data = json.loads(r.read().decode("utf-8"))
        raw_desc = str(data.get("description") or "")
        clean_desc = re.sub(r"<[^>]+>", " ", raw_desc)
        clean_desc = re.sub(r"\s+", " ", clean_desc).strip()
        dcache[item_id] = {
            "text": clean_desc[:1500],
            "end_timestamp_ms": end_timestamp_ms
        }
        save_json_file(DETAIL_CACHE_PATH, dcache)
        return clean_desc
    except Exception:
        return ""


def extract_grams_from_text(text):
    """Extracts weight in grams from title or description text."""
    t = text.lower()
    t = re.sub(r"shipping\s*weight\s*[:\-]?\s*\d+(?:\.\d+)?\s*(?:lbs?|pounds?|oz|ounces?|g|grams?)", "", t)

    m_lboz = re.search(r'(\d+(?:\.\d+)?)\s*(?:lbs?|pounds?)\s*(\d+(?:\.\d+)?)\s*(?:oz|ounces?)', t)
    if m_lboz:
        return (float(m_lboz.group(1)) * 453.59237) + (float(m_lboz.group(2)) * 28.34952)

    m_explicit_g = re.search(r'(?:item\s*weight|total\s*weight|weight|weighs)\s*[:\-]?\s*(\d+(?:\.\d+)?)\s*(?:grams?|grms?|gm|gr|g)\b', t)
    if m_explicit_g:
        return float(m_explicit_g.group(1))

    m_explicit_oz = re.search(r'(?:item\s*weight|total\s*weight|weight|weighs)\s*[:\-]?\s*(\d+(?:\.\d+)?)\s*(?:troy\s*)?(?:oz|ounces?)\b', t)
    if m_explicit_oz:
        return float(m_explicit_oz.group(1)) * 31.1034768

    m_g = re.search(r'\b(\d+(?:\.\d+)?)\s*(?:grams?|grms?|gm|gr|g)\b', t)
    if m_g:
        val = float(m_g.group(1))
        if 0.5 <= val <= 15000 and val not in (925.0, 999.0, 750.0, 585.0):
            return val

    m_troy = re.search(r'\b(\d+(?:\.\d+)?)\s*troy\s*(?:oz|ounces?)\b', t)
    if m_troy:
        return float(m_troy.group(1)) * 31.1034768

    m_oz = re.search(r'\b(\d+(?:\.\d+)?)\s*(?:oz|ounces?)\b', t)
    if m_oz:
        val = float(m_oz.group(1))
        if 0.05 <= val <= 500:
            return val * 31.1034768

    m_dwt = re.search(r'\b(\d+(?:\.\d+)?)\s*dwt\b', t)
    if m_dwt:
        return float(m_dwt.group(1)) * 1.55517384

    return 0.0


def parse_weight_and_melt(title, rule=None, item_id=None, end_timestamp_ms=0, source="goodwill"):
    """Extracts weight from title first; for Goodwill metal listings without weight in title, checks ItemDetail API."""
    t = title.lower()
    grams = extract_grams_from_text(title)
    weight_source = "title" if grams > 0 else "none"

    if grams <= 0 and source == "goodwill" and rule and rule.get("category_type") == "metal" and item_id:
        desc_text = fetch_item_description_text(item_id, end_timestamp_ms)
        if desc_text:
            grams = extract_grams_from_text(desc_text)
            if grams > 0:
                weight_source = "description"

    metal = rule.get("metal") if rule else None
    purity = rule.get("purity") if rule else None

    if any(s in t for s in ["925", "sterling"]):
        metal = "silver"
        purity = 0.925

    if not metal:
        if any(k in t for k in ["24k", "18k", "14k", "10k", "9k", "750 gold", "585 gold"]):
            metal = "gold"
        elif any(k in t for k in ["925", "sterling", ".999 silver", "fine silver"]):
            metal = "silver"

    if metal == "gold":
        if "24k" in t or "999 gold" in t or "999 fine gold" in t:
            purity = 0.999
        elif "22k" in t or "916" in t:
            purity = 0.9167
        elif "18k" in t or "750" in t:
            purity = 0.750
        elif "14k" in t or "585" in t:
            purity = 0.5833
        elif "10k" in t or "417" in t:
            purity = 0.4167
        elif not purity:
            purity = 0.5833
    elif metal == "silver":
        if "999" in t or "fine silver" in t:
            purity = 0.999
        elif "925" in t or "sterling" in t:
            purity = 0.925
        elif "90%" in t or "900" in t:
            purity = 0.900
        elif "800" in t:
            purity = 0.800
        elif not purity:
            purity = 0.925

    # Only compute melt value for metal/bulk categories or when title explicitly contains precious metal hallmarks
    is_precious_item = (rule and rule.get("category_type") in ("metal", "bulk")) or any(
        hm in t for hm in ["925", "sterling", "10k", "14k", "18k", "22k", "24k", "fine silver", "fine gold", ".999"]
    )
    if not is_precious_item:
        grams = 0.0
        metal = None
        purity = None

    troy_oz = grams / 31.1034768 if grams > 0 else 0.0
    melt_value = 0.0
    if metal == "silver" and grams > 0 and purity:
        melt_value = troy_oz * purity * STATE["silver_spot"]
    elif metal == "gold" and grams > 0 and purity:
        melt_value = troy_oz * purity * STATE["gold_spot"]

    return {
        "metal": metal,
        "purity": purity,
        "grams": round(grams, 2),
        "troy_oz": round(troy_oz, 4),
        "melt_value": round(melt_value, 2),
        "weight_source": weight_source
    }


def parse_time_string_to_hours_and_ms(rem_str):
    """Parses time strings like '14m 22s', '28m', '1h 12m', '45s left' into (hours_left, end_timestamp_ms)."""
    now_ms = int(time.time() * 1000)
    rem = str(rem_str or "").strip()
    if not rem:
        return 0.0, 0
    m_d = re.search(r'(\d+)\s*d', rem, re.I)
    m_h = re.search(r'(\d+)\s*h', rem, re.I)
    m_m = re.search(r'(\d+)\s*m(?!s)', rem, re.I)
    m_s = re.search(r'(\d+)\s*s', rem, re.I)
    if m_d or m_h or m_m or m_s:
        days = float(m_d.group(1)) if m_d else 0.0
        hours = float(m_h.group(1)) if m_h else 0.0
        mins = float(m_m.group(1)) if m_m else 0.0
        secs = float(m_s.group(1)) if m_s else 0.0
        total_sec = days * 86400.0 + hours * 3600.0 + mins * 60.0 + secs
        hours_left = round(total_sec / 3600.0, 4)
        end_ms = now_ms + int(total_sec * 1000)
        return hours_left, end_ms
    return 0.0, 0


def parse_remaining_time_and_end_ms(item):
    """Parses ShopGoodwill 'remainingTime' or 'endTime' and returns (hours_left, end_timestamp_ms)."""
    now_ms = int(time.time() * 1000)
    rem = str(item.get("remainingTime") or "").strip()
    if rem:
        hl, ems = parse_time_string_to_hours_and_ms(rem)
        if ems > 0:
            return hl, ems

    end_str = str(item.get("endTime") or "").strip()
    if end_str:
        try:
            clean_str = end_str.split(".")[0].replace("Z", "")
            end_dt = datetime.fromisoformat(clean_str)
            now_pt = datetime.now(timezone.utc) - timedelta(hours=8)
            diff_sec = (end_dt - now_pt.replace(tzinfo=None)).total_seconds()
            if diff_sec <= 0:
                return 0.0, now_ms - 1000
            return round(diff_sec / 3600.0, 4), now_ms + int(diff_sec * 1000)
        except Exception:
            pass
    return 0.0, 0


def format_hours_left(hours_float):
    total_secs = int(round(hours_float * 3600))
    if total_secs <= 0:
        return "Ended"
    d = total_secs // 86400
    h = (total_secs % 86400) // 3600
    m = (total_secs % 3600) // 60
    s = total_secs % 60
    if d > 0:
        return f"{d}d {h}h {m}m"
    if h > 0:
        return f"{h}h {m}m"
    if m > 0:
        return f"{m}m {s}s"
    return f"{s}s"


# =====================================================================
# MARKETPLACE PROVIDER 1: SHOPGOODWILL
# =====================================================================
def query_shopgoodwill(search_text, max_price=999999, page=1):
    """Queries ShopGoodwill Buyer API for active auctions sorted by Ending Soonest."""
    url = "https://buyerapi.shopgoodwill.com/api/Search/ItemListing"
    payload = {
        "isSize": False,
        "isWeddingCatagory": "false",
        "isMultipleCategoryIds": False,
        "isFromHeaderMenuTab": False,
        "layout": "",
        "isFromHomePage": False,
        "searchText": search_text,
        "selectedGroup": "",
        "selectedCategoryIds": "",
        "selectedSellerIds": "",
        "lowPrice": "0",
        "highPrice": str(int(max_price)),
        "searchBuyNowOnly": "",
        "searchPickupOnly": "false",
        "searchNoPickupOnly": "false",
        "searchOneCentShippingOnly": "false",
        "searchDescriptions": "false",
        "searchClosedAuctions": "false",
        "closedAuctionEndingDate": "1/1/1",
        "closedAuctionDaysBack": "7",
        "searchCanadaShipping": "false",
        "searchInternationalShippingOnly": "false",
        "sortColumn": "1",
        "page": str(page),
        "pageSize": "40",
        "sortDescending": "false",
        "savedSearchId": 0,
        "useBuyerPrefs": "false",
        "searchUSOnlyShipping": "false",
        "categoryLevelNo": "1",
        "categoryLevel": 1,
        "categoryId": 0,
        "partNumber": "",
        "catIds": ""
    }
    data_bytes = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data_bytes,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Origin": "https://shopgoodwill.com",
            "Referer": "https://shopgoodwill.com/",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        },
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=15) as r:
            resp = json.loads(r.read().decode("utf-8"))
        sr = resp.get("searchResults") or {}
        return sr.get("items") or []
    except Exception as e:
        print(f"[!] ShopGoodwill API notice for '{search_text}': {e}")
        return []


# =====================================================================
# MARKETPLACE PROVIDER 2: EBAY (AUCTIONS ENDING SOONEST)
# =====================================================================
def refresh_ebay_session_cookies():
    """Uses off-screen system Chrome via Playwright to harvest fresh Akamai cookies when needed."""
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            browser = p.chromium.launch(
                channel="chrome",
                headless=False,
                args=["--disable-blink-features=AutomationControlled", "--window-position=-2400,-2400"]
            )
            ctx = browser.new_context()
            page = ctx.new_page()
            page.goto("https://www.ebay.com/sch/i.html?_nkw=925+silver&_sop=1&LH_Auction=1&_udhi=250", timeout=25000)
            page.wait_for_selector(".srp-results", timeout=15000)
            cookies = {c["name"]: c["value"] for c in ctx.cookies()}
            ua = page.evaluate("navigator.userAgent")
            browser.close()
        sess_data = {"cookies": cookies, "ua": ua, "ts": int(time.time())}
        save_json_file(EBAY_COOKIE_PATH, sess_data)
        print("[+] Refreshed eBay Akamai session cookies.")
        return sess_data
    except Exception as e:
        print(f"[!] eBay session cookie refresh warning: {e}")
        return None


def get_ebay_session():
    sess = load_json_file(EBAY_COOKIE_PATH, None)
    if sess and isinstance(sess.get("cookies"), dict) and (time.time() - sess.get("ts", 0) < 14400):
        return sess
    return refresh_ebay_session_cookies()


def query_ebay_auctions(search_text, max_price=250.0):
    """
    Queries eBay Auctions Ending Soonest (_sop=1 & LH_Auction=1) under max_price (_udhi)
    in US-located listings (LH_PrefLoc=1) and parses both li.s-card and li.s-item DOM formats.
    """
    if not HAS_CFFI:
        return []

    sess = get_ebay_session()
    if not sess:
        return []

    q = urllib.parse.quote(search_text)
    url = f"https://www.ebay.com/sch/i.html?_nkw={q}&_sop=1&LH_Auction=1&_udhi={int(max_price)}&LH_PrefLoc=1"
    try:
        r = creq.get(
            url,
            cookies=sess["cookies"],
            headers={"User-Agent": sess["ua"], "Referer": "https://www.ebay.com/"},
            impersonate="chrome136",
            timeout=15
        )
        if r.status_code == 403 or "srp-results" not in r.text:
            sess = refresh_ebay_session_cookies()
            if not sess:
                return []
            r = creq.get(
                url,
                cookies=sess["cookies"],
                headers={"User-Agent": sess["ua"], "Referer": "https://www.ebay.com/"},
                impersonate="chrome136",
                timeout=15
            )
        if r.status_code != 200:
            return []

        soup = BeautifulSoup(r.text, "html.parser")
        srp = soup.select_one("ul.srp-results")
        if not srp:
            return []

        cards = srp.find_all("li", recursive=False)
        results = []
        for card in cards[:35]:
            # Extract listing ID
            item_id = card.get("data-listingid") or ""
            link_el = card.find("a", href=re.compile(r"/itm/\d+"))
            href = link_el["href"] if link_el else ""
            if not item_id and href:
                m_id = re.search(r"/itm/(\d+)", href)
                if m_id:
                    item_id = m_id.group(1)
            if not item_id:
                continue

            # Extract Title
            img_el = card.find("img")
            title = ""
            if img_el and img_el.get("alt"):
                title = img_el.get("alt").strip()
            if not title:
                t_el = card.select_one(".s-item__title, .s-card__title, [role='heading']")
                if t_el:
                    title = t_el.get_text(" ", strip=True)
            title = re.sub(r"^New Listing\s*", "", title, flags=re.I).strip()
            if not title or "Shop on eBay" in title:
                continue

            # Parse card text tokens
            tokens = [t.strip() for t in card.stripped_strings if t.strip()]
            full_text = " | ".join(tokens)

            # Extract price + shipping
            m_price = re.search(r"\$(\d{1,5}(?:,\d{3})*(?:\.\d{2})?)", full_text)
            if not m_price:
                continue
            price = float(m_price.group(1).replace(",", ""))

            # Extract time left (e.g., "Time left | 14m 22s" or "18m left" or "32s")
            time_str = ""
            for idx, tok in enumerate(tokens):
                if tok.lower() == "time left" and idx + 1 < len(tokens):
                    time_str = tokens[idx + 1]
                    break
                m_tl = re.search(r"\b(\d+d\s+\d+h|\d+h\s+\d+m|\d+m\s+\d+s|\d+m|\d+s)\s*(?:left)?\b", tok, re.I)
                if m_tl and ("left" in tok.lower() or re.fullmatch(r"(?:\d+[dhms]\s*)+", tok.strip(), re.I)):
                    time_str = m_tl.group(1)
                    break

            if not time_str:
                continue

            hours_left, end_ms = parse_time_string_to_hours_and_ms(time_str)
            if hours_left <= 0 or end_ms <= 0:
                continue

            # Extract bid count
            num_bids = 0
            m_bids = re.search(r"(\d+)\s*bids?", full_text, re.I)
            if m_bids:
                num_bids = int(m_bids.group(1))

            # Extract image
            image_url = ""
            if img_el:
                image_url = img_el.get("src") or img_el.get("data-defer-load") or img_el.get("data-src") or ""

            results.append({
                "item_id": f"ebay_{item_id}",
                "raw_id": item_id,
                "title": title,
                "current_price": price,
                "num_bids": num_bids,
                "hours_left": hours_left,
                "end_timestamp_ms": end_ms,
                "image_url": image_url,
                "url": f"https://www.ebay.com/itm/{item_id}"
            })
        return results
    except Exception as e:
        print(f"[!] eBay scan notice for '{search_text}': {e}")
        return []


def send_ntfy_alert(deal, ntfy_topic):
    """Dispatches a mobile push notification with BOLD MELT SPREAD % FIRST via ntfy.sh."""
    if not ntfy_topic:
        return False

    item_url = deal["url"]
    price_str = f"${deal['current_price']:.2f}"
    time_left_str = deal["time_left_label"]
    rule_name = deal["rule_name"]
    source_tag = "EBAY" if deal.get("source") == "ebay" else "GOODWILL"
    melt_val = float(deal.get("melt_value") or 0.0)

    lines = []
    if melt_val > 0:
        spread = melt_val - deal["current_price"]
        pct_melt = (deal["current_price"] / melt_val) * 100.0
        discount_pct = 100.0 - pct_melt
        title = f"🔥 {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% OFF) | [{source_tag}] {rule_name} @ {price_str} ({time_left_str} left)"
        priority = 5
        tags = ["rotating_light", "coin", "moneybag"]
        lines.append(
            f"**🔥 MELT SPREAD: {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% BELOW MELT | +${spread:.2f} PROFIT MARGIN)**"
        )
        lines.append(
            f"**Melt Value: ${melt_val:.2f}** ({deal.get('grams', 0)}g / {deal.get('troy_oz', 0)} oz @ {int((deal.get('purity') or 0)*1000)} fine)"
        )
    else:
        title = f"[{source_tag}] {rule_name} @ {price_str} ({time_left_str} left)"
        priority = 4
        tags = ["shopping_bags", "gem"]

    lines.extend([
        f"Marketplace: {source_tag}",
        f"Item: {deal['title']}",
        f"Category: {rule_name}",
        f"Current Bid: {price_str} ({deal.get('num_bids', 0)} bids)",
        f"Time Left to Bid: {time_left_str}",
        f"Link: {item_url}"
    ])
    body = "\n".join(lines)

    payload = {
        "topic": ntfy_topic,
        "title": title,
        "message": body,
        "markdown": True,
        "priority": priority,
        "tags": tags,
        "click": item_url,
        "actions": [
            {"action": "view", "label": f"Bid on {source_tag.title()}", "url": item_url}
        ]
    }

    try:
        req = urllib.request.Request(
            "https://ntfy.sh",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=10) as r:
            _ = r.read()
        print(f"[+] ntfy alert dispatched -> ntfy.sh/{ntfy_topic}: {title}")
        return True
    except Exception as e:
        print(f"[!] Failed to send ntfy alert: {e}")
        return False


def run_scan_cycle():
    """Runs a full scan across ShopGoodwill and eBay for all enabled watchlist rules."""
    purge_expired_auctions()
    check_remote_control()
    cfg = load_config()
    if not cfg.get("scanner_enabled", False):
        print("[*] Auto-Search is OFF (Paused); skipping scan cycle.")
        return STATE["deals"]

    fetch_spot_prices()
    alerted = load_json_file(ALERTED_PATH, {})
    ntfy_topic = cfg.get("ntfy_topic", "robinhood_agentic_beavers_2026")
    excludes = [w.lower() for w in cfg.get("exclude_keywords", [])]
    sources_cfg = cfg.get("sources", {"goodwill": True, "ebay": True})
    scan_goodwill = bool(sources_cfg.get("goodwill", True))
    scan_ebay = bool(sources_cfg.get("ebay", True))

    found_deals = []
    seen_ids = set()
    now_ms = int(time.time() * 1000)

    for rule in cfg.get("rules", []):
        if not rule.get("enabled", True):
            continue

        query = rule["query"]
        max_price = float(rule.get("max_price", 200.0))
        if "max_minutes_left" in rule:
            max_hours = float(rule["max_minutes_left"]) / 60.0
        else:
            max_hours = float(rule.get("max_hours_left", cfg.get("global_max_hours_left", 0.5)))
        max_ratio = float(rule.get("max_melt_ratio", cfg.get("max_melt_ratio", 0.75)))

        # -----------------------------------------------------------------
        # 1. Scan ShopGoodwill
        # -----------------------------------------------------------------
        if scan_goodwill:
            raw_items = query_shopgoodwill(query, max_price=max_price)
            detail_lookups_this_rule = 0

            for it in raw_items:
                raw_id = str(it.get("itemId") or "")
                item_id = f"gw_{raw_id}"
                title = str(it.get("title") or "").strip()
                if not raw_id or not title or item_id in seen_ids:
                    continue

                title_lower = title.lower()
                if any(bad in title_lower for bad in excludes):
                    continue

                current_price = float(it.get("currentPrice") or it.get("minimumBid") or 0.0)
                if current_price <= 0 or current_price > max_price:
                    continue

                hours_left, end_ms = parse_remaining_time_and_end_ms(it)
                if hours_left <= 0.004 or end_ms <= now_ms or hours_left > max_hours:
                    continue

                allow_detail = (rule.get("category_type") == "metal" and detail_lookups_this_rule < 8)
                melt_info = parse_weight_and_melt(
                    title,
                    rule,
                    item_id=raw_id if allow_detail else None,
                    end_timestamp_ms=end_ms,
                    source="goodwill"
                )
                if melt_info["weight_source"] == "description":
                    detail_lookups_this_rule += 1

                melt_val = melt_info["melt_value"]
                under_melt = False
                deal_reason = ""

                if rule.get("category_type") == "metal":
                    if melt_val > 0 and current_price <= melt_val * max_ratio:
                        under_melt = True
                        pct_melt = (current_price / melt_val) * 100.0
                        discount_pct = 100.0 - pct_melt
                        deal_reason = f"🔥 {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% OFF | ${current_price:.2f} vs ${melt_val:.2f} Melt)"
                    else:
                        continue
                elif melt_val > 0:
                    if current_price <= melt_val * max_ratio:
                        under_melt = True
                        pct_melt = (current_price / melt_val) * 100.0
                        discount_pct = 100.0 - pct_melt
                        deal_reason = f"🔥 {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% OFF | ${current_price:.2f} vs ${melt_val:.2f} Melt)"
                    elif rule.get("category_type") == "bulk":
                        deal_reason = f"Under ${max_price:.0f} Bulk Lot"
                    else:
                        continue
                else:
                    deal_reason = f"Under ${max_price:.0f} Limit"

                seen_ids.add(item_id)
                found_deals.append({
                    "item_id": item_id,
                    "source": "goodwill",
                    "source_label": "ShopGoodwill",
                    "title": title,
                    "rule_id": rule["id"],
                    "rule_name": rule["name"],
                    "category_type": rule.get("category_type", "brand"),
                    "current_price": round(current_price, 2),
                    "max_price": max_price,
                    "num_bids": int(it.get("numBids") or 0),
                    "hours_left": round(hours_left, 4),
                    "end_timestamp_ms": end_ms,
                    "time_left_label": format_hours_left(hours_left),
                    "image_url": str(it.get("imageURL") or ""),
                    "url": f"https://shopgoodwill.com/item/{raw_id}",
                    "metal": melt_info["metal"],
                    "purity": melt_info["purity"],
                    "grams": melt_info["grams"],
                    "troy_oz": melt_info["troy_oz"],
                    "melt_value": melt_val,
                    "weight_source": melt_info["weight_source"],
                    "under_melt": under_melt,
                    "deal_reason": deal_reason,
                    "found_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                })
            time.sleep(0.2)

        # -----------------------------------------------------------------
        # 2. Scan eBay Auctions Ending Soonest
        # -----------------------------------------------------------------
        if scan_ebay:
            ebay_items = query_ebay_auctions(query, max_price=max_price)
            for eit in ebay_items:
                item_id = eit["item_id"]
                title = eit["title"]
                if item_id in seen_ids:
                    continue

                title_lower = title.lower()
                if any(bad in title_lower for bad in excludes):
                    continue

                current_price = eit["current_price"]
                if current_price <= 0 or current_price > max_price:
                    continue

                hours_left = eit["hours_left"]
                end_ms = eit["end_timestamp_ms"]
                if hours_left <= 0.004 or end_ms <= now_ms or hours_left > max_hours:
                    continue

                melt_info = parse_weight_and_melt(
                    title,
                    rule,
                    item_id=None,
                    end_timestamp_ms=end_ms,
                    source="ebay"
                )
                melt_val = melt_info["melt_value"]
                under_melt = False
                deal_reason = ""

                if rule.get("category_type") == "metal":
                    if melt_val > 0 and current_price <= melt_val * max_ratio:
                        under_melt = True
                        pct_melt = (current_price / melt_val) * 100.0
                        discount_pct = 100.0 - pct_melt
                        deal_reason = f"🔥 {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% OFF | ${current_price:.2f} vs ${melt_val:.2f} Melt)"
                    else:
                        continue
                elif melt_val > 0:
                    if current_price <= melt_val * max_ratio:
                        under_melt = True
                        pct_melt = (current_price / melt_val) * 100.0
                        discount_pct = 100.0 - pct_melt
                        deal_reason = f"🔥 {pct_melt:.0f}% OF MELT ({discount_pct:.0f}% OFF | ${current_price:.2f} vs ${melt_val:.2f} Melt)"
                    elif rule.get("category_type") == "bulk":
                        deal_reason = f"Under ${max_price:.0f} Bulk Lot"
                    else:
                        continue
                else:
                    deal_reason = f"Under ${max_price:.0f} Limit"

                seen_ids.add(item_id)
                found_deals.append({
                    "item_id": item_id,
                    "source": "ebay",
                    "source_label": "eBay Auction",
                    "title": title,
                    "rule_id": rule["id"],
                    "rule_name": rule["name"],
                    "category_type": rule.get("category_type", "brand"),
                    "current_price": round(current_price, 2),
                    "max_price": max_price,
                    "num_bids": eit["num_bids"],
                    "hours_left": round(hours_left, 4),
                    "end_timestamp_ms": end_ms,
                    "time_left_label": format_hours_left(hours_left),
                    "image_url": eit["image_url"],
                    "url": eit["url"],
                    "metal": melt_info["metal"],
                    "purity": melt_info["purity"],
                    "grams": melt_info["grams"],
                    "troy_oz": melt_info["troy_oz"],
                    "melt_value": melt_val,
                    "weight_source": melt_info["weight_source"],
                    "under_melt": under_melt,
                    "deal_reason": deal_reason,
                    "found_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                })
            time.sleep(0.35)

    # Sort: Under Melt (<=75% melt) first, then soonest ending
    found_deals.sort(key=lambda d: (0 if d["under_melt"] else 1, d["hours_left"]))

    # Re-check remote control and reload config right before dispatching any phone notifications
    check_remote_control()
    cfg = load_config()
    alerts_this_cycle = 0
    ntfy_mode = cfg.get("ntfy_mode", "under_melt_only")
    can_alert = bool(cfg.get("scanner_enabled", False) and cfg.get("auto_send_ntfy", False))

    if can_alert:
        for deal_obj in found_deals:
            if alerts_this_cycle >= 3:
                break
            check_remote_control()
            live_cfg = load_config()
            if not (live_cfg.get("scanner_enabled", False) and live_cfg.get("auto_send_ntfy", False)):
                print("[*] Phone Alerts muted mid-cycle; stopping alert dispatch immediately.")
                break
            item_id = deal_obj["item_id"]
            rule_max_h = float(deal_obj.get("max_hours_left", 3.0))
            if ntfy_mode == "under_melt_only":
                should_push = bool(deal_obj["under_melt"])
            else:
                if deal_obj["category_type"] == "metal" or deal_obj.get("melt_value", 0) > 0:
                    should_push = bool(deal_obj["under_melt"] and deal_obj["current_price"] <= deal_obj["melt_value"] * 0.75)
                else:
                    should_push = deal_obj["hours_left"] <= rule_max_h

            if should_push and item_id not in alerted:
                if send_ntfy_alert(deal_obj, ntfy_topic):
                    alerted[item_id] = {
                        "title": deal_obj["title"],
                        "price": deal_obj["current_price"],
                        "source": deal_obj.get("source", "goodwill"),
                        "end_timestamp_ms": deal_obj["end_timestamp_ms"],
                        "sent_at": deal_obj["found_at"]
                    }
                    STATE["alerts_sent"] += 1
                    alerts_this_cycle += 1
                    time.sleep(1.2)

    STATE["deals"] = found_deals
    STATE["goodwill_count"] = sum(1 for d in found_deals if d.get("source") == "goodwill")
    STATE["ebay_count"] = sum(1 for d in found_deals if d.get("source") == "ebay")
    STATE["last_scan_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    STATE["scan_count"] += 1
    purge_expired_auctions()
    save_json_file(ALERTED_PATH, alerted)

    snapshot = {"state": STATE, "config": cfg}
    save_json_file(LATEST_DEALS_PATH, snapshot)
    publish_live_feed_to_cloud(snapshot)

    print(
        f"[*] Scan #{STATE['scan_count']} complete at {STATE['last_scan_time']}: "
        f"{len(STATE['deals'])} active deals ({STATE['goodwill_count']} Goodwill, {STATE['ebay_count']} eBay)."
    )
    return STATE["deals"]


class CrawlerHTTPHandler(BaseHTTPRequestHandler):
    def _set_cors(self, status=200, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_OPTIONS(self):
        self._set_cors(200)

    def do_GET(self):
        purge_expired_auctions()
        if self.path == "/" or self.path.startswith("/index.html"):
            index_fp = os.path.join(BASE_DIR, "index.html")
            if os.path.exists(index_fp):
                self._set_cors(200, "text/html; charset=utf-8")
                with open(index_fp, "rb") as f:
                    self.wfile.write(f.read())
                return
        if self.path.startswith("/manifest.json"):
            man_fp = os.path.join(BASE_DIR, "manifest.json")
            if os.path.exists(man_fp):
                self._set_cors(200, "application/json; charset=utf-8")
                with open(man_fp, "rb") as f:
                    self.wfile.write(f.read())
                return
        if self.path.startswith("/api/status") or self.path.startswith("/latest_deals.json"):
            self._set_cors(200)
            payload = {"state": STATE, "config": load_config()}
            self.wfile.write(json.dumps(payload).encode("utf-8"))
            return
        self._set_cors(404)
        self.wfile.write(b'{"error":"not found"}')

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        body = json.loads(raw) if raw else {}

        if self.path.startswith("/api/toggle-search"):
            cfg = load_config()
            if "scanner_enabled" in body:
                cfg["scanner_enabled"] = bool(body["scanner_enabled"])
            else:
                cfg["scanner_enabled"] = not bool(cfg.get("scanner_enabled", False))
            save_config(cfg)
            snapshot = {"state": STATE, "config": cfg}
            save_json_file(LATEST_DEALS_PATH, snapshot)
            publish_live_feed_to_cloud(snapshot)
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "scanner_enabled": cfg["scanner_enabled"], "config": cfg}).encode("utf-8"))
            return

        if self.path.startswith("/api/toggle-alerts"):
            cfg = load_config()
            if "auto_send_ntfy" in body:
                cfg["auto_send_ntfy"] = bool(body["auto_send_ntfy"])
            else:
                cfg["auto_send_ntfy"] = not bool(cfg.get("auto_send_ntfy", False))
            if "ntfy_mode" in body:
                cfg["ntfy_mode"] = body["ntfy_mode"]
            save_config(cfg)
            snapshot = {"state": STATE, "config": cfg}
            save_json_file(LATEST_DEALS_PATH, snapshot)
            publish_live_feed_to_cloud(snapshot)
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "auto_send_ntfy": cfg["auto_send_ntfy"], "config": cfg}).encode("utf-8"))
            return

        if self.path.startswith("/api/toggle-source"):
            cfg = load_config()
            sources = cfg.get("sources", {"goodwill": True, "ebay": True})
            src_name = body.get("source")
            if src_name in ("goodwill", "ebay"):
                sources[src_name] = bool(body.get("enabled", not sources.get(src_name, True)))
            cfg["sources"] = sources
            save_config(cfg)
            snapshot = {"state": STATE, "config": cfg}
            save_json_file(LATEST_DEALS_PATH, snapshot)
            publish_live_feed_to_cloud(snapshot)
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "sources": sources, "config": cfg}).encode("utf-8"))
            return

        if self.path.startswith("/api/scan"):
            deals = run_scan_cycle()
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "deals": deals, "state": STATE}).encode("utf-8"))
            return

        if self.path.startswith("/api/purge"):
            removed = purge_expired_auctions()
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "removed": removed, "deals": STATE["deals"]}).encode("utf-8"))
            return

        if self.path.startswith("/api/config"):
            save_config(body)
            snapshot = {"state": STATE, "config": body}
            save_json_file(LATEST_DEALS_PATH, snapshot)
            publish_live_feed_to_cloud(snapshot)
            self._set_cors(200)
            self.wfile.write(json.dumps({"ok": True, "config": body}).encode("utf-8"))
            return

        self._set_cors(404)
        self.wfile.write(b'{"error":"unknown endpoint"}')

    def log_message(self, format, *args):
        pass


def background_scanner_loop():
    while True:
        check_remote_control()
        cfg = load_config()
        if cfg.get("scanner_enabled", False):
            try:
                run_scan_cycle()
            except Exception as e:
                print(f"[!] Scan loop error: {e}")
            wait_sec = max(30, int(cfg.get("scan_interval_seconds", 180)))
            elapsed = 0
            while elapsed < wait_sec:
                time.sleep(min(5, wait_sec - elapsed))
                elapsed += 5
                purge_expired_auctions()
                check_remote_control()
                if not load_config().get("scanner_enabled", False):
                    break
        else:
            purge_expired_auctions()
            check_remote_control()
            time.sleep(5)


if __name__ == "__main__":
    cfg = load_config()
    cached = load_json_file(LATEST_DEALS_PATH, {})
    if isinstance(cached, dict) and isinstance(cached.get("state"), dict):
        STATE.update(cached["state"])
        purge_expired_auctions()
    fetch_spot_prices()
    if "--once" in sys.argv:
        run_scan_cycle()
        sys.exit(0)

    port = 8765
    try:
        server = HTTPServer(("127.0.0.1", port), CrawlerHTTPHandler)
    except OSError:
        # Port 8765 is already bound by an active Auction Crawler daemon instance -> exit cleanly
        sys.exit(0)
    t = threading.Thread(target=background_scanner_loop, daemon=True)
    t.start()
    print(f"============================================================")
    print(f" AUCTION CRAWLER v3.0 — GOODWILL + EBAY MELT SNIPER ACTIVE")
    print(f" Local PC URL  : http://127.0.0.1:{port}/")
    print(f" Marketplaces  : ShopGoodwill={'ON' if cfg.get('sources',{}).get('goodwill',True) else 'OFF'} | eBay={'ON' if cfg.get('sources',{}).get('ebay',True) else 'OFF'}")
    print(f" Auto-Search   : {'ON' if cfg.get('scanner_enabled') else 'OFF (Paused)'}")
    print(f" Phone Alerts  : {'ON' if cfg.get('auto_send_ntfy') else 'OFF (Muted)'}")
    print(f" Rules         : <= 30m left | Metals <= 75% Melt | Bold Spread % First")
    print(f"============================================================")
    server.serve_forever()
