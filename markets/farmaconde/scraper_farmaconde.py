"""
scraper_farmaconde.py — Scraper for Farmaconde (https://www.farmaconde.com.br)

Platform  : Rheon / LeanCommerce (server-rendered React). Until 2026-12-17 the store
            was on VTEX; its catalog API now answers 404.
Discovery : /sitemap.xml -> cdn.rheon.com.br/sitemaps/farmaconde/products-N.xml (~16k URLs).
Per page  : JSON-LD Product (name, brand, image, availability) + BreadcrumbList, and the
            embedded store state, which holds the SKU:
                skus:[{sku:"250324",...,ean:"789...",estoque:999,
                       preco:{precoDe:21.27,precoPor:13.89,desconto:35}}]
Product id: `sku` equals the old VTEX itemId, so price_history continues across the move.
Prices    : precoPor = selling price; precoDe (only on promo) = reference price.
Stock     : `estoque` is always 999 (placeholder) -> stored as NULL.

Usage:
    python -m markets.farmaconde.scraper_farmaconde              # scrape -> DB
    python -m markets.farmaconde.scraper_farmaconde --limit 300  # test run -> DB
    python -m markets.farmaconde.scraper_farmaconde --csv        # scrape -> DB + CSV
"""

import csv
import json
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Any, Dict, List, Optional

import requests

sys.stdout.reconfigure(line_buffering=True)

BASE_URL  = "https://www.farmaconde.com.br"
STORE_ID  = "farmaconde"
WORKERS   = 6
MAX_TRIES = 4
BATCH_SIZE = 300
MIN_PARSED_RATIO = 0.5   # below this the site changed or is refusing us -> fail the run

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

_RE_LOC  = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>")
_RE_LD   = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.S)
_RE_SKUS = re.compile(r"skus:\$R\[\d+\]=\[(.*?)\]\}\],descricoes:", re.S)
_RE_SKU  = re.compile(
    r'\{sku:"([^"]+)"[^{}]*?\bean:"([^"]*)"[^{}]*?\bpreco:\$R\[\d+\]=\{([^{}]*)\}'
)

_thread_local = threading.local()


def _make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({
        "User-Agent":      BROWSER_UA,
        "Accept":          "text/html,application/xhtml+xml,application/xml,*/*",
        "Accept-Language": "pt-BR,pt;q=0.9",
    })
    return s


def _worker_session() -> requests.Session:
    s = getattr(_thread_local, "session", None)
    if s is None:
        s = _thread_local.session = _make_session()
    return s


def _get(session: requests.Session, url: str) -> Optional[requests.Response]:
    for attempt in range(MAX_TRIES):
        try:
            r = session.get(url, timeout=30)
        except requests.RequestException:
            time.sleep(2 * (attempt + 1))
            continue
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(4 * (attempt + 1))
            continue
        return r if r.status_code == 200 else None
    return None


# ──────────────────────────────────────────────────────────────────────────────
# Discovery
# ──────────────────────────────────────────────────────────────────────────────

def fetch_product_urls(session: requests.Session) -> List[str]:
    index = _get(session, f"{BASE_URL}/sitemap.xml")
    if index is None:
        print("  sitemap index unreachable")
        return []
    urls: Dict[str, None] = {}
    for sub in _RE_LOC.findall(index.text):
        if "/products-" not in sub:
            continue
        r = _get(session, sub)
        found = [u for u in _RE_LOC.findall(r.text) if "/p/" in u] if r is not None else []
        print(f"  {sub.rsplit('/', 1)[-1]}: {len(found):,}" + ("" if r is not None else "  (FAILED)"))
        for u in found:
            # The sitemap lists the bare domain, which redirects to www on every page.
            urls[re.sub(r"^https?://(www\.)?farmaconde\.com\.br", BASE_URL, u)] = None
    print(f"  Product URLs in sitemap: {len(urls):,}")
    return list(urls)


# ──────────────────────────────────────────────────────────────────────────────
# Product page -> offers
# ──────────────────────────────────────────────────────────────────────────────

def _price(body: str, key: str) -> Optional[float]:
    m = re.search(r"\b%s:(\d*\.?\d+)" % key, body)
    return float(m.group(1)) if m else None


def _clean_ean(raw: str) -> str:
    e = (raw or "").strip()
    return e if e.isdigit() and 8 <= len(e) <= 14 and not e.startswith(("000", "999")) else ""


def _json_ld(html: str) -> Dict[str, Dict]:
    """{"Product": {...}, "BreadcrumbList": {...}} from the page's JSON-LD."""
    out: Dict[str, Dict] = {}
    for block in _RE_LD.findall(html):
        try:
            data = json.loads(block, strict=False)
        except ValueError:
            continue
        for node in (data.get("@graph") or [data]) if isinstance(data, dict) else []:
            if isinstance(node, dict):
                out.setdefault(str(node.get("@type")), node)
    return out


def parse_product(url: str, html: str) -> List[Dict[str, Any]]:
    ld = _json_ld(html)
    product = ld.get("Product")
    block = _RE_SKUS.search(html)
    if not product or not block:
        return []
    name = str(product.get("name") or "").strip()
    if not name:
        return []

    crumbs = (ld.get("BreadcrumbList") or {}).get("itemListElement") or []
    category = " > ".join(str(c.get("name") or "").strip() for c in crumbs if c.get("name"))
    brand = product.get("brand") or {}
    images = product.get("image") or []
    image = images[0] if isinstance(images, list) and images else (images or "")
    ld_offer = product.get("offers") or {}
    if isinstance(ld_offer, list):
        ld_offer = ld_offer[0] if ld_offer else {}
    available = str(ld_offer.get("availability") or "").endswith("InStock")

    offers = []
    for sku, ean, prices in _RE_SKU.findall(block.group(1)):
        selling, reference = _price(prices, "precoPor"), _price(prices, "precoDe")
        if not selling or selling <= 0:
            continue
        on_promo = reference is not None and reference > selling
        offers.append({
            "product_id":    sku,
            "store_id":      STORE_ID,
            "product_name":  name,
            "brand":         str(brand.get("name") if isinstance(brand, dict) else brand or "").strip(),
            "category_path": category,
            "ean":           _clean_ean(ean),
            "regular_price": reference if on_promo else selling,
            "promo_price":   selling if on_promo else None,
            "discount_pct":  round((1 - selling / reference) * 100, 1) if on_promo else None,
            "unit":          "",
            "is_available":  available,
            "stock":         None,
            "offer_tag":     "",
            "is_discounted": on_promo,
            "product_url":   url,
            "image_url":     image,
            "scraped_at":    datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        })
    return offers


def _fetch_product(url: str) -> List[Dict[str, Any]]:
    r = _get(_worker_session(), url)
    if r is None:
        return []
    r.encoding = "utf-8"
    return parse_product(url, r.text)


# ──────────────────────────────────────────────────────────────────────────────
# Main scrape
# ──────────────────────────────────────────────────────────────────────────────

def scrape(db, limit: Optional[int] = None, workers: int = WORKERS,
           collect: Optional[List[Dict[str, Any]]] = None) -> Dict[str, int]:
    totals = {"upserted": 0, "history_inserted": 0, "skipped_zero": 0, "total_unique": 0,
              "pages": 0, "parsed_pages": 0}

    print("Fetching product URLs from sitemap ...")
    urls = fetch_product_urls(_make_session())
    if limit:
        urls = urls[:limit]
    if not urls:
        return totals

    seen: set = set()
    batch: List[Dict[str, Any]] = []

    def _flush() -> None:
        if not batch:
            return
        stats = db.save(batch, verbose=False)
        for k in ("upserted", "history_inserted", "skipped_zero"):
            totals[k] += stats[k]
        batch.clear()

    print(f"Fetching {len(urls):,} product pages with {workers} workers ...")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in as_completed([pool.submit(_fetch_product, u) for u in urls]):
            offers = fut.result()
            totals["pages"] += 1
            totals["parsed_pages"] += bool(offers)
            for o in offers:
                if o["product_id"] in seen:
                    continue
                seen.add(o["product_id"])
                batch.append(o)
                if collect is not None:
                    collect.append(o)
            if len(batch) >= BATCH_SIZE:
                _flush()
            if totals["pages"] % 1000 == 0:
                print(f"  [{totals['pages']:>6}/{len(urls)}] parsed={totals['parsed_pages']} "
                      f"saved={totals['upserted']}")
    _flush()

    totals["total_unique"] = len(seen)
    print(f"\nFinished: {len(seen):,} products from {totals['pages']:,} pages "
          f"({totals['pages'] - totals['parsed_pages']:,} failed/skipped).")
    return totals


CSV_FIELDS = [
    "product_id", "store_id", "product_name", "brand", "category_path",
    "ean", "regular_price", "promo_price", "discount_pct",
    "unit", "is_available", "stock", "offer_tag",
    "product_url", "image_url", "scraped_at",
]


def save_csv(offers: List[Dict[str, Any]], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(offers)
    print(f"Saved {len(offers):,} rows -> {path}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Scrape Farmaconde -> PostgreSQL")
    parser.add_argument("--limit",   type=int, default=None, help="Stop after N product pages (test)")
    parser.add_argument("--workers", type=int, default=WORKERS, help=f"Parallel workers (default: {WORKERS})")
    parser.add_argument("--csv",     action="store_true", help="Also export a CSV file after scrape")
    parser.add_argument("--output",  type=str, default=None, help="CSV path (implies --csv)")
    parser.add_argument("--env",     type=str, default=".env", help=".env file path")
    args = parser.parse_args()

    from db.db_manager import FarmacondeDB, load_env
    load_env(args.env)

    rows: Optional[List[Dict[str, Any]]] = [] if (args.csv or args.output) else None
    db = FarmacondeDB()
    try:
        stats = scrape(db, limit=args.limit, workers=args.workers, collect=rows)
    finally:
        db.close()

    if rows:
        save_csv(rows, args.output or f"farmaconde_{datetime.now():%Y%m%d_%H%M}.csv")

    print("\nDone.")
    print(f"  Upserted: {stats['upserted']:,}  "
          f"skipped (zero): {stats['skipped_zero']:,}")

    if stats["upserted"] == 0:
        print("ERROR: 0 products scraped — treating as failure.")
        sys.exit(1)
    if stats["parsed_pages"] < MIN_PARSED_RATIO * stats["pages"]:
        print(f"ERROR: only {stats['parsed_pages']:,} of {stats['pages']:,} pages parsed — treating as failure.")
        sys.exit(1)
