#!/usr/bin/env python3
"""Pull ECDA "Listing of Centres" from data.gov.sg, geocode postal codes with
OneMap (cached), and write a compact data/centres.json for the map page.

Only standard library. Run from the repo root:  python scripts/update_data.py
"""
import hashlib
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

DATASET_ID = "d_696c994c50745b079b3684f0e90ffc53"
DATASTORE = "https://data.gov.sg/api/action/datastore_search"
DOWNLOAD_INIT = f"https://api-open.data.gov.sg/v1/public/api/datasets/{DATASET_ID}/initiate-download"
DOWNLOAD_POLL = f"https://api-open.data.gov.sg/v1/public/api/datasets/{DATASET_ID}/poll-download"
ONEMAP = "https://www.onemap.gov.sg/api/common/elastic/search"

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
OUT = os.path.join(DATA_DIR, "centres.json")
GEO_CACHE = os.path.join(DATA_DIR, "geocode_cache.json")
RAW_OUT = os.path.join(DATA_DIR, "raw_listing.json")

LEVELS = ["infant", "pg", "n1", "n2", "k1", "k2"]
MONTHS = ["current", "next", "third", "fourth", "fifth", "sixth", "seventh"]
SGT = timezone(timedelta(hours=8))
UA = {"User-Agent": "ecda-vacancy-map/1.0 (github.com/weitanjun123/ecda-vacancy-map)"}


def http_json(url, tries=6):
    delay = 5
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and i < tries - 1:
                print(f"  HTTP {e.code} on {url[:90]}… retry in {delay}s")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            raise
        except (urllib.error.URLError, TimeoutError) as e:
            if i < tries - 1:
                print(f"  {e} – retry in {delay}s")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            raise


def norm_key(k):
    return re.sub(r"[^a-z0-9]+", "_", str(k).strip().lower()).strip("_")


def fetch_datastore():
    rows, offset, limit = [], 0, 1000
    while True:
        q = urllib.parse.urlencode({"resource_id": DATASET_ID, "limit": limit, "offset": offset})
        res = http_json(f"{DATASTORE}?{q}")
        if not res.get("success", True):
            raise RuntimeError(f"datastore_search failed: {res}")
        result = res["result"]
        batch = result.get("records", [])
        rows.extend(batch)
        total = result.get("total", len(rows))
        print(f"  datastore: {len(rows)}/{total}")
        if not batch or len(rows) >= total:
            return rows
        offset += limit
        time.sleep(1.5)


def fetch_download_csv():
    import csv, io
    http_json(DOWNLOAD_INIT)
    for _ in range(20):
        time.sleep(3)
        res = http_json(DOWNLOAD_POLL)
        url = (res.get("data") or {}).get("url")
        if url:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=120) as r:
                text = r.read().decode("utf-8-sig")
            return list(csv.DictReader(io.StringIO(text)))
    raise RuntimeError("download URL never became ready")


def find_vacancy(rec):
    """Return {level: [7 values]} from a record with normalised keys."""
    out = {}
    for lvl in LEVELS:
        vals = []
        for m in MONTHS:
            val = None
            for k, v in rec.items():
                if k.startswith(lvl + "_") and "vacanc" in k and re.search(rf"(^|_){m}(_|$)", k):
                    val = v
                    break
            vals.append(clean(val))
        out[lvl] = vals
    return out


def clean(v):
    if v is None:
        return ""
    s = str(v).strip()
    return "" if s.lower() in ("nan", "none", "null") else s


def first(rec, *names):
    for n in names:
        if n in rec and clean(rec[n]):
            return clean(rec[n])
    return ""


def postal6(p):
    d = re.sub(r"\D", "", str(p or ""))
    if not d:
        return ""
    return d.zfill(6)[-6:]


class RateLimiter:
    """At most `rate` calls per second across all threads (OneMap allows ~250/min)."""
    def __init__(self, rate):
        self.gap, self.next, self.lock = 1.0 / rate, 0.0, threading.Lock()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next)
            self.next = t + self.gap
        time.sleep(max(0.0, t - now))


LIMITER = RateLimiter(3.5)  # ~210/min, safely under OneMap's 250/min


def onemap_lookup(postal, address):
    for term in [t for t in (postal, address) if t]:
        q = urllib.parse.urlencode({"searchVal": term, "returnGeom": "Y", "getAddrDetails": "Y", "pageNum": 1})
        LIMITER.wait()
        try:
            res = http_json(f"{ONEMAP}?{q}", tries=3)
        except Exception as e:  # noqa
            print(f"  geocode error {term}: {e}")
            continue
        hits = res.get("results") or []
        if postal:
            hits = [h for h in hits if h.get("POSTAL") == postal] or hits
        if hits:
            h = hits[0]
            return [round(float(h["LATITUDE"]), 6), round(float(h["LONGITUDE"]), 6)]
    return None


def save_cache(cache):
    tmp = GEO_CACHE + ".tmp"
    json.dump(cache, open(tmp, "w"), indent=0, sort_keys=True)
    os.replace(tmp, GEO_CACHE)


def geocode_all(recs, cache, workers=4, checkpoint=200):
    """Look up only postal codes not already in the cache, in parallel,
    saving the cache every `checkpoint` lookups so a cut-off run loses nothing."""
    todo = {}
    for r in recs:
        postal = postal6(first(r, "postal_code", "postalcode"))
        address = first(r, "centre_address", "address")
        key = postal or address
        if key and not cache.get(key) and key not in todo:  # failed lookups are retried next run
            todo[key] = (postal, address)
    print(f"Geocoding {len(todo)} new locations ({len(cache)} already cached)…")
    if not todo:
        return
    t0, done = time.time(), 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(onemap_lookup, p, a): k for k, (p, a) in todo.items()}
        for f in as_completed(futs):
            cache[futs[f]] = f.result()
            done += 1
            if done % checkpoint == 0:
                save_cache(cache)
                print(f"  {done}/{len(todo)} geocoded, {time.time() - t0:.0f}s – cache saved")
    save_cache(cache)
    print(f"  geocoding done: {done} in {time.time() - t0:.0f}s")


def parse_date(s):
    s = (s or "").strip()[:19]
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%dT%H:%M:%S", "%d-%m-%Y", "%d %b %Y", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"):
        for cut in (s, s[:10], s[:11], s[:16]):
            try:
                return datetime.strptime(cut, fmt)
            except ValueError:
                continue
    return None


def data_month(centres):
    """'Current month' of the vacancy columns = latest Last Updated month in the data."""
    dates = [d for d in (parse_date(c["updated"]) for c in centres) if d]
    return max(dates).strftime("%Y-%m") if dates else None


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    print("Fetching ECDA Listing of Centres…")
    try:
        raw = fetch_datastore()
    except Exception as e:
        print(f"datastore_search failed ({e}); trying full download…")
        raw = fetch_download_csv()
    if len(raw) < 100:
        sys.exit(f"Only {len(raw)} rows – refusing to overwrite data")

    recs = [{norm_key(k): v for k, v in r.items() if k != "_id"} for r in raw]
    print("Columns seen:", ", ".join(sorted(recs[0].keys())))

    cache = {}
    if os.path.exists(GEO_CACHE):
        cache = json.load(open(GEO_CACHE))

    geocode_all(recs, cache)

    centres, missing = [], 0
    for r in recs:
        postal = postal6(first(r, "postal_code", "postalcode"))
        address = first(r, "centre_address", "address")
        ll = cache.get(postal or address)
        if not ll:
            missing += 1
            continue
        centres.append({
            "code": first(r, "centre_code"),
            "name": first(r, "centre_name"),
            "org": first(r, "organisation_description", "organisation_code"),
            "model": first(r, "service_model"),
            "tel": first(r, "centre_contact_no", "contactno_lifesg"),
            "email": first(r, "centre_email_address", "emailaddress_lifesg"),
            "web": first(r, "centre_website", "website_lifesg"),
            "addr": address,
            "postal": postal,
            "ll": ll,
            "vac": find_vacancy(r),
            "spark": first(r, "spark_certified"),
            "weekday": first(r, "weekday_full_day"),
            "sat": first(r, "saturday"),
            "ext": first(r, "extended_operating_hours"),
            "transport": first(r, "provision_of_transport"),
            "food": first(r, "food_offered"),
            "lang": first(r, "second_languages_offered"),
            "subsidy": first(r, "government_subsidy"),
            "scheme": first(r, "scheme_type"),
            "updated": first(r, "last_updated"),
            "remarks": first(r, "remarks"),
        })

    centres.sort(key=lambda c: c["name"])

    body = json.dumps(centres, ensure_ascii=False, sort_keys=True)
    digest = hashlib.sha256(body.encode()).hexdigest()[:16]
    prev = {}
    if os.path.exists(OUT):
        try:
            prev = json.load(open(OUT))
        except Exception:
            prev = {}
    if prev.get("hash") == digest:
        print(f"No change in data ({len(centres)} centres). Nothing to write.")
        return

    now = datetime.now(SGT)
    out = {
        "hash": digest,
        "fetched_at": now.isoformat(timespec="minutes"),
        "current_month": data_month(centres) or now.strftime("%Y-%m"),
        "count": len(centres),
        "not_geocoded": missing,
        "source": f"https://data.gov.sg/datasets/{DATASET_ID}/view",
        "centres": centres,
    }
    json.dump(out, open(OUT, "w"), ensure_ascii=False, separators=(",", ":"))
    json.dump(raw[:3], open(RAW_OUT, "w"), ensure_ascii=False, indent=1)  # sample rows for debugging
    print(f"Wrote {len(centres)} centres ({missing} not geocoded), hash {digest}")


if __name__ == "__main__":
    main()
