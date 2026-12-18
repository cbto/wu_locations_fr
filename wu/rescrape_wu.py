#!/usr/bin/env python3
"""Multi-center Western Union re-scrape: radius=500 discs covering
metropolitan France + all DOM-TOM. Reuses scrape_wu.py's CDP replay.

Centers: 4 for metropolitan France (grid-verified: max in-France distance
424 km < 500 km), 8 DOM, 6 French Polynesia (Papeete alone misses
Gambier/Tuamotu-est/Austral by >500 km).

Polite cadence (ban avoidance): one sequential stream, 1.2-2.1 s per page,
25-45 s pause every 25 pages, backoff 10/30/90 s on failure, 300 s
cooldown + probe on block signals (HTTP 403/429, captcha errors), abort
rather than force. Resume-safe via data/progress_v2.jsonl.

Usage:
  python3 rescrape_wu.py run        # scrape all centers (resumable)
  python3 rescrape_wu.py finalize   # dedup -> out/westernunion_locations_fr.csv
  python3 rescrape_wu.py map        # regenerate out/westernunion_map.html
"""
import csv
import importlib.util
import json
import os
import random
import shutil
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location(
    "sw", os.path.join(BASE, "scrape_wu.py"))
sw = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sw)

DATA_DIR = os.path.join(BASE, "data")
OUT_DIR = os.path.join(BASE, "out")
PROGRESS_V2 = os.path.join(DATA_DIR, "progress_v2.jsonl")
BODY = os.path.join(BASE, "capture", "request_body.json")
CSV_OUT = os.path.join(OUT_DIR, "westernunion_locations_fr.csv")
CSV_V1 = os.path.join(OUT_DIR, "westernunion_locations_fr_v1.csv")
MAP_OUT = os.path.join(OUT_DIR, "westernunion_map.html")

RADIUS = 500                 # numeric; strings are rejected by the API (G400)
PAGE_DELAY = (1.2, 2.1)      # base + jitter, seconds between pages
PAUSE_EVERY = 25             # pages between long cadence pauses
PAUSE_RANGE = (25, 45)       # seconds
BACKOFFS = (10, 30, 90)      # retry backoff for a failed page
BLOCK_STATUSES = {403, 429}
BLOCK_WORDS = ("captcha", "blocked", "forbidden", "rate limit",
               "too many requests", "access denied")
MAX_CONSECUTIVE_FAILS = 5

# (label, latitude, longitude)
CENTERS = [
    # Metropolitan France — grid-verified: every in-France cell is within
    # 424 km of one of these four centers (radius 500 leaves 76 km margin).
    ("Brest",       48.3904,   -4.4861),
    ("Creuse",      46.227638,  2.213749),
    ("Reims",       49.2583,    4.0317),
    ("Ajaccio",     41.9268,    8.7369),
    # DOM (single center each: farthest dependency <= 260 km)
    ("Guadeloupe",           16.2415, -61.5340),  # + St-Martin, St-Barthelemy
    ("Martinique",           14.6037, -61.0650),
    ("Guyane",                4.9333, -52.3333),
    ("Reunion",            -20.8823,  55.4504),
    ("Mayotte",            -12.7805,  45.2274),
    ("SaintPierreMiquelon",  46.766,  -56.177),
    # French Polynesia — Papeete alone misses Gambier (~900 km), NE Tuamotu
    # (Manihi/Ahe ~500-600 km) and Austral (Rurutu ~560 km).
    ("PolynesiePapeete",   -17.5342, -149.5657),
    ("PolynesieMarquises",  -9.80,   -140.00),
    ("PolynesieTuamotu",   -16.00,   -142.50),
    ("PolynesieGambier",   -23.12,   -134.95),
    ("PolynesieAustral",   -22.40,   -151.30),   # Rurutu group
    ("PolynesieRapa",       -27.50,  -144.30),
    # Remaining territories
    ("NouvelleCaledonie",  -22.2593, 166.4505),
    ("WallisFutuna",        -13.2894, -176.1776),
]


class BlockError(RuntimeError):
    """Raised when a block signal persists after the cooldown probe."""


# ------------------------------------------------------------------ progress

def load_v2():
    """key f'{center}:{page}' -> record (ok records only, for resume)."""
    done = {}
    if os.path.exists(PROGRESS_V2):
        with open(PROGRESS_V2, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("ok") and "center" in rec and "page" in rec:
                    done[f"{rec['center']}:{rec['page']}"] = rec
    return done


def append_v2(rec):
    rec = dict(rec)
    rec["fetchedAt"] = sw.now_iso()
    with open(PROGRESS_V2, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


def is_block(r):
    if r.get("status") in BLOCK_STATUSES:
        return True
    txt = json.dumps(r.get("errors") or r.get("error") or "").lower()
    return any(w in txt for w in BLOCK_WORDS)


# ------------------------------------------------------------------- scraper

class Runner:
    def __init__(self):
        self.headers = sw.load_headers()
        with open(BODY, encoding="utf-8") as fh:
            self.tpl0 = json.load(fh)
        self.cdp = None
        self.js_cache = {}
        self.done = load_v2()
        self.since_pause = 0
        self.consecutive_fails = 0

    def connect(self):
        ws = sw.ensure_wu_target()
        self.cdp = sw.CDP(ws)
        sw.log(f"CDP connected: {ws.split('/')[-1][:16]}...")

    def fetch(self, lat, lon, page):
        key = (lat, lon, page)
        js = self.js_cache.get(key)
        if js is None:
            tpl = json.loads(json.dumps(self.tpl0))
            req = tpl["variables"]["req"]
            req["latitude"] = str(lat)      # API expects strings for coords
            req["longitude"] = str(lon)
            req["radius"] = RADIUS          # ... but a NUMBER for radius
            js = sw.build_fetch_js(tpl, self.headers, page)
            self.js_cache[key] = js
        if self.cdp is None:
            self.connect()
        return self.cdp.evaluate(js, timeout=90)

    def fetch_page(self, lat, lon, page):
        """Fetch one page: backoff retries + block detection."""
        blocked_once = False
        last = None
        for attempt in range(len(BACKOFFS) + 1):
            if attempt:
                wait = BACKOFFS[attempt - 1]
                sw.log(f"    retry {attempt}/{len(BACKOFFS)} page {page} "
                       f"in {wait}s")
                time.sleep(wait)
            try:
                r = self.fetch(lat, lon, page)
            except Exception as exc:  # noqa: BLE001 (incl. ws errors)
                last = f"{type(exc).__name__}: {exc}"[:200]
                sw.log(f"    page {page} attempt {attempt + 1} "
                       f"exception: {last}")
                if self.cdp:
                    self.cdp.close()
                self.cdp = None
                continue
            if r.get("ok"):
                self.consecutive_fails = 0
                return {"page": page, "ok": True, "status": r.get("status"),
                        "resultCount": r.get("resultCount"),
                        "pageCount": r.get("pageCount"),
                        "items": r.get("items") or []}
            last = json.dumps({k: r.get(k) for k in
                               ("status", "errors", "error") if k in r})[:200]
            if is_block(r):
                if blocked_once:
                    raise BlockError(
                        f"blocked twice on page {page}: {last}")
                sw.log(f"    BLOCK signal page {page} "
                       f"(status={r.get('status')}): cooldown 300s, then probe")
                time.sleep(300)
                blocked_once = True
                continue
            sw.log(f"    page {page} attempt {attempt + 1} refused: {last}")
        raise RuntimeError(f"page {page} failed after retries: {last}")


# ---------------------------------------------------------------------- run

def cmd_run():
    random.seed()
    runner = Runner()
    sw.log(f"resume: {len(runner.done)} page(s) already on disk")
    fetched_items = 0
    for label, lat, lon in CENTERS:
        rec1 = runner.done.get(f"{label}:1")
        if rec1:
            page_count = rec1.get("pageCount") or 0
            sw.log(f"[{label}] resume: rc={rec1.get('resultCount')} "
                   f"pages={page_count}")
        else:
            time.sleep(random.uniform(*PAGE_DELAY))
            try:
                rec = runner.fetch_page(lat, lon, 1)
            except BlockError as exc:
                sw.log(f"ABORT: {exc}")
                sys.exit(1)
            except RuntimeError as exc:
                runner.consecutive_fails += 1
                sw.log(f"[{label}] page 1 failed: {exc}")
                if runner.consecutive_fails >= MAX_CONSECUTIVE_FAILS:
                    sw.log(f"ABORT: {runner.consecutive_fails} consecutive "
                           f"failures across centers")
                    sys.exit(1)
                continue
            rec["center"] = label
            append_v2(rec)
            runner.done[f"{label}:1"] = rec
            page_count = rec.get("pageCount") or 0
            fetched_items += len(rec["items"])
            sw.log(f"[{label}] rc={rec.get('resultCount')} "
                   f"pages={page_count}")
            if not page_count:
                continue

        missing = [p for p in range(2, page_count + 1)
                   if f"{label}:{p}" not in runner.done]
        sw.log(f"[{label}] {len(missing)} page(s) to fetch")
        fails = []
        for i, page in enumerate(missing, 1):
            time.sleep(random.uniform(*PAGE_DELAY))
            runner.since_pause += 1
            try:
                rec = runner.fetch_page(lat, lon, page)
            except BlockError as exc:
                sw.log(f"ABORT: {exc}")
                sys.exit(1)
            except RuntimeError as exc:
                runner.consecutive_fails += 1
                sw.log(f"  page failed: {exc}")
                fails.append(page)
                if runner.consecutive_fails >= MAX_CONSECUTIVE_FAILS:
                    sw.log(f"ABORT: {runner.consecutive_fails} consecutive "
                           f"page failures on [{label}] — stopping "
                           f"(resume-safe)")
                    sys.exit(1)
                continue
            rec["center"] = label
            append_v2(rec)
            runner.done[f"{label}:{page}"] = rec
            fetched_items += len(rec["items"])
            if runner.since_pause >= PAUSE_EVERY:
                runner.since_pause = 0
                pause = random.uniform(*PAUSE_RANGE)
                sw.log(f"  cadence pause {pause:.0f}s")
                time.sleep(pause)
            if i % 10 == 0 or i == len(missing):
                sw.log(f"[{label}] {i}/{len(missing)} pages "
                       f"(~{fetched_items} items fetched this run)")

        if fails:  # one retry pass for this center
            sw.log(f"[{label}] retry pass: {len(fails)} failed page(s)")
            still = []
            for page in fails:
                time.sleep(random.uniform(*PAGE_DELAY))
                try:
                    rec = runner.fetch_page(lat, lon, page)
                except (RuntimeError, BlockError) as exc:
                    sw.log(f"  still failing: {exc}")
                    still.append(page)
                    continue
                rec["center"] = label
                append_v2(rec)
                runner.done[f"{label}:{page}"] = rec
                fetched_items += len(rec["items"])
                sw.log(f"  page {page} recovered")
            if still:
                sw.log(f"[{label}] INCOMPLETE: pages {still} still failing "
                       f"(re-run to resume)")

    if runner.cdp:
        runner.cdp.close()
    sw.log(f"run complete: {len(runner.done)} pages on disk, "
           f"{fetched_items} raw items fetched this run")


# ------------------------------------------------------------------ finalize

def cmd_finalize():
    done = load_v2()
    if not done:
        sys.exit("no progress_v2 found; run first")
    total = 0
    duplicates = 0
    seen = {}
    order = sorted(done, key=lambda k: (k.split(":")[0],
                                        int(k.split(":")[1])))
    for key in order:
        for item in done[key].get("items", []):
            total += 1
            ident = item.get("id") or "|".join([
                item.get("name", ""), item.get("streetAddress", ""),
                item.get("postal", ""), item.get("city", "")])
            if ident in seen:
                duplicates += 1
                continue
            seen[ident] = item

    rows = []
    for item in seen.values():
        row = {col: item.get(col, "") for col in sw.CSV_COLUMNS}
        services = item.get("detail.services") or []
        row["services"] = "|".join(dict.fromkeys(services))
        hours = item.get("detail.hours") or {}
        row["hours"] = "; ".join(f"{d} {hours[d]}" for d in sw.DAYS
                                 if hours.get(d))
        rows.append(row)
    rows.sort(key=lambda r: (str(r.get("postal") or ""),
                             str(r.get("city") or ""),
                             str(r.get("name") or "")))

    os.makedirs(OUT_DIR, exist_ok=True)
    if os.path.exists(CSV_OUT) and not os.path.exists(CSV_V1):
        shutil.copy2(CSV_OUT, CSV_V1)
        sw.log(f"archived previous CSV -> {os.path.basename(CSV_V1)}")
    with open(CSV_OUT, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=sw.CSV_COLUMNS,
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    countries = {}
    for item in seen.values():
        c = item.get("country") or "?"
        countries[c] = countries.get(c, 0) + 1
    sw.log(f"dedup: {total} fetched, {duplicates} duplicates removed, "
           f"{len(seen)} unique locations")
    sw.log("by country: " + json.dumps(
        dict(sorted(countries.items(), key=lambda kv: -kv[1]))))
    sw.log(f"CSV written: {CSV_OUT} ({len(rows)} rows)")


# ----------------------------------------------------------------------- map

MAP_TEMPLATE = """<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Western Union — Points de vente France &amp; DOM-TOM</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.css">
<link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.Default.css">
<style>
  html, body { margin: 0; height: 100%; font-family: system-ui, -apple-system, sans-serif; }
  #map { position: absolute; inset: 0; }
  #panel { position: absolute; top: 10px; left: 10px; z-index: 1000; background: #fff;
           padding: 10px 14px; border-radius: 8px; box-shadow: 0 1px 6px rgba(0,0,0,.25); max-width: 340px; }
  #panel h1 { font-size: 15px; margin: 0 0 4px; }
  #panel p { font-size: 12px; margin: 0; color: #444; line-height: 1.5; }
</style>
</head>
<body>
<div id="panel">
  <h1>Western Union — points de vente (France &amp; DOM-TOM)</h1>
  <p><b><span id="count">…</span> lieux</b> (CSV final, clustering actif)<br>
  Cliquez sur un marqueur ou un cluster : nom, adresse, téléphone.</p>
</div>
<div id="map"></div>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script src="https://unpkg.com/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js"></script>
<script>
const DATA = __DATA__;
const map = L.map("map");
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 19,
  attribution: "&copy; OpenStreetMap contributors"
}).addTo(map);
function esc(s) {
  return String(s == null ? "" : s).replace(/[&<>"']/g,
    c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
}
const markers = DATA.map(([name, addr, phone, lat, lng]) => {
  const tel = phone
    ? '<br>☎ <a href="tel:' + esc(phone.replace(/[^0-9+]/g, "")) + '">' + esc(phone) + "</a>"
    : "";
  return L.marker([lat, lng]).bindPopup(
    "<b>" + esc(name) + "</b><br>" + esc(addr) + tel, { maxWidth: 320 });
});
const cluster = L.markerClusterGroup({
  showCoverageOnHover: false,
  maxClusterRadius: 55,
  chunkedLoading: true,
  spiderfyOnMaxZoom: true
});
cluster.addLayers(markers);
map.addLayer(cluster);
map.fitBounds(cluster.getBounds().pad(0.05));
document.getElementById("count").textContent = DATA.length.toLocaleString("fr-FR");
</script>
</body>
</html>
"""


def cmd_map():
    if not os.path.exists(CSV_OUT):
        sys.exit("CSV not found; run finalize first")
    data = []
    with open(CSV_OUT, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            lat, lng = row.get("latitude"), row.get("longitude")
            if not lat or not lng:
                continue
            addr = row.get("formattedAddress") or ", ".join(
                x for x in (row.get("streetAddress"), row.get("postal"),
                            row.get("city")) if x)
            data.append([row.get("name", ""), addr, row.get("phone", ""),
                         float(lat), float(lng)])
    html = MAP_TEMPLATE.replace("__DATA__",
                                json.dumps(data, ensure_ascii=False))
    with open(MAP_OUT, "w", encoding="utf-8") as fh:
        fh.write(html)
    sw.log(f"map written: {MAP_OUT} ({len(data)} points)")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    if mode == "run":
        cmd_run()
    elif mode == "finalize":
        cmd_finalize()
    elif mode == "map":
        cmd_map()
    else:
        sys.exit(f"unknown mode: {mode}")


if __name__ == "__main__":
    main()
