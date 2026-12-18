#!/usr/bin/env python3
"""Extract all Western Union FR agent locations via direct CDP.

Driver: python3 + websocket-client -> Chrome DevTools Protocol of the Brave
browser (the same browser session playwright-brave drives, CDP endpoint :9222).

For every page it replays the exact captured POST https://www.westernunion.com/router/
(x-wu-operationname: locations) GraphQL request inside the page context,
varying ONLY `variables.req.pageNumber`.

- Progress: wu/data/progress.jsonl, one JSON record per page, appended + fsync
  after each page. Re-running resumes automatically (fetched pages skipped).
- Finalize: dedup by `id` (fallback name|street|postal|city), sort by
  postal/city/name, export wu/out/westernunion_locations_fr.csv.

Usage:
  python3 scrape_wu.py            # scrape all pages (resume) + finalize
  python3 scrape_wu.py finalize   # only dedup + CSV from existing progress
"""
import csv
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

try:
    import websocket  # websocket-client
except ImportError:
    sys.exit("websocket-client missing: "
             "uv pip install --python wu/.venv/bin/python websocket-client")

BASE = os.path.dirname(os.path.abspath(__file__))
CAP_BODY = os.path.join(BASE, "capture", "request_body.json")
CAP_HDRS = os.path.join(BASE, "capture", "request_headers.json")
PROGRESS = os.path.join(BASE, "data", "progress.jsonl")
CSV_OUT = os.path.join(BASE, "out", "westernunion_locations_fr.csv")
CDP_HTTP = os.environ.get("WU_CDP_HTTP", "http://192.168.64.1:9222")
PAGE_URL = ("https://www.westernunion.com/global-services/find-locations"
            "?WUCountry=fr&WULanguage=fr")

# Headers the browser manages itself; forbidden to set from fetch().
DROP_HEADERS = {"user-agent", "referer", "sec-ch-ua", "sec-ch-ua-mobile",
                "sec-ch-ua-platform", "accept-language"}

CSV_COLUMNS = [
    "id", "orig_id", "NAID", "name", "networkName", "type",
    "streetAddress", "streetAddress2", "streetAddress3", "formattedAddress",
    "city", "postal", "state", "country",
    "phone", "s_phone", "latitude", "longitude", "time_zone",
    "services", "hours", "atmLocation", "wuAgent", "sendToCuba", "detailsUrl",
]

DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- CDP client

class CDP:
    def __init__(self, ws_url, timeout=60):
        self.ws = websocket.create_connection(ws_url, timeout=timeout,
                                              suppress_origin=True)
        self._next_id = 1

    def close(self):
        try:
            self.ws.close()
        except Exception:  # noqa: BLE001
            pass

    def call(self, method, params=None, timeout=60):
        self.ws.settimeout(timeout)
        mid = self._next_id
        self._next_id += 1
        self.ws.send(json.dumps({"id": mid, "method": method,
                                 "params": params or {}}))
        while True:
            msg = json.loads(self.ws.recv())
            if msg.get("id") == mid:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg.get("result", {})

    def evaluate(self, expression, timeout=60):
        res = self.call("Runtime.evaluate", {
            "expression": expression,
            "awaitPromise": True,
            "returnByValue": True,
            "timeout": 30000,
        }, timeout=timeout)
        if "exceptionDetails" in res:
            raise RuntimeError("page exception: "
                               + json.dumps(res["exceptionDetails"])[:300])
        return res.get("result", {}).get("value")


def find_wu_target():
    with urllib.request.urlopen(CDP_HTTP + "/json", timeout=10) as resp:
        targets = json.load(resp)
    for t in targets:
        if t.get("type") == "page" and "westernunion.com" in t.get("url", ""):
            return t
    return None


def ensure_wu_target():
    """Return the ws url of a WU page tab; open one if none exists."""
    target = find_wu_target()
    if target:
        return target["webSocketDebuggerUrl"]
    url = CDP_HTTP + "/json/new?" + urllib.parse.quote(PAGE_URL, safe="")
    req = urllib.request.Request(url, method="PUT")
    with urllib.request.urlopen(req, timeout=15) as resp:
        target = json.load(resp)
    log("opened new tab, waiting for load...")
    time.sleep(6)
    return target["webSocketDebuggerUrl"]


# ------------------------------------------------------------- replay logic

def load_headers():
    headers = {}
    with open(CAP_HDRS, encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if ":" in line:
                key, value = line.split(":", 1)
                headers[key.strip()] = value.strip()
    return {k: v for k, v in headers.items() if k.lower() not in DROP_HEADERS}


JS_TEMPLATE = """(async () => {
  const tpl = __TPL__;
  const headers = __HEADERS__;
  tpl.variables.req.pageNumber = "__PAGE__";
  try {
    const r = await fetch("https://www.westernunion.com/router/", {method: "POST", headers, body: JSON.stringify(tpl)});
    const j = await r.json();
    const loc = j.data && j.data.locations;
    if (!loc) return {ok: false, page: __PAGE__, status: r.status, errors: j.errors || null};
    return {ok: true, page: __PAGE__, status: r.status, resultCount: loc.resultCount, pageCount: loc.pageCount, items: loc.results || []};
  } catch (e) { return {ok: false, page: __PAGE__, error: String(e)}; }
})()"""


def build_fetch_js(tpl, headers, page):
    """Exact captured body; only variables.req.pageNumber is substituted."""
    return (JS_TEMPLATE
            .replace("__TPL__", json.dumps(tpl))
            .replace("__HEADERS__", json.dumps(headers))
            .replace("__PAGE__", str(page)))


def load_progress():
    done = {}
    if os.path.exists(PROGRESS):
        with open(PROGRESS, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("ok") and isinstance(rec.get("page"), int):
                    done[rec["page"]] = rec
    return done


def append_record(rec):
    rec = dict(rec)
    rec["fetchedAt"] = now_iso()
    with open(PROGRESS, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


class Scraper:
    def __init__(self, tpl):
        self.tpl = tpl
        self.headers = load_headers()
        self.cdp = None
        self.js_cache = {}

    def connect(self):
        ws_url = ensure_wu_target()
        self.cdp = CDP(ws_url)
        log(f"CDP connected: {ws_url.split('/')[-1][:16]}...")

    def fetch_page(self, page, attempts=3):
        js = self.js_cache.get(page)
        if js is None:
            js = build_fetch_js(self.tpl, self.headers, page)
            self.js_cache[page] = js
        last_err = None
        for attempt in range(1, attempts + 1):
            try:
                if self.cdp is None:
                    self.connect()
                res = self.cdp.evaluate(js)
                if res and res.get("ok"):
                    return res
                last_err = json.dumps({k: res.get(k) for k in
                                       ("status", "errors", "error")
                                       if res and k in res})[:200]
            except Exception as exc:  # noqa: BLE001 (incl. ws errors)
                last_err = str(exc)[:200]
                if self.cdp:
                    self.cdp.close()
                self.cdp = None  # force reconnect on next attempt
            log(f"page {page} attempt {attempt} failed: {last_err}; "
                f"retry in {2 * attempt}s")
            time.sleep(2 * attempt)
        raise RuntimeError(f"page {page} failed after {attempts} attempts: "
                           f"{last_err}")


def scrape():
    with open(CAP_BODY, encoding="utf-8") as fh:
        tpl = json.load(fh)

    done = load_progress()
    log(f"resume: {len(done)} page(s) already on disk")

    scraper = Scraper(tpl)
    page_count = None
    if done:
        page_count = max(rec.get("pageCount") or 0 for rec in done.values()) or None
    if page_count is None:
        first = scraper.fetch_page(1)
        append_record(first)
        done[1] = first
        page_count = first.get("pageCount")
        log(f"API: resultCount={first.get('resultCount')} pageCount={page_count}")
    else:
        log(f"API: pageCount={page_count} (from progress)")

    missing = [p for p in range(1, page_count + 1) if p not in done]
    log(f"{len(missing)} page(s) to fetch")

    failed = []
    for idx, page in enumerate(missing, 1):
        try:
            rec = scraper.fetch_page(page)
            append_record(rec)
            done[page] = rec
        except RuntimeError as exc:
            log(f"GIVING UP: {exc}")
            failed.append(page)
        if idx % 10 == 0 or idx == len(missing):
            fetched = page_count - len(missing) + idx
            log(f"progress: {fetched}/{page_count} pages "
                f"({len(done)} on disk, {len(failed)} failed)")
        time.sleep(0.2)

    if failed:  # one automatic retry pass
        log(f"retry pass for {len(failed)} failed page(s)")
        still = []
        for page in failed:
            try:
                rec = scraper.fetch_page(page)
                append_record(rec)
                done[page] = rec
                log(f"page {page} recovered")
            except RuntimeError:
                still.append(page)
            time.sleep(0.2)
        if still:
            sys.exit(f"incomplete: pages still failing: {still} "
                     f"(re-run to resume)")
    if scraper.cdp:
        scraper.cdp.close()


def finalize():
    done = load_progress()
    if not done:
        sys.exit("no progress found; run scrape first")
    total = 0
    duplicates = 0
    seen = {}
    for page in sorted(done):
        for item in done[page].get("items", []):
            total += 1
            key = item.get("id") or "|".join([
                item.get("name", ""), item.get("streetAddress", ""),
                item.get("postal", ""), item.get("city", ""),
            ])
            if key in seen:
                duplicates += 1
                continue
            seen[key] = item

    rows = []
    for item in seen.values():
        row = {col: item.get(col, "") for col in CSV_COLUMNS}
        services = item.get("detail.services") or []
        row["services"] = "|".join(dict.fromkeys(services))
        hours = item.get("detail.hours") or {}
        row["hours"] = "; ".join(f"{d} {hours[d]}" for d in DAYS if hours.get(d))
        rows.append(row)
    rows.sort(key=lambda r: (str(r.get("postal") or ""),
                             str(r.get("city") or ""),
                             str(r.get("name") or "")))

    os.makedirs(os.path.dirname(CSV_OUT), exist_ok=True)
    with open(CSV_OUT, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    pages = sorted(done)
    log(f"pages on disk: {len(pages)} (range {pages[0]}..{pages[-1]})")
    log(f"dedup: {total} fetched, {duplicates} duplicates removed, "
        f"{len(seen)} unique locations")
    log(f"CSV written: {CSV_OUT} ({len(rows)} rows)")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode in ("all", "scrape"):
        scrape()
    if mode in ("all", "finalize"):
        finalize()


if __name__ == "__main__":
    main()