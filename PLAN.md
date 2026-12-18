# PLAN — Western Union FR locations extraction

## Goal
Extract all Western Union agent locations for France from
`https://www.westernunion.com/global-services/find-locations?WUCountry=fr&WULanguage=fr`
using playwright-brave, by replaying the site's exact `POST https://www.westernunion.com/router/`
(`x-wu-operationname: locations`) GraphQL request. Export a deduplicated CSV.

## Approach
- The page's own network request was captured live (exact body + headers) into `wu/capture/`.
- The scraper replays the captured request body verbatim inside the browser page context,
  varying **only** `variables.req.pageNumber` (1..pageCount; API reports 3127 results / 209 pages).
- Browser-managed headers (user-agent, referer, sec-ch-*, accept-language) are dropped;
  app headers (x-wu-accesscode, wucountrycode, version, platform, …) are replayed as captured.
- Progress: one JSON record per fetched page appended to `wu/data/progress.jsonl` (fsync after
  each page). Re-running the script skips pages already on disk → automatic resume.
- Finalize: dedup by `id` (fallback `name|streetAddress|postal|city`), sort by
  postal/city/name, write `wu/out/westernunion_locations_fr.csv`.

## API shape (verified by exact replay)
- `data.locations`: `results[15]`, `distanceUnit`, `searched`, `resultCount` (3127),
  `parsedData`, `pageCount` (209).
- Result item key fields: `id`, `orig_id`, `NAID`, `name`, `networkName`, `type`,
  `streetAddress`/`streetAddress2`/`streetAddress3`, `formattedAddress`, `city`, `postal`,
  `state`, `country`, `phone`, `s_phone`, `latitude`, `longitude`, `location` ("lat,lng"),
  `time_zone`, `detail.services[]`, `detail.hours{Mon..Sun}`, `atmLocation`, `wuAgent`,
  `sendToCuba`, `detailsUrl`.
- Note: `NAID` is **not** unique per location (shared across several agents); `id` is.

## Milestones
- [x] Capture exact request body/headers from the live page → `wu/capture/`
- [x] Inspect response structure (replay of captured body, page 1)
- [x] Write PLAN.md
- [x] Scraper with disk resume + retries → `wu/scrape_wu.py`
- [x] Full run: 209/209 pages, 0 failures, 3127 items = API `resultCount`
      (driver switched to direct CDP via websocket-client after the MCP CLI
      builtin proved inaccessible to subprocesses; ~4.5 min total)
- [x] Dedup + final CSV → `wu/out/westernunion_locations_fr.csv`
      (1 duplicate removed → 3126 unique rows; FR 3073 + other-country 53
      entries returned by the WU FR search itself; all FR GPS in-country)

## v2 — Multi-center re-scrape (radius 500, France + DOM-TOM)

The v1 single-center (Creuse, default radius ≈350 km) scrape missed 23
métropole departments and all DOM-TOM. Grid verification (0.1° France mask,
haversine) proved 4 metropolitan centers suffice: max in-France distance
424.3 km < 500 km radius. DOM/PF spot distances: every dependency is ≤260 km
from its island center except French Polynesia, where Papeete alone misses
Gambier (~900 km), NE Tuamotu (Manihi/Ahe ~500–600 km) and Austral (~560 km)
→ 6 PF centers. Clipperton and TAAF skipped (uninhabited / no agents).

- 18 centers total: 4 métropole (Brest, Creuse, Reims, Ajaccio), 8 DOM, 6 PF.
- `radius: 500` numeric (strings rejected G400; ≥700 rejected by API).
- No country filter: foreign points returned by overlap discs are kept.
- Anti-ban cadence: sequential stream, 1.2–2.1 s/page, 25–45 s pause every
  25 pages, backoff 10/30/90 s, 300 s cooldown + probe on block signals
  (403/429/captcha), abort rather than force; resume-safe.
- Progress: `wu/data/progress_v2.jsonl`, records keyed `{center}:{page}`
  (the page-only keying of v1 `load_progress` would collapse centers).

### v2 milestones
- [x] Smoke test radius=500 from DOM center (GP: rc=149, 10 pages)
- [ ] Full run (~1500 pages estimated, ~75–90 min)
- [ ] Finalize: dedup → CSV (v1 archived as `_v1.csv`)
- [ ] Regenerate map (fitBounds worldwide, DOM-TOM in title)
- [ ] Verify: HTTP 200 :8017, department coverage, ≤500 km sanity

## Layout
```
wu/capture/        request_body.json, request_headers.json (exact replay template)
wu/data/           progress.jsonl (raw page records, resume source), scrape.log
wu/out/            westernunion_locations_fr.csv (final export)
wu/scrape_wu.py    driver v1 (python3 + websocket-client → Brave CDP :9222)
wu/rescrape_wu.py  driver v2 (multi-center, radius 500, run/finalize/map)
wu/data/progress_v2.jsonl  v2 raw page records (resume source)
wu/.venv/          venv with websocket-client (run with .venv/bin/python)
```

## Run / resume
```bash
wu/.venv/bin/python wu/scrape_wu.py            # scrape all pages (resumes) then finalize
wu/.venv/bin/python wu/scrape_wu.py finalize   # dedup + CSV export only, from existing progress

# v2 (multi-center, radius 500)
wu/.venv/bin/python wu/rescrape_wu.py run       # scrape 18 centers (resumable)
wu/.venv/bin/python wu/rescrape_wu.py finalize  # dedup → CSV (archives v1)
wu/.venv/bin/python wu/rescrape_wu.py map       # regenerate HTML map (fitBounds)
```