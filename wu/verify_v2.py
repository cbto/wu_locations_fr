#!/usr/bin/env python3
"""Verify the v2 re-scrape: per-center radius sanity, dedup stats,
department coverage vs communes-francaises.csv, country breakdown."""
import csv
import json
import math
import os
import re
import sys
from collections import Counter

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
import importlib.util
_spec = importlib.util.spec_from_file_location(
    "rw", os.path.join(BASE, "rescrape_wu.py"))
rw = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rw)

CENTERS = {label: (lat, lon) for label, lat, lon in rw.CENTERS}
CSV_OUT = rw.CSV_OUT
COMMUNES = "/workspace/communes-francaises.csv"


def haversine(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    dlat, dlon = lat2 - lat1, lon2 - lon1
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def dept_of(postal):
    p = str(postal or "").strip()
    if re.match(r"^2A\d{4}$", p):
        return "2A"
    if re.match(r"^2B\d{4}$", p):
        return "2B"
    if re.match(r"^\d{2}", p):
        return p[:2]
    return None


def main():
    # 1. per-center radius sanity from progress_v2
    recs = {}
    with open(rw.PROGRESS_V2, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            if rec.get("ok"):
                recs[f"{rec['center']}:{rec['page']}"] = rec
    print(f"progress_v2: {len(recs)} ok page records")
    per_center = Counter(k.split(":")[0] for k in recs)
    worst = {}
    for key, rec in recs.items():
        center = rec["center"]
        clat, clon = CENTERS[center]
        for item in rec.get("items", []):
            try:
                lat, lon = float(item["latitude"]), float(item["longitude"])
            except (KeyError, TypeError, ValueError):
                continue
            d = haversine(clat, clon, lat, lon)
            if d > worst.get(center, 0):
                worst[center] = d
    print("\nper-center: pages | items | max distance from center (km)")
    for label, _, _ in rw.CENTERS:
        items = sum(len(r.get("items", [])) for k, r in recs.items()
                    if r["center"] == label)
        print(f"  {label:22s} {per_center.get(label, 0):4d} | "
              f"{items:5d} | {worst.get(label, 0):7.1f}")

    # 2. CSV stats
    with open(CSV_OUT, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    print(f"\nCSV rows: {len(rows)}")
    countries = Counter(r.get("country", "?") for r in rows)
    print("by country:", json.dumps(dict(countries.most_common())))

    # 3. department coverage vs communes reference
    ref_depts = set()
    with open(COMMUNES, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            d = row.get("Département (numéro)", "").strip()
            if d:
                ref_depts.add(d)
    got_fr = {dept_of(r.get("postal")) for r in rows
              if r.get("country") == "FR"}
    got_fr.discard(None)
    missing = sorted(ref_depts - got_fr)
    print(f"\nreference departments: {len(ref_depts)}")
    print(f"covered: {len(ref_depts & got_fr)} | missing: {len(missing)}")
    if missing:
        print("missing:", ", ".join(missing))
    extra = sorted(got_fr - ref_depts)
    if extra:
        print("extra (in CSV, not in reference):", ", ".join(extra))


if __name__ == "__main__":
    main()
