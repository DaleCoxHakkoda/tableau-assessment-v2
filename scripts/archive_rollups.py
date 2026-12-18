#!/usr/bin/env python3
"""Keep a dated copy of the cross-site rollups after each run, and a history across runs.

Usage:
    python scripts/archive_rollups.py                     # archive today's output/_server/ rollups
    python scripts/archive_rollups.py --date 2026-12-11 --source-dir "old rollups/dec-11"
                                                          # backfill copies you kept from earlier runs

run_sites.py calls it at the end of every run (files only, no sign-in). A second run on the
same day replaces that day's copy, so each date holds the last run of the day.

Writes to output/_server/history/:
  <YYYY-MM-DD>/                 copies of the rollup files listed in FILES (those that exist)
  rollup-history.csv            run_date, section, metric, value: every summary-rollup.csv
                                stacked, for pivots and charts
  rollup-history-wide.csv       one row per metric, one column per run date, plus the change
                                since the previous run
  site-history.csv              run_date, site, section, metric, value from each
                                summary-all-sites.csv, for per-site trends
"""

import argparse
import csv
import shutil
import sys
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
FILES = ["summary-rollup.csv", "summary-all-sites-wide.csv", "summary-all-sites.csv", "summary-sources.csv",
         "step11-totals.json", "pipeline-priority-all-sites.csv", "gap-features-all-sites.csv",
         "org-workbooks.csv", "org-sources.csv", "usage-trend-sites.csv", "retirements-applied.csv"]


def num(v):
    try:
        f = float(str(v).replace(",", "").rstrip("%"))
        return f
    except (TypeError, ValueError):
        return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--output-root", type=Path, default=REPO_ROOT / "output")
    ap.add_argument("--date", help="YYYY-MM-DD to file the copy under (default today)")
    ap.add_argument("--source-dir", type=Path, help="folder holding the files to archive (default output/_server)")
    args = ap.parse_args()
    server = args.output_root / "_server"
    hist = server / "history"
    run_date = args.date or date.today().isoformat()
    try:
        date.fromisoformat(run_date)
    except ValueError:
        sys.exit(f"--date must be YYYY-MM-DD, got {run_date}")
    src = args.source_dir or server
    found = [f for f in FILES if (src / f).exists()]
    if "summary-rollup.csv" not in found:
        print(f"No summary-rollup.csv in {src} yet (step 10 writes it); nothing to archive")
        return
    dest = hist / run_date
    dest.mkdir(parents=True, exist_ok=True)
    for f in found:
        shutil.copy2(src / f, dest / f)
    print(f"archived {len(found)} rollup files to {dest}")

    # ---- history across every dated folder
    dates = sorted(p.name for p in hist.iterdir() if p.is_dir() and (p / "summary-rollup.csv").exists())
    long_rows, wide, order = [], {}, []
    for d in dates:
        with open(hist / d / "summary-rollup.csv", encoding="utf-8-sig") as fh:
            for r in csv.DictReader(fh):
                key = (r.get("section", ""), r.get("metric", ""))
                long_rows.append({"run_date": d, "section": key[0], "metric": key[1], "value": r.get("value", "")})
                if key not in wide:
                    wide[key] = {}
                    order.append(key)
                wide[key][d] = r.get("value", "")
    with open(hist / "rollup-history.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["run_date", "section", "metric", "value"], lineterminator="\n")
        w.writeheader()
        w.writerows(long_rows)
    with open(hist / "rollup-history-wide.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["section", "metric"] + dates + ["change_since_previous"])
        for key in order:
            vals = [wide[key].get(d, "") for d in dates]
            change = ""
            if len(dates) >= 2:
                a, b = num(vals[-2]), num(vals[-1])
                if a is not None and b is not None:
                    change = round(b - a, 2)
                    change = int(change) if float(change).is_integer() else change
            w.writerow(list(key) + vals + [change])

    site_rows = []
    for d in dates:
        p = hist / d / "summary-all-sites.csv"
        if not p.exists():
            continue
        with open(p, encoding="utf-8-sig") as fh:
            for r in csv.DictReader(fh):
                site_rows.append({"run_date": d, "site": r.get("site", ""), "section": r.get("section", ""),
                                  "metric": r.get("metric", ""), "value": r.get("value", "")})
    with open(hist / "site-history.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["run_date", "site", "section", "metric", "value"], lineterminator="\n")
        w.writeheader()
        w.writerows(site_rows)
    print(f"history: {len(dates)} run date(s) ({dates[0]}..{dates[-1]}) in {hist}")


if __name__ == "__main__":
    main()
