#!/usr/bin/env python3
"""Usage over time: weekly opens per site and per workbook, from what the weekly runs keep.

Usage:
    python scripts/usage_trend.py              # every site folder under output/
    python scripts/usage_trend.py --site finance

Reads files only (no sign-in). Two sources, joined without double counting:
  traffic     Traffic to Views exports (step 02b), counted by ISO week. Covers about six
              months back from each export; keep old exports in traffic-to-views/ and the
              history grows (overlapping rows are de-duplicated on import).
  snapshots   the weekly REST snapshots (step 02, usage-snapshots/). Each pair of
              consecutive snapshots gives the opens in between (a counter that goes down,
              e.g. after a republish, is skipped for that interval); the interval is
              credited to the ISO week that holds the middle of the interval.
Per site, the traffic weeks come first; snapshot intervals are used only once they start on
or after the end of the traffic window, so the two never overlap. Opens are view opens as
Tableau counts them, summed over a workbook's views.

Writes to output/_server/:
  usage-trend-sites.csv       site x week: opens, workbooks opened, views opened, source
  usage-trend-weekly.csv      workbook x week (weeks with opens only; blanks are zero)
  usage-trend-workbooks.csv   one row per workbook: opens in the last 4 complete weeks vs
                              the 4 before, and a trend label:
                                rising / falling   at least 25% and 3 opens up or down
                                steady             opened in both periods, within that
                                new                opened recently, never before in the series
                                stopped            opened before, not in the last 4 weeks
                                none               no opens in either period
Every workbook in reports.csv is listed, retire candidates included: this is information
for the owner conversations, not a filter.
"""

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))
RECENT = 4  # weeks per comparison period


def week_key(d):
    y, w, _ = d.isocalendar()
    return f"{y}-W{w:02d}"


def week_start(key):
    y, w = key.split("-W")
    return date.fromisocalendar(int(y), int(w), 1)


def parse_ts(v):
    try:
        t = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def load_json(p):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def site_series(site_dir):
    """({view_luid: {week: opens}}, {week: source}, view->workbook map, end date, notes)."""
    view_wb = {}
    by_view = defaultdict(Counter)
    week_source, week_full = {}, {}
    notes = []
    end = None

    # Snapshots: view -> workbook for every view, plus interval deltas.
    snaps = []
    for p in sorted((site_dir / "usage-snapshots").glob("*.json")) if (site_dir / "usage-snapshots").exists() else []:
        doc = load_json(p)
        if not doc or "views" not in doc:
            continue
        t = parse_ts(doc.get("taken_at"))
        if t:
            snaps.append((t, doc["views"]))
    snaps.sort(key=lambda s: s[0])
    if snaps:
        for vid, v in snaps[-1][1].items():
            view_wb[vid] = (v.get("workbook_luid") or "", v.get("workbook") or "", v.get("project") or "")

    # Traffic: weekly counts per view (format 4 imports).
    traffic_end = None
    tu = load_json(site_dir / "traffic-usage.json")
    if tu:
        w = tu.get("window") or {}
        if (w.get("format") or 0) < 4:
            notes.append("Traffic to Views was imported before weekly counts existed; rerun step 02b")
        else:
            ws, we = w.get("window_start"), w.get("window_end")
            traffic_end = date.fromisoformat(we) if we else None
            first = date.fromisoformat(ws) if ws else None
            for vid, v in (tu.get("views") or {}).items():
                for wk, n in (v.get("week_counts") or {}).items():
                    by_view[vid][wk] += n
            if first and traffic_end:
                d = first
                while d <= traffic_end + timedelta(days=6):
                    wk = week_key(min(d, traffic_end))
                    ws_ = week_start(wk)
                    week_source[wk] = "traffic"
                    # Complete only if the export covers the whole Monday..Sunday.
                    week_full[wk] = ws_ >= first and ws_ + timedelta(days=6) <= traffic_end
                    d += timedelta(days=7)
            end = traffic_end

    used = 0
    for (t1, v1), (t2, v2) in zip(snaps, snaps[1:]):
        if traffic_end and t1.date() < traffic_end:
            continue  # inside the traffic window: already counted there
        # Credited to the week holding the middle of the interval.
        wk = week_key((t1 + (t2 - t1) / 2).date())
        if week_source.get(wk) == "traffic":
            continue
        week_source[wk] = "snapshots"
        week_full[wk] = week_full.get(wk, False) or (t2 - t1).days >= 6
        used += 1
        for vid, cur in v2.items():
            prev = v1.get(vid)
            c2 = cur.get("total_view_count")
            if prev is not None:
                c1 = prev.get("total_view_count")
            else:
                # New since the last snapshot: all its opens fall in this interval.
                created = parse_ts(cur.get("created_at"))
                c1 = 0 if created and created >= t1 else None
            if c1 is None or c2 is None:
                continue
            d = c2 - c1
            if d > 0:
                by_view[vid][wk] += d
        end = max(end, t2.date()) if end else t2.date()
    if snaps and not used and not traffic_end:
        notes.append("only one snapshot so far: no interval to measure yet")
    return by_view, week_source, week_full, view_wb, end, notes


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--site", action="append", default=[], help="site folder name (repeatable); default all")
    ap.add_argument("--output-root", type=Path, default=REPO_ROOT / "output")
    args = ap.parse_args()
    root = args.output_root
    server = root / "_server"
    server.mkdir(parents=True, exist_ok=True)
    folders = [root / s for s in args.site] if args.site else sorted(
        p.parent.parent for p in root.glob("*/report-inventory/reports.csv") if not p.parent.parent.name.startswith("_"))

    site_rows, weekly_rows, wb_rows = [], [], []
    for sd in folders:
        site = sd.name
        rpath = sd / "report-inventory" / "reports.csv"
        if not rpath.exists():
            print(f"  {site}: no reports.csv (run step 10); skipped")
            continue
        by_view, week_source, week_full, view_wb, end, notes = site_series(sd)
        # Workbook details from the inventory; views it lacks (sheets inside dashboards) come
        # from the snapshot map.
        wbs = {}
        with open(rpath, encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                l = r.get("workbook_luid") or ""
                wbs.setdefault(l, {"workbook": r.get("workbook") or "", "project": r.get("project") or "",
                                   "owner": r.get("owner") or "", "retire": Counter()})
                wbs[l]["retire"][r.get("retire_candidate") or ""] += 1
                if r.get("report_luid"):
                    view_wb.setdefault(r["report_luid"], (l, r.get("workbook") or "", r.get("project") or ""))
        weeks = sorted(week_source, key=week_start)
        if not weeks:
            print(f"  {site}: no usage history yet" + (f" ({'; '.join(notes)})" if notes else ""))
            continue
        # Complete weeks: a whole week of traffic, or a snapshot interval of 6+ days. Partial
        # weeks are listed but left out of the last-4 / prior-4 comparison.
        complete = [w for w in weeks if week_full.get(w)]
        last = complete[-RECENT:]
        prior = complete[-2 * RECENT:-RECENT]

        wb_week = defaultdict(Counter)
        site_week = Counter()
        site_views, site_wbs = defaultdict(set), defaultdict(set)
        unmapped = 0
        for vid, wk_counts in by_view.items():
            wl = view_wb.get(vid, ("", "", ""))[0]
            for wk, n in wk_counts.items():
                if wk not in week_source:
                    continue
                site_week[wk] += n
                site_views[wk].add(vid)
                if wl:
                    wb_week[wl][wk] += n
                    site_wbs[wk].add(wl)
                else:
                    unmapped += n
        for wk in weeks:
            site_rows.append({"site": site, "week": wk, "week_start": week_start(wk).isoformat(),
                              "source": week_source[wk], "complete_week": "yes" if wk in complete else "no",
                              "opens": site_week[wk], "workbooks_opened": len(site_wbs[wk]),
                              "views_opened": len(site_views[wk])})
        for wl, counts in wb_week.items():
            info = wbs.get(wl) or {"workbook": view_wb.get(wl, ("", "", ""))[1], "project": "", "owner": ""}
            for wk in sorted(counts, key=week_start):
                weekly_rows.append({"site": site, "workbook_luid": wl, "workbook": info["workbook"],
                                    "project": info["project"], "owner": info.get("owner", ""), "week": wk,
                                    "week_start": week_start(wk).isoformat(), "source": week_source[wk],
                                    "opens": counts[wk]})
        for wl, info in wbs.items():
            c = wb_week.get(wl, Counter())
            l4, p4 = sum(c[w] for w in last), sum(c[w] for w in prior)
            before = sum(n for w, n in c.items() if w not in last)
            if l4 == 0 and p4 == 0:
                trend = "stopped" if before else "none"
            elif l4 and not before:
                trend = "new"
            elif l4 == 0:
                trend = "stopped"
            elif p4 and l4 >= p4 * 1.25 and l4 - p4 >= 3:
                trend = "rising"
            elif l4 <= p4 * 0.75 and p4 - l4 >= 3:
                trend = "falling"
            else:
                trend = "steady"
            opened = [w for w in c if c[w]]
            wb_rows.append({
                "site": site, "workbook_luid": wl, "workbook": info["workbook"], "project": info["project"],
                "owner": info["owner"], "weeks_in_series": len(weeks), "weeks_with_opens": len(opened),
                "total_opens": sum(c.values()), "last_4_weeks": l4, "prior_4_weeks": p4,
                "change_pct": f"{(l4 - p4) / p4:.0%}" if p4 else "",
                "trend": trend, "last_week_opened": max(opened, key=week_start) if opened else "",
                "retire_candidate_reports": info["retire"].get("yes", 0),
                "periods": (f"last {last[0]}..{last[-1]}; prior {prior[0]}..{prior[-1]}" if last and prior
                            else f"last {last[0]}..{last[-1]}" if last else ""),
            })
        src = Counter(week_source.values())
        print(f"  {site}: {len(weeks)} weeks ({', '.join(f'{n} {k}' for k, n in src.items())}), "
              f"data through {end}" + (f"; {unmapped} opens on views no longer in the inventory" if unmapped else "")
              + (f"; {'; '.join(notes)}" if notes else ""))

    def write(name, rows, cols):
        with open(server / name, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=cols, lineterminator="\n")
            w.writeheader()
            w.writerows(rows)

    write("usage-trend-sites.csv", site_rows,
          ["site", "week", "week_start", "source", "complete_week", "opens", "workbooks_opened", "views_opened"])
    write("usage-trend-weekly.csv", weekly_rows,
          ["site", "workbook_luid", "workbook", "project", "owner", "week", "week_start", "source", "opens"])
    wb_rows.sort(key=lambda r: (r["site"].lower(), -r["last_4_weeks"], -r["total_opens"]))
    write("usage-trend-workbooks.csv", wb_rows,
          ["site", "workbook_luid", "workbook", "project", "owner", "weeks_in_series", "weeks_with_opens",
           "total_opens", "last_4_weeks", "prior_4_weeks", "change_pct", "trend", "last_week_opened",
           "retire_candidate_reports", "periods"])
    t = Counter(r["trend"] for r in wb_rows)
    print(f"usage trend: {len(wb_rows)} workbooks; " + ", ".join(f"{k} {t[k]}" for k in
          ("rising", "steady", "falling", "new", "stopped", "none") if t[k]))


if __name__ == "__main__":
    main()
