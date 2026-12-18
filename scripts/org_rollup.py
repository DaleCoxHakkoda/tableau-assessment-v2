#!/usr/bin/env python3
"""Attach each owner's organization (Director / VP and Team) to every report and source,
then roll it up. The organization mapping is manual; everything after it is not.

Usage:
    python scripts/org_rollup.py                        # uses config/owner-org-map.csv
    python scripts/org_rollup.py --map path/to/map.csv
    python scripts/org_rollup.py --seed-from owners-with-org.csv   # build the map once from
                                                                    # an existing workbook-level file

The map: config/owner-org-map.csv, one row per owner.
    owner_email   the workbook owner as reports.csv has it (email; username when Tableau has none)
    director_vp   first AD, Director or VP up the owner's chain
    team          the owner's team
    lookup_date   optional, when you looked it up
    notes         optional
Header names are matched loosely: "Director / VP", "Team" and "owner" also work.

"Not Found" is an answer: write it when you looked the owner up and they do not resolve.
An owner missing from the map has not been looked up yet: those land in
owners-to-look-up.csv and roll up under "(not looked up)", never under Not Found.

Optional config/workbook-org-overrides.csv (workbook_luid, director_vp, team) assigns a
workbook to a different organization than its owner's.

Outputs in output/_server/ (they name people: keep them inside the client environment):
    reports-by-org.csv         every report on every site with its organization: the
                               combined detail worksheet
    org-workbooks.csv          per Director / VP and Team: workbooks, reports, in use, retire
                               candidates and their percentage, confirmed retirements
    org-sources.csv            per Director / VP and Team, reports that use data only: table
                               references, distinct tables, owners, Snowflake usage
    org-sources-detail.csv     per Director / VP, Team, host, schema and table: who to talk to
                               about a source
    owners-to-look-up.csv      owners not in the map yet, most active reports first

Nothing is filtered: retire candidates are counted everywhere. The retire columns are
information for the owner conversations.

The script stops (exit 2) if the map gives one owner two different assignments.
"""

import argparse
import csv
import re
import sys
from collections import defaultdict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

NOT_LOOKED_UP = "(not looked up)"
UNKNOWN_OWNER = "(unknown)"
HEADER_ALIASES = {
    "owner_email": ("owner_email", "owner", "email", "workbook_owner", "owner email", "workbook owner"),
    "director_vp": ("director_vp", "director / vp", "director/vp", "director", "vp", "director_or_vp"),
    "team": ("team", "organization", "org"),
    "lookup_date": ("lookup_date", "looked_up", "date"),
    "notes": ("notes", "note", "comment"),
    "workbook_luid": ("workbook_luid", "workbook luid", "luid"),
}
MAP_COLS = ["owner_email", "director_vp", "team", "lookup_date", "notes"]


def norm_name(v):
    """Same identifier rule as tables-all-sites.csv: quotes and brackets off, upper case."""
    return re.sub(r'["`\[\]]', "", v or "").strip().upper()


def norm_owner(v):
    return (v or "").strip().lower()


def resolve_headers(fieldnames, wanted):
    """Map our column names to the file's, case and spacing ignored."""
    by_key = {re.sub(r"\s+", " ", (f or "").strip().lower()): f for f in fieldnames or []}
    out = {}
    for col in wanted:
        for alias in HEADER_ALIASES[col]:
            if alias in by_key:
                out[col] = by_key[alias]
                break
    return out


def read_rows(path):
    # utf-8-sig: Excel saves CSVs with a byte-order mark.
    with open(path, encoding="utf-8-sig", newline="") as fh:
        rd = csv.DictReader(fh)
        return rd.fieldnames or [], list(rd)


def load_assignments(path, key_col, label):
    """{key: (director_vp, team, extra)}; exits 2 on conflicting assignments."""
    fields, rows = read_rows(path)
    h = resolve_headers(fields, [key_col, "director_vp", "team", "lookup_date", "notes"])
    missing = [c for c in (key_col, "director_vp", "team") if c not in h]
    if missing:
        sys.exit(f"{label}: missing column(s) {', '.join(missing)} in {path} (found: {', '.join(fields)})")
    seen, conflicts = {}, defaultdict(set)
    for r in rows:
        key = norm_owner(r.get(h[key_col]))
        if not key:
            continue
        val = ((r.get(h["director_vp"]) or "").strip(), (r.get(h["team"]) or "").strip())
        if not any(val):
            continue  # blank row: treated as not looked up yet
        if key in seen and seen[key] != val:
            conflicts[key] |= {seen[key], val}
        seen.setdefault(key, val)
    if conflicts:
        print(f"{label}: {len(conflicts)} key(s) have more than one assignment in {path}:", file=sys.stderr)
        for k, vals in sorted(conflicts.items()):
            print(f"  {k}: " + " | ".join(f"{d} / {t}" for d, t in sorted(vals)), file=sys.stderr)
        sys.exit(2)
    return seen


def seed_map(src, dest, force):
    """Build owner-org-map.csv from an existing file with owner, Director / VP and Team
    columns (one row per workbook is fine). Conflicts go to a side file, not the map."""
    if dest.exists() and not force:
        sys.exit(f"{dest} already exists; pass --force to overwrite it")
    fields, rows = read_rows(src)
    h = resolve_headers(fields, ["owner_email", "director_vp", "team"])
    missing = [c for c in ("owner_email", "director_vp", "team") if c not in h]
    if missing:
        sys.exit(f"--seed-from: missing column(s) {', '.join(missing)} in {src} (found: {', '.join(fields)})")
    vals = defaultdict(lambda: defaultdict(int))
    display = {}
    for r in rows:
        key = norm_owner(r.get(h["owner_email"]))
        if not key:
            continue
        display.setdefault(key, (r.get(h["owner_email"]) or "").strip())
        v = ((r.get(h["director_vp"]) or "").strip(), (r.get(h["team"]) or "").strip())
        if any(v):
            vals[key][v] += 1
    out, conflicts = [], []
    for key, counts in sorted(vals.items()):
        if len(counts) > 1:
            for (d, t), n in sorted(counts.items(), key=lambda x: -x[1]):
                conflicts.append({"owner_email": display[key], "director_vp": d, "team": t, "rows": n})
            continue
        (d, t), = counts
        out.append({"owner_email": display[key], "director_vp": d, "team": t,
                    "lookup_date": "", "notes": f"seeded from {src.name}"})
    dest.parent.mkdir(parents=True, exist_ok=True)
    write_csv(dest, out, MAP_COLS)
    print(f"Wrote {dest}: {len(out)} owners")
    if conflicts:
        side = dest.with_name(dest.stem + ".conflicts.csv")
        write_csv(side, conflicts, ["owner_email", "director_vp", "team", "rows"])
        print(f"{len({c['owner_email'].lower() for c in conflicts})} owners had more than one "
              f"assignment and were left out; pick one each and add them to the map: {side}")


def write_csv(path, rows, cols):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, lineterminator="\n", extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def split(v):
    return [x for x in (v or "").split("; ") if x]


def is_snowflake(host):
    return "snowflake" in (host or "").lower()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--map", type=Path, default=REPO_ROOT / "config" / "owner-org-map.csv")
    ap.add_argument("--overrides", type=Path, default=REPO_ROOT / "config" / "workbook-org-overrides.csv")
    ap.add_argument("--output-root", type=Path, default=REPO_ROOT / "output")
    ap.add_argument("--seed-from", type=Path, help="build the map from an existing owner/org file, then stop")
    ap.add_argument("--force", action="store_true", help="with --seed-from: overwrite an existing map")
    args = ap.parse_args()

    if args.seed_from:
        seed_map(args.seed_from, args.map, args.force)
        return
    if not args.map.exists():
        sys.exit(f"No map at {args.map}. Create it (see the header of this script), "
                 f"or seed it with --seed-from <your owner/org file>.")

    owner_org = load_assignments(args.map, "owner_email", "map")
    wb_org = load_assignments(args.overrides, "workbook_luid", "overrides") if args.overrides.exists() else {}

    root = args.output_root
    server = root / "_server"
    server.mkdir(parents=True, exist_ok=True)

    detail, cols = [], []
    owners_seen = {}
    for p in sorted(root.glob("*/report-inventory/reports.csv")):
        site = p.parent.parent.name
        if site.startswith("_"):
            continue
        # site-local table_key -> (host, database, schema, table), as in tables-all-sites.csv
        tables = {}
        tp = p.parent / "tables.csv"
        if tp.exists():
            for t in read_rows(tp)[1]:
                tables[t.get("table_key") or ""] = ((t.get("host") or "").strip().lower(),
                                                    norm_name(t.get("database")),
                                                    norm_name(t.get("schema")), norm_name(t.get("table")))
        fields, rows = read_rows(p)
        for c in fields:
            if c not in cols:
                cols.append(c)
        for r in rows:
            raw_owner = (r.get("owner") or "").strip()
            key = norm_owner(raw_owner) or UNKNOWN_OWNER
            owners_seen.setdefault(key, raw_owner or UNKNOWN_OWNER)
            if r.get("workbook_luid") and norm_owner(r["workbook_luid"]) in wb_org:
                (d, t), status = wb_org[norm_owner(r["workbook_luid"])], "override"
            elif key in owner_org:
                (d, t) = owner_org[key]
                status = "not found" if "not found" in f"{d} {t}".lower() else "mapped"
            else:
                d = t = NOT_LOOKED_UP
                status = "not looked up"
            refs = [tables[k] for k in split(r.get("tables")) if k in tables]
            hosts = split(r.get("source_hosts"))
            detail.append({"site": site, "director_vp": d, "team": t, "org_status": status,
                           "possibly_snowflake": "true" if any(map(is_snowflake, hosts)) else "false",
                           **r, "_key": key, "_refs": refs, "_hosts": hosts})

    if not detail:
        sys.exit(f"No reports.csv found under {root}/*/report-inventory/")

    lead = ["site", "director_vp", "team", "org_status", "possibly_snowflake"]
    write_csv(server / "reports-by-org.csv", detail, lead + [c for c in cols if c not in lead])

    def in_use(r):
        return r.get("retire_candidate") in ("no", "review")

    def retire(r):
        return r.get("retire_candidate") == "yes"

    # ---- workbooks and reports per org (every report)
    wk = defaultdict(lambda: {"owners": set(), "wbs": set(), "reports": 0, "use": 0, "retire": 0, "conf": 0,
                              "emailed": 0, "reclass": 0, "sites": set()})
    for r in detail:
        a = wk[(r["director_vp"], r["team"])]
        a["owners"].add(r["_key"])
        a["wbs"].add(r.get("workbook_luid") or f"{r['site']}/{r.get('workbook')}")
        a["sites"].add(r["site"])
        a["reports"] += 1
        a["use"] += in_use(r)
        a["retire"] += retire(r)
        a["conf"] += (r.get("retire_confirmed") or "").lower() == "yes"
        a["emailed"] += r.get("emailed") == "yes"
        a["reclass"] += r.get("retire_reclassified_by_email") == "yes"
    rows = [{"director_vp": d, "team": t, "owners": len(a["owners"]), "workbook_count": len(a["wbs"]),
             "report_count": a["reports"], "reports_in_use": a["use"], "retire_candidate_reports": a["retire"],
             "reports_other": a["reports"] - a["use"] - a["retire"],
             "retire_candidate_percentage": f"{a['retire'] / a['reports']:.0%}" if a["reports"] else "",
             "retire_confirmed_reports": a["conf"],
             "reports_emailed": a["emailed"], "reclassified_by_email": a["reclass"],
             "n_sites": len(a["sites"])}
            for (d, t), a in wk.items()]
    rows.sort(key=lambda x: (-x["report_count"], x["director_vp"], x["team"]))
    write_csv(server / "org-workbooks.csv", rows, list(rows[0]))

    # ---- sources per org (reports that use data: at least one traced table or source host)
    src = defaultdict(lambda: {"owners": set(), "wbs": set(), "reports": 0, "use": 0, "refs": 0,
                               "tables": set(), "hosts": set(), "sf_reports": 0, "sf_tables": set()})
    det = defaultdict(lambda: {"owners": set(), "wbs": set(), "reports": 0, "use": 0, "dbs": set(), "sites": set()})
    for r in detail:
        if not r["_refs"] and not r["_hosts"]:
            continue
        org = (r["director_vp"], r["team"])
        a = src[org]
        a["owners"].add(r["_key"])
        a["wbs"].add(r.get("workbook_luid") or f"{r['site']}/{r.get('workbook')}")
        a["reports"] += 1
        a["use"] += in_use(r)
        a["refs"] += len(r["_refs"])
        a["hosts"].update(h.lower() for h in r["_hosts"])
        a["sf_reports"] += r["possibly_snowflake"] == "true"
        for host, db, schema, table in r["_refs"]:
            a["tables"].add((host, schema, table))
            if is_snowflake(host):
                a["sf_tables"].add((host, schema, table))
            b = det[org + (host, schema, table)]
            b["owners"].add(r["_key"])
            b["wbs"].add(r.get("workbook_luid") or f"{r['site']}/{r.get('workbook')}")
            b["reports"] += 1
            b["use"] += in_use(r)
            b["sites"].add(r["site"])
            if db:
                b["dbs"].add(db)
    rows = [{"director_vp": d, "team": t, "workbooks": len(a["wbs"]), "reports": a["reports"],
             "reports_in_use": a["use"], "table_refs": a["refs"], "distinct_tables": len(a["tables"]),
             "distinct_hosts": len(a["hosts"]), "owners": len(a["owners"]),
             "reports_on_snowflake": a["sf_reports"], "snowflake_tables": len(a["sf_tables"])}
            for (d, t), a in src.items()]
    rows.sort(key=lambda x: (-x["reports"], x["director_vp"], x["team"]))
    if rows:
        write_csv(server / "org-sources.csv", rows, list(rows[0]))

    names = {k: owners_seen.get(k, k) for k in owners_seen}
    rows = [{"director_vp": k[0], "team": k[1], "host": k[2], "databases": "; ".join(sorted(b["dbs"])),
             "schema": k[3], "table": k[4], "is_snowflake": "true" if is_snowflake(k[2]) else "false",
             "workbooks": len(b["wbs"]), "reports": b["reports"], "reports_in_use": b["use"],
             "n_owners": len(b["owners"]), "owners": "; ".join(sorted(names[o] for o in b["owners"]))[:1000],
             "sites": "; ".join(sorted(b["sites"]))}
            for k, b in det.items()]
    rows.sort(key=lambda x: (x["host"], x["schema"], x["table"], -x["reports"]))
    if rows:
        write_csv(server / "org-sources-detail.csv", rows, list(rows[0]))

    # ---- owners still to look up
    todo = defaultdict(lambda: {"usernames": set(), "sites": set(), "wbs": set(), "reports": 0, "use": 0, "retire": 0})
    for r in detail:
        if r["org_status"] != "not looked up":
            continue
        a = todo[r["_key"]]
        a["usernames"].add(r.get("owner_username") or "")
        a["sites"].add(r["site"])
        a["wbs"].add(r.get("workbook_luid") or f"{r['site']}/{r.get('workbook')}")
        a["reports"] += 1
        a["use"] += in_use(r)
        a["retire"] += retire(r)
    rows = [{"owner_email": names[k], "owner_username": "; ".join(sorted(u for u in a["usernames"] if u)),
             "sites": "; ".join(sorted(a["sites"])), "workbook_count": len(a["wbs"]), "report_count": a["reports"],
             "reports_in_use": a["use"], "retire_candidate_reports": a["retire"],
             "director_vp": "", "team": "", "lookup_date": "", "notes": ""}
            for k, a in todo.items()]
    rows.sort(key=lambda x: (-x["reports_in_use"], -x["report_count"], x["owner_email"].lower()))
    write_csv(server / "owners-to-look-up.csv", rows,
              ["owner_email", "owner_username", "sites", "workbook_count", "report_count", "reports_in_use",
               "retire_candidate_reports", "director_vp", "team", "lookup_date", "notes"])

    # ---- console summary
    st = defaultdict(int)
    for r in detail:
        st[r["org_status"]] += 1
    unused = len(set(owner_org) - set(owners_seen))
    print(f"org rollup: {len(detail)} reports on {len({r['site'] for r in detail})} sites, "
          f"{len(owners_seen)} owners")
    for s in ("mapped", "override", "not found", "not looked up"):
        if st[s]:
            print(f"  {s:<14} {st[s]:>7} reports")
    print(f"  owners to look up: {len(todo)}"
          + (f" (most active first in {server / 'owners-to-look-up.csv'})" if todo else ""))
    if unused:
        print(f"  {unused} owners in the map own no reports now (kept; no action needed)")


if __name__ == "__main__":
    main()
