"""Confirmed retirements: the only way anything leaves the migration population.

Retire CANDIDATES (retire_candidate = yes, from usage) are never filtered: until an owner
or site administrator confirms a retirement, the report stays in every count, ranking and
wave. Confirmations are listed by hand in config/confirmed-retirements.csv:

    workbook_luid    retire the whole workbook (every report in it)       } one of the two
    report_luid      retire one view (dashboard or sheet) of a workbook    } per row
    confirmed_by     who confirmed (owner, site admin)                     required
    confirmed_date   when                                                  required
    site, notes      optional, for the record

LUIDs are unique across the server, so the site column is informational. Header names are
matched loosely (view_luid works for report_luid). Rows without confirmed_by or
confirmed_date are refused, so nothing leaves the population without a name and a date.
"""

import csv
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_PATH = REPO_ROOT / "config" / "confirmed-retirements.csv"
COLS = ["workbook_luid", "report_luid", "confirmed_by", "confirmed_date", "site", "notes"]
ALIASES = {
    "workbook_luid": ("workbook_luid", "workbook luid", "workbook_id"),
    "report_luid": ("report_luid", "report luid", "view_luid", "view luid", "view_id"),
    "confirmed_by": ("confirmed_by", "confirmed by", "approver", "approved_by"),
    "confirmed_date": ("confirmed_date", "confirmed date", "date", "approved_date"),
    "site": ("site",),
    "notes": ("notes", "note", "comment"),
}


def _headers(fieldnames):
    by = {re.sub(r"\s+", " ", (f or "").strip().lower()): f for f in fieldnames or []}
    return {c: next((by[a] for a in al if a in by), None) for c, al in ALIASES.items()}


def load(path=None):
    """{"workbooks": {luid: rec}, "reports": {luid: rec}, "rows": [...], "path": Path}.
    Empty when the file does not exist. Exits on rows missing who or when."""
    path = Path(path) if path else DEFAULT_PATH
    out = {"workbooks": {}, "reports": {}, "rows": [], "path": path}
    if not path.exists():
        return out
    with open(path, encoding="utf-8-sig", newline="") as fh:
        rd = csv.DictReader(fh)
        h = _headers(rd.fieldnames)
        if not h["workbook_luid"] and not h["report_luid"]:
            sys.exit(f"{path}: needs a workbook_luid or report_luid column (found: {', '.join(rd.fieldnames or [])})")
        bad = []
        for n, r in enumerate(rd, 2):
            rec = {c: (r.get(h[c]) or "").strip() if h[c] else "" for c in COLS}
            if not rec["workbook_luid"] and not rec["report_luid"]:
                continue
            if not rec["confirmed_by"] or not rec["confirmed_date"]:
                bad.append(n)
                continue
            rec["line"] = n
            out["rows"].append(rec)
            if rec["report_luid"]:
                out["reports"].setdefault(rec["report_luid"].lower(), rec)
            else:
                out["workbooks"].setdefault(rec["workbook_luid"].lower(), rec)
    if bad:
        sys.exit(f"{path}: line(s) {', '.join(map(str, bad))} have no confirmed_by or confirmed_date. "
                 "A retirement needs both before it leaves the migration population.")
    return out


def match(conf, report):
    """The confirmation that retires this report row, or None."""
    rec = conf["reports"].get((report.get("report_luid") or "").lower())
    return rec or conf["workbooks"].get((report.get("workbook_luid") or "").lower())


def is_confirmed(report):
    """For steps that read reports.csv: step 10 has already applied the list."""
    return (report.get("retire_confirmed") or "").lower() == "yes"


def fully_retired_workbooks(reports):
    """Workbook LUIDs whose every report is confirmed retired."""
    total, done = {}, {}
    for r in reports:
        w = r.get("workbook_luid") or ""
        total[w] = total.get(w, 0) + 1
        done[w] = done.get(w, 0) + is_confirmed(r)
    return {w for w, n in total.items() if w and done[w] == n}
