#!/usr/bin/env python3
"""Step 02c: subscriptions and data-driven alerts, i.e. reports Tableau emails on a schedule.

Usage:
    python scripts/fetch_subscriptions.py --site <site>

Why: an emailed report can be read every week without anyone opening it in Tableau, so
Traffic to Views and the view counters show it as unused and it becomes a retire candidate.
Step 10 uses this file to count an actively emailed report as in use.

Needs Site Administrator (to see every user's subscriptions). Reads, per site:
  * subscriptions     GET /subscriptions: content (view or workbook), schedule, recipient,
                      suspended flag (Tableau suspends one after repeated failures, e.g. a
                      recipient who left)
  * schedules         GET /schedules for the frequency. That call can need Server
                      Administrator; when it is refused the schedule NAME is used, which on
                      most servers states the frequency ("Weekday mornings (7:00 AM)").
                      schedule_source in the output says which.
  * users             recipients' site roles: an Unlicensed recipient receives nothing
  * data alerts       GET /dataAlerts and each alert's recipients

A subscription is ACTIVE when it is not suspended and its recipient is not Unlicensed.

Writes output/<site>/subscriptions.json and subscriptions.csv (one row per subscription)
and data-alerts.csv (one row per alert recipient). They name recipients: keep them in the
client environment. Usernames only; no emails or passwords are stored.
"""

import argparse
import csv
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib.tableau_client import (HTTPStatusError, TableauClient, TableauError,  # noqa: E402
                                add_site_args, log, resolve_site_args)

FREQ_ORDER = ["Hourly", "Daily", "Weekly", "Monthly", "Once", "Unknown"]


def flag(v):
    return str(v).lower() == "true"


def as_list(v):
    if v is None:
        return []
    return v if isinstance(v, list) else [v]


def freq_from_name(name):
    """Best guess at the frequency class from a schedule's name."""
    n = (name or "").lower()
    if re.search(r"hour|every \d+ ?(h|min)|minute", n):
        return "Hourly"
    if re.search(r"month|quarter", n):
        return "Monthly"
    # "week" not followed by "day" (Weekday mornings is daily), or a named day of the week
    if re.search(r"week(?!day)|monday|tuesday|wednesday|thursday|friday|saturday|sunday", n):
        return "Weekly"
    if re.search(r"daily|day|morning|evening|night|noon", n):
        return "Daily"
    return "Unknown"


def describe(s):
    """'Weekly (Monday, Friday 07:00)' from a schedule's frequencyDetails."""
    fd = s.get("frequencyDetails") or {}
    ivs = as_list((fd.get("intervals") or {}).get("interval"))
    days = [i.get("weekDay") for i in ivs if i.get("weekDay")]
    mdays = [i.get("monthDay") for i in ivs if i.get("monthDay")]
    hours = [i.get("hours") or i.get("minutes") for i in ivs if i.get("hours") or i.get("minutes")]
    bits = []
    if days:
        bits.append(", ".join(days))
    if mdays:
        bits.append("day " + ", ".join(mdays))
    if hours:
        bits.append("every " + ", ".join(hours) + (" h" if any(i.get("hours") for i in ivs) else " min"))
    if fd.get("start"):
        bits.append(fd["start"][:5])
    return f"{s.get('frequency') or '?'}" + (f" ({' '.join(bits)})" if bits else "")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_site_args(ap)
    args = ap.parse_args()
    site, out = resolve_site_args(args)
    result = {"fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "schedule_source": "names", "schedules": {}, "subscriptions": [], "alerts": [], "errors": {}}

    with TableauClient(site) as client:
        log("REST: users (site roles of recipients)")
        users = {}
        try:
            for u in client.rest_paged("/users", "users", "user", page_size=1000):
                users[u["id"]] = {"name": u.get("name"), "site_role": u.get("siteRole")}
        except HTTPStatusError as e:
            result["errors"]["users"] = f"HTTP {e.status}: recipients' roles unknown"
            log(f"  users refused (HTTP {e.status}); recipients' site roles will be blank")

        log("REST: subscriptions")
        try:
            subs = list(client.rest_paged("/subscriptions", "subscriptions", "subscription", page_size=1000))
        except HTTPStatusError as e:
            # Without the subscriptions there is nothing to write: fail the step, keep any old file.
            sys.exit(f"ERROR: subscriptions refused (HTTP {e.status}); Site Administrator is needed to "
                     "see every user's subscriptions")

        log("REST: schedules (frequency)")
        try:
            for s in client.rest_paged("/schedules", "schedules", "schedule", page_size=1000, site_scoped=False):
                result["schedules"][s["id"]] = {
                    "name": s.get("name"), "type": s.get("type"), "state": s.get("state"),
                    "frequency": s.get("frequency") or "Unknown", "description": describe(s),
                    "next_run_at": s.get("nextRunAt")}
            result["schedule_source"] = "api"
        except HTTPStatusError as e:
            result["errors"]["schedules"] = f"HTTP {e.status}: frequency taken from schedule names"
            log(f"  schedules refused (HTTP {e.status}, usually Server Administrator only); "
                "using schedule names for frequency")

        for s in subs:
            sch = s.get("schedule") or {}
            known = result["schedules"].get(sch.get("id"))
            if known:
                freq, desc = known["frequency"], known["description"]
            else:
                # Cloud-style subscriptions carry their own frequency.
                freq = sch.get("frequency") or freq_from_name(sch.get("name"))
                desc = describe(sch) if sch.get("frequency") else (sch.get("name") or "")
            uid = (s.get("user") or {}).get("id")
            u = users.get(uid) or {}
            role = u.get("site_role") or ""
            suspended = flag(s.get("suspended"))
            content = s.get("content") or {}
            result["subscriptions"].append({
                "subscription_id": s.get("id"), "subject": s.get("subject"),
                "content_type": content.get("type"), "content_id": content.get("id"),
                "custom_view_id": content.get("customViewId"),
                "schedule_id": sch.get("id"), "schedule_name": sch.get("name") or (known or {}).get("name"),
                "frequency": freq if freq in FREQ_ORDER else "Unknown", "schedule": desc,
                "recipient": (s.get("user") or {}).get("name") or u.get("name"), "recipient_site_role": role,
                "suspended": suspended,
                "active": not suspended and role.lower() != "unlicensed",
            })

        log("REST: data-driven alerts")
        try:
            alerts = list(client.rest_paged("/dataAlerts", "dataAlerts", "dataAlert", page_size=1000))
        except HTTPStatusError as e:
            alerts = []
            result["errors"]["dataAlerts"] = f"HTTP {e.status}"
            log(f"  data alerts refused (HTTP {e.status}); skipped")
        for i, a in enumerate(alerts, 1):
            recips = []
            try:
                det = (client.rest("GET", f"/dataAlerts/{a['id']}") or {}).get("dataAlert") or {}
                for r in as_list((det.get("recipients") or {}).get("recipient")):
                    u = users.get(r.get("id")) or {}
                    recips.append({"recipient": u.get("name") or r.get("id"),
                                   "recipient_site_role": u.get("site_role") or ""})
            except TableauError as e:
                result["errors"][f"alert {a.get('id')}"] = str(e)[:200]
            view = a.get("view") or {}
            result["alerts"].append({
                "alert_id": a.get("id"), "subject": a.get("subject"),
                "frequency": (a.get("frequency") or "Unknown").capitalize(),
                "view_id": view.get("id"), "workbook_id": (view.get("workbook") or {}).get("id"),
                "suspended": flag(a.get("suspended")), "recipients": recips,
                "active_recipients": sum(1 for r in recips if r["recipient_site_role"].lower() != "unlicensed"),
            })
            if i % 50 == 0 or i == len(alerts):
                log(f"  alerts: {i}/{len(alerts)}")

    (out / "subscriptions.json").write_text(json.dumps(result, indent=2))
    cols = ["subscription_id", "subject", "content_type", "content_id", "custom_view_id", "schedule_name",
            "frequency", "schedule", "recipient", "recipient_site_role", "suspended", "active"]
    with open(out / "subscriptions.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, lineterminator="\n", extrasaction="ignore")
        w.writeheader()
        w.writerows(result["subscriptions"])
    with open(out / "data-alerts.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["alert_id", "subject", "frequency", "view_id", "suspended", "recipient", "recipient_site_role"])
        for a in result["alerts"]:
            for r in a["recipients"] or [{"recipient": "", "recipient_site_role": ""}]:
                w.writerow([a["alert_id"], a["subject"], a["frequency"], a["view_id"], a["suspended"],
                            r["recipient"], r["recipient_site_role"]])
    subs = result["subscriptions"]
    act = [s for s in subs if s["active"]]
    log(f"subscriptions: {len(subs)} ({len(act)} active, {sum(s['suspended'] for s in subs)} suspended, "
        f"{sum(1 for s in subs if not s['suspended'] and not s['active'])} to unlicensed recipients); "
        f"{len({s['recipient'] for s in act})} active recipients; {len(result['alerts'])} data alerts; "
        f"frequency from {result['schedule_source']}")
    log(f"Wrote {out / 'subscriptions.json'}")


if __name__ == "__main__":
    try:
        main()
    except TableauError as e:
        sys.exit(f"ERROR: {e}")
