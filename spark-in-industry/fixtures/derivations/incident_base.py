"""The practice week of Book 1, Chapter 34, as plain Python rows: shared by make_incidents.py and derive_incidents.py."""
import datetime as dt
import os
import re
from zoneinfo import ZoneInfo

STATUSES = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def zones(fx):
    with open(os.path.join(fx, "inputs/ch34/facilities.csv"), encoding="utf-8") as handle:
        rows = [line.split(",") for line in handle.read().splitlines()[1:]]
    return {code: zone for code, _, zone in rows}


def extract_lines(fx, replace=None):
    """{file: data lines}; replace gives other lines for one file, as an incident or its recovery would."""
    folder = os.path.join(fx, "inputs/ch34")
    out = {}
    for name in sorted(f for f in os.listdir(folder) if f.startswith("extract-")):
        with open(os.path.join(folder, name), encoding="utf-8") as handle:
            out[name] = handle.read().splitlines()[1:]
    out.update(replace or {})
    return out


def practice_week(fx, replace=None):
    """The latest valid version of each appointment whose local date lies in 30 March to 5 April 2026, sorted by id."""
    zone = zones(fx)
    latest = {}
    for lines in extract_lines(fx, replace).values():
        for line in lines:
            c = line.split(",")
            if (len(c) != 7 or not c[0] or c[2] not in zone or not STAMP.match(c[3]) or not STAMP.match(c[6])
                    or c[4] not in STATUSES or not c[5].isdigit()):
                continue
            if c[0] not in latest or int(c[5]) > latest[c[0]][0]:
                latest[c[0]] = (int(c[5]), c)
    week = []
    for key in sorted(latest):
        c = latest[key][1]
        moment = dt.datetime.strptime(c[3], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        day = moment.astimezone(ZoneInfo(zone[c[2]])).date().isoformat()
        if "2026-03-30" <= day <= "2026-04-05":
            week.append({"appointment_id": c[0], "facility_code": c[2], "local_date": day, "status": c[4]})
    return week
