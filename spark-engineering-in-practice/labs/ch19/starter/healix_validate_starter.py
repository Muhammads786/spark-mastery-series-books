"""Healix Chapter 19: every record accounted for, and nothing published that failed the gate.

Exercise b1-hx-ch19-ex01 (spec v3), chapter Draft v2 Section 19.4.2 (S1-S11).
Wave 2 session S05 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module
labs/ch19/validate.py after the arguments are read:
    python labs/ch19/healix_validate.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (G0, V0, an import failure, an unreadable input,
an output directory that is not clean in mutation mode), 2 usage (before Spark starts),
3 INCONCLUSIVE. Counts are compared as integers, timestamps as instants (unix_seconds computed
in Spark), strings exactly. Part-file counts, byte sizes, durations and job counts are recorded,
never asserted; no speed claim. This application writes only under output/ch19/.
"""
import glob
import json
import os
import re
import sys

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch19-validate"
DATA = os.path.join("data", "healix", "ch19")
INPUTS = {
    "normal": os.path.join(DATA, "appointments.csv"),
    "empty": os.path.join(DATA, "appointments-empty.csv"),
    "mutation": os.path.join(DATA, "appointments-mutation.csv"),
}
OUTPUTS = {mode: os.path.join("output", "ch19", mode) for mode in INPUTS}
EXTRACT_DATE = "2026-03-05"
REJECT_REASONS = ("malformed_row", "invalid_timestamp", "invalid_status", "missing_facility_code")
EXCLUDE_REASONS = ("duplicate_exact", "test_facility")
RULE_ORDER = REJECT_REASONS + EXCLUDE_REASONS
EXPECTED_COUNTS = {  # mode -> (reason counts in rule order, included)
    "normal": ((5, 8, 6, 10, 7, 4), 960),
    "mutation": ((5, 107, 6, 9, 7, 3), 863),
    "empty": ((0, 0, 0, 0, 0, 0), 0),
}
EXPECTED_INCLUDED = ("struct<appointment_id:string,patient_id:string,facility_code:string,"
                     "scheduled_start_utc:timestamp,status:string,extracted_at_utc:timestamp,care_request_id:string,"
                     "rescheduled_from_appointment_id:string>")
EXPECTED_OUTCOME = "struct<appointment_id:string,raw_record:string,reason:string,reasons:array<string>,rule_version:string>"
NAMED = {  # appointment_id -> {output: (reason, reasons, raw_record)}; included rows have typed values instead
    "A19-0001": {"included": None},
    "A19-0037": {"rejected": ("malformed_row", ["malformed_row"],
                              "A19-0037,P19-0260,HX-BLK,2026-03-02T01:15:00Z,attended,2026-03-05T14:00:00Z,CR19-0037")},
    "A19-0050": {"rejected": ("missing_facility_code", ["missing_facility_code"],
                              "A19-0050,P19-0351,,2026-03-03T05:30:00Z,booked,2026-03-05T14:00:00Z,CR19-0050,")},
    "A19-0061": {"rejected": ("invalid_timestamp", ["invalid_timestamp"],
                              "A19-0061,P19-0028,HX-BLK,02/03/2026 07:15,did_not_attend,2026-03-05T14:00:00Z,CR19-0061,")},
    "A19-0099": {"rejected": ("invalid_status", ["invalid_status"],
                              "A19-0099,P19-0294,HX-PAR,2026-03-04T00:45:00Z,no_show,2026-03-05T14:00:00Z,CR19-0099,")},
    "A19-0125": {"excluded": ("test_facility", ["test_facility"],
                              "A19-0125,P19-0076,HX-TEST,2026-03-02T08:15:00Z,rescheduled,2026-03-05T14:00:00Z,CR19-0125,")},
    "A19-0140": {"included": None,
                 "excluded": ("duplicate_exact", ["duplicate_exact"],
                              "A19-0140,P19-0181,HX-CBD,2026-03-05T05:00:00Z,attended,2026-03-05T14:00:00Z,CR19-0140,")},
    "A19-0811": {"rejected": ("invalid_timestamp", ["invalid_timestamp", "missing_facility_code"],
                              "A19-0811,P19-0078,,04/03/2026 01:45,rescheduled,2026-03-05T14:00:00Z,CR19-0811,")},
}
NAMED_TYPED = {"A19-0001": (("facility_code", "HX-BLK"), ("status", "booked"), ("start_s", 1772414100),
                            ("extracted_s", 1772719200))}
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
STATUS_COLS = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
PROFILE = {"HX-BLK": (135, 48, 46, 46, 45), "HX-CBD": (139, 46, 44, 47, 44), "HX-PAR": (136, 44, 48, 45, 47)}
START_SECONDS_SUM = 1701653163300
NULL_COLS = ("appointment_id", "facility_code", "scheduled_start_utc", "status", "extracted_at_utc")
OUT_NAMES = ("included", "excluded", "rejected")
LABELS = [
    ("I1", "define-read", "define the read"),
    ("P1", "plan", "cache; split; schemas"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "outcome-counts", "included.count(); excluded and rejected grouped by reason"),
    ("A3", "included-profile-row", "count, distinct ids, nulls and the timestamp checksum of included"),
    ("A4", "collect-named", "the named records from the three outputs"),
    ("A5", "collect-profile", "included grouped by clinic and status"),
    ("A6", "write-included", "write included (overwrite)"),
    ("A7", "write-excluded", "write excluded (overwrite)"),
    ("A8", "write-rejected", "write rejected (overwrite)"),
    ("A9", "read-back", "the three outputs read back: counts and schemas"),
    ("A10", "except-all", "included exceptAll read-back, both ways"),
]
GROUP = {lab: "ch19-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10")
NEEDS = {"B1": ("A1",), "Q1": ("A2",), "J1": ("A4",), "K1": ("A3",), "N1": ("A3",), "W1": ("A3", "A5"),
         "R1": ("A1", "A2"), "G1": ("A1", "A2", "A3"), "F1": ("A6", "A7", "A8"), "R2": ("A9",), "S3": ("A9",),
         "R3": ("A10",), "E1": ("A1", "A2", "A3", "A4", "A5"), "M1": ("A1", "A2", "A3")}
CHECK_ORDER = ["G0", "V0", "B1", "S1", "S2", "Q1", "J1", "K1", "N1", "W1", "R1", "G1", "F1", "R2", "S3", "R3", "E1",
               "M1", "X1", "X3"]
USAGE = "usage: healix_validate.py [--empty | --mutation] [--pause]"


# S2 Arguments -----------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause, seen = None, False, set()
    for arg in argv:
        if arg in seen:
            return None
        seen.add(arg)
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            pause = True
        else:
            return None
    return (mode or "normal", pause)


# S3 Input count without Spark ---------------------------------------------------
def count_records(path):
    """The number of newline-terminated lines after the header, without Spark."""
    with open(path, "rb") as fh:
        return max(fh.read().count(b"\n") - 1, 0)


class Checks:
    def __init__(self):
        self.results = {}

    def put(self, cid, status, detail=""):
        self.results[cid] = (status, detail)

    def status(self, cid):
        return self.results.get(cid, ("SKIPPED", "not run"))[0]

    def line(self, cid):
        status, detail = self.results.get(cid, ("SKIPPED", "not run"))
        if status == "SKIPPED":
            return "CHECK %s SKIPPED (%s)" % (cid, detail)
        if status == "PASS":
            return "CHECK %s PASS" % cid + (" (%s)" % detail if detail else "")
        return "CHECK %s %s: %s" % (cid, status, detail)


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def show(v):
    return "null" if v is None else str(v)


def show_list(v):
    return "null" if v is None else "[%s]" % ", ".join(show(x) for x in v)


def gate_text(reasons, threshold_pct):
    """The GATE CLOSED line: the threshold reason in words, the others as their check names."""
    out = []
    for r in reasons:
        m = re.fullmatch(r"threshold (\d+) of (\d+)", r)
        out.append("rejected %s of %s exceeds %d%%" % (m.group(1), m.group(2), threshold_pct) if m else r)
    return ", ".join(out)


def judge_named(found):
    """J1: found[id] = {output: [row dicts]}. First difference in ID order, or None."""
    for aid in sorted(NAMED):
        want = NAMED[aid]
        got = found.get(aid, {})
        if not got:
            return "%s missing" % aid
        for out in OUT_NAMES:
            if out in got and out not in want:
                return "%s in %s expected %s" % (aid, out, " and ".join(o for o in OUT_NAMES if o in want))
        for out in OUT_NAMES:
            if out in want and out not in got:
                return "%s missing from %s" % (aid, out)
            if out in want and len(got[out]) != 1:
                return "%s in %s rows=%d expected 1" % (aid, out, len(got[out]))
        for out in OUT_NAMES:
            if out not in want:
                continue
            row = got[out][0]
            if out == "included":
                for col, w in NAMED_TYPED.get(aid, ()):
                    if row[col] != w:
                        return "%s %s=%s expected %s" % (aid, col, show(row[col]), w)
                continue
            reason, reasons, raw = want[out]
            for col, w in (("reason", reason), ("reasons", reasons), ("raw_record", raw),
                           ("rule_version", "hx-validate-1")):
                v = list(row[col]) if col == "reasons" and row[col] is not None else row[col]
                if v != w:
                    if col == "reasons":
                        return "%s reasons=%s expected %s" % (aid, show_list(v), show_list(w))
                    return "%s %s=%s expected %s" % (aid, col, show(v), w)
    return None


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): this chapter's module -----------------------
    where = os.path.abspath("labs/ch19")
    if where not in sys.path:
        sys.path.insert(1, where)
    try:
        from validate_colleague import (FIELDS, RAW_SCHEMA, READER_OPTIONS, RULE_VERSION, STATUSES, THRESHOLD_PCT,
                              check_header, gate, read_landing, split_records)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: validate_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 header (G0) and input count, without Spark ----------------------------------
    path, out_dir = INPUTS[mode], OUTPUTS[mode]
    checks = Checks()
    try:
        g0 = check_header(path)
        n_input = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    if g0 is not None:
        print("G0 FAIL: %s" % g0)
        print("VERIFY FAILED: G0")
        return 1
    checks.put("G0", "PASS", "header is the agreed %d columns" % len(FIELDS))
    print("INPUT %d records (counted without Spark); header OK" % n_input)
    if mode == "mutation" and os.path.exists(out_dir):
        print("OUTPUT NOT CLEAN: %s exists" % out_dir)
        return 1
    print("schema (validate.py): %s" % RAW_SCHEMA.simpleString())
    print("reader options (validate.py): %s" % ", ".join("%s=%s" % kv for kv in sorted(READER_OPTIONS.items())))
    print("statuses: %s; rule version %s; threshold %d%%" % (", ".join(STATUSES), RULE_VERSION, THRESHOLD_PCT))

    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    # S4 Session and settings (the settings block as Chapter 11) -------------------
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    code = 1
    try:
        sc = spark.sparkContext
        ui_url = sc.uiWebUrl
        print("mode: %s" % mode)
        print("input: %s" % path)
        print("output: %s" % out_dir)
        settings = [
            ("pyspark", pyspark.__version__),
            ("spark.version", spark.version),
            ("spark.master", sc.master),
            ("spark.sql.session.timeZone", spark.conf.get("spark.sql.session.timeZone")),
            ("spark.sql.ansi.enabled", spark.conf.get("spark.sql.ansi.enabled")),
            ("spark.sql.csv.parser.columnPruning.enabled",
             spark.conf.get("spark.sql.csv.parser.columnPruning.enabled")),
            ("applicationId", sc.applicationId),
            ("uiWebUrl", ui_url),
        ]
        for key, value in settings:
            print("setting %s = %s" % (key, value))
        sv = dict(settings)
        v0_bad = []
        if sv["pyspark"] != "4.1.1":
            v0_bad.append("pyspark %s" % sv["pyspark"])
        if sv["spark.master"] != "local[2]":
            v0_bad.append("spark.master %s" % sv["spark.master"])
        if sv["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("spark.sql.session.timeZone %s" % sv["spark.sql.session.timeZone"])
        for key in ("spark.sql.ansi.enabled", "spark.sql.csv.parser.columnPruning.enabled"):
            if str(sv[key]).lower() != "true":
                v0_bad.append("%s %s" % (key, sv[key]))
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, ansi true, csv column pruning true")

        ran, failed = set(), []
        stopped = None
        gate_closed = None

        def act(label, fn):
            """Run one labelled action. On an exception: ACTION FAILED, and no further action."""
            sc.setJobGroup(GROUP[label], DESC[label])
            ran.add(label)
            try:
                return True, fn()
            except Exception as exc:  # the class is printed; the checks report it
                failed.append(label)
                print("ACTION FAILED %s: %s" % (label, exc.__class__.__name__))
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+(\.[A-Z_]+)*\]", ln)]
                print("action error detail: %s" % ((hits or detail or ["-"])[0][:300]))
                classes = []
                for name in re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)):
                    if name not in classes:
                        classes.append(name)
                print("action error classes: %s" % (", ".join(classes) or "-"))
                state = getattr(exc, "getSqlState", None)
                try:
                    print("action error sqlstate: %s" % (state() if state else "-"))
                except Exception:
                    print("action error sqlstate: -")
                return False, None

        a1 = a2 = a3 = a4 = a5 = a9 = a10 = None
        counts = None
        written = {}
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read -----------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_landing(spark, path)

            # S6 P1 cache, split, schemas (no action) ----------------------------------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            p1_error = None
            try:
                parsed.cache()
                included, excluded, rejected = split_records(parsed)
                schemas = (included.schema.simpleString(), excluded.schema.simpleString(),
                           rejected.schema.simpleString())
                ids = sorted(NAMED)

                def named_dfs():
                    """A4's three filtered frames (defined when A4 runs; the typed values are computed in Spark)."""
                    return {
                        "included": included.filter(F.col("appointment_id").isin(ids)).select(
                            "appointment_id", "facility_code", "status",
                            F.date_format("scheduled_start_utc", "yyyy-MM-dd HH:mm:ss").alias("start_text"),
                            F.unix_seconds("scheduled_start_utc").alias("start_s"),
                            F.unix_seconds("extracted_at_utc").alias("extracted_s")),
                        "excluded": excluded.filter(F.col("appointment_id").isin(ids)),
                        "rejected": rejected.filter(F.col("appointment_id").isin(ids)),
                    }
            except Exception as exc:
                p1_error = exc
            if p1_error is not None:
                print("P1 FAILED: %s" % p1_error.__class__.__name__)
                found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(p1_error))
                print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                for cid in ("S1", "S2"):
                    checks.put(cid, "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                stopped = "stopped in P1"
            else:
                checks.put("S1", *(("PASS", "") if schemas[0] == EXPECTED_INCLUDED else
                                   ("FAIL", "included schema %s" % schemas[0])))
                bad = [(n, s) for n, s in zip(("excluded", "rejected"), schemas[1:]) if s != EXPECTED_OUTCOME]
                checks.put("S2", *(("PASS", "") if not bad else ("FAIL", "%s schema %s" % bad[0])))

                # S7 A1, A2 -------------------------------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                if ok:
                    ok, res = act("A2", lambda: (included.count(),
                                                 excluded.groupBy("reason").count().collect(),
                                                 rejected.groupBy("reason").count().collect()))
                    if ok:
                        by_reason = {r: 0 for r in RULE_ORDER}  # absent reasons filled with 0
                        unexpected = []
                        for row in res[1] + res[2]:
                            if row["reason"] in by_reason:
                                by_reason[row["reason"]] += row["count"]
                            else:
                                unexpected.append((row["reason"], row["count"]))
                        a2 = {"included": res[0], "by_reason": by_reason, "unexpected": unexpected,
                              "excluded": sum(r["count"] for r in res[1]),
                              "rejected": sum(r["count"] for r in res[2])}
                # S8 A3, A4, A5 ---------------------------------------------------------------
                if ok:
                    ok, rows = act("A3", lambda: included.agg(
                        F.count("*").alias("rows"), F.countDistinct("appointment_id").alias("distinct_ids"),
                        *[F.count(F.when(F.col(c).isNull(), 1)).alias("null_" + c) for c in NULL_COLS],
                        F.coalesce(F.sum(F.unix_seconds("scheduled_start_utc")), F.lit(0)).alias("start_sum"),
                    ).collect())
                    if ok:
                        r0 = rows[0]
                        a3 = {"rows": r0["rows"], "distinct_ids": r0["distinct_ids"],
                              "nulls": {c: r0["null_" + c] for c in NULL_COLS}, "start_sum": r0["start_sum"]}
                if ok:
                    ok, rows = act("A4", lambda: tuple(frame.collect() for frame in (lambda d: [d[o] for o in OUT_NAMES])(named_dfs())))
                    if ok:
                        a4 = {o: [r.asDict() for r in rs] for o, rs in zip(OUT_NAMES, rows)}
                if ok:
                    ok, rows = act("A5", lambda: included.groupBy("facility_code", "status").count().collect())
                    if ok:
                        a5 = {(r["facility_code"], r["status"]): r["count"] for r in rows}
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if a1 is not None and a2 is not None:
            print("RECORDS %d = %d included + %d excluded + %d rejected"
                  % (a1, a2["included"], a2["excluded"], a2["rejected"]))
            print("REJECTED " + " ".join("%s=%d" % (r, a2["by_reason"][r]) for r in REJECT_REASONS))
            print("EXCLUDED " + " ".join("%s=%d" % (r, a2["by_reason"][r]) for r in EXCLUDE_REASONS))
            for r, n in a2["unexpected"]:
                print("UNEXPECTED REASON %s=%d" % (show(r), n))
        if a3 is not None:
            print("INCLUDED rows=%d distinct appointment_id=%d nulls %s; unix_seconds sum=%d"
                  % (a3["rows"], a3["distinct_ids"], " ".join("%s=%d" % (c, a3["nulls"][c]) for c in NULL_COLS),
                     a3["start_sum"]))
        found = {}
        if a4 is not None:
            for out in OUT_NAMES:
                for r in a4[out]:
                    found.setdefault(str(r["appointment_id"]), {}).setdefault(out, []).append(r)
            for aid in sorted(found):
                for out in OUT_NAMES:
                    for r in found[aid].get(out, []):
                        if out == "included":
                            print("NAMED %s included %s %s UTC %s" % (aid, show(r["facility_code"]),
                                                                     show(r["start_text"]), show(r["status"])))
                        else:
                            print("NAMED %s %s %s %s" % (aid, out, show(r["reason"]), show_list(r["reasons"])))
                            print("  %s" % show(r["raw_record"]))
        if a5 is not None:
            print("INCLUDED BY CLINIC AND STATUS")
            clinics = sorted({k[0] for k in a5}, key=lambda c: (c is None, c or ""))
            statuses = list(STATUS_COLS) + sorted({k[1] for k in a5 if k[1] not in STATUS_COLS},
                                                  key=lambda s: (s is None, s or ""))
            for c in clinics:
                print("  %s  %s" % (show(c), " ".join("%s=%d" % (show(s), a5.get((c, s), 0)) for s in statuses)))
            print("  cells=%d" % len(a5))

        # S9 The gate (no Spark call) ---------------------------------------------------------
        if stopped is None:
            counts = {"included": a2["included"], "excluded": a2["excluded"], "rejected": a2["rejected"]}
            gate_closed = gate(n_input, counts, a3)
            if not gate_closed:
                print("GATE OPEN rejected %d of %d within %d%%" % (a2["rejected"], n_input, THRESHOLD_PCT))
            else:
                print("GATE CLOSED: %s" % gate_text(gate_closed, THRESHOLD_PCT))
                print("NOTHING WRITTEN")
                if mode == "mutation" and gate_closed == ["threshold %d of %d" % (a2["rejected"], n_input)] \
                        and (a2["rejected"], n_input) == (127, 1000):
                    print("G1 PASS (planted refusal found: rejected 127 of 1000)")

        # S10 A6-A10: write, reconcile, read back --------------------------------------------
        if stopped is None and not gate_closed:
            ok = True
            for lab, name, df in (("A6", "included", included), ("A7", "excluded", excluded),
                                  ("A8", "rejected", rejected)):
                target = os.path.join(out_dir, name)
                ok, _ = act(lab, lambda df=df, target=target: df.coalesce(1).write.mode("overwrite").parquet(target))
                if not ok:
                    break
                parts = sorted(glob.glob(os.path.join(target, "part-*.parquet")))
                written[name] = parts
                print("WROTE %s %d rows, %d part files" % (target, a2[name], len(parts)))
            if ok:
                recon = {"extract_date": EXTRACT_DATE, "rule_version": RULE_VERSION, "threshold_pct": THRESHOLD_PCT,
                         "input_records": n_input, "included": a2["included"], "excluded": a2["excluded"],
                         "rejected": a2["rejected"], "by_reason": {r: a2["by_reason"][r] for r in RULE_ORDER}}
                with open(os.path.join(out_dir, "reconciliation.json"), "w", encoding="utf-8") as fh:
                    json.dump(recon, fh)
                    fh.write("\n")
                print("WROTE %s" % os.path.join(out_dir, "reconciliation.json"))
                backs = {}

                def read_back():
                    res = {}
                    for name in OUT_NAMES:
                        back = spark.read.parquet(os.path.join(out_dir, name))
                        backs[name] = back
                        res[name] = (back.count(), back.schema.simpleString())
                    return res
                ok, a9 = act("A9", read_back)
            if ok:
                ok, a10 = act("A10", lambda: (included.exceptAll(backs["included"]).count(),
                                              backs["included"].exceptAll(included).count()))
            if failed:
                stopped = "stopped after failed action %s" % failed[0]
            if a9 is not None and a10 is not None:
                same = all(a9[n][0] == a2[n] for n in OUT_NAMES)
                kept = a9["included"][1] == EXPECTED_INCLUDED and all(a9[n][1] == EXPECTED_OUTCOME
                                                                       for n in ("excluded", "rejected"))
                print("READ BACK included=%d excluded=%d rejected=%d; schemas %s; rows %s"
                      % (a9["included"][0], a9["excluded"][0], a9["rejected"][0], "kept" if kept else "CHANGED",
                         "equal both ways" if a10 == (0, 0) else "missing=%d extra=%d" % a10))
                if not same:
                    print("READ BACK COUNTS DIFFER FROM A2")

        # S11 census (status tracker; no new Spark work) ------------------------------------
        tracker = sc.statusTracker()
        census = {}
        for lab, _, _ in LABELS:
            infos = []
            for jid in sorted(tracker.getJobIdsForGroup(GROUP[lab])):
                ji = tracker.getJobInfo(jid)
                infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
            census[lab] = infos
        no_group_infos = []
        for jid in sorted(tracker.getJobIdsForGroup(None)):
            ji = tracker.getJobInfo(jid)
            no_group_infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
        rows = []
        for lab, _, _ in LABELS:
            infos = census[lab]
            if lab not in ran:
                outcome = "not run"
            elif lab == "P1":
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab.startswith("I"):
                outcome = "recorded"
            elif lab in failed:
                outcome = "FAILED"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab, len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # Checks --------------------------------------------------------------------------
        def need(cid):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else True."""
            for lab in NEEDS[cid]:
                if lab in failed:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                    return False
            for lab in NEEDS[cid]:
                if lab not in ran:
                    checks.put(cid, "SKIPPED", stopped or "%s not run" % lab)
                    return False
            return True

        if need("B1"):
            checks.put("B1", *(("PASS", "read %d = file %d" % (a1, n_input)) if a1 == n_input else
                               ("FAIL", "read=%d file=%d" % (a1, n_input))))
        if need("Q1"):
            want_reasons, want_inc = EXPECTED_COUNTS[mode]
            why = None
            for r, w in zip(RULE_ORDER, want_reasons):
                if a2["by_reason"][r] != w:
                    why = "%s=%d expected %d" % (r, a2["by_reason"][r], w)
                    break
            if why is None and a2["included"] != want_inc:
                why = "included=%d expected %d" % (a2["included"], want_inc)
            if why is None and a2["unexpected"]:
                why = "unexpected reason %s" % show(a2["unexpected"][0][0])
            checks.put("Q1", *(("FAIL", why) if why else
                               ("PASS", "six reasons and %d included, as the %s column" % (want_inc, mode))))
        if mode != "normal":
            for cid in ("J1", "W1"):
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
        else:
            if need("J1"):
                why = judge_named(found)
                checks.put("J1", *(("FAIL", why) if why else ("PASS", "8 named records as the table")))
        if need("K1"):
            checks.put("K1", *(("PASS", "%d included, %d distinct appointment_id" % (a3["rows"], a3["distinct_ids"]))
                               if a3["rows"] == a3["distinct_ids"] else
                               ("FAIL", "included=%d distinct appointment_id=%d" % (a3["rows"], a3["distinct_ids"]))))
        if need("N1"):
            bad = [c for c in NULL_COLS if a3["nulls"][c]]
            checks.put("N1", *(("FAIL", "%s nulls=%d" % (bad[0], a3["nulls"][bad[0]])) if bad else
                               ("PASS", "no null in %s" % ", ".join(NULL_COLS))))
        if mode == "normal" and need("W1"):
            why = None
            if len(a5) != 15:
                why = "cells=%d expected 15" % len(a5)
            else:
                for c in CLINICS:
                    for s, w in zip(STATUS_COLS, PROFILE[c]):
                        if a5.get((c, s)) != w:
                            why = "%s %s=%s expected %d" % (c, s, show(a5.get((c, s))), w)
                            break
                    if why:
                        break
            if why is None and a3["start_sum"] != START_SECONDS_SUM:
                why = "unix_seconds sum=%d expected %d" % (a3["start_sum"], START_SECONDS_SUM)
            checks.put("W1", *(("FAIL", why) if why else
                               ("PASS", "15 cells as the table; unix_seconds sum %d" % a3["start_sum"])))
        if need("R1"):
            total = a2["included"] + a2["excluded"] + a2["rejected"]
            checks.put("R1", *(("PASS", "%d = %d + %d + %d" % (a1, a2["included"], a2["excluded"], a2["rejected"]))
                               if a1 == total and a1 == n_input else
                               ("FAIL", "%d != %d + %d + %d" % (a1, a2["included"], a2["excluded"], a2["rejected"]))))
        if need("G1"):
            if gate_closed is None:
                checks.put("G1", "SKIPPED", stopped or "gate not evaluated")
            elif mode != "mutation":
                checks.put("G1", *(("PASS", "gate open") if not gate_closed else
                                   ("FAIL", "gate closed: %s" % ", ".join(gate_closed))))
            elif not gate_closed:
                checks.put("G1", "FAIL", "gate open")
            elif gate_closed != ["threshold 127 of 1000"]:
                checks.put("G1", "FAIL", "gate closed: %s expected threshold only" % ", ".join(gate_closed))
            else:
                checks.put("G1", "PASS", "planted refusal found: rejected 127 of 1000")
        for cid in ("F1", "R2", "S3", "R3"):
            if mode == "mutation":
                checks.put(cid, "SKIPPED", "gate closed; M1 checks that nothing was written" if gate_closed else
                           "mutation mode")
            elif gate_closed:
                checks.put(cid, "SKIPPED", "gate closed")
        if mode != "mutation" and not gate_closed:
            if need("F1"):
                why = None
                for name in OUT_NAMES:
                    d = os.path.join(out_dir, name)
                    if not os.path.isfile(os.path.join(d, "_SUCCESS")):
                        why = "%s missing" % os.path.join(d, "_SUCCESS")
                    elif not written.get(name):
                        why = "%s missing" % os.path.join(d, "part-*.parquet")
                    if why:
                        break
                rpath = os.path.join(out_dir, "reconciliation.json")
                if why is None:
                    if not os.path.isfile(rpath):
                        why = "%s missing" % rpath
                    else:
                        with open(rpath, encoding="utf-8") as fh:
                            got = json.load(fh)
                        want = {"extract_date": EXTRACT_DATE, "rule_version": "hx-validate-1", "threshold_pct": 5,
                                "input_records": a1, "included": a2["included"], "excluded": a2["excluded"],
                                "rejected": a2["rejected"], "by_reason": {r: a2["by_reason"][r] for r in RULE_ORDER}}
                        for key in list(want) + [k for k in got if k not in want]:
                            if got.get(key) != want.get(key):
                                why = "reconciliation %s=%s expected %s" % (key, got.get(key), want.get(key))
                                break
                checks.put("F1", *(("FAIL", why) if why else
                                   ("PASS", "_SUCCESS and part files in the three directories; reconciliation.json "
                                            "equals A1 and A2")))
            if need("R2"):
                bad = [n for n in OUT_NAMES if a9[n][0] != a2[n]]
                checks.put("R2", *(("FAIL", "%s written=%d counted=%d" % (bad[0], a9[bad[0]][0], a2[bad[0]])) if bad
                                   else ("PASS", "read back %d / %d / %d = counted" % tuple(a9[n][0] for n in OUT_NAMES))))
            if need("S3"):
                wants = {"included": EXPECTED_INCLUDED, "excluded": EXPECTED_OUTCOME, "rejected": EXPECTED_OUTCOME}
                bad = [n for n in OUT_NAMES if a9[n][1] != wants[n]]
                checks.put("S3", *(("FAIL", "%s read back as %s" % (bad[0], a9[bad[0]][1])) if bad else
                                   ("PASS", "the three read back with the S1 / S2 types")))
            if need("R3"):
                checks.put("R3", *(("PASS", "missing=0 extra=0") if a10 == (0, 0) else
                                   ("FAIL", "missing=%d extra=%d" % a10)))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif need("E1"):
            why = None
            if a1 != 0 or any(a2[k] for k in ("included", "excluded", "rejected")) or any(a2["by_reason"].values()):
                why = "A1=%d included=%d excluded=%d rejected=%d" % (a1, a2["included"], a2["excluded"], a2["rejected"])
            elif any(a4[o] for o in OUT_NAMES) or a5:
                why = "A4 rows=%d A5 cells=%d" % (sum(len(a4[o]) for o in OUT_NAMES), len(a5))
            elif gate_closed:
                why = "gate closed: %s" % ", ".join(gate_closed)
            elif a9 is None or any(a9[n][0] for n in OUT_NAMES):
                why = "outputs not read back with 0 rows"
            checks.put("E1", *(("FAIL", why) if why else
                               ("PASS", "0 = 0 + 0 + 0; no named rows, no cells; three outputs written and read "
                                        "back with 0 rows")))
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif need("M1"):
            want_reasons, want_inc = EXPECTED_COUNTS["mutation"]
            why = None
            got = tuple(a2["by_reason"][r] for r in RULE_ORDER)
            if got != want_reasons or a2["included"] != want_inc:
                why = "counts %s included=%d expected %s included=%d" % (got, a2["included"], want_reasons, want_inc)
            elif gate_closed != ["threshold 127 of 1000"]:
                why = "gate %s expected threshold only" % (", ".join(gate_closed) if gate_closed else "open")
            elif os.path.exists(out_dir):
                why = "%s exists" % out_dir
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "invalid_timestamp 107, missing_facility_code 9, test_facility 3, included "
                                        "863; gate closed for the threshold only; %s does not exist" % out_dir)))

        # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
        if stopped is not None:
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "mutation":
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", "mutation mode")
        else:
            if census["P1"]:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)"
                           % (len(census["P1"]), ",".join(str(j) for j, _ in census["P1"])))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            if mode == "normal":
                seen, dupj, bad, silent = {}, [], [], []
                for lab, _, _ in LABELS:
                    for jid, _status in census[lab]:
                        if jid in seen:
                            dupj.append(jid)
                        seen[jid] = lab
                for lab in ACTION_LABELS:
                    if lab not in ran:
                        continue
                    if not census[lab]:
                        silent.append(lab)
                    for jid, status in census[lab]:
                        if status != "SUCCEEDED":
                            bad.append("%d:%s" % (jid, status))
                if bad or dupj or no_group_infos:
                    checks.put("X3", "FAIL", "not succeeded=%s duplicate ids=%s no-group jobs=%s"
                               % (bad or "-", dupj or "-", [j for j, _ in no_group_infos] or "-"))
                elif silent:
                    checks.put("X3", "INCONCLUSIVE", "no job recorded for %s" % ", ".join(silent))
                else:
                    checks.put("X3", "PASS", "every action label OBSERVED, all SUCCEEDED, no no-group job "
                                             "(job counts recorded, not asserted)")
            else:
                checks.put("X3", "SKIPPED", "%s mode" % mode)

        # S11 summary, pause and exit ---------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None or stopped.startswith("stopped after"):
            business = ["G0", "V0", "B1", "Q1", "K1", "N1"] + (["J1", "W1"] if mode == "normal" else ["E1"])
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("S1", "S2")):
                print("SCHEMA OK")
            if mode != "mutation" and checks.status("R1") == "PASS":
                print("RECONCILED OK")
            if mode != "mutation" and all(checks.status(c) == "PASS" for c in ("G1", "F1", "R2", "S3", "R3")):
                print("WRITTEN OK")
        if failed_ids:
            print("VERIFY FAILED: %s" % ", ".join(failed_ids))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif mode == "mutation":
            print("MUTATION OK")
            code = 0
        else:
            print("VERIFY OK (%s)" % mode)
            code = 0
        sys.stdout.flush()
        if pause:
            print("UI open at %s - press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
    finally:
        spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
