"""Chapter 10 on paper: hand calculations, spec tables, Section 10.6 3e and the ex02 derivations.

Plain Python, no Spark. Run from the workspace root after the Chapter 10 generator:
    python tools/ch10_hand_calcs.py
It imports the reference planner labs/ch10/partition_planner.py and the ex02
colleague planner, prints every plan, compares the planner with the chapter's
spec plans, and counts the rows of each piece independently by scanning line
starts (Hadoop's line rule, chapter Section 10.5.4). It also checks that no cut
falls exactly on a line start. Exit 1 if any comparison differs (report-before-change).
"""
import importlib.util
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ref = load("partition_planner", "labs/ch10/partition_planner.py")
col = load("partition_planner_colleague", "labs/ch10/starter/partition_planner_colleague.py")
fix = load("partition_planner_fixed", "labs/ch10/partition_planner_fixed.py")
app = load("healix_read_plan_constants", "labs/ch10/healix_read_plan.py")  # constants only; main() not run

MPB, OC = 134217728, 4194304
GRID = {1: (MPB, OC, {}), 2: (1048576, OC, {}), 3: (2097152, 65536, {}),
        4: (MPB, OC, {"spark.sql.files.minPartitionNum": "16"})}
bad = 0


def show(tag, split, plan):
    print("PLAN %s: split=%d partitions=%d" % (tag, split, len(plan)))
    for i, part in enumerate(plan):
        print("  P%d: %s" % (i, " ".join("%s[%d,+%d]" % p for p in part)))


def line_starts(path):
    with open(path, "rb") as fh:
        data = fh.read()
    starts = [0] + [i + 1 for i, b in enumerate(data) if b == 10 and i + 1 < len(data)]
    return data, starts


def rows_in_piece(starts, start, length):
    """Lines owned by the piece (start, length): start < s <= end (s >= 0 at byte 0); header dropped."""
    end = start + length
    owned = [s for s in starts if (s >= 0 if start == 0 else s > start) and s <= end]
    return len([s for s in owned if s != 0])


def files_of(mode):
    return [os.path.join(ROOT, p) if not os.path.isabs(p) else p for p in app.INPUTS[mode]]


def sizes_of(mode):
    return [(os.path.basename(p), os.path.getsize(p)) for p in app.INPUTS[mode]]


def main():
    global bad
    os.chdir(ROOT)
    print("Hand calculation 1 (Chapter 9's 2): total=%d" % (4465761 + OC))
    show("CH09", ref.split_size([4465761], MPB, OC, 2), ref.plan_partitions([("appointments.csv", 4465761)], MPB, OC, 2))
    print("Hand calculation 2 (S1): total=%d" % sum(s + OC for _, s in sizes_of("normal")))
    print("Hand calculation 3 (S4, minPartitionNum 16): total//16=%d -> floor %d"
          % (sum(s + OC for _, s in sizes_of("normal")) // 16, OC))
    lines = {os.path.basename(p): line_starts(p) for p in app.INPUTS["mutation"]}
    for mode in ("normal", "mutation", "empty"):
        sizes = sizes_of(mode)
        print("== mode %s: %s" % (mode, ", ".join("%s=%d" % s for s in sizes)))
        for k in (1, 2, 3, 4):
            mpb, oc, conf = GRID[k]
            mp = ref.min_partitions(conf, 2)
            split = ref.split_size([s for _, s in sizes], mpb, oc, mp)
            plan = ref.plan_partitions(sizes, mpb, oc, mp)
            show("S%d" % k, split, plan)
            same = split == app.SPEC_SPLIT[mode][k] and plan == app.SPEC_PLAN[mode][k]
            rows = []
            for part in plan:
                per = {}
                for name, start, length in part:
                    n = rows_in_piece(lines[name][1], start, length)
                    if n:
                        per[name] = per.get(name, 0) + n
                    if start and start in lines[name][1]:
                        print("  NOTE cut at %d falls on a line start of %s" % (start, name))
                        bad += 1
                rows.append((sum(per.values()), per))
            same_rows = rows == app.SPEC_ROWS[mode][k]
            print("  rows by line rule: %s" % "; ".join("P%d %d {%s}" % (i, r, ", ".join("%s %d" % kv for kv in sorted(f.items())))
                                                       for i, (r, f) in enumerate(rows)))
            print("  spec plan %s; spec rows %s" % ("MATCH" if same else "DIFFERS", "MATCH" if same_rows else "DIFFERS"))
            bad += (not same) + (not same_rows)
    main_starts = lines["hx-main-feed.csv"]
    for cut in (1048576, 2097152):
        s = max(x for x in main_starts[1] if x <= cut)
        rec = main_starts[0][s:s + 8].decode()
        print("cut %d falls inside line %s which starts at byte %d" % (cut, rec, s))
    print("== Section 10.6 3e, a cluster on paper [inferred]")
    sizes = sizes_of("normal")
    for mp in (2, 3, 4, 12, 48):
        print("S1 min_partitions=%d: split=%d partitions=%d" % (mp, ref.split_size([s for _, s in sizes], MPB, OC, mp),
                                                               len(ref.plan_partitions(sizes, MPB, OC, mp))))
    print("S3 min_partitions=12: split=%d partitions=%d" % (ref.split_size([s for _, s in sizes], 2097152, 65536, 12),
                                                           len(ref.plan_partitions(sizes, 2097152, 65536, 12))))
    print("== ex02 derivations: the colleague's planner (CORES=8) and the fixed planner")
    for mode in ("normal", "mutation", "empty"):
        sizes = sizes_of(mode)
        for k in (1, 2, 3, 4):
            mpb, oc, conf = GRID[k]
            mp = col.min_partitions(conf, 2)
            split = col.split_size([s for _, s in sizes], mpb, oc, mp)
            plan = col.plan_partitions(sizes, mpb, oc, mp)
            spec = split == app.SPEC_SPLIT[mode][k] and plan == app.SPEC_PLAN[mode][k]
            print("starter %s S%d: min_partitions=%d split=%d partitions=%d (%s)"
                  % (mode, k, mp, split, len(plan), "as spec" if spec else "differs from spec"))
    sizes = sizes_of("normal")
    for k in (1, 3):
        mpb, oc, conf = GRID[k]
        mp = fix.min_partitions(conf, 8)
        print("fixed planner, default_parallelism 8, S%d: split=%d partitions=%d [inferred]"
              % (k, fix.split_size([s for _, s in sizes], mpb, oc, mp), len(fix.plan_partitions(sizes, mpb, oc, mp))))
    print("hand calcs: %s" % ("ALL MATCH" if not bad else "%d DIFFERENCES (report-before-change)" % bad))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
