"""Chapter 11 checker tests (ex01 n6, n7): pure Python, no Spark.

CHECKER TEST: these exercise the reader's classify() and count_records(), not Spark.
    python tools/ch11_checker_tests.py [<directory holding healix_reader.py>]
Exit 0 when every test passes, 1 otherwise.
"""
import os
import sys
import tempfile

LINE = "V11-99999,P,HX-CBD,06/04/2026,10,45.00,0.00,SELF"


def main(argv):
    where = argv[0] if argv else os.path.join("labs", "ch11")
    sys.path.insert(0, os.path.abspath(where))
    import healix_reader as r
    print("reader under test: %s" % os.path.abspath(r.__file__))
    results = []
    got = r.classify(LINE)
    results.append(("classify(%r) == 'field_count' (BR-6 order)" % LINE, got == "field_count", got))
    for line, want in (("V11-00250,P11-1751,HX-CBD,2026-04-07,..,N/A,0.00,MEDICARE,attended".replace("..", "20"),
                        "gross_fee"),
                       ("V11-00750,P11-0248,HX-CBD,06/04/2026,10,45.00,0.00,PRIVATE,attended", "visit_date"),
                       ("V11-00001,P11-0008,HX-CBD,2026-04-06,23,49.625,0.00,MEDICARE,attended", "gross_fee"),
                       ("V11-00001,P11-0008,HX-CBD,2026-04-06,23,49.62,0.00,MEDICARE,attended", "unknown")):
        got = r.classify(line)
        results.append(("classify(%r) == %r" % (line, want), got == want, got))
    with tempfile.TemporaryDirectory() as tmp:
        cases = (("header + 2 lines", b"h\na\nb\n", 2), ("header only", b"h\n", 0),
                 ("no final newline", b"h\na\nb", ValueError), ("empty file", b"", ValueError))
        for label, data, want in cases:
            path = os.path.join(tmp, "f.csv")
            with open(path, "wb") as fh:
                fh.write(data)
            try:
                got = r.count_records(path)
            except Exception as exc:
                got = exc.__class__
            results.append(("count_records(%s) -> %s" % (label, getattr(want, "__name__", want)), got == want,
                            getattr(got, "__name__", got)))
    bad = 0
    for label, ok, got in results:
        print("%s %s (got %s)" % ("TEST PASS" if ok else "TEST FAIL", label, got))
        bad += not ok
    print("CHECKER TESTS %s: %d of %d passed" % ("OK" if not bad else "FAILED", len(results) - bad, len(results)))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
