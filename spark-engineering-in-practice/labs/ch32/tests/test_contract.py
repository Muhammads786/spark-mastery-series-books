"""T19, T20: check_redeliveries on two small files written to tmp_path (Section 32.5.5)."""
import json

from healix_pipeline.contract import EVENT_KEYS, check_redeliveries


def line(e, status, emitted):
    v = [e, "A" + e[1:], "HX-CBD", status, "2026-04-07T08:20:00Z", int(e[-4:]), emitted]
    return json.dumps(dict(zip(EVENT_KEYS, v)), separators=(",", ":")) + "\n"


def two_files(tmp_path, second_status):
    first, second = tmp_path / "first.json", tmp_path / "second.json"
    first.write_text(line("E32-0001", "attended", "2026-04-07T08:21:00Z")
                     + line("E32-0002", "cancelled", "2026-04-07T08:21:00Z"), encoding="utf-8")
    second.write_text(line("E32-0002", second_status, "2026-04-07T09:05:00Z"), encoding="utf-8")
    return [str(first), str(second)]


def test_redelivery_consistent(tmp_path):
    assert check_redeliveries(two_files(tmp_path, "cancelled")) == (1, [])


def test_redelivery_conflict(tmp_path):
    redelivered, conflicts = check_redeliveries(two_files(tmp_path, "attended"))
    assert redelivered == 1
    assert [(c[1], c[2], c[3]) for c in conflicts] == [(1, "E32-0002", ["status"])]
