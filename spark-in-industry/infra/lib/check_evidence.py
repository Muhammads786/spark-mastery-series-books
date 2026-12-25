"""Compare one evidence file with its rules (Book 2 platform labs, draft v0.11). Not run.

    check_evidence.py <expected-evidence.json> <evidence name> <evidence file>

Each rule names a dotted path into the evidence JSON and one test: equals, one_of, starts_with, matches, contains,
at_least, or less_than_path. Exit 0 only when the file is valid JSON, it has at least one rule, and every rule holds.
"""
import json
import re
import sys

MISSING = object()


def look_up(document, path):
    value = document
    for part in path.split("."):
        if isinstance(value, dict) and part in value:
            value = value[part]
        elif isinstance(value, list) and re.fullmatch(r"-?\d+", part) and -len(value) <= int(part) < len(value):
            value = value[int(part)]
        else:
            return MISSING
    return value


def is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def holds(rule, document):
    value = look_up(document, rule["path"])
    if value is MISSING:
        return False, "missing"
    if "equals" in rule:
        expected = rule["equals"]
        if is_number(value) and is_number(expected):
            # JSON has one number type: 10 and 10.0 are equal. Booleans stay distinct from numbers.
            return value == expected, value
        return type(value) is type(expected) and value == expected, value
    if "one_of" in rule:
        return value in rule["one_of"], value
    if "starts_with" in rule:
        return isinstance(value, str) and value.startswith(rule["starts_with"]), value
    if "matches" in rule:
        return isinstance(value, str) and re.search(rule["matches"], value) is not None, value
    if "contains" in rule:
        return isinstance(value, (list, str)) and rule["contains"] in value, value
    if "at_least" in rule:
        return is_number(value) and value >= rule["at_least"], value
    if "less_than_path" in rule:
        other = look_up(document, rule["less_than_path"])
        return is_number(value) and is_number(other) and value < other, value
    raise ValueError("rule without a test: %r" % (rule,))


def main(argv):
    if len(argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    expected_path, name, evidence_path = argv
    with open(expected_path, encoding="utf-8") as handle:
        rules = json.load(handle).get(name, [])
    if not rules:
        print("no rules for %s in %s" % (name, expected_path))
        return 1
    try:
        with open(evidence_path, encoding="utf-8") as handle:
            document = json.load(handle)
    except (OSError, ValueError) as error:
        print("evidence %s cannot be read: %s" % (evidence_path, error))
        return 1
    failed = 0
    for rule in rules:
        good, value = holds(rule, document)
        if not good:
            failed += 1
            print("  %s: %s does not satisfy %s (found %r)" % (name, rule["path"], json.dumps(rule), value))
    print("  %s: %d of %d rules hold" % (name, len(rules) - failed, len(rules)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
