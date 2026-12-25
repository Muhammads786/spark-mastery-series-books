"""Book 2, Chapter 29, platform lab b2-ch29: compare effective grants with the access that the job needs (draft v0.12, not run).

    check_access.py <required-access.json> <principal> <volume=effective-grants.json>...

Each effective-grants file is the output of "databricks grants get-effective volume NAME --output json". The result is one JSON
document. ready is true only when nothing is missing and nothing forbidden is held. The exit code is 0 in both cases, because
lab.sh records both answers; a file that cannot be read ends the program with an error.
"""
import json
import sys


def held_privileges(document, principal):
    """The privileges of one principal, with inherited ones, as a set of names."""
    names = set()
    for entry in document["privilege_assignments"] or []:
        if entry.get("principal") == principal:
            names.update(p["privilege"].replace(" ", "_") for p in entry.get("privileges") or [])
    return names


def compare(rules, principal, grants):
    holds = {name: held_privileges(document, principal) for name, document in grants.items()}
    missing = [r for r in rules["required"] if r["privilege"] not in holds[r["object"]]]
    excess = [r for r in rules["must_not_hold"] if r["privilege"] in holds[r["object"]]]
    return {"ready": not missing and not excess, "missing": missing, "excess": excess, "objects_checked": sorted(holds)}


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    with open(argv[0], encoding="utf-8") as handle:
        rules = json.load(handle)
    grants = {}
    for pair in argv[2:]:
        name, _, path = pair.partition("=")
        with open(path, encoding="utf-8") as handle:
            grants[name] = json.load(handle)
    print(json.dumps(compare(rules, argv[1], grants), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
