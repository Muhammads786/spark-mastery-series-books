"""Deterministic input-copy mutation (Wave 1 pack helper).

usage: python tools/mutate_copy.py SRC DST OLD NEW [OLD NEW ...]
       python tools/mutate_copy.py SRC DST --append-line-of PREFIX
Copies SRC to DST byte for byte, then replaces each OLD substring (which must occur exactly
once in the file) with NEW, or duplicates the single line starting with PREFIX directly after
itself. Refuses to write if DST already exists. Exit 0 on success, 1 on a failed precondition,
2 on usage error. Prints the SHA-256 of SRC and DST.
"""
import hashlib
import os
import sys


def main(argv):
    if len(argv) < 3 or (argv[2] != "--append-line-of" and (len(argv) - 2) % 2 != 0):
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    src, dst = argv[0], argv[1]
    if os.path.exists(dst):
        print(f"REFUSED: {dst} already exists", file=sys.stderr)
        return 1
    data = open(src, "rb").read().decode("utf-8")
    if argv[2] == "--append-line-of":
        prefix = argv[3]
        lines = data.split("\n")
        hits = [i for i, line in enumerate(lines) if line.startswith(prefix)]
        if len(hits) != 1:
            print(f"FAILED: {len(hits)} lines start with {prefix!r}", file=sys.stderr)
            return 1
        lines.insert(hits[0] + 1, lines[hits[0]])
        data = "\n".join(lines)
    else:
        pairs = list(zip(argv[2::2], argv[3::2]))
        for old, new in pairs:
            n = data.count(old)
            if n != 1:
                print(f"FAILED: {old!r} occurs {n} times", file=sys.stderr)
                return 1
            data = data.replace(old, new, 1)
    os.makedirs(os.path.dirname(dst) or ".", exist_ok=True)
    with open(dst, "wb") as f:
        f.write(data.encode("utf-8"))
    for p in (src, dst):
        print(hashlib.sha256(open(p, "rb").read()).hexdigest(), p)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
