"""Chapter 33 scratch copies (Section 33.6 and the exercises): copy a runner to labs/ch33-scratch/<variant>/,
apply exact-once replacements, print the unified diff and every file's SHA-256, and write a scratch copy of the
verifier whose RUNNER names the scratch runner. The verified runner and the verified verifier are never edited.
    python tools/ch33_scratch.py <variant>
    python tools/ch33_scratch.py schedule      (Section 33.6's scratch schedule, from output/ch33/normal/schedules/ok.toml)
"""
import difflib
import hashlib
import os
import shutil
import sys

RUNNER = "labs/ch33/healix_runner.py"
STARTER = "labs/ch33/ex02/healix_runner.py"
VERIFY = "labs/ch33/verify_schedule.py"
FINALLY = """    try:
        os.write(fd, slot.encode())
        os.close(fd)
        return run_locked(s, state, slot)
    finally:
        lock.unlink()                                # ours: released on every path
"""
SUCCESS_ONLY = """    os.write(fd, slot.encode())
    os.close(fd)
    code = run_locked(s, state, slot)
    if code == 0:
        lock.unlink()                                # ours: released
    return code
"""
EXCEPT_ONLY = """    os.write(fd, slot.encode())
    os.close(fd)
    try:
        code = run_locked(s, state, slot)
    except Exception:
        lock.unlink()                                # released when the run raised
        raise
    if code == 0:
        lock.unlink()                                # ours: released
    return code
"""
TAKE = """    lock = state / "lock"
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)   # fails if the file exists
"""
CLEAR_THEN_TAKE = """    lock = state / "lock"
    if lock.exists():
        lock.unlink()                                # any lock, whoever made it
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)   # fails if the file exists
"""
REF_SLOT = """    lock = state / "lock"
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)   # fails if the file exists
    except FileExistsError:
        log(logging.WARNING, "locked", slot)
        raise_alert(state, slot, "LOCKED", "another run holds the lock")
        return finish(slot, "locked", 1)            # someone else's lock: never touch it
    try:
        os.write(fd, slot.encode())
        os.close(fd)
        return run_locked(s, state, slot)
    finally:
        lock.unlink()                                # ours: released on every path
"""
ONE_TRY = """    lock = state / "lock"
    try:
        try:
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)   # fails if the file exists
        except FileExistsError:
            log(logging.WARNING, "locked", slot)
            raise_alert(state, slot, "LOCKED", "another run holds the lock")
            return finish(slot, "locked", 1)
        os.write(fd, slot.encode())
        os.close(fd)
        return run_locked(s, state, slot)
    finally:
        lock.unlink()                                # on every path, including the one that found the lock
"""
OK_IF = "    if code == 0 and sha:\n"
ENV = '    env = {k: v for k, v in os.environ.items() if not k.startswith("HEALIX_")}\n'
FILE_HANDLER = '    handler = logging.FileHandler(state / "runner.log.jsonl", encoding="utf-8")   # appends\n'
SET_INFO = "    LOG.setLevel(logging.INFO)\n"
PROPAGATE = "    LOG.propagate = False\n"
MAIN_TOP = '    ap = argparse.ArgumentParser(prog="healix_runner.py")\n'
TZ = '    env["TZ"] = "Australia/Sydney"\n'

# variant: (source runner, [(old, new)], [(verifier old, verifier new)] beyond RUNNER)
VARIANTS = {
    "3a": (RUNNER, [], []),
    "3b": (RUNNER, [(SET_INFO, "    LOG.setLevel(logging.WARNING)\n")], []),
    "3c": (RUNNER, [], [(TZ, '    env["TZ"] = "UTC"\n')]),
    "3e": (RUNNER, [(PROPAGATE, ""), (MAIN_TOP, "    logging.basicConfig()\n" + MAIN_TOP)], []),
    "n1": (RUNNER, [(OK_IF, "    if True:                                   # status ok whatever the job's exit code\n")], []),
    "n2": (RUNNER, [(ENV, "    env = dict(os.environ)\n")], []),
    "n3": (RUNNER, [(FILE_HANDLER, "    handler = logging.StreamHandler(sys.stdout)\n")], []),
    "ex02-starter": (STARTER, [], []),
    "ex02-n1": (STARTER, [(TAKE, CLEAR_THEN_TAKE)], []),
    "ex02-n2": (STARTER, [(SUCCESS_ONLY, EXCEPT_ONLY)], []),
    "ex02-n3": (RUNNER, [(REF_SLOT, ONE_TRY)], []),
}
SCHEDULE_SRC = "output/ch33/normal/schedules/ok.toml"
SCHEDULE_DST = "labs/ch33-scratch/schedule.toml"


def sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def replace_once(path, old, new):
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    n = text.count(old)
    if n != 1:
        raise SystemExit("SCRATCH STOP: %s: expected exactly one match, found %d" % (path, n))
    new_text = text.replace(old, new)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(new_text)
    sys.stdout.writelines(difflib.unified_diff(text.splitlines(True), new_text.splitlines(True), path, path + " (scratch)"))


def make_starter():
    """The ex02 starter from the reference runner (used once, when the pack was built)."""
    shutil.copyfile(RUNNER, STARTER)
    replace_once(STARTER, FINALLY, SUCCESS_ONLY)
    print("STARTER %s sha256 %s" % (STARTER, sha(STARTER)))


def main(v):
    if v == "make-starter":
        return make_starter()
    if v == "schedule":
        os.makedirs(os.path.dirname(SCHEDULE_DST), exist_ok=True)
        shutil.copyfile(SCHEDULE_SRC, SCHEDULE_DST)
        replace_once(SCHEDULE_DST, 'state_dir = "output/ch33/normal/state"', 'state_dir = "output/ch33/scratch/state"')
        replace_once(SCHEDULE_DST, 'output_root = "output/ch31/ch33/normal"', 'output_root = "output/ch31/ch33/scratch"')
        print("SCRATCH %s sha256 %s" % (SCHEDULE_DST, sha(SCHEDULE_DST)))
        return
    if v not in VARIANTS:
        raise SystemExit("usage: python tools/ch33_scratch.py {schedule,%s}" % ",".join(VARIANTS))
    src, edits, vedits = VARIANTS[v]
    dst = "labs/ch33-scratch/%s" % v
    if os.path.isdir(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    runner = os.path.join(dst, "healix_runner.py")
    shutil.copyfile(src, runner)
    print("copied %s to %s" % (src, runner))
    for old, new in edits:
        replace_once(runner, old, new)
    verifier = os.path.join(dst, "verify_schedule.py")
    shutil.copyfile(VERIFY, verifier)
    replace_once(verifier, 'RUNNER = pathlib.Path("labs/ch33/healix_runner.py")', 'RUNNER = pathlib.Path("%s")' % runner)
    for old, new in vedits:
        replace_once(verifier, old, new)
    for p in (runner, verifier):
        print("SCRATCH %s sha256 %s" % (p, sha(p)))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
