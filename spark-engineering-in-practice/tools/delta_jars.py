"""The SHA-256-checked Delta jars for a Chapter 21-22 application's first session builder (Section 21.5.3).

checked_jar_paths() reads tools/jars.lock.json and returns the local paths of its ten jars under .jars/ (the
directory setup Cell 2 of the Delta variant fetched them into), after checking each file's SHA-256 against
the lock. It never downloads: a missing or different jar raises JarCheckFailed with the file named, so the
application stops before any session starts.
"""
import hashlib
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOCK = os.path.join(ROOT, "tools", "jars.lock.json")
JAR_DIR = os.path.join(ROOT, ".jars")


class JarCheckFailed(Exception):
    pass


def checked_jar_paths():
    with open(LOCK, encoding="utf-8") as fh:
        lock = json.load(fh)
    paths = []
    for jar in lock["jars"]:
        path = os.path.join(JAR_DIR, jar["file"])
        if not os.path.exists(path):
            raise JarCheckFailed("%s missing (run setup Cell 2 of the Delta variant)" % path)
        with open(path, "rb") as fh:
            got = hashlib.sha256(fh.read()).hexdigest()
        if got != jar["sha256"]:
            raise JarCheckFailed("%s sha256 %s expected %s" % (path, got, jar["sha256"]))
        paths.append(path)
    return paths
