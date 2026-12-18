"""Fetch the checksum-pinned Delta Lake JARs into .jars/ (CR-010, CR-016).

  python tools/fetch_jars.py             fetch; exit 1 with a plain message on failure
  python tools/fetch_jars.py --optional  fetch; on failure warn and exit 0 (used by make setup:
                                         only the later Delta chapters need Delta Lake)
  python tools/fetch_jars.py --check     report only

Mirror (Artifactory, Nexus): set SMS_MAVEN_MIRROR to a Maven-layout base URL, for example
https://artifactory.example.com/artifactory/maven-remote. Proxies come from HTTPS_PROXY / NO_PROXY.
Timeout per request: SMS_FETCH_TIMEOUT seconds (default 30); one retry.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "tools" / "jars.lock.json"
DEST = Path(os.environ.get("SMS_JAR_DIR", ROOT / ".jars"))


def sha256(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def download(url: str, dest: Path, timeout: float) -> str | None:
    """Return None on success, else a one-line reason. One retry."""
    reason = ""
    for attempt in (1, 2):
        try:
            with (
                urllib.request.urlopen(url, timeout=timeout) as r,
                open(dest, "wb") as f,
            ):
                while chunk := r.read(1 << 16):
                    f.write(chunk)
            return None
        except urllib.error.HTTPError as e:
            reason = f"HTTP {e.code} {e.reason}"
        except urllib.error.URLError as e:
            reason = f"cannot connect ({e.reason})"
        except (TimeoutError, OSError) as e:
            reason = f"network error ({e.__class__.__name__}: {e})"
        if attempt == 1:
            time.sleep(2)
    return reason


def main(argv: list[str]) -> int:
    check_only, optional = "--check" in argv, "--optional" in argv
    lock = json.loads(LOCK.read_text(encoding="utf-8"))
    base = os.environ.get("SMS_MAVEN_MIRROR", lock["repository"]).rstrip("/")
    timeout = float(os.environ.get("SMS_FETCH_TIMEOUT", "30"))
    DEST.mkdir(parents=True, exist_ok=True)
    failed: list[tuple[str, str]] = []
    for j in lock["jars"]:
        p = DEST / j["file"]
        if p.exists() and sha256(p) == j["sha256"]:
            continue
        url = f"{base}/{j['path']}/{j['file']}"
        if check_only:
            failed.append((url, "not installed"))
            continue
        tmp = p.with_suffix(".part")
        reason = download(url, tmp, timeout)
        if reason is None and sha256(tmp) != j["sha256"]:
            reason = "checksum mismatch (file differs from the pinned sha256)"
        if reason:
            tmp.unlink(missing_ok=True)
            failed.append((url, reason))
            if not check_only and "cannot connect" in reason:
                break  # the rest will fail the same way; do not wait 10 times
            continue
        tmp.replace(p)
        print(f"fetched {j['file']}")
    if not failed:
        print(f"Delta Lake JARs OK: {len(lock['jars'])} in {DEST} (sha256-pinned)")
        return 0
    url, reason = failed[0]
    level = "WARNING" if optional else "ERROR"
    print(
        f"{level}: could not install the Delta Lake JARs: {reason}\n"
        f"  first failing URL: {url}\n"
        "  You only need these in the later Delta chapters. Everything else works without them.\n"
        "  To fix, either:\n"
        "    - set SMS_MAVEN_MIRROR to your Maven mirror (Artifactory/Nexus) and run: make setup-delta\n"
        "    - or set HTTPS_PROXY if your network needs a proxy, then: make setup-delta\n"
        f"    - or download the files listed in tools/jars.lock.json by hand into {DEST}/\n"
        "      (make setup-delta then checks their sha256)",
        file=sys.stderr if not optional else sys.stdout,
    )
    return 0 if optional else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
