"""`make doctor`: preflight that fails early with clear messages (CR-012).

  python tools/doctor.py            learner path: Python 3.12, Java 21, venv, Delta JARs
  python tools/doctor.py --publish  also Pandoc, WeasyPrint (+ Pango), pdftotext, curl
Uses only the standard library so it runs before `make setup`.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENV_PY = (
    ROOT / ".venv" / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
)
FAILS: list[str] = []


def out(cmd: list[str]) -> str:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return (p.stdout + p.stderr).strip() if p.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return ""


def check(name: str, ok: bool, detail: str, fix: str, required: bool = True) -> None:
    tag = "ok" if ok else ("FAIL" if required else "todo")
    print(f"[{tag}] {name}: {detail}")
    if not ok and not required:
        print(f"       next: {fix}")
    elif not ok:
        print(f"       fix: {fix}")
        FAILS.append(name)


def can_bind(addr: str) -> str:
    """'' if a TCP socket can be bound to (addr, 0) on this machine, else the OS error text."""
    import ipaddress
    import socket

    try:
        fam = socket.AF_INET6 if ipaddress.ip_address(addr).version == 6 else socket.AF_INET
    except ValueError:
        return "not an IP address"
    try:
        with socket.socket(fam, socket.SOCK_STREAM) as s:
            s.bind((addr, 0))
        return ""
    except OSError as e:
        return e.strerror or str(e)


def hostname_bind_check() -> tuple[bool, str]:
    """T-03 rules 5-9: SPARK_LOCAL_IP if set, else every address the hostname resolves to.
    Passes if any attempted address binds. No /etc/hosts layout is assumed; never edits files."""
    import socket

    hn = socket.gethostname()
    override = os.environ.get("SPARK_LOCAL_IP", "").strip()
    if override:
        err = can_bind(override)
        if not err:
            return True, f"SPARK_LOCAL_IP={override} (hostname '{hn}' not used)"
        return False, f"hostname '{hn}', attempted address: SPARK_LOCAL_IP={override}: {err}"
    try:
        addrs = sorted({i[4][0] for i in socket.getaddrinfo(hn, None, proto=socket.IPPROTO_TCP)})
    except OSError:
        return False, f"hostname '{hn}', attempted address: unresolved"
    errs = []
    for a in addrs:
        err = can_bind(a)
        if not err:
            return True, f"{hn} -> {a}"
        errs.append(f"{a}: {err}")
    return False, f"hostname '{hn}', attempted address: " + "; ".join(errs)


def main() -> int:
    publish = "--publish" in sys.argv
    installed = "--installed" in sys.argv  # venv + JARs must already exist (verify)
    uv = shutil.which("uv")
    py312 = shutil.which("python3.12")
    check(
        "Python 3.12 source",
        bool(uv or py312),
        f"uv={uv or 'absent'}, python3.12={py312 or 'absent'}",
        "install uv (https://docs.astral.sh/uv/) or Python 3.12",
    )
    jh = os.environ.get("JAVA_HOME")
    java = str(Path(jh) / "bin" / "java") if jh else "java"
    jv = out([java, "-version"])
    m = re.search(r'version "(\d+)', jv)
    check(
        "Java 21",
        bool(m and m.group(1) == "21"),
        (jv.splitlines()[0] if jv else "java not found") + f" ({java})",
        "install a Java 21 JDK/JRE (e.g. Eclipse Temurin 21) and put it on PATH or set JAVA_HOME",
    )
    import socket  # CH1-01: found on a minimal Ubuntu image with no /etc/hosts; Spark cannot start

    try:
        lh = socket.gethostbyname("localhost")
    except OSError:
        lh = "unresolved"
    check(
        "localhost is loopback",
        lh.startswith("127."),
        lh,
        "add the line '127.0.0.1 localhost' to /etc/hosts (Chapter 1, T7)",
    )
    hn_ok, hn_detail = hostname_bind_check()  # spec b1-ch01-tooling v1.1 T-03 rules 5-9 (AMB-3)
    check(
        "hostname resolves to a bindable local address",
        hn_ok,
        hn_detail,
        "see Chapter 1, T7 (hostname and localhost problems)",
    )
    have_venv = VENV_PY.exists()
    vv = out([str(VENV_PY), "-c", "import platform;print(platform.python_version())"])
    stamp = (ROOT / ".venv" / ".sms-deps-ok").exists()  # CH1-03: written only after a full install
    check(
        "venv (.venv, Python 3.12)",
        have_venv and vv.startswith("3.12") and stamp,
        (vv + ("" if stamp else ", packages not fully installed (rerun make setup)")) if vv else "not created",
        "make setup",
        installed,
    )
    lock = json.loads((ROOT / "tools" / "jars.lock.json").read_text(encoding="utf-8"))
    missing = [
        j["file"] for j in lock["jars"] if not (ROOT / ".jars" / j["file"]).exists()
    ]
    check(
        "Delta Lake JARs (.jars/)",
        not missing,
        f"{len(lock['jars']) - len(missing)}/{len(lock['jars'])} present",
        "make setup-delta  (needed only in the later Delta chapters; SMS_MAVEN_MIRROR for a mirror)",
        installed and "--delta" in sys.argv,
    )
    if publish:
        pv = out(["pandoc", "--version"])
        check(
            "Pandoc 3.1.11.1",
            pv.startswith("pandoc 3.1.11.1"),
            pv.splitlines()[0] if pv else "pandoc not found on PATH",
            "install Pandoc 3.1.11.1 from https://github.com/jgm/pandoc/releases/tag/3.1.11.1",
        )
        wv = out([str(VENV_PY), "-m", "weasyprint", "--info"]) if have_venv else ""
        check(
            "WeasyPrint 62.3 (+ Pango)",
            "62.3" in wv,
            wv.splitlines()[0] if wv else "not importable in .venv (or Pango missing)",
            "make setup-publish; Pango system libs: Debian/Ubuntu `apt install libpango-1.0-0 "
            "libpangoft2-1.0-0`, macOS `brew install pango`",
        )
        for tool, fix in (
            ("pdftotext", "install poppler-utils (apt) / poppler (brew)"),
            ("curl", "install curl (EPUBCheck download)"),
        ):
            check(
                tool, bool(shutil.which(tool)), shutil.which(tool) or "not found", fix
            )
        browsers = (
            "chromium",
            "chromium-browser",
            "google-chrome",
            "google-chrome-stable",
        )
        found = next((shutil.which(b) for b in browsers if shutil.which(b)), None)
        found = found or os.environ.get("SMS_CHROME")
        check(
            "headless Chrome/Chromium (Spark UI screenshots, Ch 7)",
            bool(found),
            found or "not found",
            "apt install chromium (Debian/Ubuntu) / brew install --cask chromium, "
            "or set SMS_CHROME to a Chrome binary",
        )
    print(f"doctor: {'OK' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
