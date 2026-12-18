"""Chapter 31 scratch copies (Section 31.6 and the exercises): copy a project, apply exact-once replacements, print
the unified diff and every file's SHA-256. The verified project and the verified verifier are never edited.
    python tools/ch31_scratch.py <variant>
Copies leave out build/, *.egg-info and __pycache__ (what a build or an import leaves behind).
"""
import difflib
import hashlib
import os
import shutil
import sys

PROJECT = "labs/ch31/healix-pipeline"
VERIFY = "labs/ch31/verify_packaging.py"
STARTER = "labs/ch31/ex02/healix-pipeline"
FIXED = "labs/ch31/ex02/fixed/healix-pipeline"
CFG = "src/healix_pipeline/config.py"
PKG_DATA = '\n[tool.setuptools.package-data]\nhealix_pipeline = ["defaults.toml"]\n'
ENV_LOOP = """    for k in base:
        name = "HEALIX_" + k.upper()
        if name in environ:
            merged[k] = _parse_text(k, environ[name], base[k])
"""
SET_LOOP = """    for item in sets:
        k, sep, v = item.partition("=")
        k = k.strip()
        if not sep:
            raise ConfigError("--set expects key=value, got '%s'" % item)
        if k not in base:
            raise ConfigError("unknown key '%s' in --set" % k)
        merged[k] = _parse_text(k, v, base[k])
"""


def scratch(v):
    return "labs/ch31/scratch/%s/healix-pipeline" % v


def sverify(v, name="verify_packaging.py"):
    return "labs/ch31/scratch/%s/%s" % (v, name)


# variant: (source tree or None, destination, keep, edits); keep=True edits the destination in place (no copy).
# edits: (path relative to the destination, old, new) or (path, None, text) to write a whole file.
VARIANTS = {
    "3a": (PROJECT, scratch("3a"), False, []),
    "3b": (PROJECT, scratch("3b"), False, []),
    "3b-edit": (None, scratch("3b"), True, [("pyproject.toml", PKG_DATA, "")]),
    "3d": (PROJECT, scratch("3d"), False, [("pyproject.toml", 'version = "0.31.0"', 'version = "0.31.1"')]),
    "3e": (None, "labs/ch31/scratch/3e", True, [("run_hourly.py", None,
            "import sys\nfrom healix_pipeline.cli import main\nsys.exit(main(sys.argv[1:]))\n")]),
    "n1": (PROJECT, scratch("n1"), False, [(CFG, ENV_LOOP + SET_LOOP, SET_LOOP + ENV_LOOP)]),
    "n2": (PROJECT, scratch("n2"), False, [(CFG, "isinstance(sp, bool) or not isinstance(sp, int) or sp < 1",
                                            "isinstance(sp, bool) or not isinstance(sp, int)")]),
    "n3": (PROJECT, scratch("n3"), False, [(CFG, 'merged["clinics"] = sorted(set(clinics))',
                                            'merged["clinics"] = list(clinics)')]),
    "ex02-starter": (PROJECT, STARTER, True, []),
    "ex02-fixed": (STARTER, FIXED, True, []),
    "ex02-n2": (PROJECT, scratch("ex02n2"), False, []),
    "ex02-n2-edit": (None, scratch("ex02n2"), True, [("pyproject.toml", PKG_DATA, "")]),
    "ex02-n3": (STARTER, scratch("ex02n3"), False, [
        ("conf/defaults.toml", None, "@" + "src/healix_pipeline/defaults.toml"),
        (CFG, 'base = defaults()',
         'base = tomllib.loads((pathlib.Path(conf_dir) / "defaults.toml").read_text(encoding="utf-8"))')]),
}
# Scratch copies of the verifier: (variant, file name, [(old, new)]).
VERIFIERS = {
    "3d": [("verify_packaging.py", [('PROJECT = pathlib.Path("labs/ch31/healix-pipeline")',
                                     'PROJECT = pathlib.Path("%s")' % scratch("3d"))]),
           ("verify_packaging_0311.py", [('PROJECT = pathlib.Path("labs/ch31/healix-pipeline")',
                                          'PROJECT = pathlib.Path("%s")' % scratch("3d")),
                                         ("healix_pipeline-0.31.0-py3-none-any.whl",
                                          "healix_pipeline-0.31.1-py3-none-any.whl")])],
    "ex02-n3": [("verify_packaging.py", [('CONF = PROJECT / "conf"',
                                          'CONF = pathlib.Path("%s/conf")' % scratch("ex02n3"))])],
}
IGNORE = shutil.ignore_patterns("build", "*.egg-info", "__pycache__", "*.pyc")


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


def copy_tree(src, dst, keep):
    """Copy src to dst. keep=True: keep dst's own pyproject.toml (the starter's) and replace the rest."""
    saved = None
    if keep and os.path.isfile(os.path.join(dst, "pyproject.toml")):
        with open(os.path.join(dst, "pyproject.toml"), encoding="utf-8") as fh:
            saved = fh.read()
    if os.path.isdir(dst):
        shutil.rmtree(dst)
    shutil.copytree(src, dst, ignore=IGNORE)
    if saved is not None:
        with open(os.path.join(dst, "pyproject.toml"), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(saved)


def main(v):
    if v not in VARIANTS:
        raise SystemExit("usage: python tools/ch31_scratch.py {%s}" % ",".join(VARIANTS))
    src, dst, keep, edits = VARIANTS[v]
    if v == "ex02-fixed":
        with open("labs/ch31/ex02/fixed/pyproject.toml", encoding="utf-8") as fh:
            fixed = fh.read()
        copy_tree(src, dst, False)
        with open(os.path.join(dst, "pyproject.toml"), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(fixed)
    elif src is not None:
        copy_tree(src, dst, keep)
    os.makedirs(dst, exist_ok=True)
    if v == "ex02-n2-edit":
        print("pyproject.toml replaced by the starter's (%s/pyproject.toml):" % STARTER)
    for rel, old, new in edits:
        path = os.path.join(dst, rel)
        if old is None:
            text = new
            if new.startswith("@"):
                with open(os.path.join(dst, new[1:]), encoding="utf-8") as fh:
                    text = fh.read()
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
            print("wrote %s (%d bytes)" % (path, len(text.encode())))
        else:
            replace_once(path, old, new)
    for name, reps in VERIFIERS.get(v, []):
        out = sverify(v, name)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        shutil.copyfile(VERIFY, out)
        for old, new in reps:
            replace_once(out, old, new)
        print("scratch verifier %s sha256 %s" % (out, sha(out)))
    for root, dirs, files in os.walk(dst):
        dirs[:] = sorted(d for d in dirs if d not in ("build", "__pycache__") and not d.endswith(".egg-info"))
        for f in sorted(files):
            p = os.path.join(root, f)
            print("SCRATCH %s sha256 %s" % (p, sha(p)))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
