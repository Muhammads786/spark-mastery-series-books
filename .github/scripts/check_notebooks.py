"""Static checks for companion notebooks. This script does not execute notebooks."""

import ast
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
README_PATHS = [
    ROOT / "README.md",
    ROOT / "spark-engineering-in-practice" / "README.md",
    ROOT / "spark-in-industry" / "README.md",
]
COLAB_PREFIX = (
    "https://colab.research.google.com/github/Muhammads786/"
    "spark-mastery-series-books/blob/main/"
)
LINK_RE = re.compile(r"\[[^\]]*\]\(([^)]+)\)")


def check_notebook(path: Path) -> list[str]:
    errors = []
    try:
        notebook = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return [f"{path}: invalid JSON ({exc})"]
    if not isinstance(notebook, dict):
        return [f"{path}: notebook JSON is not an object"]
    if not isinstance(notebook.get("nbformat"), int):
        errors.append(f"{path}: missing integer nbformat")
    cells = notebook.get("cells")
    if not isinstance(cells, list) or not cells:
        errors.append(f"{path}: missing cells")
        return errors
    for index, cell in enumerate(cells):
        if not isinstance(cell, dict):
            errors.append(f"{path}: cell {index} is not an object")
            continue
        if cell.get("cell_type") not in {"code", "markdown", "raw"}:
            errors.append(f"{path}: cell {index} has no known cell_type")
        source = cell.get("source", "")
        if isinstance(source, list):
            source = "".join(source)
        if not isinstance(source, str):
            errors.append(f"{path}: cell {index} source is not text")
            continue
        if cell.get("cell_type") == "code" and source.strip():
            try:
                ast.parse(source)
            except SyntaxError as exc:
                errors.append(f"{path}: cell {index} does not parse ({exc})")
    return errors


def resolve_link(readme: Path, target: str) -> Path | None:
    target = target.strip()
    if not target or target.startswith("#") or target.startswith("mailto:"):
        return None
    if target.startswith(COLAB_PREFIX):
        return ROOT / target[len(COLAB_PREFIX):]
    if target.startswith(("http://", "https://")):
        return None
    target = target.split("#", 1)[0].split("?", 1)[0]
    if not target:
        return None
    return (readme.parent / target).resolve()


def check_readme(path: Path) -> list[str]:
    errors = []
    text = path.read_text(encoding="utf-8")
    for match in LINK_RE.finditer(text):
        target = match.group(1).strip()
        if target.startswith("<") and target.endswith(">"):
            target = target[1:-1]
        resolved = resolve_link(path, target)
        if resolved is None:
            continue
        if not resolved.exists():
            errors.append(f"{path}: missing link target {target}")
    return errors


def main() -> int:
    errors = []
    notebooks = sorted(ROOT.rglob("*.ipynb"))
    if not notebooks:
        errors.append("no notebooks found")
    for path in notebooks:
        errors.extend(check_notebook(path))
    for path in README_PATHS:
        if not path.is_file():
            errors.append(f"missing {path}")
            continue
        errors.extend(check_readme(path))
    expected = {ROOT / "spark-engineering-in-practice" / "notebooks" / "setup-check.ipynb"}
    expected.update(
        ROOT / "spark-engineering-in-practice" / "notebooks" / f"ch{number:02d}.ipynb"
        for number in range(2, 35)
    )
    found = set(notebooks)
    missing = sorted(expected - found)
    book2_root = ROOT / "spark-in-industry"
    extra = sorted(
        path
        for path in found - expected
        if book2_root not in path.parents
    )
    for path in missing:
        errors.append(f"missing expected notebook {path.relative_to(ROOT)}")
    for path in extra:
        errors.append(f"unexpected notebook {path.relative_to(ROOT)}")
    if errors:
        print("\n".join(errors))
        return 1
    print(f"ok: {len(notebooks)} notebooks, README links resolve")
    return 0


if __name__ == "__main__":
    sys.exit(main())
