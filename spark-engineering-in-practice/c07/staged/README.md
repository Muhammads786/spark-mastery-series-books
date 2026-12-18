# Spark Mastery Series (working name)

Three practical books — Spark beginner to enterprise data leader — and one repository that proves every page.
A learner should be able to read any page, run the matching code, and get exactly the result the page says.

**Status: Phase 0** (foundations + pilot chapter: Book 1, Chapter 11 "Joins and grain").

## Prerequisites

| Needed for | Tool | Version | Check |
|---|---|---|---|
| Exercises (learners) | Python | 3.12 — via [uv](https://docs.astral.sh/uv/) (recommended) or `python3.12` | `make doctor` |
| Exercises (learners) | Java | 21 (e.g. Eclipse Temurin 21), on `PATH` or via `JAVA_HOME` | `make doctor` |
| Exercises (learners) | GNU make, git, network once for `make setup` | any recent | — |
| Building the book (authors) | Pandoc | 3.1.11.1 exactly ([release](https://github.com/jgm/pandoc/releases/tag/3.1.11.1)) | `make doctor-publish` |
| Building the book (authors) | Pango system libraries (for WeasyPrint) | Debian/Ubuntu: `apt install libpango-1.0-0 libpangoft2-1.0-0`; macOS: `brew install pango` | `make doctor-publish` |
| Building the book (authors) | WeasyPrint 62.3 | pip-installed into `.venv` by `make setup-publish` | `make doctor-publish` |
| Building the book (authors) | pdftotext (poppler-utils), curl | any recent | `make doctor-publish` |
| Building the book (authors) | headless Chrome or Chromium (Ch 7 Spark UI screenshots) | any recent; or set `SMS_CHROME` | `make doctor-publish` |

`make doctor` uses only the system `python3` standard library, so it runs before anything is installed and
names the fix for each missing piece.

## Quick start — learners (exercises only; no publishing tools needed)

```
make doctor    # preflight: Python 3.12 source, Java 21
make setup     # .venv from requirements.lock; also tries the sha256-pinned Delta Lake JARs (optional)
make data      # seeded xs and s data, byte-identical check
make test      # all reference solutions; make test-ch11 runs your own starters
```

The Delta Lake JARs are needed only in the later Delta chapters. If `make setup` cannot fetch them (blocked Maven, proxy) it
finishes with a warning that names the URL; fix the network and run `make setup-delta`. Behind a proxy set
`HTTPS_PROXY`/`NO_PROXY`; with a Maven mirror (Artifactory, Nexus) set `SMS_MAVEN_MIRROR` to its Maven-layout
base URL. `make verify-core` then reports the Delta test as `SKIPPED — Delta JARs not installed`.

After `make setup`, Spark starts with no network: Delta Lake is loaded only by chapters that need it, from
the local pinned JARs (DECISIONS D-031). Spark's driver and workers always run the `.venv` interpreter (D-032).

## Full verification — authors and reviewers

```
make setup-publish   # setup + WeasyPrint 62.3 into .venv
make doctor-publish  # fails early if Pandoc, Pango, pdftotext, curl or Chrome is missing
make verify          # full ordered checklist -> dist/verification-report.html
```

`make verify-core` runs the learner subset (no book build, no online link check) and says so in its banner.
`tools/clean_room_verify.sh <bundle>` repeats all of the above in a clean temporary environment (D-035).

Docker path: `make docker-build && make docker-test` (written, not yet built — no Docker on the build machine; CI
job pending a GitHub remote, D-030).

## Layout

| Path | What |
|---|---|
| `books/book1/chapters/` | Chapter Markdown; code and results only by directive (`tools/directives.py`) |
| `exercises/b1-ch11-exNN/` | README, starter/, solution/, expected/, tests/test_ex.py, broken/ (break-fix only) |
| `src/southern_cross/` | Reusable package (grows across the books) |
| `data/generator/` | Seeded synthetic generator + committed checksums |
| `docker/` | Pinned local image and compose file |
| `tools/` | lint, build, verify, include, expected rebuild, plan capture |
| `dist/` | Built EPUB/PDF/HTML and the verification report |
| `infra/` | Cloud labs (Book 2/3) — empty in Phase 0 |

See `VERSIONS.md`, `DECISIONS.md`, `CHANGELOG.md`. Code: MIT (`LICENSE`); text: all rights reserved (`LICENSE-TEXT`) — confirmed (D-036).
