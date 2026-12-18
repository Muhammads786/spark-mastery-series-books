# Healix hourly job: run book

For the person on call. The runner is `labs/ch33/healix_runner.py`; the job it starts is Chapter 31's installed
`healix-hourly` command. Nothing here sends mail or messages: the files below are where you look.

## What runs, and when

- **The schedule.** One run per hour. Each run is for one **slot**, written in UTC with a `Z`
  (`2026-04-08T02:00:00Z`); a slot is `first_slot` plus a whole number of `every_minutes` (60). The live schedule is
  `labs/ch33/schedule.toml`: profile `test`, state in `output/ch33/live/state`, the job's folders in
  `output/ch31/ch33/live/<key>/` (key: `2026-04-08T0200Z`).
- **The crontab line** (optional; one line; `\%` because a bare `%` means "new line" in a crontab):

  ```text
  5 * * * * cd /home/you/spark-workspace && .venv/bin/python labs/ch33/healix_runner.py --schedule labs/ch33/schedule.toml --slot "$(date -u +\%Y-\%m-\%dT\%H:00:00Z)" >> output/ch33/live/cron.out 2>&1
  ```

- **One slot by hand**, from the workspace folder:

  ```bash
  .venv/bin/python labs/ch33/healix_runner.py --schedule labs/ch33/schedule.toml --slot 2026-04-08T02:00:00Z; echo "exit code: $?"
  ```

- **Where the state is** (`output/ch33/live/state/`): `runs/<key>.json` (one record per slot), `alerts.jsonl`
  (alerts raised and resolved, never deleted), `runner.log.jsonl` (one JSON record per event), `logs/<key>-<attempt>.stderr`
  (the job's standard error for each attempt), `REPORT.md` (written by `--report`), and `lock` while a run holds it.

## How to tell it worked

- Every call prints exactly one line on standard output, `RUN <slot> <status> exit=<n>`:
  - **exit 0**: `ok` (the job ran and wrote its manifest) or `skipped` (the slot was already ok; the job was not started).
  - **exit 1**: `failed` (an alert says why) or `locked` (another run held the lock; alert LOCKED).
  - **exit 2**: the schedule or the slot is wrong (`SCHEDULE ERROR: …` on standard error); nothing was logged or written.
- The last log record of every run is `end`, with its `status` and `exit_code`. A slot with a `start` and no `end`
  means the runner itself was killed: treat its lock as stale (see LOCKED).
- `--report` writes `REPORT.md` and prints `REPORT <path> sha256=<hex>`. Each slot from `first_slot` to the last slot
  with a record or an alert has one row. **missed** means no record: the scheduler did not start it, or the run never
  got the lock. Look at `cron.out` and the alerts for that slot; then run the slot by hand.
- `Open alerts: <n>` lists every alert not yet resolved. Zero is the normal morning.

## Alerts and what to do

Each alert line in `alerts.jsonl` has a code, a slot and a detail. Look first at the detail, then at the attempt's
`logs/<key>-<attempt>.stderr` file, then at the job's output folder `output/ch31/ch33/live/<key>/`.

- **LOCKED** — another run held `state/lock`, so this run left without starting the job. First check that no runner is
  alive: `ps -ef | grep healix_runner` (and `grep healix-hourly`). If one is alive, wait for its `end` record; do not
  touch the lock. Only if no runner is alive is the lock stale (a run killed with `kill -9`, a power cut): read it
  (it holds the slot of the run that made it), delete it with `rm output/ch33/live/state/lock`, and re-run the slot.
  An open LOCKED alert on a slot whose record is `ok` needs no re-run: the other run did the work.
- **GATE** — the installed package is not the approved wheel (`[approved]` in the schedule); the job was not started.
  Compare `pip show healix-pipeline` and the wheel's `sha256sum` with the schedule. Reinstall the approved wheel, or
  follow "Changing the wheel" below; then re-run the slot.
- **CONFIG** — the job refused its configuration and exited 2 before Spark started; the detail is its `CONFIG ERROR: …`
  line (also the first line of the attempt's `.stderr` file). Fix the schedule's `profile` or `sets` (or the profile
  file, through review), then re-run the slot: it retries with the next attempt.
- **CONTRACT** — the job exited 1 because the input files break the contract; the detail names the file, the line and
  the event. Do not re-run until the data is fixed: the same files give the same refusal. Tell the data owner, with
  the detail line.
- **JOB** — the job exited with any other code (or 1 without a contract line): Spark or the machine failed. Read the
  attempt's `.stderr` file from the end, check disk space and memory, then re-run the slot.

## Re-running a slot

- Run the same command with the same `--slot`. A `failed` slot retries with the next attempt; a slot with no record
  starts at attempt 1; an `ok` slot is `skipped` (exit 0), so a second run never doubles a table.
- To force an `ok` slot to run again, move its record aside, for example
  `mv output/ch33/live/state/runs/2026-04-08T0200Z.json output/ch33/live/state/runs/2026-04-08T0200Z.json.moved`,
  and run the slot. Never edit a record by hand.
- Never delete `alerts.jsonl` or `runner.log.jsonl`: they are the history of what went wrong and when it was cleared.

## Changing the wheel

1. Build the new wheel and run Chapter 32's suite against it: `python labs/ch32/verify_tests.py` must print `VERIFY OK`.
2. Only then write its SHA-256 (`sha256sum wheelhouse/ch31/<the wheel>`) and its version into `[approved]` in
   `labs/ch33/schedule.toml`, and install that exact file (not editable).
3. Run one slot by hand and check `RUN … ok exit=0`.

Skip a step and the next run is refused with GATE: the installed package is not the approved wheel.
