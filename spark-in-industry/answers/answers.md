# Worked answers companion, Chapters 28–30: ten incidents, solved and reported {#answers}

**Book 2 — Spark in Industry: Cloud Deployment and Operations · Back matter**

*Draft v0.13, 26 December 2026 (Australia/Sydney).*

**Stop here if you have not written your own diagnosis.** This part contains the causes, the recoveries and the reports of incidents F1 to F10. A solution that you read first will not help you when a real incident has no solution.

## How to use this companion

Each incident has six parts: diagnosis, containment, recovery, reconciliation, prevention with a negative test, and a model report with the seven questions. If you are stuck, read only the next part, and go back to your notebook.

Your cause does not have to use the same words. It has to name the same mechanism and the same evidence. Your recovery may be different too, as long as it meets the twelve criteria of Section 28.5.14.

**What is verified and what is not.** The Healix incidents are synthetic. The values in this part were derived twice from the fixture files, in plain Python and in SQLite, and the two agree. No Spark job, notebook or platform lab was run for this draft. The model reports are written as if the story had happened. The file names in question 6 and question 7 are evidence files of the platform labs b2-ch29 and b2-ch30: they exist only after you have run them. In your own report, name your own files, and mark each one as simulated or platform.

| Incident | Severity | Where the work is |
|---|---|---|
| F1: schema drift and data contract violation | High | Section 29.5.3 |
| F2: duplicate and out-of-order CDC records | High | Section 29.5.4 |
| F3: service identity and permission failure | High | Section 29.5.5 |
| F4: cross-environment deployment contamination | Critical | Section 29.5.6 |
| F5: late-arriving events and published report correction | High | Section 30.5.2 |
| F6: checkpoint loss and controlled stream recovery | Critical | Section 30.5.3 |
| F7: concurrent execution and inconsistent outputs | Critical | Section 30.5.4 |
| F8: partial writes and orphaned staging data | High | Section 30.5.5 |
| F9: silent data quality failure (capstone) | Critical | Section 30.5.7 |
| F10: Spark resource exhaustion and data skew (capstone) | High | Section 30.5.8 |

## F1: schema drift and data contract violation

### F1 diagnosis

Compare both headers with the contract. Part 1 is correct. Part 2 has three differences:

| Difference | Contract says | Class |
|---|---|---|
| `status` is missing, and `appointment_status` is new | A missing or renamed required column | Breaking |
| `source_sequence` has values such as `SEQ-200039` | A changed type of a required column | Breaking |
| `booking_channel` is new | A new optional column | Compatible |

**Root cause:** the source team changed the export between the two parts without a contract change, and the load wrote part 1 before it had checked part 2.

The log shows the second half of the cause: 17 lines were appended, then part 2 failed, and "no rollback step is defined". So the bronze table has half of the night. The week then shows 170 scheduled appointments, which looks complete, and only 102 attended ones. That is why the dashboard is dangerous: its total is right, and its attendance is not.

*Ruled out:* a damaged transfer. All 17 lines of part 2 have the full number of fields.

### F1 containment

Hold the publication of the week, and tell the readers that the attendance of 31 March is incomplete. Keep part 1 in the table for now, but mark the load as failed. Save both files.

### F1 recovery

1. Agree on the mapping with the source team, and record who approved it: `appointment_status` becomes `status`; the prefix `SEQ-` is removed when a whole number follows; `booking_channel` is recorded and not loaded.
2. Remove the rows of the failed load by its load ID, or restore the table to the version before it.
3. Load 17 rows of part 1 and 15 mapped rows of part 2 in one commit.
4. Put the other two rows, `A34-0040` and `A34-0043`, into quarantine. Their sequence is `SEQ-PENDING`, and no rule can turn that into a number.
5. When the source sends the two rows again (`source-resend.csv`), load them, and close the quarantine.

```python
def map_row(row):
    row = dict(row)
    row["status"] = row.pop("appointment_status")
    row.pop("booking_channel")
    sequence = row["source_sequence"].removeprefix("SEQ-")
    if not sequence.isdigit():
        return None, "source_sequence is not a number"
    row["source_sequence"] = sequence
    return row, None
```

### F1 reconciliation

| State | Rows of the extract | Week: scheduled / attended |
|---|---|---|
| After the failed night | 17 | 170 / 102 |
| Recovered, two rows in quarantine | 32 | 170 / 109 |
| After the resend | 34 | 170 / 110 |

The last state has the extract SHA-256 `4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340`, which is the hash of the Book 1 extract. Loading again changes nothing, because the load replaces the night and does not append to it.

### F1 prevention and negative test

A contract check reads all parts of a delivery before the first write, and it compares names and types. *Negative test:* the original delivery is refused with 0 rows written, and the reference extract is accepted.

### F1 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | On 31 March half of the nightly appointments were loaded. For one night the weekly attendance was 102 instead of 110. |
| 2 | How was it detected? | The load reported an error at 14:05 UTC. A clinic manager asked about the dashboard the next morning. |
| 3 | What was the root cause? | The source renamed one column and changed the format of another without an agreed contract change. The load wrote the first part before it had checked the second. |
| 4 | What was the business impact? | The dashboard showed too few attended appointments for one night. The weekly pack was held, so no pack with this number was sent. |
| 5 | How was the affected data recovered? | The changed part was mapped with an approved rule, two rows waited in quarantine for the source, and the night was loaded again as one unit. |
| 6 | What evidence confirms successful recovery? | 34 rows, 110 attended appointments, and an extract hash equal to the reference (`f1-recover.json`). A repeated load changed nothing. |
| 7 | What controls will prevent recurrence? | A contract check on the whole delivery before the first write, owned by the data team. It refused the original delivery (`f1-negative.json`). The source team announces changes in advance. |

**Production lesson.** Schema evolution is not the same as uncontrolled schema drift.

## F2: duplicate and out-of-order CDC records

### F2 diagnosis

Count first: 13 lines, 10 distinct events. `C-9001`, `C-9002` and `C-9003` were delivered twice, with equal content. Then compare each sequence with what came before it:

| Appointment | What happened in the batch | State after the faulty run | Right state |
|---|---|---|---|
| A12-003 | Deleted at 221, and an older update (210) arrived later | attended: it came back | deleted, last sequence 221 |
| A12-005 | Canceled at 219, and an older change (206) arrived later | rescheduled | `cancelled` |
| A12-006 | The table already had 230, and 212 arrived | booked | attended |
| A12-013 | Attended at 224, and the first event was delivered again at the end | booked | attended |

**Root cause:** the apply step uses the order of arrival. It does not recognize an event that it has seen, it does not compare the sequence, and it forgets deleted rows.

A12-002, A12-003, A12-005 and A12-013 have several genuine changes. They are not duplicates, and a rule that keeps any one line for each appointment would be wrong too.

*Ruled out:* a contradiction in the source. No sequence in this batch has two different contents.

### F2 containment

Stop the apply job. Tell the clinics that today's list may show canceled patients. Save the batch and the table's version number.

### F2 recovery

1. Restore the table to the version before the batch.
2. Reduce the batch: drop repeated events, stop on a contradiction, and keep the change with the highest sequence for each appointment.
3. Merge with a comparison of the sequence, and keep deleted keys as marked rows.

```sql
MERGE INTO appointments AS t
USING newest_changes AS s
ON t.appointment_id = s.appointment_id
WHEN MATCHED AND s.source_seq > t.last_seq AND s.op = 'D' THEN
  UPDATE SET is_deleted = true, last_seq = s.source_seq
WHEN MATCHED AND s.source_seq > t.last_seq THEN
  UPDATE SET status = s.status, facility_code = s.facility_code, last_seq = s.source_seq, is_deleted = false
WHEN NOT MATCHED THEN
  INSERT (appointment_id, facility_code, status, last_seq, is_deleted)
  VALUES (s.appointment_id, s.facility_code, s.status, s.source_seq, s.op = 'D')
```

In a table that can receive a delete for an unknown key, the inserted row needs a rule for its empty status. In this batch that case does not occur.

### F2 reconciliation

| Appointment | Clinic | Status | Last sequence | Deleted |
|---|---|---|---|---|
| A12-001 | HX-BLK | booked | 201 | no |
| A12-002 | HX-CBD | attended | 215 | no |
| A12-003 | HX-PAR | booked | 221 | yes |
| A12-004 | HX-BNE | booked | 195 | no |
| A12-005 | HX-BNE | `cancelled` | 219 | no |
| A12-006 | HX-CBD | attended | 230 | no |
| A12-013 | HX-BLK | attended | 224 | no |
| A12-014 | HX-PAR | booked | 226 | no |

Eight rows, one marked as deleted. The same batch again changes no row, because no sequence is higher than the stored one.

### F2 prevention and negative test

The three rules are part of the apply step: event ID, sequence, contradiction. *Negative test:* `contradiction.csv` has sequence 240 twice for A12-001, once attended and once `cancelled`. The step stops and names the appointment, and the table is unchanged.

### F2 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | After an interruption, the change feed sent some events twice and some too late. Four appointments ended in a wrong state. |
| 2 | How was it detected? | Two clinics called. The run was green, so no alert existed. |
| 3 | What was the root cause? | The apply step trusted the order of arrival. It did not compare the source's sequence, and it did not remember deleted appointments. |
| 4 | What was the business impact? | A canceled patient was on today's list, and a finished visit looked open. The clinics corrected their lists by hand. |
| 5 | How was the affected data recovered? | The table was restored to the version before the batch, and the batch was applied again with a corrected step. |
| 6 | What evidence confirms successful recovery? | All eight rows equal an independent result, and a replay changes nothing (`f2-recover.json`). |
| 7 | What controls will prevent recurrence? | The step skips known events and older sequences, keeps deleted keys, and stops on contradictions. A contradictory batch stopped it (`f2-negative.json`). |

**Production lesson.** Exactly-once stream processing does not automatically eliminate duplicate events generated by upstream systems.

## F3: service identity and permission failure

### F3 diagnosis

The first line of the log answers the first question: the token was accepted. So authentication works, and this is an authorization failure. The error has all three parts: `svc-healix-weekly`, `WRITE VOLUME`, `healix_prod.gold.files`.

| Stage | State | What it left behind |
|---|---|---|
| Sign-in | Succeeded | Nothing |
| Extract | Succeeded | 382 lines read |
| Silver | Succeeded | A complete output with a marker |
| Publish | Failed | Nothing |

Comparing the lists gives one missing privilege and no forbidden one. The change log explains it: `SEC-118` wanted to take write access to gold from the analysts. The same change removed it from the job's identity.

**Root cause:** a reviewed access change included the service identity by mistake, and nothing compared the change with the access that the job needs.

*Ruled out:* an expired credential, because the sign-in and two later stages succeeded.

### F3 containment

The job has stopped, so nothing gets worse. Tell the readers that the pack is late. Do not add a role to the identity, and do not run the job as a person.

### F3 recovery

1. Write the change request: restore `WRITE VOLUME` on `healix_prod.gold.files` for `svc-healix-weekly`, and nothing else. The analysts keep only their read access, because that part of the change was intended.
2. After the approval, compare the lists again: nothing missing, nothing forbidden.
3. Continue the run at the publish stage. The silver output has its marker, so extract and silver do not run again.

The administrator role would also make the job green. It would let the job change grants and overwrite bronze, and nobody would notice the next wrong change.

### F3 reconciliation

The pack is `pack-1530d1fc922d`, with 170 appointments and 110 attended. In the platform lab the number of extract executions is one before and one after the repair, which shows that the finished stage was not repeated. A request for `WRITE VOLUME` on bronze is still refused.

### F3 prevention and negative test

`required-access.json` belongs to the job's repository. The access check compares it with the effective grants before the first stage, and also when an access change is reviewed. *Negative test:* with the broken grants the check reports exactly the missing privilege, and no stage starts.

### F3 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The weekly pack was not published on Monday morning, because the job was no longer allowed to write it. |
| 2 | How was it detected? | The job failed at 06:03 UTC with an access error. |
| 3 | What was the root cause? | The access change SEC-118 removed write access from the analysts and, by mistake, from the job's identity. |
| 4 | What was the business impact? | The pack was late. No wrong number was published, and no data was lost. |
| 5 | How was the affected data recovered? | One privilege was restored through an approved change. The run continued with the failed stage only. |
| 6 | What evidence confirms successful recovery? | The published pack has the reference name (`f3-pack.json`), the extract ran once (`f3-resume.json`), and nothing forbidden is granted (`f3-access-restored.json`). |
| 7 | What controls will prevent recurrence? | An access check against a reviewed list runs before the job and in every access review. It found the broken state before a stage started (`f3-access-broken.json`). |

**Production lesson.** Recovery must preserve least-privilege access. Granting administrator privileges is not an acceptable solution.

## F4: cross-environment deployment contamination

### F4 diagnosis

The table history decides. In prod the newest write is from 30 March, 06:06 UTC. Three dev tables have a write by `run-0406`, with the prod identity:

| Dev table | Version | Rows | Later valid work? |
|---|---|---|---|
| `gold.clinic_week` | 58 | 4 | No |
| `gold.weekly_summary` | 57 | 140 | No |
| `silver.appointments` | 81 | 171 | Yes: version 82 by `dev-arun` |

Follow the value. The bundle file says `healix_prod` for the target `prod`, so the review of that file found nothing. The runner has `BUNDLE_VAR_catalog=healix_dev` in its environment, and an environment variable comes before the value of the target. The rendered job has `healix_dev`.

**Root cause:** an environment variable left on the release runner replaced the catalog of the prod target. The prod identity was allowed to write to dev, and nothing compared the rendered job with its target.

*Ruled out:* a person who ran the job against dev, because the identity is the job's own and the run belongs to the release pipeline.

### F4 containment

Pause the prod job. Remove the prod identity's write access to dev. Save the histories, the rendered job and the access log. Stop dev users from reading the three tables. Do not delete anything yet.

### F4 recovery

1. Remove the variable from the runner, deploy again through review, and check the rendered job.
2. Replay the week into prod.
3. Restore `gold.clinic_week` and `gold.weekly_summary` in dev to the versions 57 and 56.
4. Do not simply restore `silver.appointments`: version 82 is valid work. Delete exactly the 171 rows of `run-0406`, or restore version 80 and apply the 12 rows of `dev-240` again.
5. Tell the owner of the data about the readers: `dev-arun` read `gold.clinic_week` and `silver.appointments` after the write, and `contractor-07` read `silver.appointments`. `dev-mei` read before the write and is not affected.

### F4 reconciliation

Prod has `pack-1530d1fc922d` with 170 appointments. A second replay adds no pack. Dev has no row of `run-0406`, and the work of `dev-240` is still there: 60 + 12 = 72 rows in `silver.appointments`.

### F4 prevention and negative test

Two controls. The deployment compares the target with every catalog in the rendered job, and stops on a difference. The prod identity has no write access to dev, so a wrong deployment fails instead of succeeding. *Negative test:* the wrong pair is refused before anything is written.

### F4 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The Monday run wrote the weekly results into the development environment. The production pack stayed at last week's state. |
| 2 | How was it detected? | The clinics saw the old pack, and a developer noticed unusual data. The run itself was green. |
| 3 | What was the root cause? | A variable that was left on the release runner replaced the production catalog. The job's identity was allowed to write to development. |
| 4 | What was the business impact? | The clinics started the week with an old pack. Two people with development access read patient-level data that they should not have seen. |
| 5 | How was the affected data recovered? | The deployment was corrected, the week was replayed into production, and exactly the misplaced data was removed from development. |
| 6 | What evidence confirms successful recovery? | The production pack has the reference name (`f4-pack.json`), and development has only its own files (`f4-dev-clean.json`). |
| 7 | What controls will prevent recurrence? | A deployment check compares target and catalogs, and the production identity cannot write to development. The wrong pair was refused (`f4-negative-error.json`). |

**Production lesson.** A successful pipeline execution does not necessarily mean a successful business outcome.

## F5: late-arriving events and published report correction

### F5 diagnosis

Rebuild the report from the events that arrived up to 06:00 UTC on 6 April. The result is 5, 2, 5 and 4: exactly the published numbers. So the code did what it should. The report was right about what was known, and it was incomplete about the week.

| Group | Events | How to recognize it |
|---|---|---|
| Late, inside the 24-hour delay | E220, E221, E223 | The event time is not older than the watermark at arrival |
| Late, beyond the delay | E224, E225, E226 | The event time is several days older |
| Late, but in the next week | E222 | The local date is 6 April |
| Delivered again | E210, E225 | The same ID a second time |

**Root cause:** six check-ins of the week arrived after the cut-off, three of them days late, and there was no rule for a correction. The watermark was not the cause and could not have been the cure.

*Ruled out:* a fault in the counting code, because the rebuilt numbers equal the published ones.

### F5 containment

Mark the report as preliminary, and tell its three groups of readers that a correction is coming. Do not send a number before it is reconciled.

### F5 recovery

1. Select the events of the week by ID, from the whole landing area and not from the stream's state.
2. Count each `event_id` once.
3. Write version 2 beside version 1, with the reason, the number of late events and the readers to inform.

```sql
SELECT facility_code, count(DISTINCT event_id) AS attended
FROM events
WHERE event_type = 'check_in' AND local_date BETWEEN '2026-03-30' AND '2026-04-05'
GROUP BY facility_code
```

### F5 reconciliation

| Clinic | Version 1 | Late events | Version 2 | Every line counted |
|---|---|---|---|---|
| HX-BLK | 5 | E223 | 6 | 6 |
| HX-BNE | 2 | E224, E225 | 4 | 5 |
| HX-CBD | 5 | E220, E226 | 7 | 8 |
| HX-PAR | 4 | E221 | 5 | 5 |
| Total | 16 | 6 | 22 | 24 |

The last column shows the second trap: two repeated deliveries would make the correction too high. A repeated backfill gives the same 22.

### F5 prevention and negative test

A policy and a check. Version 1 is preliminary; for seven days a daily check compares the published version with all events that have arrived; a difference creates a new version and a message. *Negative test:* the check finds 6 missing check-ins in version 1.

### F5 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The attendance report of 6 April had 16 check-ins. The right number for the week is 22. |
| 2 | How was it detected? | The Brisbane clinic compared the report with its own list. No alert existed. |
| 3 | What was the root cause? | Six check-ins arrived after the cut-off, and nobody had decided how a published report is corrected. |
| 4 | What was the business impact? | Three groups of readers had an incomplete number for part of the day. Brisbane showed half of its real attendance. |
| 5 | How was the affected data recovered? | The missing events were added by their ID, and version 2 was published beside version 1. |
| 6 | What evidence confirms successful recovery? | Every event of the week is counted once, for all four clinics, and a repeat changes nothing (`f5-recover.json`). |
| 7 | What controls will prevent recurrence? | A completeness check compares each published version with the events, and a written policy says when a correction is sent. The check found version 1 (`f5-negative-error.json`). |

**Production lesson.** Watermarking manages streaming state and late-data processing; it is not a substitute for a business-level reconciliation policy.

## F6: checkpoint loss and controlled stream recovery

### F6 diagnosis

The commits show batches 0, 1 and 2, with 12 rows from `events-01` to `events-03`. The first listing shows an offset for batch 3 but no commit: batch 3 was planned and not finished. The second listing is empty. The operations log has the reason: at 04:00:02 UTC a storage lifecycle job deleted everything under `checkpoints/`, with a limit of 0 days.

**Root cause:** a storage cleanup rule covered the checkpoint folder.

| Restart | Result | Fault |
|---|---|---|
| Delete, restart, append | 32 rows: 12 old and 20 read again | 13 rows too many |
| Start at new files only | 12 rows | 7 distinct events of `events-04` and `events-05` are lost |
| New checkpoint, read everything, insert by ID | 19 rows | None |

`events-05.json` also contains `E303` again. So even an append that skips the first three files would store one event twice.

*Ruled out:* a damaged source. All five files are present and readable.

### F6 containment

Stop the stream and its automatic restart. Switch off the lifecycle rule for this path, or it will delete the new checkpoint as well. Save the listings, and note the table's version.

### F6 recovery

1. Run the simple restart on a copy of the table with a separate checkpoint, count, and delete the copy.
2. Start the real stream with a new checkpoint folder and a sink that inserts only unknown event IDs. Let it read all files.
3. Deliver `events-06.json`, and let the stream continue with the same new checkpoint.

```python
def insert_new_events(batch, batch_id):
    batch.dropDuplicates(["event_id"]).createOrReplaceTempView("new_events")
    batch.sparkSession.sql("""
        MERGE INTO events AS t USING new_events AS s ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
    """)
```

The recovery needs no table reset, because the sink recognizes the 12 rows that it already has.

### F6 reconciliation

The source has 20 lines and 19 distinct events, and the table has the same 19 IDs. After `events-06.json`, which repeats E312, it has 22. One more run without new files reads 0 rows.

### F6 prevention and negative test

Three layers: the storage rule excludes checkpoints, the sink is idempotent, and a start is refused when the table has rows and the checkpoint is missing. *Negative test:* with an empty checkpoint folder the stream answers REFUSED, and the table does not change. The runbook line becomes: "Stop. Find out why the checkpoint is gone. Compare source and table. Restart only with the merge sink and a new checkpoint."

### F6 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The events stream lost its memory of what it had already processed, and it stopped. |
| 2 | How was it detected? | The stream stopped at 04:00 UTC with an error about its checkpoint. |
| 3 | What was the root cause? | A storage cleanup rule deleted the checkpoint folder. |
| 4 | What was the business impact? | New check-ins were missing from the table until the recovery. No wrong number was published. The step in the runbook would have stored 13 rows too many. |
| 5 | How was the affected data recovered? | The stream started with a new checkpoint, read all source files, and stored only events that it did not have. |
| 6 | What evidence confirms successful recovery? | 19 events in the source, 19 in the table, each once; 22 after the next file (`f6-recover.json`, `f6-continue.json`). |
| 7 | What controls will prevent recurrence? | Checkpoints are excluded from the cleanup, and a stream without a checkpoint does not start when its table has rows (`f6-negative-error.json`). |

**Production lesson.** Deleting a checkpoint and restarting a stream does not, by itself, guarantee duplicate-free recovery. Reliable recovery depends on replayable sources and suitable sink behavior.

## F7: concurrent execution and inconsistent outputs

### F7 diagnosis

Put the writes in order:

| Time (UTC) | Run | Input version | Table | Ledger |
|---|---|---|---|---|
| 05:23 | R-0500 | 41 | 107 | |
| 07:19 | R-0700 | 42 | 110 | + 110 |
| 07:24 | R-0600 | 41 | 107 | + 107 |

R-0600 started at 06:00 with input version 41 and needed 85 minutes. R-0700 started at 07:00 with version 42 and needed 20. They shared the 20 minutes from 07:00 to 07:20. The slow run ended last and replaced the newer result with an older one. The ledger appends, so it has both lines and a sum of 217.

**Root cause:** the job allowed four runs at a time, and the write did not compare input versions. The slow run only made the fault visible.

*Ruled out:* a change in the source, because version 42 still gives 110.

### F7 containment

Pause the schedule. Otherwise the next slow run repeats the fault. Mark the attendance table as not for use.

### F7 recovery

1. Take version 42 as authoritative: it is the newest complete input.
2. Set the limit to one run at a time.
3. Run the week once from version 42. It replaces the partition and writes one ledger line for the partition instead of adding another.
4. Start the schedule again.

### F7 reconciliation

Table: 28 + 29 + 29 + 24 = 110. Ledger: one line with 110. Table and ledger agree, and both have input version 42. The same run again changes nothing.

### F7 prevention and negative test

Layer 1: at most one run at a time. Layer 2: a run may not replace a result that was made from a newer input. Layer 1 fails when the same script is started by another job or by hand; layer 2 does not. *Negative test:* a second start does not run beside the first, and a late run with version 41 is refused while the table keeps 110.

### F7 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The hourly attendance table fell from 110 to 107, and its ledger added two results for the same week. |
| 2 | How was it detected? | A reader noticed that the number had gone back. All runs were green. |
| 3 | What was the root cause? | Two runs worked on the same week at the same time. The slower one used older data and wrote last. |
| 4 | What was the business impact? | For the time between 07:25 UTC and the recovery the table was three appointments too low, and the ledger was almost twice too high. |
| 5 | How was the affected data recovered? | The week was calculated once from the newest input, and the double ledger lines were replaced by one. |
| 6 | What evidence confirms successful recovery? | Table and ledger both show 110 from input version 42 (`f7-recover.json`). |
| 7 | What controls will prevent recurrence? | Only one run at a time is allowed, and an older input cannot replace a newer one. Both controls stopped the failure in a test (`f7-negative-overlap.json`, `f7-negative.json`). |

**Production lesson.** Scheduling a pipeline does not guarantee execution isolation.

## F8: partial writes and orphaned staging data

### F8 diagnosis

The first try, `run-022`, wrote 2 of 4 parts and lost its worker. The second try, `run-023`, wrote its own 170 rows in two parts. Then it read everything that was written to the folder since midnight: its 170 rows and the 86 rows of the dead run. That makes 256, and the check for 170 refused the publication.

Give every file its owner:

| Group | Run | Files | Rows | Evidence |
|---|---|---|---|---|
| Committed | run-021 | 2 | 165 | Succeeded and published on 30 March |
| Live | cdc-118 | 2 | 14 | Running, heartbeat at 07:09:30 UTC |
| Orphaned | run-022, run-023 | 4 | 256 | Failed, not published |

**Root cause:** all runs share one staging folder, and a run reads by time and not by its own token. The lost worker was only the trigger.

*Ruled out:* a wrong input for the second try. Its own two files have exactly 170 rows.

### F8 containment

Stop further tries. Do not empty the folder: `cdc-118` is working in the same staging area. The row check has already protected the published pack.

### F8 recovery

1. Write the list of the four orphaned files, and let a second person read it.
2. Check the heartbeat of the live run again just before the removal.
3. Remove exactly the four files.
4. Publish with a run that writes to `run_id=<its own ID>`, reads only that folder, checks for 170 rows, and commits once.

### F8 reconciliation

170 rows are published, and a second publication has the same SHA-256. The four files of `run-021` and `cdc-118` have the same hashes as before.

### F8 prevention and negative test

Each run has its own folder and its own token, and it removes that folder at the end. A cleanup job removes folders only when the registry says that the run has failed or its heartbeat is old. *Negative test:* a new file of a dead run lies in the shared folder, and the output still has 170 rows.

### F8 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The weekly pack was late, because a failed run left files that the next run read by mistake. |
| 2 | How was it detected? | The first run failed when it lost a worker. The second was stopped by its own row check. |
| 3 | What was the root cause? | All runs used one shared staging folder, and a run did not limit itself to its own files. |
| 4 | What was the business impact? | The pack was late. No wrong pack was published. A quick cleanup would have destroyed the work of another job. |
| 5 | How was the affected data recovered? | Four files of the dead runs were removed from a reviewed list, and the pack was published once. |
| 6 | What evidence confirms successful recovery? | 170 rows, equal hashes for two publications, and unchanged files of the other jobs (`f8-recover.json`). |
| 7 | What controls will prevent recurrence? | Every run has its own folder and reads only that folder. A new leftover file did not reach the output (`f8-negative.json`). |

**Production lesson.** Recovery requires understanding pipeline state, not simply deleting files and restarting.

## F9: silent data quality failure (capstone)

### F9 diagnosis

The front desk disagrees with the report in two clinics only:

| Clinic | Report: scheduled / attended | Front desk | Missing |
|---|---|---|---|
| HX-BLK | 42 / 28 | 42 / 28 | 0 / 0 |
| HX-BNE | 19 / 13 | 43 / 29 | 24 / 16 |
| HX-CBD | 43 / 29 | 43 / 29 | 0 / 0 |
| HX-PAR | 18 / 12 | 42 / 24 | 24 / 12 |

Count at each step: 174 rows are read, and 122 are left after the filter. The release wanted to remove test rows, and there are 4 of them. So 48 valid rows disappear as well. All 48 have no value in `record_type`.

**Root cause:** the condition `record_type <> 'test'` is unknown for a null, and `WHERE` keeps only rows for which it is true. The software of two clinics does not fill the new column. The release was tested with data that had a value in every row.

*Ruled out:* missing input, because the 48 rows are in `appointments.csv`.

### F9 containment

Withdraw the report, and say which clinics are affected. Stop the publication of the next one. Keep the wrong output as evidence.

### F9 recovery

Correct the condition, so that it says what was meant: exclude test rows, and keep everything else.

```sql
WHERE NOT (record_type <=> 'test')
```

The operator `<=>` treats a null as an ordinary value, so the comparison is always true or false. `COALESCE(record_type, 'patient') <> 'test'` gives the same rows, but it also states that an empty value means a patient. That is a decision for the owner of the data.

Do not remove the whole filter. The four test rows would then be counted, and the report would be wrong in the other direction.

### F9 reconciliation

The corrected report has 170 scheduled and 110 attended appointments, instead of 122 and 82. All four clinics equal the front desk. The four test rows stay out. A second run gives an identical report.

### F9 prevention and negative test

A gate compares each clinic with the front desk before the publication, and a second rule limits the share of rows that a filter may remove. The contract gets a rule for an empty `record_type`. *Negative test:* the original statement fails the gate for HX-BNE and HX-PAR, and the published report does not change. Look for the same weakness in every `<>`, `NOT IN` and `CASE` on a column that can be null.

### F9 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The report of 6 April left out 48 real appointments of two clinics. It showed 82 attended appointments instead of 110. |
| 2 | How was it detected? | Two clinic managers compared it with their own lists. The run was green, with no error and no warning. |
| 3 | What was the root cause? | A new filter for test records also removed rows without a record type. Two clinics do not fill that field. |
| 4 | What was the business impact? | Managers of Brisbane and Parramatta had numbers that were about half of the real ones. Any staffing decision made with them needs a second look. |
| 5 | How was the affected data recovered? | The filter was corrected, and the report was rebuilt and published again. |
| 6 | What evidence confirms successful recovery? | All four clinics equal the front desk's own count (`f9-recover.json`). |
| 7 | What controls will prevent recurrence? | A quality gate compares every report with the front desk before it is published. It stopped the faulty version (`f9-negative-error.json`). |

**Production lesson.** A green pipeline is not necessarily a correct pipeline.

## F10: Spark resource exhaustion and data skew (capstone)

### F10 diagnosis

Both weeks have 1,000,000 pings and 40 devices. The total did not grow. The distribution did:

| Metric | Week 1 | Week 2 |
|---|---|---|
| Rows of the largest device | 25,000 | 805,000 (`K-017`) |
| Its share | 2.5% | 80.5% |
| Rows of every other device | 25,000 | 5,000 |

The join sends all rows of one device to one partition. So one task gets at least 805,000 rows and works alone, while the other tasks end early. If that partition does not fit into memory, it spills to disk or fails.

**Root cause:** data skew. One kiosk sends 161 times as many pings as each of the others, and the join is partitioned by the device.

*Ruled out:* data growth, because the number of rows is equal. A larger cluster would add cores that have nothing to do.

A second question goes to the owner of the kiosks: is `K-017` busy or broken? The answer may change the source. It must not change the count in this report without a decision.

### F10 containment

Give the job a time limit and an alert, so that it does not delay the jobs after it. Tell the readers that the report may be late. Do not filter the device.

### F10 recovery

Change one thing at a time.

1. **Broadcast** the 40 kiosks. The large side is not shuffled for the join, so the skew has no effect there. This is the simplest answer for this table.
2. **Salt** the key when the other side is too large for a broadcast. The fixture files store one row per device with a `pings` count, so first expand each device row into one row per ping, which gives the column `ping_no` used below (`counts.select("device_id", F.explode(F.sequence(F.lit(1), F.col("pings"))).alias("ping_no"))` in `infra/b2-ch30/incidents_ops.py`). With 16 salts, `K-017` has at most 50,313 rows for each salt, and each kiosk row is repeated 16 times.
3. **Aggregate first:** count for each device, and join 40 rows with 40 rows.

```python
salted = pings.withColumn("salt", F.pmod("ping_no", F.lit(16)))
copies = kiosks.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(15))))
result = salted.join(copies, ["device_id", "salt"]).groupBy("facility_code").count()
```

Record the plan, the largest partition, the shuffle and the time before and after each change. This book gives no times, because it has not run the job.

### F10 reconciliation

| Clinic | Before | After: must be equal |
|---|---|---|
| HX-BLK | 50,000 | 50,000 |
| HX-BNE | 850,000 | 850,000 |
| HX-CBD | 50,000 | 50,000 |
| HX-PAR | 50,000 | 50,000 |

The platform lab also requires that the largest partition falls from at least 805,000 rows to fewer than 300,000. Several salts can still meet in one partition, so the limit is higher than 50,313.

### F10 prevention and negative test

A small query looks at the share of the largest key before the join. Above 20% the job stops or takes the salted path, and it tells the owner which device it is. *Negative test:* week 1 passes with 2.5%, and week 2 is stopped with 80.5%.

### F10 post-incident report

| # | Question | Answer |
|---|---|---|
| 1 | What happened? | The ping report took longer every week and was in danger of being late. |
| 2 | How was it detected? | The duration of the job rose. No run had failed yet. |
| 3 | What was the root cause? | One kiosk sends four fifths of all pings, and the job gave all of them to one task. |
| 4 | What was the business impact? | The report was at risk of being late. Its numbers were right. |
| 5 | How was the affected data recovered? | No data had to be recovered. The join was changed, so that the work is divided or the shuffle is avoided. |
| 6 | What evidence confirms successful recovery? | The totals of all four clinics are identical before and after, and the largest partition is below its limit (`f10-recover.json`). Times come from the reader's own runs. |
| 7 | What controls will prevent recurrence? | A check of the largest key runs before the join. It stopped the skewed week (`f10-negative-error.json`). |

**Production lesson.** Inspect metrics and query plans, identify skew, optimize, and prove improved performance with unchanged business results.

## The controls in one table

The last page of the final defense can look like this:

| Incident | Control | Where it runs | Tested with |
|---|---|---|---|
| F1 | Contract check for the whole delivery | Before the first write | The original delivery |
| F2 | Event ID, sequence and contradiction rules | In the apply step | A contradictory batch |
| F3 | Required access compared with effective grants | Before the first stage | The broken grants |
| F4 | Target compared with every catalog | In the deployment and in the job | The wrong pair |
| F5 | Published version compared with all events | Daily, for seven days | Version 1 |
| F6 | No start without a checkpoint when the table has rows | At the start of the stream | A missing checkpoint |
| F7 | One run at a time, and an input version check | In the scheduler and in the write | Two starts, and a late run |
| F8 | A folder and a token for each run | In staging and in the cleanup | A new leftover file |
| F9 | Reconciliation with the front desk | Before the publication | The original statement |
| F10 | Share of the largest key | Before the join | The skewed week |

**What these controls do not cover.** They do not find a wrong number that both the pipeline and the front desk report. They do not find an identity that has the right privileges and is used by the wrong person. And they do not replace the person who asks whether a number makes sense.

## Complete derived values for F1 to F10

Each value was computed twice, once in plain Python and once in SQLite, and the two agree. The scripts are in `fixtures/derivations/`.

| Expected value | Value (A and B agree) |
|---|---|
| F1 part-1: header equals the contract | `true` |
| F1 part-2: contract columns that are missing | `["status"]` |
| F1 part-2: columns that the contract does not have | `["appointment_status","booking_channel"]` |
| F1 part-2: rows / rows whose sequence is not a whole number | `[17,17]` |
| F1 recovery: rows from part-1 / mapped from part-2 / held in quarantine | `[17,15,2]` |
| F1 rows in quarantine | `["A34-0040","A34-0043"]` |
| F1 recovered extract: SHA-256 | `"4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"` |
| F1 recovered extract equals the reference extract of Book 1 | `true` |
| F1 week: scheduled / attended after the failed night | `[170,102]` |
| F1 week: scheduled / attended with two rows in quarantine | `[170,109]` |
| F1 week: scheduled / attended after the resend | `[170,110]` |
| F2 events delivered / distinct event_id | `[13,10]` |
| F2 event_id delivered more than once | `["C-9001","C-9002","C-9003"]` |
| F2 changes that arrived after a newer one | `["C-9004","C-9006","C-9008"]` |
| F2 appointments with more than one genuine change | `["A12-002","A12-003","A12-005","A12-013"]` |
| F2 table when changes are applied in arrival order | `[["A12-001","booked"],["A12-002","attended"],["A12-003","attended"],["A12-004","booked"],["A12-005","rescheduled"],["A12-006","booked"],["A12-013","booked"],["A12-014","booked"]]` |
| F2 table after the ordered apply: id, clinic, status, last sequence, deleted | `[["A12-001","HX-BLK","booked",201,false],["A12-002","HX-CBD","attended",215,false],["A12-003","HX-PAR","booked",221,true],["A12-004","HX-BNE","booked",195,false],["A12-005","HX-BNE","cancelled",219,false],["A12-006","HX-CBD","attended",230,false],["A12-013","HX-BLK","attended",224,false],["A12-014","HX-PAR","booked",226,false]]` |
| F2 replay of the same batch changes nothing | `true` |
| F2 contradiction file: one sequence with two different contents | `true` |
| F3 required but not granted | `[["healix_prod.gold.files","WRITE VOLUME"]]` |
| F3 forbidden privileges that the identity holds | `[]` |
| F3 completed stages / failed stage | `[["sign-in","extract","silver"],["publish"]]` |
| F3 change that touched the identity | `[["SEC-118","REVOKE","WRITE VOLUME"]]` |
| F4 catalog in the prod target / catalog after the runner's environment | `["healix_prod","healix_dev"]` |
| F4 dev tables written by the prod identity: table, version, rows | `[["healix_dev.gold.clinic_week",58,4],["healix_dev.gold.weekly_summary",57,140],["healix_dev.silver.appointments",81,171]]` |
| F4 newest prod write | `"2026-03-30T06:06:00Z"` |
| F4 dev tables with later valid writes (no plain restore) | `["healix_dev.silver.appointments"]` |
| F4 people who read contaminated dev tables | `["contractor-07","dev-arun"]` |
| F5 late events of the week inside the watermark delay | `["E220","E221","E223"]` |
| F5 late events of the week beyond the watermark delay | `["E224","E225","E226"]` |
| F5 late events outside the reported week | `["E222"]` |
| F5 events delivered twice | `["E210","E225"]` |
| F5 attended as published | `[["HX-BLK",5],["HX-BNE",2],["HX-CBD",5],["HX-PAR",4]]` |
| F5 published report equals the events known at the cut-off | `true` |
| F5 attended, corrected | `[["HX-BLK",6],["HX-BNE",4],["HX-CBD",7],["HX-PAR",5]]` |
| F5 attended if every delivered line were counted | `[["HX-BLK",6],["HX-BNE",5],["HX-CBD",8],["HX-PAR",5]]` |
| F6 last committed batch / rows committed | `[2,12]` |
| F6 landing files with no row in the table | `["events-04.json","events-05.json"]` |
| F6 landing: lines / distinct events | `[20,19]` |
| F6 rows after a fresh start with a plain append | `32` |
| F6 events lost if the stream starts only at new files | `7` |
| F6 rows after the recovery | `19` |
| F6 rows after events-06.json | `22` |
| F7 overlapping runs and shared minutes | `[["R-0600","R-0700",20]]` |
| F7 last writer / its input version / newest input version | `["R-0600",41,42]` |
| F7 attended in the table now / with the newest input | `[107,110]` |
| F7 ledger: rows / sum for one partition | `[2,217]` |
| F8 staging files by state: runs, files, rows | `[["committed",["run-021"],2,165],["live",["cdc-118"],2,14],["orphaned",["run-022","run-023"],4,256]]` |
| F8 rows of run-022 / run-023 / read by run-023 | `[86,170,256]` |
| F9 rows read / without a record type / test rows | `[174,48,4]` |
| F9 report as published: clinic, scheduled, attended | `[["HX-BLK",42,28],["HX-BNE",19,13],["HX-CBD",43,29],["HX-PAR",18,12]]` |
| F9 report after recovery | `[["HX-BLK",42,28],["HX-BNE",43,29],["HX-CBD",43,29],["HX-PAR",42,24]]` |
| F9 totals published / recovered: scheduled, attended | `[[122,82],[170,110]]` |
| F9 recovered report equals the front-desk totals | `true` |
| F10 week 1: pings / largest device / its share in percent | `[1000000,25000,2.5]` |
| F10 week 1: pings for each clinic | `[["HX-BLK",250000],["HX-BNE",250000],["HX-CBD",250000],["HX-PAR",250000]]` |
| F10 week 2: pings / largest device / its share in percent | `[1000000,805000,80.5]` |
| F10 week 2: pings for each clinic | `[["HX-BLK",50000],["HX-BNE",850000],["HX-CBD",50000],["HX-PAR",50000]]` |
| F10 week 2: rows for each salt of the largest device, 16 salts, at most | `50313` |
| Early pack of the platform lab b2-ch29, without the extract of 5 April: name, attended | `["pack-db87dae171f9", 98]` |
| Full pack: name, attended | `["pack-1530d1fc922d", 110]` |
