# Defence of the weekly pack for 30 March to 5 April 2026

## The answer

The week is Monday 30 March to Sunday 5 April 2026, and the pack is `pack-1530d1fc922d`. In that week the four clinics had 170 appointments: 110 attended, 26 did not attend, 14 were cancelled, 15 were rescheduled and 5 have no outcome yet. HX-BLK's did-not-attend rate is 17.6, HX-BNE's 19.4, HX-CBD's 19.4 and HX-PAR's 20.0, each one place after the decimal point and each computed as did not attend divided by attended plus did not attend.

## How I know the numbers are right

The extracts held 382 data lines, and every line is accounted for: 382 = 6 quarantined + 40 duplicates + 165 superseded + 170 appointments + 1 outside the week. The checks passed on the practice week: the three tables and the manifest have the agreed SHA-256 values, a second run printed UNCHANGED and wrote nothing, and nothing was written outside the output folder. The holdout week, which I did not tune the job on, gave the held values (H1), so the job is not shaped to one week. The zone probe (Z1) gave the right local date for six instants in October and December, which neither week contains, on both sides of the daylight saving change in Sydney and for Australia/Brisbane, which has no daylight saving.

## What the pack does not say

`booked` means the outcome is not recorded yet; it does not mean the patient attended. The rate leaves out cancelled, rescheduled and unrecorded appointments. The 6 quarantined lines are listed in the quarantine table and are not counted anywhere else in the clinic figures. Nothing here is about why a patient did or did not come, and nothing here is clinical.

## Where it would break

A clinic added to the lookup but missing from an extract appears with zeros; an extract line for a clinic not in the lookup is quarantined as `facility`. A new status is quarantined as `status`, not guessed. An extract that contradicts itself stops the job with CONTRACT FAILED and nothing is published. A week in October is handled by the named zones, which the probe checks; what no check here would catch is a clinic that moves to a different zone in the lookup while its old extracts still carry the old convention.

## What I would change next

I would add the holdout-style check for a third week that contains the October change itself, so that the zone conversion is judged on real extracts and not only on the six probe rows.
