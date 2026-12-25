# b2-hx-ch22-ex01 — Map storage and identities on Azure (guided)
## 1. Identity
b2-hx-ch22-ex01 · Book 2 Chapter 22 · Guided · Verification: Colab model: layout mapping in configuration and a role-assignment model checked by the policy model; platform lab on Azure (ADLS Gen2, and Fabric OneLake where available), pending real platform run.
## 2. Objective
Write azure_map.py, map zones to ADLS Gen2 and OneLake, write role assignments, decide requests, show a denial, run the secret scan and scope check, do Section 22.6, and write the Azure storage and identity note.
## 3. Brief
A second partner runs on Microsoft Azure. It asks the same questions as the AWS partner: where would the data live, and who could read it? It also asks whether Microsoft Fabric's OneLake changes the answer. Ravi: "Same layout, same rules. The job uses a managed identity, not a secret. And show a denial."
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch22/azure_map.py with map_zone(config, env, zone, target), load_assignments(path), decide(assignments, principal, action, resource) and scope_check(assignments, intended).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: Z0 Mapping valid: Every zone maps to an ADLS Gen2 path and a OneLake path; Z1 Layout kept: Zones stay separate, and landing is written only by ingestion; Z2 Least privilege: The managed identity has only the roles it needs, at the scopes it needs; Z3 Denial shown: A request outside the assignments is denied and recorded; Z4 No secrets: No client secret or key appears in code or configuration; Z5 Scope: No assignment is at a wider scope than intended
## 6. Acceptance
Completed module passes Z0, Z1, Z2, Z3, Z4, Z5; a rerun gives the same results; Section 22.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
Z0 PASS; Z1 PASS; Z2 PASS; Z3 PASS; Z4 PASS; Z5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (ADLS Gen2, OneLake and managed identity on Azure): a real lab on the author's registered accounts (Azure and Microsoft Fabric), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch22 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

Access model (v0.7): role assignments are scoped at container level or higher; path-level control inside a container uses ADLS Gen2 directory ACLs in directory-acls.json (normal and ex02). The prod job identity has Storage Blob Data Reader at the prod container scope, r-x on prod landing and prod bronze, and rwx on prod silver and prod gold, so deleting in prod landing is DENY. The ex02 fault is unchanged: the dev identity is granted at the prod storage account scope.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch22/access-requests.json` | 19 | 766 | `c13157f3a1269852df4d03557470d07dc0ca04e5225a7ee403d9ab277b21802a` |
| `b2-ch22/azure-mapping.json` | 34 | 800 | `5fc1ca288f060d1a1b952317f95648f0bbad764e0f1c0991e6d6e96e269431a6` |
| `b2-ch22/directory-acls.json` | 25 | 622 | `6abc9592cc050bf41b75d536b5a433434e4d8056170450f20e3881e0188cab51` |
| `b2-ch22/ex02/directory-acls.json` | 25 | 622 | `6abc9592cc050bf41b75d536b5a433434e4d8056170450f20e3881e0188cab51` |
| `b2-ch22/ex02/role-assignments.json` | 14 | 491 | `aadef5c2e84d87d748471bf3c00d06c4852f3ddb1225647df375ea1459ad828a` |
| `b2-ch22/role-assignments.json` | 14 | 522 | `1a82ae803d22fa298e8299fce4bd112660a4ba0a28295ab837b9ce5c7edf09aa` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| ADLS zone paths (container-relative) dev / prod | `{"dev": {"bronze": "dev/bronze/", "gold": "dev/gold/", "landing": "dev/landing/", "silver": "dev/silver/"}, "prod": {"bronze": "prod/bronze/", "gold": "prod/gold/", "landing": "prod/landing/", "silver": "prod/silver/"}}` |
| OneLake zone paths | `{"bronze": "healix.Lakehouse/Files/bronze/", "gold": "healix.Lakehouse/Files/gold/", "landing": "healix.Lakehouse/Files/landing/", "silver": "healix.Lakehouse/Files/silver/"}` |
| normal: mi-healix-weekly-prod read lake/prod/bronze/ | `"ALLOW"` |
| normal: mi-healix-weekly-dev read lake/prod/bronze/ | `"DENY"` |
| normal: mi-healix-weekly-prod delete lake/prod/landing/ | `"DENY"` |
| normal: role assignment scopes below container level | `[]` |
| ex02: mi-healix-weekly-prod read lake/prod/bronze/ | `"ALLOW"` |
| ex02: mi-healix-weekly-dev read lake/prod/bronze/ | `"ALLOW"` |
| ex02: mi-healix-weekly-prod delete lake/prod/landing/ | `"DENY"` |
| ex02: role assignment scopes below container level | `[]` |
| normal: directory ACLs (path, permissions) for mi-healix-weekly-prod | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` |
| ex02: directory ACLs (path, permissions) for mi-healix-weekly-prod | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` |

Pending (not fixed values):

- actual Azure RBAC and ACL enforcement and error texts — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
