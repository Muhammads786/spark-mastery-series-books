# b2-hx-ch22-ex02 — The managed identity granted at the wrong scope (independent break-fix)
## 1. Identity
b2-hx-ch22-ex02 · Book 2 Chapter 22 · Independent break-fix · Verification: Colab model: layout mapping in configuration and a role-assignment model checked by the policy model; platform lab on Azure (ADLS Gen2, and Fabric OneLake where available), pending real platform run.
## 2. Objective
A managed identity is granted at the wrong scope. Diagnose it from the assignments, their scopes and the decision log, narrow the scope, and prove Z2, Z3 and Z5.
## 3. Brief
A second partner runs on Microsoft Azure. It asks the same questions as the AWS partner: where would the data live, and who could read it? It also asks whether Microsoft Fabric's OneLake changes the answer. Ravi: "Same layout, same rules. The job uses a managed identity, not a secret. And show a denial."
## 4. Starter intent
Starter includes the faulty copy: ex02 assignment copy — A managed identity granted at the wrong scope. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A managed identity is granted at the wrong scope. Diagnose it from the assignments, their scopes and the decision log, narrow the scope, and prove Z2, Z3 and Z5.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch22-ex02, list the role assignments with principal, role and scope. Compare each scope with the intended scope. If an assignment is at a wider scope, list what that scope contains. If it contains resources the identity should not reach, such as prod, that is the cause. Check the decision log for allowed requests on those resources. The fix narrows the scope, and Z5 checks scope in future.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (Z0, Z1, Z2, Z3, Z4, Z5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: Z0 PASS; Z1 PASS; Z2 PASS; Z3 PASS; Z4 PASS; Z5 PASS; VERIFY OK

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
