# Book 2 draft v0.9 — fixtures and derivations (Chapters 1–30)

22 December 2026 (Australia/Sydney). Carried forward from v0.6 and updated for v0.7. Each expected value was derived twice, (A) in plain Python and (B) in SQLite, and compared. This is deterministic data preparation. No Spark, notebook, Colab or build was run. Values that need Spark, Delta or platform semantics are marked pending with the reason.

Derivation scripts: `fixtures/derivations/derive_all.py` with `fixtures/derivations/dv1_base.py`; raw results: `fixtures/derivations/results.json`.

## Change in v0.7: Chapter 22 remodel

**Problem.** The v0.6 fixture gave the prod job identity role assignments scoped below the container, such as `.../containers/lake/prod/landing`. Azure RBAC role assignments for storage data cannot be scoped to a path inside a container; roles are assigned at subscription, resource group, storage account or container level (Microsoft, "Assign an Azure role for access to blob data", https://learn.microsoft.com/en-us/azure/storage/blobs/assign-azure-role-data-access, read 22 December 2026). The DENY decision was right, but the model was not valid on Azure.

**Remodel.** Role assignments are now at container scope or higher, and path-level control uses ADLS Gen2 directory ACLs:

- Normal: `mi-healix-weekly-prod` has Storage Blob Data Reader at the prod container scope. `mi-healix-weekly-dev` has Storage Blob Data Reader at the dev container scope (unchanged).
- ex02: `mi-healix-weekly-dev` has Storage Blob Data Contributor at the prod storage account scope (the fault, unchanged), and the prod identity is as in normal.
- New files `fixtures/b2-ch22/directory-acls.json` and `fixtures/b2-ch22/ex02/directory-acls.json`: access ACL entries for `mi-healix-weekly-prod` with r-x on `prod/landing` and `prod/bronze`, and rwx on `prod/silver` and `prod/gold`.

**Why Reader and not Contributor at container scope.** Role assignments are evaluated before ACLs, and an ACL cannot restrict access that a role assignment has already granted (Microsoft, "Access control model in Azure Data Lake Storage", https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control-model, read 22 December 2026). Storage Blob Data Contributor at the container would allow writing and deleting in every zone, including landing, whatever the ACLs say. Storage Blob Data Reader at the container allows reading but not writing or deleting, so the ACLs decide where the identity may write. The permissions on directories are Read, Write and Execute; creating or deleting child items in a directory needs Write and Execute on it (Microsoft, "Access control lists (ACLs) in Azure Data Lake Storage", https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control, read 22 December 2026).

**Decision model used by both derivations.** A request is ALLOW if a role assignment of the principal covers the resource and its role allows the action (Reader, Contributor or Owner for read; Contributor or Owner for write or delete), or else if an ACL entry of the principal on the directory, or a parent directory, gives the needed permissions (read and execute for read; write and execute for write or delete). Otherwise DENY. Traversal of parent directories is assumed to be allowed and is not modeled separately. Whether Azure enforces this is recorded by the real platform run.

**Results.** The prod identity deleting in prod landing is DENY in normal and in ex02, as decided in v0.6. All other Chapter 22 decisions are unchanged: prod reads prod bronze ALLOW; dev reads prod bronze DENY in normal and ALLOW in ex02. New checks: no role assignment scope lies below container level (none, in both files), and the directory ACL list.

## Other fixture changes in v0.7

- Chapter 16: `fixtures/b2-ch16/grants.tf` used an argument `object` in its `databricks_grant` blocks. The provider resource names the table with the argument `table` (Terraform Registry, "databricks_grant Resource", https://registry.terraform.io/providers/databricks/databricks/latest/docs/resources/grant, read 22 December 2026). The argument was renamed to `table` in all four blocks. The derived grants are unchanged.
- Chapter 25: `fixtures/b2-ch25/role-bindings.json` bound roles to zone prefixes such as `gs://healix-lake-prod/bronze/` without saying what resource that is. IAM roles on Cloud Storage can be granted at project, bucket or managed folder level, and access granted on a managed folder applies to objects whose names begin with the managed folder path (Google Cloud, "Managed folders", https://docs.cloud.google.com/storage/docs/managed-folders, read 22 December 2026). Each binding now records `"resource_kind": "managed folder"`, and the file notes that managed folders need uniform bucket-level access. The derived decisions are unchanged.

- Chapter 14: `fixtures/b2-ch14/databricks.yml` and `fixtures/b2-ch14/ex02/databricks.yml` set `catalog` and `lake_root` directly on the job `healix_weekly`. The bundle JSON schema lists the fields a job accepts, does not allow others, and does not include these two; job parameters are a list of entries with `name` and `default` (Databricks, bundle JSON schema, https://github.com/databricks/cli/blob/main/bundle/schema/jsonschema.json, read 22 December 2026). Both files now pass the two values as job parameters. Both derivations now read the parameter defaults; the expected values are unchanged. A static check against that schema reports the two unknown fields in the v0.6 files and no problem in the v0.7 files.

## Summary

| Item | Count |
|---|---|
| Fixture files recorded (including shared inputs and READMEs) | 126 |
| Chapter fixture folders | 30 |
| Derivations compared | 272 |
| Derivations where A and B agree | 272 |
| Derivations where A and B disagree | 0 |
| Items marked pending | 15 |

## Fixture records

### b2-ch01

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch01/README.md` | 1 | 275 | `8eaf83c732f26e52d05009011bb9d433d0a2000719a8dc171dc22bd8834e187d` |

### b2-ch02

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch02/ex02/README.md` | 1 | 128 | `516af92a16d6794a507157daec1149721ccc22d5c5319d0d8e9b91960c83d9aa` |
| `b2-ch02/ex02/job-config.json` | 5 | 109 | `0699a536a41899d766d980c732edda41eaf2340b2a642e72be1f7d01b4676785` |
| `b2-ch02/identities.json` | 39 | 598 | `3d9f9c3b66fff8e123572b3cf442424054e39fbd4c258d2a54aea5a280a62387` |
| `b2-ch02/requests-denied.json` | 24 | 476 | `1c709a27534d3b5b5e24ad62ef211150e3b7e314cf94827632213c709af61e06` |
| `b2-ch02/requests-normal.json` | 29 | 607 | `b080de53b64bd8b533d760af423c2dbad923d8ecac5fb775502424fa458ac5af` |
| `b2-ch02/resources.json` | 24 | 380 | `e424c893c4c1c6fefd2359abcd27c1f5e83f16cc3b7fdd5b42946fa8f0cd868f` |
| `b2-ch02/roles.json` | 89 | 1724 | `49847f49d4d03591bc3a49b124d30c51720203dbe99b5e7ecf46bb7844b974af` |

### b2-ch03

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch03/allow-list.json` | 7 | 112 | `04fb8353328034c51f9a19cea41a6cc07a5f3ed9d5e5bf3d0de3a1cbd0b55e64` |
| `b2-ch03/ex02/job-startup.json` | 11 | 189 | `e35d90be3f762fb65c8784f0c0cf791ba418d9cf86b4d7c9d25b843eeba4af1b` |
| `b2-ch03/job-dependencies.json` | 24 | 458 | `1920c8d2f022b4da59d626f304722fa71edfdf1643df1812d986606e88574281` |

### b2-ch04

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch04/ex02/environment.json` | 9 | 152 | `6c1e31c5600d0ef2c1420fe555e623f801497ea158426d35dccb20522164ba83` |
| `b2-ch04/pins.txt` | 2 | 34 | `ea10cc25c66ba0e562ae3b3b036960e1da61eaad28456954668d53f414ecc0ab` |

### b2-ch05

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch05/README.md` | 1 | 351 | `2e7d215853ba87a5f6d48bc5fbaec1dcfd8e8fbba5ca3f4c3c6b678e6adb2240` |

### b2-ch06

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch06/ex02/job-weekly-pack.json` | 36 | 589 | `f218257e2e03d92ccef42b8f416ec608c2143bf9dbe284488960af6a11068789` |
| `b2-ch06/job-weekly-pack.json` | 40 | 653 | `e44abee4ead0210394a1d50ee0d4070090aa88f4c565a77faee8ca87115e1ebc` |

### b2-ch07

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch07/ex02/cleanup-rules.json` | 7 | 107 | `7da255324bbd541dcb3d86528099b36134d489843ccdbac42efd50fefe62da22` |
| `b2-ch07/lab-resources.json` | 84 | 1610 | `565e817a370726c898131af9c90edf326ea5095c0042834d716f192925e8ff94` |

### b2-ch08

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch08/config/book1-laptop.toml` | 3 | 104 | `14942a2526135d47dbbf25e0d9bfed59830a0d3781b53b033d9bee93ceeca8f8` |
| `b2-ch08/config/dev.toml` | 6 | 185 | `174ef0c130408d8013434141958f5b330b92ab74653c3f26514a1d459aae8c9b` |
| `b2-ch08/config/prod.toml` | 6 | 186 | `51b02781586579d40512c82c266521dfe3e9328baae05d0091be04f6b557e13d` |
| `b2-ch08/ex02/config-dev.toml` | 7 | 224 | `1f6948987510f6378950515794b84eaac7cd5e1a57b5524ea1d51829bf38b95d` |

### b2-ch09

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch09/ex02/maintenance-settings.json` | 5 | 95 | `907dd7f1fc32c49e54d5dca0db829f088c37b961c77da0f54b21661ee0e1616a` |
| `b2-ch09/maintenance-settings.json` | 4 | 46 | `0910066a323d8ede52bea40d680daab1309ac1e004d8fde06033716407f9aa60` |
| `b2-ch09/nightly-loads.csv` | 168 | 4571 | `87041113a83a8707f98171d680ac68fa5ceeb3cd2ec74a063c293259803c069e` |

### b2-ch10

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch10/ex02/dev-job-config.json` | 5 | 91 | `cbd98aa7089c91e7faf294dbf0da226df6faafd34ada1a1bf9432ae7757aadb4` |
| `b2-ch10/grants-plan.json` | 59 | 1377 | `8c66ec51dce16a4654e5c97ed5fd029072c8b167c85ec40c4dcd4ae481db5bd5` |
| `b2-ch10/namespace-plan.json` | 60 | 1065 | `0eb70e19b88baa9b3674de28b6d3da8042a7bab3a717818bd400d27cfc2c329a` |
| `b2-ch10/requests.json` | 34 | 776 | `57d8373ac539f8617099ae3fd6b8990fd15955e70d9450b3eac8220623c94cd9` |

### b2-ch11

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch11/roles.json` | 42 | 692 | `ebebd603cd9036128c5b2f3d96753d4f348b93adf3cb06c961b577b114571d3b` |

### b2-ch12

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch12/changes-night-1.csv` | 4 | 162 | `5b801ddde8ad92a321989f044c8e144c37d9c33259d721b022f8583a0bbd61f4` |
| `b2-ch12/changes-night-2.csv` | 4 | 167 | `7ed2d0432efed4ff854ee564d590f84c4a4ad0042606b80c2cff7b8232fbf400` |
| `b2-ch12/changes-night-3.csv` | 4 | 165 | `044f7f81f971f0b61bf28eabb586387a5254530b08e4ab6a4ea30a57a26feee9` |
| `b2-ch12/ex02/apply-order.json` | 4 | 87 | `04542d9ca6959e84621989262c511fda7b82cd00626b017ef56822e243bf46ce` |
| `b2-ch12/initial-appointments.csv` | 12 | 352 | `ad57341ef53bed0ca89f367bb25e2a6b06abc29fcb1199592c9eebba2edee122` |

### b2-ch13

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch13/ex02/job-definition.json` | 29 | 422 | `2628a5672c826fd6c4e2861bf483fd2206f540632f7cf05aea20400219347f1a` |
| `b2-ch13/job-definition.json` | 34 | 489 | `2da708290c6d4d8bcf06980fd5d31e9c8d25e0154df419369b3d195d954d0bc2` |

### b2-ch14

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch14/databricks.yml` | 27 | 584 | `3ab5e956080b57d12504ef72b5d7ff75ad6dc6bf13327304c631f0dfc943b304` |
| `b2-ch14/ex02/databricks.yml` | 26 | 557 | `32a1cdf7001faaebe3a4e752194231aa94f14abc6f3f216b1362847c1d7944fa` |

### b2-ch15

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch15/ex02/workflow.yml` | 11 | 148 | `f68dfb4eef52f3cae86eea4a06f1ea7bd883bf5afb9383950ceb97386352c44f` |
| `b2-ch15/scenarios.json` | 28 | 502 | `48b5c0eecc13618064e721afd42285c276ed3c5c2edd9dab1cb5679b996ff62e` |
| `b2-ch15/workflow.yml` | 18 | 338 | `915511605bc540df29912f361854387ca4d3a6465697369db9b6db0f4ecc80a3` |

### b2-ch16

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch16/actual-state-export.csv` | 5 | 285 | `f113bfd452222e4175645d850557d856864a1407870524285aa60371485bdfe1` |
| `b2-ch16/grants.tf` | 20 | 563 | `3a3719ee9d92375b67aa0f4a3e593786a142f91dad2b14104f6d851f54ef161f` |
| `b2-ch16/intended-grants.csv` | 4 | 230 | `574eaf22a2a6b7227db079d1b1914e6ad753a0542371a4d9c01a1b5db5bdb299` |

### b2-ch17

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch17/events-batch-1.json` | 10 | 1407 | `a8267718b646112ba986c13f3748a4eeb7c61fbcd5394efcd8601cbd3200cdbb` |
| `b2-ch17/events-batch-2.json` | 10 | 1407 | `273e1ab0cf37bc37ac73b5f9174cc1bed02d86d3c5016c25a6e6b13641eb324e` |
| `b2-ch17/events-batch-3-redelivery.json` | 2 | 282 | `f9df8aed8600e5994958e03a907fcfc8b88d42abf75bf15ba9ebc4b549dc41c8` |
| `b2-ch17/ex02/checkpoint-paths.json` | 4 | 72 | `7bec28b8034fa02a6bd02207b112df79cea2284a2b65de90896f5a464aeb100c` |

### b2-ch18

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch18/ex02/freshness-check.json` | 4 | 76 | `174121fe7bdbb87443598c5f710e5a4b7657f3660e2cd91212d028e4998a75c9` |
| `b2-ch18/expected-schedule.csv` | 5 | 70 | `7f5a21a9fdbc900b11d14a433766ee0ab8018b1b6758a40d620ef8f46c1254da` |
| `b2-ch18/run-log.csv` | 5 | 312 | `a738f4027ef68098a4411184dcbbd5cbf3725cd0bcac255f466a01f238605727` |

### b2-ch19

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch19/access-requests.json` | 34 | 1028 | `52036b313a6a50c79d3321e94cf360ea9b3dd7f1498ea350d04ef750062d53ca` |
| `b2-ch19/aws-mapping.json` | 22 | 587 | `f72e8e912c1b51a2007bf82d3117d582214b2f6974cc868c0ee7ffba132947dc` |
| `b2-ch19/ex02/job-role-policy.json` | 38 | 730 | `c03fbc962cfe53c68a1c2e4952c83cf0dd370510f44ec7a93ca4f4a91cd35790` |
| `b2-ch19/job-role-policy.json` | 38 | 731 | `ffef3d31977984393defcb4d68c2b6eeab490a064db7fa15269949634d2bb7cb` |

### b2-ch20

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch20/catalog-mapping.csv` | 3 | 220 | `f57c4bfdd8342341caeb487fbc55c63a298538580ff38e88eb5875adc7a1614c` |
| `b2-ch20/ex02/glue-job-definition.json` | 11 | 344 | `67e2bbd522f3f7c02db3edb4b436381497e7d8f102aa02b605a30e32240f18c6` |
| `b2-ch20/glue-job-definition.json` | 11 | 316 | `b3d888cea9653d4cd2a04ca0eab0648fd25dde16286377a2609b36215484db72` |
| `b2-ch20/script-parameters.json` | 16 | 223 | `c9826a8959c1310ac519c19dbc75c46cb406225af8c44373fff8f95a7a1bb21f` |

### b2-ch21

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch21/ex02/report-reference.json` | 4 | 81 | `4b9ff61adb42afa41f29a1c317ade2737012dfa5836c3538e04669c6b81b6d2f` |
| `b2-ch21/reference-identity.json` | 5 | 134 | `d088fa2dbd691b6abddd3d9483afb6992ffcd2c11c53f3ec6e4f811b4b6279e8` |
| `b2-ch21/report-template.json` | 11 | 136 | `661a5c20c9caede9a500353b6907f6fd6d6121f65e9ad20af9ff50f7f0c6c903` |

### b2-ch22

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch22/access-requests.json` | 19 | 766 | `c13157f3a1269852df4d03557470d07dc0ca04e5225a7ee403d9ab277b21802a` |
| `b2-ch22/azure-mapping.json` | 34 | 800 | `5fc1ca288f060d1a1b952317f95648f0bbad764e0f1c0991e6d6e96e269431a6` |
| `b2-ch22/directory-acls.json` | 25 | 622 | `6abc9592cc050bf41b75d536b5a433434e4d8056170450f20e3881e0188cab51` |
| `b2-ch22/ex02/directory-acls.json` | 25 | 622 | `6abc9592cc050bf41b75d536b5a433434e4d8056170450f20e3881e0188cab51` |
| `b2-ch22/ex02/role-assignments.json` | 14 | 491 | `aadef5c2e84d87d748471bf3c00d06c4852f3ddb1225647df375ea1459ad828a` |
| `b2-ch22/role-assignments.json` | 14 | 522 | `1a82ae803d22fa298e8299fce4bd112660a4ba0a28295ab837b9ce5c7edf09aa` |

### b2-ch23

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch23/ex02/fabric-mapping.json` | 11 | 195 | `0fbc36659e063d17ad0b3f67b70224766fb8dbf6f54b7039f9e0b9dbdcdb30b7` |
| `b2-ch23/fabric-mapping.json` | 11 | 188 | `d66616b0f1f5db53a04cb6142a5b4610ad64b3a24b1d4e3df5c855cecc3cbd8e` |
| `b2-ch23/synapse-mapping.json` | 10 | 156 | `07b45208a4181596b9b573f711dce679572b5f4ac48bd3dcbd9b3a610aab88e9` |

### b2-ch24

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch24/ex02/note-facts.csv` | 2 | 114 | `4a21ce0a88bbf30b45dfc7bf8f40d208896b2e0ee6c3e7331462a3f1b2e4ad09` |
| `b2-ch24/note-facts.csv` | 2 | 146 | `466ec13a274c7c35acf98c4ab7dd8721ea43eb753ecaedcf64544d06d69d8be2` |
| `b2-ch24/report-template.json` | 11 | 136 | `661a5c20c9caede9a500353b6907f6fd6d6121f65e9ad20af9ff50f7f0c6c903` |
| `b2-ch24/source-list.csv` | 2 | 330 | `90f8d1c8ab2264c5eef64dab15a04f6e9ee74e8cd50ef93b4f53eb47b018fd89` |

### b2-ch25

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch25/access-requests.json` | 24 | 622 | `2ebb3a07d6c6667dd11235f0dffe09c585b13e695abf7c01742e1a22e7eb1fda` |
| `b2-ch25/ex02/repo/sa-key.json` | 5 | 113 | `6cd2d3443f785973f01644a0e55ac2aace89cf87961d3d9b1609b5611c2a761a` |
| `b2-ch25/gcp-mapping.json` | 22 | 587 | `f3db06f4433e28336825d3158f87c6f97b4357bd4712db362b5d764cffa5c33d` |
| `b2-ch25/repo/job-config.json` | 4 | 71 | `44a14b1db120a819e49a8671bb3ffb1cfca188ca2946af624bf3a75d5275a641` |
| `b2-ch25/role-bindings.json` | 24 | 890 | `6c744918c9ea57073d3eddbc2b154b7f20d0d5483fbbdff941f2577d2bb0358b` |

### b2-ch26

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch26/cluster-config.json` | 6 | 112 | `ad549e3c40709f1b4bf286f66bdc6fee00e927b353ba406dcc4636f25d68e763` |
| `b2-ch26/ex02/cluster-config.json` | 6 | 125 | `25ae50c74adbb3231440a18f180f1d5ef0bdfa46e18b9cd42b9b1ccd30cc4356` |
| `b2-ch26/serverless-config.json` | 5 | 88 | `0b3f28ef8617a50acfc75e33a70c5f36572d4b7c9ab7b835fb37c2d935c63efe` |

### b2-ch27

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch27/ex02/reconciliation.json` | 3 | 30 | `b53a37d6185c1b6bba57fc4fdef24867e119f9ee9e27e85c20cb50081680df2c` |
| `b2-ch27/pack.csv` | 4 | 105 | `7b18c53dfcddd837f0122e1ac1320a55a64cfcb2657f5abb71e3ff7b9e68b157` |
| `b2-ch27/warehouse-copy.csv` | 4 | 105 | `3ab544f5112b3a03743207899311b824ad16aa128c7c806860d5228fa908bf7d` |

### b2-ch28

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch28/ex02/outputs-edited.json` | 4 | 60 | `fe5e33e6c6018158b88f3cb1ce656fad8637e116747b2b1f19bb8c9e1d62cd83` |
| `b2-ch28/incident.json` | 11 | 237 | `a0122679da6a129a45538d8cfb5e91e1280638907f9e113c05e7ea7f6a384014` |
| `b2-ch28/record-template.json` | 13 | 163 | `23163dfa2704b9efb32628fb8439d07b9ddcf391594d463178c8167185d9fe27` |
| `b2-ch28/run-log.csv` | 4 | 149 | `72356eb80bc076d4ef31db332bb1745dd185d3697760492c963d67cc7359371d` |

### b2-ch29

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch29/F1-schema-change.csv` | 1 | 143 | `f7b0e8b0e4097a52ddce89a97fc2c53c48466671799b0b2a216dc331cd1aa8e3` |
| `b2-ch29/F2-cdc-duplicates.csv` | 3 | 134 | `c71a525efa2da4aecd3483af582120045e95fe875be7e697cfcab091c245f3ab` |
| `b2-ch29/F3-policy.json` | 21 | 370 | `99d994a531d9009817f713099120785f98cb50dd394e64e287fef089b380bb77` |
| `b2-ch29/F4-deployment.json` | 4 | 50 | `5dc94a07b841862294ac428473752827e35cb1050942fd9c542d22373bd87167` |
| `b2-ch29/expected-diagnoses.json` | 6 | 142 | `eb016366ef0af9cca7d6b0f6055016440eca809c3bbb08dc982f851e406723e3` |

### b2-ch30

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch30/F5-late-events.json` | 17 | 314 | `14cc0500bbda9d85fdda71180d575cbcbdbbf60481d19b4ce04919beb05c8465` |
| `b2-ch30/F6-checkpoint.json` | 4 | 63 | `dafc868f14ce1ffaa500e1b6781e03c10f880e52010a26042f131ecb103c6d9a` |
| `b2-ch30/F7-run-log.csv` | 3 | 157 | `fb9bf9a4a068bb284d2bd83fd5375a0d64e312dd30afde4a5c829e8985de14ad` |
| `b2-ch30/F8-staging-listing.txt` | 2 | 46 | `e88461fab5d66cf1152ff3f2ea3053d4b5ab4b43592cf57637a85d90792f546c` |
| `b2-ch30/expected-diagnoses.json` | 6 | 127 | `134389675a7b6321d0ebb2c074a61f0ebaa279ef903f8d63ee636835f98c4dd0` |

### inputs

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `inputs/ch31/healix-pipeline/README.md` | 39 | 2752 | `8de455d01a285eb4ac3e0795c665e2596f4b4dfb296e48efc070503ddda7a10d` |
| `inputs/ch31/healix-pipeline/conf/dev.toml` | 10 | 349 | `68df6a2e7cc7403a341f0dd08ab4060a3aabe002f53439326d64f21138f92920` |
| `inputs/ch31/healix-pipeline/conf/empty.toml` | 3 | 130 | `ee46898bafe059c8d10dc2214c3f6632615f7c506fc01973ffb3b4b1739a8821` |
| `inputs/ch31/healix-pipeline/conf/mutation.toml` | 12 | 472 | `ca6af910a450078ba74fca04ee25c9e5045d19bdd61288e6f7d6ea5599ac844b` |
| `inputs/ch31/healix-pipeline/conf/test.toml` | 12 | 467 | `659ce647c553757ff5c55cc44b0c7517d1f8577e2d7607dff3075848ec69a44c` |
| `inputs/ch31/healix-pipeline/pyproject.toml` | 18 | 376 | `c91dd1e6f9320ec818089f532a68bd77801730efe1525017af66e12f45fa283a` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/__init__.py` | 1 | 117 | `ce5a7fb6a5304a4c262956d1c52ba260fefeb81abce198946047249f07104974` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/__main__.py` | 2 | 62 | `a3af1e071618671fb984e962346737c765e995c84c99ed75d1735f7f4a39f7fd` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/cli.py` | 86 | 3681 | `1aa9accadfe143a6e60d18b0b1e777c100ce68a718723f7561ea72596fbf1d74` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/config.py` | 109 | 4608 | `452846cf65b99feb5963916627a75509c06685d0520208fa85da4250258795cc` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/contract.py` | 60 | 2634 | `d2873e40043d36ba2c139a59db4b60645e4ba485f68e829404b6489227b8f9bd` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/defaults.toml` | 7 | 260 | `351bfb9f4bdf827ac78c3733d7a393af5b99882a7b43a7c80f685fc396daaac6` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/jobs/__init__.py` | 0 | 0 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/jobs/hourly.py` | 31 | 1525 | `7d79065776119413eb37dbd0bbcc2a6978f9ef0156bada2b2d430f314c6aa705` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/manifest.py` | 24 | 1022 | `3f481f1d17e10b2eb566be735a5900b818f2ef114b3f31a9dbfc3c8cb35249af` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/transforms.py` | 24 | 1299 | `e180eb7acd14768c58a97a2ab69597ff9ff6eb67c68c160e3c39a4ff30d16d1a` |
| `inputs/ch34/extract-2026-03-29.csv` | 175 | 14296 | `ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd` |
| `inputs/ch34/extract-2026-03-30.csv` | 27 | 2356 | `c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7` |
| `inputs/ch34/extract-2026-03-31.csv` | 34 | 2964 | `4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340` |
| `inputs/ch34/extract-2026-04-01.csv` | 29 | 2530 | `93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513` |
| `inputs/ch34/extract-2026-04-02.csv` | 33 | 2880 | `0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4` |
| `inputs/ch34/extract-2026-04-03.csv` | 29 | 2513 | `5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147` |
| `inputs/ch34/extract-2026-04-04.csv` | 33 | 2873 | `6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c` |
| `inputs/ch34/extract-2026-04-05.csv` | 22 | 1940 | `608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22` |
| `inputs/ch34/facilities.csv` | 4 | 226 | `1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645` |

## Derivation results by chapter

### Chapter 1

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| input extract-2026-03-29.csv: data lines, bytes, sha256 | `[175, 14296, "ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd"]` | `[175, 14296, "ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd"]` | yes |
| input extract-2026-03-30.csv: data lines, bytes, sha256 | `[27, 2356, "c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7"]` | `[27, 2356, "c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7"]` | yes |
| input extract-2026-03-31.csv: data lines, bytes, sha256 | `[34, 2964, "4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"]` | `[34, 2964, "4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"]` | yes |
| input extract-2026-04-01.csv: data lines, bytes, sha256 | `[29, 2530, "93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513"]` | `[29, 2530, "93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513"]` | yes |
| input extract-2026-04-02.csv: data lines, bytes, sha256 | `[33, 2880, "0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4"]` | `[33, 2880, "0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4"]` | yes |
| input extract-2026-04-03.csv: data lines, bytes, sha256 | `[29, 2513, "5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147"]` | `[29, 2513, "5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147"]` | yes |
| input extract-2026-04-04.csv: data lines, bytes, sha256 | `[33, 2873, "6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c"]` | `[33, 2873, "6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c"]` | yes |
| input extract-2026-04-05.csv: data lines, bytes, sha256 | `[22, 1940, "608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22"]` | `[22, 1940, "608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22"]` | yes |
| input facilities.csv: data lines, bytes, sha256 | `[4, 226, "1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645"]` | `[4, 226, "1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645"]` | yes |
| landing listing: number of files | `9` | `9` | yes |
| landing total data lines | `386` | `386` | yes |
| silver appointments (latest state, all appointments): rows | `171` | `171` | yes |
| silver appointments in practice week: rows | `170` | `170` | yes |
| practice extracts: raw data lines / quarantined | `[382, 6]` | `[382, 6]` | yes |
| silver appointments canonical text SHA-256 | `"a2d302c171a6ba0c04fd5d649495ed3e98f8bccdd614b16dcbfe76124738f77b"` | `"a2d302c171a6ba0c04fd5d649495ed3e98f8bccdd614b16dcbfe76124738f77b"` | yes |

### Chapter 2

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| requests-normal: svc-healix-weekly list bronze/appointments/ | `"ALLOW (weekly-pack-job)"` | `"ALLOW (weekly-pack-job)"` | yes |
| requests-normal: svc-healix-weekly read bronze/appointments/ | `"ALLOW (weekly-pack-job)"` | `"ALLOW (weekly-pack-job)"` | yes |
| requests-normal: svc-healix-weekly write silver/appointments/ | `"ALLOW (weekly-pack-job)"` | `"ALLOW (weekly-pack-job)"` | yes |
| requests-normal: svc-healix-weekly read silver/appointments/ | `"ALLOW (weekly-pack-job)"` | `"ALLOW (weekly-pack-job)"` | yes |
| requests-normal: svc-healix-weekly write gold/weekly_pack/ | `"ALLOW (weekly-pack-job)"` | `"ALLOW (weekly-pack-job)"` | yes |
| requests-denied: svc-healix-weekly write landing/ | `"DENY (zone-rule-landing-immutable)"` | `"DENY (zone-rule-landing-immutable)"` | yes |
| requests-denied: svc-healix-weekly read silver/patients/ | `"DENY (default deny)"` | `"DENY (default deny)"` | yes |
| requests-denied: svc-healix-weekly delete gold/weekly_pack/ | `"DENY (default deny)"` | `"DENY (default deny)"` | yes |
| requests-denied: svc-healix-weekly write bronze/appointments/ | `"DENY (default deny)"` | `"DENY (default deny)"` | yes |
| A6 grants held by svc-healix-weekly | `[["bronze/appointments/", "list"], ["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "read"], ["silver/appointments/", "write"]]` | `[["bronze/appointments/", "list"], ["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "read"], ["silver/appointments/", "write"]]` | yes |
| A6 grants equal the needed set | `true` | `true` | yes |
| ex02 secret scan finds teaching token | `true` | `true` | yes |
| normal policy files contain no token | `false` | `false` | yes |

### Chapter 3

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| N0 manifest valid | `true` | `true` | yes |
| N1 blocked run-time dependencies (normal) | `[]` | `[]` | yes |
| ex02 blocked start-up download sources | `["packages.example.invalid"]` | `["packages.example.invalid"]` | yes |
| deployment-phase dependencies not on allow-list (allowed at deployment) | `["packages.example.invalid"]` | `["packages.example.invalid"]` | yes |

### Chapter 4

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| Book 1 healix-pipeline file README.md sha256 | `"8de455d01a285eb4ac3e0795c665e2596f4b4dfb296e48efc070503ddda7a10d"` | `"8de455d01a285eb4ac3e0795c665e2596f4b4dfb296e48efc070503ddda7a10d"` | yes |
| Book 1 healix-pipeline file conf/dev.toml sha256 | `"68df6a2e7cc7403a341f0dd08ab4060a3aabe002f53439326d64f21138f92920"` | `"68df6a2e7cc7403a341f0dd08ab4060a3aabe002f53439326d64f21138f92920"` | yes |
| Book 1 healix-pipeline file conf/empty.toml sha256 | `"ee46898bafe059c8d10dc2214c3f6632615f7c506fc01973ffb3b4b1739a8821"` | `"ee46898bafe059c8d10dc2214c3f6632615f7c506fc01973ffb3b4b1739a8821"` | yes |
| Book 1 healix-pipeline file conf/mutation.toml sha256 | `"ca6af910a450078ba74fca04ee25c9e5045d19bdd61288e6f7d6ea5599ac844b"` | `"ca6af910a450078ba74fca04ee25c9e5045d19bdd61288e6f7d6ea5599ac844b"` | yes |
| Book 1 healix-pipeline file conf/test.toml sha256 | `"659ce647c553757ff5c55cc44b0c7517d1f8577e2d7607dff3075848ec69a44c"` | `"659ce647c553757ff5c55cc44b0c7517d1f8577e2d7607dff3075848ec69a44c"` | yes |
| Book 1 healix-pipeline file pyproject.toml sha256 | `"c91dd1e6f9320ec818089f532a68bd77801730efe1525017af66e12f45fa283a"` | `"c91dd1e6f9320ec818089f532a68bd77801730efe1525017af66e12f45fa283a"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/__init__.py sha256 | `"ce5a7fb6a5304a4c262956d1c52ba260fefeb81abce198946047249f07104974"` | `"ce5a7fb6a5304a4c262956d1c52ba260fefeb81abce198946047249f07104974"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/__main__.py sha256 | `"a3af1e071618671fb984e962346737c765e995c84c99ed75d1735f7f4a39f7fd"` | `"a3af1e071618671fb984e962346737c765e995c84c99ed75d1735f7f4a39f7fd"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/cli.py sha256 | `"1aa9accadfe143a6e60d18b0b1e777c100ce68a718723f7561ea72596fbf1d74"` | `"1aa9accadfe143a6e60d18b0b1e777c100ce68a718723f7561ea72596fbf1d74"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/config.py sha256 | `"452846cf65b99feb5963916627a75509c06685d0520208fa85da4250258795cc"` | `"452846cf65b99feb5963916627a75509c06685d0520208fa85da4250258795cc"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/contract.py sha256 | `"d2873e40043d36ba2c139a59db4b60645e4ba485f68e829404b6489227b8f9bd"` | `"d2873e40043d36ba2c139a59db4b60645e4ba485f68e829404b6489227b8f9bd"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/defaults.toml sha256 | `"351bfb9f4bdf827ac78c3733d7a393af5b99882a7b43a7c80f685fc396daaac6"` | `"351bfb9f4bdf827ac78c3733d7a393af5b99882a7b43a7c80f685fc396daaac6"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/jobs/__init__.py sha256 | `"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"` | `"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/jobs/hourly.py sha256 | `"7d79065776119413eb37dbd0bbcc2a6978f9ef0156bada2b2d430f314c6aa705"` | `"7d79065776119413eb37dbd0bbcc2a6978f9ef0156bada2b2d430f314c6aa705"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/manifest.py sha256 | `"3f481f1d17e10b2eb566be735a5900b818f2ef114b3f31a9dbfc3c8cb35249af"` | `"3f481f1d17e10b2eb566be735a5900b818f2ef114b3f31a9dbfc3c8cb35249af"` | yes |
| Book 1 healix-pipeline file src/healix_pipeline/transforms.py sha256 | `"e180eb7acd14768c58a97a2ab69597ff9ff6eb67c68c160e3c39a4ff30d16d1a"` | `"e180eb7acd14768c58a97a2ab69597ff9ff6eb67c68c160e3c39a4ff30d16d1a"` | yes |
| pins | `{"delta-spark": "4.3.1", "pyspark": "4.1.1"}` | `{"delta-spark": "4.3.1", "pyspark": "4.1.1"}` | yes |
| ex02 unpinned dependency differs | `true` | `true` | yes |

### Chapter 5

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| silver.appointments contents: rows | `170` | `170` | yes |
| silver.appointments rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | yes |
| silver.appointments rows by status | `[["attended", 110], ["booked", 5], ["cancelled", 14], ["did_not_attend", 26], ["rescheduled", 15]]` | `[["attended", 110], ["booked", 5], ["cancelled", 14], ["did_not_attend", 26], ["rescheduled", 15]]` | yes |

Pending in this chapter:

- history rows (versions, operations) — history is written by Delta commits; plain Python and SQLite cannot reproduce Delta transaction-log semantics
- what dropping a managed vs external table leaves behind — depends on Delta/Spark DROP TABLE behavior and file layout, recorded from the real run

### Chapter 6

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| task order (dependencies respected) | `["ingest", "validate", "transform", "publish"]` | `["ingest", "validate", "transform", "publish"]` | yes |
| normal run: task states | `{"ingest": "success", "publish": "success", "transform": "success", "validate": "success"}` | `{"ingest": "success", "publish": "success", "transform": "success", "validate": "success"}` | yes |
| normal run: log (task, attempt, state) | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "success"], ["publish", 1, "success"]]` | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "success"], ["publish", 1, "success"]]` | yes |
| transform fails first attempt then retry: log | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "failed"], ["transform", 2, "success"], ["publish", 1, "success"]]` | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "failed"], ["transform", 2, "success"], ["publish", 1, "success"]]` | yes |
| validate fails (0 retries): states of later tasks | `{"ingest": "success", "publish": "skipped", "transform": "skipped", "validate": "failed"}` | `{"ingest": "success", "publish": "skipped", "transform": "skipped", "validate": "failed"}` | yes |
| validate fails: log | `[["ingest", 1, "success"], ["validate", 1, "failed"], ["transform", 0, "skipped"], ["publish", 0, "skipped"]]` | `[["ingest", 1, "success"], ["validate", 1, "failed"], ["transform", 0, "skipped"], ["publish", 0, "skipped"]]` | yes |
| ex02 publish writes mode / fails first attempt | `["append", true]` | `["append", true]` | yes |

Pending in this chapter:

- gold counts and SHA-256 after rerun/retry — outputs are written by Spark; the Book 1 Chapter 34 agreed pack values can be cited as the reference, but byte-level SHA-256 of Spark-written Parquet is not derivable

### Chapter 7

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| resources in lab list | `8` | `8` | yes |
| to remove (keep=no) | `["compute-interactive", "staging/run-001/", "staging/run-002/"]` | `["compute-interactive", "staging/run-001/", "staging/run-002/"]` | yes |
| to keep (keep=yes) | `["bronze/", "gold/", "healix_gold.weekly_pack", "landing/", "silver/"]` | `["bronze/", "gold/", "healix_gold.weekly_pack", "landing/", "silver/"]` | yes |
| leftovers after correct cleanup (keep=no removed) | `[]` | `[]` | yes |
| ex02 leftovers after cleanup that reports success | `["staging/run-001/", "staging/run-002/"]` | `["staging/run-001/", "staging/run-002/"]` | yes |
| ex02 cleanup reports | `"success"` | `"success"` | yes |

### Chapter 8

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| dev config keys | `["bronze", "gold", "lake_root", "landing", "silver", "week_start"]` | `["bronze", "gold", "lake_root", "landing", "silver", "week_start"]` | yes |
| keys that differ between dev and prod | `["lake_root"]` | `["lake_root"]` | yes |
| lake_root dev / prod | `["output/b2-ch08/dev/lake", "output/b2-ch08/prod/lake"]` | `["output/b2-ch08/dev/lake", "output/b2-ch08/prod/lake"]` | yes |
| zone paths identical in dev and prod (relative to lake_root) | `[true, true, true, true]` | `[true, true, true, true]` | yes |
| Book 1 laptop config keys | `["input_dir", "output_dir", "week_start"]` | `["input_dir", "output_dir", "week_start"]` | yes |
| ex02 dev config keys not in the normal dev config (laptop paths) | `["input_dir"]` | `["input_dir"]` | yes |
| ex02 laptop path present | `true` | `true` | yes |
| resolved dev paths (lake_root/zone) | `{"bronze": "output/b2-ch08/dev/lake/bronze/appointments", "gold": "output/b2-ch08/dev/lake/gold/weekly_pack", "landing": "output/b2-ch08/dev/lake/landing/appointments", "silver": "output/b2-ch08/dev/lake/silver/appointments"}` | `{"bronze": "output/b2-ch08/dev/lake/bronze/appointments", "gold": "output/b2-ch08/dev/lake/gold/weekly_pack", "landing": "output/b2-ch08/dev/lake/landing/appointments", "silver": "output/b2-ch08/dev/lake/silver/appointments"}` | yes |

### Chapter 9

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| nightly loads: rows / distinct nights | `[168, 14]` | `[168, 14]` | yes |
| rows per night | `[["2026-03-23", 12], ["2026-03-24", 12], ["2026-03-25", 12], ["2026-03-26", 12], ["2026-03-27", 12], ["2026-03-28", 12], ["2026-03-29", 12], ["2026-03-30", 12], ["2026-03-31", 12], ["2026-04-01", 12], ["2026-04-02", 12], ["2026-04-03", 12], ["2026-04-04", 12], ["2026-04-05", 12]]` | `[["2026-03-23", 12], ["2026-03-24", 12], ["2026-03-25", 12], ["2026-03-26", 12], ["2026-03-27", 12], ["2026-03-28", 12], ["2026-03-29", 12], ["2026-03-30", 12], ["2026-03-31", 12], ["2026-04-01", 12], ["2026-04-02", 12], ["2026-04-03", 12], ["2026-04-04", 12], ["2026-04-05", 12]]` | yes |
| distinct appointment ids | `168` | `168` | yes |
| cumulative rows after each night (append model) | `[12, 24, 36, 48, 60, 72, 84, 96, 108, 120, 132, 144, 156, 168]` | `[12, 24, 36, 48, 60, 72, 84, 96, 108, 120, 132, 144, 156, 168]` | yes |
| rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 42], ["HX-CBD", 42], ["HX-PAR", 42]]` | `[["HX-BLK", 42], ["HX-BNE", 42], ["HX-CBD", 42], ["HX-PAR", 42]]` | yes |
| canonical content SHA-256 of the loaded rows (not a Spark checksum) | `"0de63f2dafe9822955188861c98f2f7eebe24cf2c97df23aae14649a42882c7c"` | `"0de63f2dafe9822955188861c98f2f7eebe24cf2c97df23aae14649a42882c7c"` | yes |
| maintenance settings: retention days (normal / ex02) | `[7, 0]` | `[7, 0]` | yes |

Pending in this chapter:

- file counts before/after compaction, history versions, VACUUM effects, time travel — depend on Delta write layout, OPTIMIZE and VACUUM behavior; recorded from the run

### Chapter 10

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| namespace objects | `14` | `14` | yes |
| objects by kind | `[["catalog", 2], ["schema", 6], ["table", 4], ["volume", 2]]` | `[["catalog", 2], ["schema", 6], ["table", 4], ["volume", 2]]` | yes |
| objects by catalog | `[["healix_dev", 7], ["healix_prod", 7]]` | `[["healix_dev", 7], ["healix_prod", 7]]` | yes |
| grants in plan | `11` | `11` | yes |
| request svc-healix-dev SELECT on healix_dev.silver.appointments | `"ALLOW"` | `"ALLOW"` | yes |
| request svc-healix-prod MODIFY on healix_prod.gold.weekly_pack | `"ALLOW"` | `"ALLOW"` | yes |
| request analysts SELECT on healix_prod.gold.weekly_pack | `"ALLOW"` | `"ALLOW"` | yes |
| request svc-healix-dev SELECT on healix_prod.silver.appointments | `"DENY"` | `"DENY"` | yes |
| request analysts SELECT on healix_prod.silver.appointments | `"DENY"` | `"DENY"` | yes |
| request svc-healix-dev MODIFY on healix_prod.gold.weekly_pack | `"DENY"` | `"DENY"` | yes |
| ex02 dev job target environment vs job environment | `["prod", "dev"]` | `["prod", "dev"]` | yes |
| ex02 guard refuses (target env differs from job env) | `true` | `true` | yes |

### Chapter 11

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| data-team: rows visible | `170` | `170` | yes |
| data-team: patient_id shown | `true` | `true` | yes |
| data-team: visible rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | yes |
| manager-HX-BLK: rows visible | `42` | `42` | yes |
| manager-HX-BLK: patient_id shown | `false` | `false` | yes |
| manager-HX-BLK: visible rows by clinic | `[["HX-BLK", 42]]` | `[["HX-BLK", 42]]` | yes |
| manager-HX-BNE: rows visible | `43` | `43` | yes |
| manager-HX-BNE: patient_id shown | `false` | `false` | yes |
| manager-HX-BNE: visible rows by clinic | `[["HX-BNE", 43]]` | `[["HX-BNE", 43]]` | yes |
| manager-HX-CBD: rows visible | `43` | `43` | yes |
| manager-HX-CBD: patient_id shown | `false` | `false` | yes |
| manager-HX-CBD: visible rows by clinic | `[["HX-CBD", 43]]` | `[["HX-CBD", 43]]` | yes |
| manager-HX-PAR: rows visible | `42` | `42` | yes |
| manager-HX-PAR: patient_id shown | `false` | `false` | yes |
| manager-HX-PAR: visible rows by clinic | `[["HX-PAR", 42]]` | `[["HX-PAR", 42]]` | yes |
| analysts: rows visible | `170` | `170` | yes |
| analysts: patient_id shown | `false` | `false` | yes |
| analysts: visible rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | yes |
| clinic totals over all silver rows (unchanged by masking) | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` | yes |
| silver rows used (practice week) | `170` | `170` | yes |

Pending in this chapter:

- enforcement of row filters, masks and views on the platform — the model derives what each role should see; whether the platform enforces it is shown only by the real platform run

### Chapter 12

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| initial table: rows | `12` | `12` | yes |
| after night 1: live rows | `12` | `12` | yes |
| after night 1: changes by op I/U/D | `[1, 2, 1]` | `[1, 2, 1]` | yes |
| after night 1: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "attended", 202], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "booked", 107], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "booked", 201]]` | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "attended", 202], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "booked", 107], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "booked", 201]]` | yes |
| after night 1: deleted rows kept marked | `["A12-003"]` | `["A12-003"]` | yes |
| after night 2: live rows | `13` | `13` | yes |
| after night 2: changes by op I/U/D | `[1, 3, 0]` | `[1, 3, 0]` | yes |
| after night 2: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205]]` | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205]]` | yes |
| after night 2: deleted rows kept marked | `["A12-003"]` | `["A12-003"]` | yes |
| after night 3: live rows | `13` | `13` | yes |
| after night 3: changes by op I/U/D | `[1, 2, 1]` | `[1, 2, 1]` | yes |
| after night 3: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "attended", 209], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205], ["A12-015", "HX-PAR", "booked", 211]]` | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "attended", 209], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205], ["A12-015", "HX-PAR", "booked", 211]]` | yes |
| after night 3: deleted rows kept marked | `["A12-003", "A12-009"]` | `["A12-003", "A12-009"]` | yes |
| replay of night 3 changes nothing | `true` | `true` | yes |
| late older change (A12-007 seq 200) not applied: A12-007 state | `[["A12-007", "HX-PAR", "attended", 207]]` | `[["A12-007", "HX-PAR", "attended", 207]]` | yes |
| ex02 (file order, no guard): A12-007 state (id, clinic, status, seq) and deleted flag | `[[["A12-007", "HX-PAR", "rescheduled", 200]], false]` | `[[["A12-007", "HX-PAR", "rescheduled", 200]], false]` | yes |
| ex02 A12-007 differs from guarded result | `true` | `true` | yes |

### Chapter 13

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| task order | `["ingest", "cdc_apply", "build_pack", "publish"]` | `["ingest", "cdc_apply", "build_pack", "publish"]` | yes |
| parameters | `{"environment": "dev", "week_start": "2026-03-30"}` | `{"environment": "dev", "week_start": "2026-03-30"}` | yes |
| retries | `{"cdc_apply": 1}` | `{"cdc_apply": 1}` | yes |
| normal: dependencies that name a missing task | `[]` | `[]` | yes |
| normal: publish depends on | `["build_pack"]` | `["build_pack"]` | yes |
| ex02: publish depends on | `[]` | `[]` | yes |
| ex02: publish waits for no task, so it can run before build_pack | `true` | `true` | yes |

### Chapter 14

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| normal: variable defaults | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` | yes |
| normal: target dev rendered job values | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` | yes |
| normal: target prod rendered job values | `{"mode": "production", "rendered": {"catalog": "healix_prod", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` | `{"mode": "production", "rendered": {"catalog": "healix_prod", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` | yes |
| normal: prod catalog differs from dev catalog | `true` | `true` | yes |
| ex02: variable defaults | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` | yes |
| ex02: target dev rendered job values | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` | yes |
| ex02: target prod rendered job values | `{"mode": "production", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` | `{"mode": "production", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` | yes |
| ex02: prod catalog equals dev catalog | `true` | `true` | yes |

### Chapter 15

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| normal workflow: triggers | `["pull_request", "push"]` | `["pull_request", "push"]` | yes |
| normal workflow: jobs and their needs/if/environment | `{"deploy-dev": {"environment": null, "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "deploy-prod": {"environment": "prod", "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "test": {"environment": null, "if": null, "needs": []}}` | `{"deploy-dev": {"environment": null, "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "deploy-prod": {"environment": "prod", "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "test": {"environment": null, "if": null, "needs": []}}` | yes |
| ex02 workflow: triggers | `["push"]` | `["push"]` | yes |
| ex02 workflow: jobs and their needs/if/environment | `{"deploy-prod": {"environment": "prod", "if": "always()", "needs": []}, "test": {"environment": null, "if": null, "needs": []}}` | `{"deploy-prod": {"environment": "prod", "if": "always()", "needs": []}, "test": {"environment": null, "if": null, "needs": []}}` | yes |
| scenario pr-tests-pass: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "success", "triggered": true}` | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "success", "triggered": true}` | yes |
| scenario pr-tests-fail: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` | yes |
| scenario main-tests-pass: outcome | `{"deploy-dev": "runs", "deploy-prod": "runs", "test": "success", "triggered": true}` | `{"deploy-dev": "runs", "deploy-prod": "runs", "test": "success", "triggered": true}` | yes |
| scenario main-tests-fail: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` | yes |
| ex02 scenario main-tests-pass: outcome | `{"deploy-prod": "runs", "test": "success", "triggered": true}` | `{"deploy-prod": "runs", "test": "success", "triggered": true}` | yes |
| ex02 scenario main-tests-fail: outcome | `{"deploy-prod": "runs", "test": "failure", "triggered": true}` | `{"deploy-prod": "runs", "test": "failure", "triggered": true}` | yes |
| ex02 deploy-prod has if: always() and no needs | `["always()", []]` | `["always()", []]` | yes |

Pending in this chapter:

- actual GitHub Actions run results, approval prompts, logs — recorded by the real platform run

### Chapter 16

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| grants declared in grants.tf | `[["analysts", "healix_prod.gold.weekly_pack", "SELECT"], ["svc-healix-dev", "healix_dev.silver.appointments", "MODIFY"], ["svc-healix-dev", "healix_dev.silver.appointments", "SELECT"], ["svc-healix-prod", "healix_prod.gold.weekly_pack", "MODIFY"]]` | `[["analysts", "healix_prod.gold.weekly_pack", "SELECT"], ["svc-healix-dev", "healix_dev.silver.appointments", "MODIFY"], ["svc-healix-dev", "healix_dev.silver.appointments", "SELECT"], ["svc-healix-prod", "healix_prod.gold.weekly_pack", "MODIFY"]]` | yes |
| intended grants equal grants.tf | `true` | `true` | yes |
| intended grants count / actual state count | `[4, 5]` | `[4, 5]` | yes |
| drift: in actual but not intended (added outside Terraform) | `[["clinic-managers", "healix_prod.silver.appointments", "SELECT"]]` | `[["clinic-managers", "healix_prod.silver.appointments", "SELECT"]]` | yes |
| drift: in intended but not actual (missing) | `[]` | `[]` | yes |

Pending in this chapter:

- terraform plan/apply output, state contents — recorded by the real platform run

### Chapter 17

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| batch 1: events / distinct event ids | `[10, 10]` | `[10, 10]` | yes |
| batch 2: events / distinct event ids | `[10, 10]` | `[10, 10]` | yes |
| batch 3: events / distinct event ids | `[2, 2]` | `[2, 2]` | yes |
| all batches incl. redelivery: events / distinct event ids | `[22, 20]` | `[22, 20]` | yes |
| redelivered event ids (in batch 3 and earlier) | `["E001", "E014"]` | `["E001", "E014"]` | yes |
| after deduplication by event id: events | `20` | `20` | yes |
| deduplicated events by type | `[["check_in", 14], ["no_show", 6]]` | `[["check_in", 14], ["no_show", 6]]` | yes |
| deduplicated events by clinic | `[["HX-BLK", 5], ["HX-BNE", 5], ["HX-CBD", 5], ["HX-PAR", 5]]` | `[["HX-BLK", 5], ["HX-BNE", 5], ["HX-CBD", 5], ["HX-PAR", 5]]` | yes |
| ex02 checkpoint paths differ between run 1 and run 2 | `true` | `true` | yes |

Pending in this chapter:

- streaming checkpoint contents, restart and exactly-once behavior, output file layout — depend on Spark Structured Streaming semantics; recorded from the run

### Chapter 18

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| runs in log / scheduled weeks | `[5, 5]` | `[5, 5]` | yes |
| scheduled weeks with a successful run | `["2026-03-16", "2026-03-23", "2026-03-30", "2026-04-06"]` | `["2026-03-16", "2026-03-23", "2026-03-30", "2026-04-06"]` | yes |
| scheduled weeks with no successful run | `["2026-04-13"]` | `["2026-04-13"]` | yes |
| failed runs | `["R3"]` | `["R3"]` | yes |
| successful runs whose output week differs from scheduled week | `[]` | `[]` | yes |
| weeks run more than once (retries) | `[["2026-03-30", 2]]` | `[["2026-03-30", 2]]` | yes |
| latest successful output week | `"2026-04-06"` | `"2026-04-06"` | yes |
| ex02 freshness check compares against wrong week | `true` | `true` | yes |
| ex02 compared week / current week | `["2026-03-23", "2026-04-06"]` | `["2026-03-23", "2026-04-06"]` | yes |

### Chapter 19

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| zone URIs | `{"dev": {"bronze": "s3://healix-lake-dev/bronze/", "gold": "s3://healix-lake-dev/gold/", "landing": "s3://healix-lake-dev/landing/", "silver": "s3://healix-lake-dev/silver/"}, "prod": {"bronze": "s3://healix-lake-prod/bronze/", "gold": "s3://healix-lake-prod/gold/", "landing": "s3://healix-lake-prod/landing/", "silver": "s3://healix-lake-prod/silver/"}}` | `{"dev": {"bronze": "s3://healix-lake-dev/bronze/", "gold": "s3://healix-lake-dev/gold/", "landing": "s3://healix-lake-dev/landing/", "silver": "s3://healix-lake-dev/silver/"}, "prod": {"bronze": "s3://healix-lake-prod/bronze/", "gold": "s3://healix-lake-prod/gold/", "landing": "s3://healix-lake-prod/landing/", "silver": "s3://healix-lake-prod/silver/"}}` | yes |
| dev and prod use different buckets | `true` | `true` | yes |
| normal policy: s3:GetObject healix-lake-prod/bronze/appointments/x.csv | `"ALLOW"` | `"ALLOW"` | yes |
| normal policy: s3:PutObject healix-lake-prod/silver/appointments/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |
| normal policy: s3:PutObject healix-lake-prod/gold/weekly_pack/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |
| normal policy: s3:DeleteObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` | `"DENY"` | yes |
| normal policy: s3:PutObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` | `"DENY"` | yes |
| normal policy: s3:GetObject healix-lake-prod/silver-archive/p.parquet | `"DENY"` | `"DENY"` | yes |
| ex02 policy: s3:GetObject healix-lake-prod/bronze/appointments/x.csv | `"ALLOW"` | `"ALLOW"` | yes |
| ex02 policy: s3:PutObject healix-lake-prod/silver/appointments/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |
| ex02 policy: s3:PutObject healix-lake-prod/gold/weekly_pack/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |
| ex02 policy: s3:DeleteObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` | `"DENY"` | yes |
| ex02 policy: s3:PutObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` | `"DENY"` | yes |
| ex02 policy: s3:GetObject healix-lake-prod/silver-archive/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |

Pending in this chapter:

- actual S3/IAM enforcement and error texts on AWS — recorded by the real platform run

### Chapter 20

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| normal: parameters the script reads that the job does not pass | `[]` | `[]` | yes |
| normal: arguments passed that the script does not read | `[]` | `[]` | yes |
| normal: resolved arguments | `{"--INPUT_PREFIX": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` | `{"--INPUT_PREFIX": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` | yes |
| ex02: parameters the script reads that the job does not pass | `["--INPUT_PREFIX"]` | `["--INPUT_PREFIX"]` | yes |
| ex02: arguments passed that the script does not read | `["--INPUT_PATH"]` | `["--INPUT_PATH"]` | yes |
| ex02: resolved arguments | `{"--INPUT_PATH": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` | `{"--INPUT_PATH": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` | yes |
| catalog mapping rows | `3` | `3` | yes |
| catalog tables and locations | `[["healix_gold.quarantine", "s3://healix-lake-prod/gold/quarantine/"], ["healix_gold.weekly_pack", "s3://healix-lake-prod/gold/weekly_pack/"], ["healix_silver.appointments", "s3://healix-lake-prod/silver/appointments/"]]` | `[["healix_gold.quarantine", "s3://healix-lake-prod/gold/quarantine/"], ["healix_gold.weekly_pack", "s3://healix-lake-prod/gold/weekly_pack/"], ["healix_silver.appointments", "s3://healix-lake-prod/silver/appointments/"]]` | yes |
| catalog locations all under the prod bucket | `true` | `true` | yes |

Pending in this chapter:

- output hashes of the Glue-written pack — written by Spark on Glue; recorded from the run

### Chapter 21

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| reference identity: week_start | `"2026-03-30"` | `"2026-03-30"` | yes |
| ex02 report reference week differs from reference week | `true` | `true` | yes |
| report template sections | `["transformations", "storage", "runtime", "tables", "operations", "security", "cost"]` | `["transformations", "storage", "runtime", "tables", "operations", "security", "cost"]` | yes |
| report template section count | `7` | `7` | yes |
| Book 1 practice-week reference totals (attended, booked, cancelled, did_not_attend, rescheduled), from silver status counts | `[110, 5, 14, 26, 15]` | `[110, 5, 14, 26, 15]` | yes |

Pending in this chapter:

- comparison of EMR outputs with the reference pack — outputs are produced by the EMR run; recorded from the run

### Chapter 22

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| ADLS zone paths (container-relative) dev / prod | `{"dev": {"bronze": "dev/bronze/", "gold": "dev/gold/", "landing": "dev/landing/", "silver": "dev/silver/"}, "prod": {"bronze": "prod/bronze/", "gold": "prod/gold/", "landing": "prod/landing/", "silver": "prod/silver/"}}` | `{"dev": {"bronze": "dev/bronze/", "gold": "dev/gold/", "landing": "dev/landing/", "silver": "dev/silver/"}, "prod": {"bronze": "prod/bronze/", "gold": "prod/gold/", "landing": "prod/landing/", "silver": "prod/silver/"}}` | yes |
| OneLake zone paths | `{"bronze": "healix.Lakehouse/Files/bronze/", "gold": "healix.Lakehouse/Files/gold/", "landing": "healix.Lakehouse/Files/landing/", "silver": "healix.Lakehouse/Files/silver/"}` | `{"bronze": "healix.Lakehouse/Files/bronze/", "gold": "healix.Lakehouse/Files/gold/", "landing": "healix.Lakehouse/Files/landing/", "silver": "healix.Lakehouse/Files/silver/"}` | yes |
| normal: mi-healix-weekly-prod read lake/prod/bronze/ | `"ALLOW"` | `"ALLOW"` | yes |
| normal: mi-healix-weekly-dev read lake/prod/bronze/ | `"DENY"` | `"DENY"` | yes |
| normal: mi-healix-weekly-prod delete lake/prod/landing/ | `"DENY"` | `"DENY"` | yes |
| normal: role assignment scopes below container level | `[]` | `[]` | yes |
| ex02: mi-healix-weekly-prod read lake/prod/bronze/ | `"ALLOW"` | `"ALLOW"` | yes |
| ex02: mi-healix-weekly-dev read lake/prod/bronze/ | `"ALLOW"` | `"ALLOW"` | yes |
| ex02: mi-healix-weekly-prod delete lake/prod/landing/ | `"DENY"` | `"DENY"` | yes |
| ex02: role assignment scopes below container level | `[]` | `[]` | yes |
| normal: directory ACLs (path, permissions) for mi-healix-weekly-prod | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` | yes |
| ex02: directory ACLs (path, permissions) for mi-healix-weekly-prod | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` | `[["prod/bronze", "r-x"], ["prod/gold", "rwx"], ["prod/landing", "r-x"], ["prod/silver", "rwx"]]` | yes |

Pending in this chapter:

- actual Azure RBAC and ACL enforcement and error texts — recorded by the real platform run

### Chapter 23

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| synapse and fabric input paths equal | `true` | `true` | yes |
| synapse and fabric output paths equal | `true` | `true` | yes |
| synapse and fabric parameter lists equal | `true` | `true` | yes |
| ex02 fabric input differs from normal fabric input | `true` | `true` | yes |
| ex02 fabric default lakehouse differs | `true` | `true` | yes |
| ex02 fabric input / default lakehouse | `["Files/landing-archive/", "healix-other"]` | `["Files/landing-archive/", "healix-other"]` | yes |

Pending in this chapter:

- outputs of Synapse and Fabric runs — recorded by the real platform run

### Chapter 24

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| normal note: facts / facts without a source in the source list | `[2, []]` | `[2, []]` | yes |
| normal note: facts marked cited | `["S1", "S2"]` | `["S1", "S2"]` | yes |
| ex02 note: facts without a source in the source list | `["X9"]` | `["X9"]` | yes |
| ex02 note: facts marked not cited | `["X9"]` | `["X9"]` | yes |
| note facts whose text matches the source list | `["S1", "S2"]` | `["S1", "S2"]` | yes |
| source list dates read | `["2026-12-22"]` | `["2026-12-22"]` | yes |

### Chapter 25

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| zone URIs | `{"dev": {"bronze": "gs://healix-lake-dev/bronze/", "gold": "gs://healix-lake-dev/gold/", "landing": "gs://healix-lake-dev/landing/", "silver": "gs://healix-lake-dev/silver/"}, "prod": {"bronze": "gs://healix-lake-prod/bronze/", "gold": "gs://healix-lake-prod/gold/", "landing": "gs://healix-lake-prod/landing/", "silver": "gs://healix-lake-prod/silver/"}}` | `{"dev": {"bronze": "gs://healix-lake-dev/bronze/", "gold": "gs://healix-lake-dev/gold/", "landing": "gs://healix-lake-dev/landing/", "silver": "gs://healix-lake-dev/silver/"}, "prod": {"bronze": "gs://healix-lake-prod/bronze/", "gold": "gs://healix-lake-prod/gold/", "landing": "gs://healix-lake-prod/landing/", "silver": "gs://healix-lake-prod/silver/"}}` | yes |
| dev and prod use different buckets | `true` | `true` | yes |
| request read gs://healix-lake-prod/bronze/x.csv | `"ALLOW"` | `"ALLOW"` | yes |
| request write gs://healix-lake-prod/gold/p.parquet | `"ALLOW"` | `"ALLOW"` | yes |
| request write gs://healix-lake-prod/landing/x.csv | `"DENY"` | `"DENY"` | yes |
| request delete gs://healix-lake-prod/bronze/x.csv | `"DENY"` | `"DENY"` | yes |
| ex02 repository contains a service-account key file with a private key | `true` | `true` | yes |
| normal repository job config contains no key | `false` | `false` | yes |

Pending in this chapter:

- actual Cloud Storage/IAM enforcement and error texts — recorded by the real platform run

### Chapter 26

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| settings that differ: serverless vs cluster | `["cluster_size", "run_type"]` | `["cluster_size", "run_type"]` | yes |
| settings that differ: cluster vs ex02 cluster | `["session_timezone"]` | `["session_timezone"]` | yes |
| session timezone serverless / cluster / ex02 | `["UTC", "UTC", "Australia/Sydney"]` | `["UTC", "UTC", "Australia/Sydney"]` | yes |
| ex02 cluster timezone differs from UTC | `true` | `true` | yes |

Pending in this chapter:

- effect of session time zone on dates computed by Spark, and runtime/cost comparisons — needs Spark session time-zone semantics and real runs; recorded from the run

### Chapter 27

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| pack total attended / warehouse total attended | `[110, 110]` | `[110, 110]` | yes |
| totals-only reconciliation finds a difference | `false` | `false` | yes |
| by-key reconciliation: mismatched rows (clinic, week, pack, warehouse) | `[["HX-BLK", "2026-03-30", 30, 25], ["HX-BNE", "2026-03-30", 25, 30]]` | `[["HX-BLK", "2026-03-30", 30, 25], ["HX-BNE", "2026-03-30", 25, 30]]` | yes |
| by-key reconciliation: matching rows | `2` | `2` | yes |
| keys only in one side | `[]` | `[]` | yes |
| ex02 method | `"totals only"` | `"totals only"` | yes |

### Chapter 28

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| run log events | `4` | `4` | yes |
| run log shows input rows read = 0 | `true` | `true` | yes |
| run log final status | `"success"` | `"success"` | yes |
| incident: run status / cause | `["success", "input path pointed at an empty folder"]` | `["success", "input path pointed at an empty folder"]` | yes |
| incident evidence items | `["run log", "input listing", "output listing"]` | `["run log", "input listing", "output listing"]` | yes |
| record template sections / count | `[["symptom", "detection", "containment", "cause", "evidence", "fix", "recovery", "cleanup", "prevention"], 9]` | `[["symptom", "detection", "containment", "cause", "evidence", "fix", "recovery", "cleanup", "prevention"], 9]` | yes |
| ex02 outputs edited by hand and cause left in place | `[true, true]` | `[true, true]` | yes |

### Chapter 29

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| Book 1 extract header | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence", "extracted_at_utc"]` | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence", "extracted_at_utc"]` | yes |
| F1 header | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence"]` | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence"]` | yes |
| F1 header differs from Book 1 extract header: missing / extra | `[["extracted_at_utc"], []]` | `[["extracted_at_utc"], []]` | yes |
| F2 rows / distinct (appointment_id, seq) | `[3, 2]` | `[3, 2]` | yes |
| F2 duplicated keys | `[["A12-002", "202"]]` | `[["A12-002", "202"]]` | yes |
| F3 removed grant absent from remaining grants | `true` | `true` | yes |
| F3 remaining grants | `[["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "write"]]` | `[["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "write"]]` | yes |
| F3 job needs list on bronze (Chapter 2 normal request) | `["bronze/appointments/", "list"]` | `["bronze/appointments/", "list"]` | yes |
| F4 target / catalog, catalog matches target | `["prod", "healix_dev", false]` | `["prod", "healix_dev", false]` | yes |
| expected diagnoses (fixture's own labels) | `{"F1": "schema change in extract", "F2": "duplicate change records", "F3": "permission removed", "F4": "prod target points at dev"}` | `{"F1": "schema change in extract", "F2": "duplicate change records", "F3": "permission removed", "F4": "prod target points at dev"}` | yes |

### Chapter 30

| Expected value | (A) plain Python | (B) SQLite | Agree |
|---|---|---|---|
| F5 events arriving after the pack was built | `["E102", "E103"]` | `["E102", "E103"]` | yes |
| F5 events arriving before the pack was built | `["E101"]` | `["E101"]` | yes |
| F6 checkpoint state | `"missing"` | `"missing"` | yes |
| F7 overlapping run pairs | `[["A", "B"]]` | `[["A", "B"]]` | yes |
| F8 leftover staging entries | `["staging/run-003/part-1", "staging/run-003/part-2"]` | `["staging/run-003/part-1", "staging/run-003/part-2"]` | yes |
| expected diagnoses (fixture's own labels) | `{"F5": "late events", "F6": "checkpoint lost or corrupted", "F7": "overlapping runs", "F8": "leftover staging data"}` | `{"F5": "late events", "F6": "checkpoint lost or corrupted", "F7": "overlapping runs", "F8": "leftover staging data"}` | yes |

## Pending items and why

| Chapter | Item | Why pending |
|---|---|---|
| 5 | history rows (versions, operations) | history is written by Delta commits; plain Python and SQLite cannot reproduce Delta transaction-log semantics |
| 5 | what dropping a managed vs external table leaves behind | depends on Delta/Spark DROP TABLE behavior and file layout, recorded from the real run |
| 6 | gold counts and SHA-256 after rerun/retry | outputs are written by Spark; the Book 1 Chapter 34 agreed pack values can be cited as the reference, but byte-level SHA-256 of Spark-written Parquet is not derivable |
| 9 | file counts before/after compaction, history versions, VACUUM effects, time travel | depend on Delta write layout, OPTIMIZE and VACUUM behavior; recorded from the run |
| 11 | enforcement of row filters, masks and views on the platform | the model derives what each role should see; whether the platform enforces it is shown only by the real platform run |
| 15 | actual GitHub Actions run results, approval prompts, logs | recorded by the real platform run |
| 16 | terraform plan/apply output, state contents | recorded by the real platform run |
| 17 | streaming checkpoint contents, restart and exactly-once behavior, output file layout | depend on Spark Structured Streaming semantics; recorded from the run |
| 19 | actual S3/IAM enforcement and error texts on AWS | recorded by the real platform run |
| 20 | output hashes of the Glue-written pack | written by Spark on Glue; recorded from the run |
| 21 | comparison of EMR outputs with the reference pack | outputs are produced by the EMR run; recorded from the run |
| 22 | actual Azure RBAC and ACL enforcement and error texts | recorded by the real platform run |
| 23 | outputs of Synapse and Fabric runs | recorded by the real platform run |
| 25 | actual Cloud Storage/IAM enforcement and error texts | recorded by the real platform run |
| 26 | effect of session time zone on dates computed by Spark, and runtime/cost comparisons | needs Spark session time-zone semantics and real runs; recorded from the run |

Also pending, in every chapter: expected outputs, listings and SHA-256 values that come from running the Spark jobs themselves. Those are recorded from the Colab runs by the author's team.

## Chapter 22 decision carried from v0.6

The v0.6 decision stands: the prod job identity deleting in prod landing is DENY, because landing is written only by ingestion (Z1) and deleting is a form of writing. v0.7 changes only how that decision is modeled.
