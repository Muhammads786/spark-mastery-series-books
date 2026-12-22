# Lab b2-ch24: A recommendation from the two runs of Chapter 23

Book 2, Chapter 24. Platform: Azure. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- The finished lab of Chapter 23, with its evidence. The lab reads the newest archive under `infra/b2-ch23/.archive`; to use another folder, set `B2_CH23_EVIDENCE`.
- Azure CLI signed in, because the last step checks that nothing of Chapter 23 is still running.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Finish the Chapter 23 lab and its `down.sh`. Its evidence stays in the archive, so the services can be gone while you write.
2. Run `bash up.sh`. It creates nothing in the cloud; it copies the three evidence files of Chapter 23.
3. Run `bash lab.sh`. It writes `comparison.json` with the runtime versions of both services, and gives you an empty report form.
4. Open the run pages or screenshots of Chapter 23 and write down what you saw: how long each service needed to start, how long the job took, and what the start and the cleanup asked of you.
5. Fill in `.state/evidence/report.json`: one recommendation, two reasons with a source each, one cost note, and the condition that would make you decide again.

## What to expect

- Both packs are equal, so correctness does not decide between the services. The runtime, the operation and the cost do.
- A report that another engineer can check, because every reason has a source or a file of evidence.
- `down.sh` finds no Azure resource group and no Fabric workspace of Chapter 23.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `report-form.json` | empty form that you fill in |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `comparison.json` | `lab.sh` | 3 |
| `synapse-pack.json` | `up.sh`, copied from Chapter 23 | 11 |
| `fabric-pack.json` | `up.sh`, copied from Chapter 23 | 11 |
| `report.json` | you, by hand | 8 |

## Official documentation

- Microsoft, "Compare Fabric Data Engineering and Azure Synapse Spark", https://learn.microsoft.com/en-us/fabric/data-engineering/comparison-between-fabric-and-azure-synapse-spark, read 23 December 2026
- Microsoft, "Azure Synapse runtimes", https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support, read 23 December 2026
- Microsoft, "Apache Spark runtimes in Fabric", https://learn.microsoft.com/en-us/fabric/data-engineering/runtime, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
