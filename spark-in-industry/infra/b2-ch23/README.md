# Lab b2-ch23: The same job on Synapse Spark and Fabric Spark

Book 2, Chapter 23. Platform: Azure. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Azure CLI signed in to a practice subscription as a user (`az account show` answers), with permission to create a resource group and role assignments in it; `jq` and `python3`.
- The resource provider `Microsoft.Synapse` registered, and this computer's public IP address in `B2_CLIENT_IP`.
- A Fabric capacity (a trial capacity is enough) with its ID in `B2_FABRIC_CAPACITY_ID`, and a tenant that allows workspace creation through the Fabric API.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `fabric_notebook.ipynb`. It imports the same `healix_job.py` that Synapse runs, and gives it lakehouse paths.
2. Run `bash up.sh`. It creates the storage account, a Synapse workspace with a pool of three small nodes, and a Fabric workspace with the lakehouse `healix_lake`. The Synapse workspace takes some minutes.
3. Run `bash lab.sh`. It submits the job to the Synapse pool, waits for the result, and downloads the evidence.
4. In Synapse Studio, open **Monitor** > **Apache Spark applications** and read the run's duration and its executors.
5. In Fabric, open the workspace `b2-ch23-fabric` and the lakehouse `healix_lake`. Upload the nine inputs to `Files/landing` and `healix_job.py` to `Files/scripts`.
6. Import `fabric_notebook.ipynb` into the workspace, attach `healix_lake` as its default lakehouse, and run all cells.
7. Copy the JSON line that the last cell prints into `.state/evidence/fabric-pack.json`. This is the one evidence file of the lab that you save yourself.

## What to expect

- The pack `pack-1530d1fc922d` twice, once from each service.
- Synapse reports Spark 3.5.x. Fabric reports Spark 4.1.x when the workspace uses Runtime 2.0, the default since it became generally available.
- The job file is identical. Only the paths and the way of starting it differ.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `fabric_notebook.ipynb` | notebook to import into Fabric |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `synapse-run.json` | `lab.sh` | 1 |
| `synapse-pack.json` | `lab.sh` | 12 |
| `fabric-pack.json` | you, by hand | 13 |

## Official documentation

- Azure CLI, "az storage fs", https://learn.microsoft.com/en-us/cli/azure/storage/fs, read 23 December 2026
- Azure CLI, "az group", https://learn.microsoft.com/en-us/cli/azure/group, read 23 December 2026
- Azure CLI, "az synapse spark job", https://learn.microsoft.com/en-us/cli/azure/synapse/spark/job, read 23 December 2026
- Azure CLI, "az synapse spark pool", https://learn.microsoft.com/en-us/cli/azure/synapse/spark/pool, read 23 December 2026
- Microsoft, "Azure Synapse runtimes", https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support, read 23 December 2026
- Microsoft, "Apache Spark runtimes in Fabric", https://learn.microsoft.com/en-us/fabric/data-engineering/runtime, read 23 December 2026
- Microsoft Fabric REST API, "Workspaces", https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
