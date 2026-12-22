# Lab b2-ch22: One role for reading, folder permissions for writing

Book 2, Chapter 22. Platform: Azure. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Azure CLI signed in to a practice subscription as a user (`az account show` answers), with permission to create a resource group and role assignments in it; `jq` and `python3`.
- The resource providers `Microsoft.Storage`, `Microsoft.ManagedIdentity` and `Microsoft.ContainerInstance` registered in the subscription (`az provider show --namespace <name>` prints their state).

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read the role assignments and the folder permissions in Section 22.3, then find the same values in `up.sh`: one role at container scope, and four calls that set `r-x` or `rwx`.
2. Run `bash up.sh`. It creates a resource group with one storage account for dev and one for prod, two managed identities, the zone folders, and the permissions. New role assignments can take some minutes to work, so the script retries.
3. Run `bash lab.sh`. It starts a small container that signs in as the prod identity, reads from `bronze`, writes to `silver`, tries to delete from `landing`, and tries to write to `bronze`.
4. In the Azure portal, open the prod storage account > **Containers** > `lake` > `prod` > `silver`, and choose **Manage ACL**. Find the identity and its `rwx`.
5. If you have a Fabric workspace, open a lakehouse in it and compare its **Files** path with the container path. OneLake uses the same kind of address; this lab creates nothing in Fabric.

## What to expect

- Two allowed actions and two refused actions, all as the same identity.
- The role gives reading in the whole container. Only the folder permissions add writing, and only in `silver` and `gold`.
- `delete_landing` is refused because deleting a file needs write permission on its folder, and the identity has `r-x` there.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `probe.sh` | actions tried as the managed identity |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `role-prod.json` | `lab.sh` | 3 |
| `acls.json` | `lab.sh` | 4 |
| `probe.json` | `lab.sh` | 6 |
| `landing-after.json` | `lab.sh` | 1 |

## Official documentation

- Azure CLI, "az storage fs", https://learn.microsoft.com/en-us/cli/azure/storage/fs, read 23 December 2026
- Azure CLI, "az group", https://learn.microsoft.com/en-us/cli/azure/group, read 23 December 2026
- Azure CLI, "az storage fs access", https://learn.microsoft.com/en-us/cli/azure/storage/fs/access, read 23 December 2026
- Microsoft, "Access control model in Azure Data Lake Storage", https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control-model, read 23 December 2026
- Microsoft, "Access control lists (ACLs) in Azure Data Lake Storage", https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control, read 23 December 2026
- Azure CLI, "az container", https://learn.microsoft.com/en-us/cli/azure/container, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
