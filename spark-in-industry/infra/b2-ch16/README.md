# Lab b2-ch16: Catalogs, tables and grants from Terraform

Book 2, Chapter 16. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI, Terraform 1.9 or later, `jq` and `python3`; the CLI and the provider use the same sign-in.
- An account-level CLI profile in `B2_ACCOUNT_PROFILE`, so that leftover service principals can be listed.
- The name of an existing group that stands for the analysts, in `TF_VAR_analysts_group`. The lab grants it one privilege on a lab table and removes that grant again.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `main.tf`. Find the pinned provider version, the two tables, and the block `grants` with the lines `g1` to `g4` from Section 16.3.
2. Notice how `grouped` puts `g1` and `g2` into one resource. `databricks_grant` replaces everything that one principal holds on one object, so two resources for the same pair would undo each other.
3. Run `bash up.sh`. It initializes Terraform, validates the files, saves a plan, and applies exactly that saved plan. Read the plan's last summary line before the apply starts.
4. Run `bash lab.sh`. It reads the grants back from the workspace and plans a second time.
5. In **Catalog**, open `b2_ch16_dev` > `silver` > `appointments` > **Permissions**. Add one extra privilege by hand, then run `terraform plan` in the lab folder with the same variable and read the difference.
6. Remove the extra privilege, or let Terraform remove it with an apply, before you run `down.sh`.

## What to expect

- The first plan only creates. The second plan has exit code 0: nothing to change.
- The dev identity holds `MODIFY` and `SELECT` on the dev table and nothing on the prod table.
- The privilege that you added by hand appears in the next plan as a change to undo. This is drift, and the plan makes it visible.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `main.tf` | Terraform configuration |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `plan.json` | `lab.sh` | 6 |
| `grants.json` | `lab.sh` | 4 |
| `second-plan.json` | `lab.sh` | 1 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Terraform Registry, databricks/databricks provider 1.149.0, https://registry.terraform.io/providers/databricks/databricks/1.149.0/docs, read 23 December 2026
- Terraform Registry, "databricks_grant", https://registry.terraform.io/providers/databricks/databricks/latest/docs/resources/grant, read 23 December 2026
- HashiCorp, "terraform plan", https://developer.hashicorp.com/terraform/cli/commands/plan, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
