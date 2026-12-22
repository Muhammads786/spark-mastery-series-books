# Lab b2-ch15: A pull request, a gate and a deployment

Book 2, Chapter 15. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- An account-level CLI profile in `B2_ACCOUNT_PROFILE` and the account ID in `B2_DATABRICKS_ACCOUNT_ID`: `up.sh` gives you the Service Principal User role on the lab's own service principal, which a job's `run_as` setting needs.
- `git` with a user name and an email configured, and `gh auth setup-git` run once. The lab repository is new and private, and it is not the book's code repository.
- Workspace administrator rights, so that `down.sh` can list and delete the jobs that the deployment identity owns.
- `git` with a user name and an email configured. The lab repository is new and private, and it is not the book's code repository.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `repo/.github/workflows/healix-ci.yml` beside the listing in Section 15.3. The triggers, the `needs` lines, the `if` lines and the `prod` environment are the same. The lab adds runners, pinned tools, and sign-in without a stored password.
2. Run `bash up.sh`. It creates the two catalogs, a deployment identity, a private repository from the folder `repo/`, the environments `dev` and `prod`, and one federation policy for each environment.
3. On GitHub, open the repository's **Settings** > **Environments** > `prod`. If your plan offers required reviewers for private repositories, add yourself; `lab.sh` then waits until you approve.
4. Run `bash lab.sh`. It opens a pull request, waits for the checks, merges, and waits for the deployment.
5. Open the two workflow runs in the **Actions** tab. In the pull request's run, look at the two skipped jobs; in the run on `main`, open `deploy-prod` and read the `bundle deploy` step.

## What to expect

- The pull request's run has `test` green and both deployments skipped.
- The run on `main` has all three jobs green, and the workspace has two new jobs that the service principal owns.
- No secret is stored in the repository: the two variables are a URL and an identifier, and neither is a password.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `repo/databricks.yml` | bundle with the targets dev and prod |
| `repo/src/healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `repo/README.md` | front page of the lab repository |
| `repo/requirements-test.txt` | test tool, pinned |
| `repo/.gitignore` | files that are not committed |
| `repo/tests/test_healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `repo/.github/workflows/healix-ci.yml` | GitHub Actions workflow |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `pr-run.json` | `lab.sh` | 3 |
| `main-run.json` | `lab.sh` | 4 |
| `deployed.json` | `lab.sh` | 3 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Declarative Automation Bundles", https://docs.databricks.com/aws/en/dev-tools/bundles/, read 23 December 2026
- Databricks, "Bundle deployment modes", https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes, read 23 December 2026
- Databricks, "Roles for managing service principals", https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl, read 23 December 2026
- Databricks CLI, "account access-control" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-access-control-commands, read 23 December 2026
- Databricks CLI, "grants" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/grants-commands, read 23 December 2026
- Databricks, "Enable workload identity federation for GitHub Actions", https://docs.databricks.com/aws/en/dev-tools/auth/provider-github, read 23 December 2026
- GitHub, "OpenID Connect reference", https://docs.github.com/en/actions/reference/security/oidc, read 23 December 2026
- GitHub, "Managing environments for deployment", https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments, read 23 December 2026

## Notes

- The action tags are readable names for this draft. The first real run records the commit SHAs, and the workflow is then pinned to them.
- `databricks/setup-cli` publishes no version tag that this draft could confirm, so the workflow names its main branch until the SHA is recorded.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
