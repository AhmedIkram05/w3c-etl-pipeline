# Security policy

## Reporting a vulnerability

Report vulnerabilities through GitHub private vulnerability reporting (Security → Report a vulnerability, on the private security advisories for this repository). Do not file a public issue for anything that exposes credentials or data. There is no published security email for this project; use the GitHub reporting path above.

## Earlier credential incident

Earlier in this repository's history, a plaintext Azure SQL password and the real server hostname were committed to `pipeline/.env.example`, and an Airflow DAG carried a real Databricks job identifier as a fallback default. That fallback claim is stale today: the DAG now reads `os.environ.get("DATABRICKS_JOB_ID", "")` with an empty default, so no real job identifier sits in the code as a fallback.

Current state, verifiable from the working tree today:

| | status |
| --- | --- |
| Files at `HEAD` | scrubbed: placeholders only in example files |
| Git history | may still contain the earlier values in commits reachable from this clone's history; specific commit identifiers from earlier notes could not be resolved in this clone, so none are cited here as fact |
| Rotation | the earlier Azure estate is no longer alive (checked December 2026), so confirm there that the old credential can reach nothing: a deleted or decommissioned server makes the leaked credential dead, which is a valid outcome |

Scrubbing `HEAD` does not un-leak a value. A history rewrite removes it from future clones but cannot recall copies that already exist, and it breaks every existing clone. Rotation, or confirmed decommissioning of everything the credential could reach, is the real remediation; a rewrite is optional cleanup.

### Rotation runbook (repo owner)

1. Rotate the Azure SQL login password (Portal → SQL database → Connection strings, or `ALTER LOGIN <user> WITH PASSWORD = ...`). If the SQL server is deleted, confirm the credential is dead and record that here.
2. Rotate the Databricks personal access token if one was ever pasted into an env file. A job identifier on its own is not a secret (the workspace URL plus a token is).
3. Update the secret store the deployment reads from, then `pipeline/.env` locally. Never commit the new value.
4. Verify: the pipeline connection check must succeed with the new credential and fail with the old one. Record the date here.

### Until rotation is confirmed

Treat the earlier Azure SQL credential as compromised: no new database may reuse that password, and anything reachable with it should be considered readable.

## Prevention

- `pipeline/.env` is gitignored; only `*.example` / `*.template` files are tracked, and they must contain placeholders (`<change-me>`, `your-...`) rather than values.
- `tests/test_secret_hygiene.py` fails the build when a tracked file assigns a value that looks like a real secret to a secret-named variable.
- Secret scanning: enable GitHub push protection in repository settings; it rejects a commit containing a recognised credential before it reaches history.
