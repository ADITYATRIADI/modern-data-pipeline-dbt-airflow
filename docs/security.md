# Sign in to local Airflow

Choose the environment and open its URL. Airflow runs on the Windows machine through Docker Desktop. Only the Airflow service publishes a UI port, bound to IPv4 loopback.

| Environment | URL | Password file relative to the repository |
| --- | --- | --- |
| DEV | http://localhost:8080 | `.airflow-auth/passwords.json` |
| UAT | http://localhost:8081 | `runtime/uat/.airflow-auth/passwords.json` |
| PROD | http://localhost:8082 | `runtime/prod/.airflow-auth/passwords.json` |

Use **reader** (viewer) for monitoring. Use **operator** (administrator) for triggering DAGs, changing schedules or managing Airflow. The first startup generates two independent passwords per environment. They are separate from PostgreSQL and Gmail. To copy the DEV reader password without printing it, run this in PowerShell from the project root.

```powershell
(Get-Content -Raw .\.airflow-auth\passwords.json | ConvertFrom-Json).reader | Set-Clipboard
```

Change the file path for UAT or PROD and use `.operator` for administration. Paste into the password field, then clear the clipboard and any clipboard history. Use separate browser profiles for simultaneous logins because localhost cookies can be shared across ports.

## Protect the credentials

The [Airflow Simple Auth Manager](https://airflow.apache.org/docs/apache-airflow/3.1.5/core-concepts/auth-manager/simple/index.html) is for local development and testing. Even local PROD is a rehearsal. Keep these services off public networks. Use a production identity provider and HTTPS before deploying to a shared server.

The JSON files contain plaintext credentials. Keep them private with Windows folder permissions. Never commit them, send them in chat, or share screenshots of them. Git ignores the folders and Docker excludes them from the build context. Anyone with access to the Docker host or project files may still control the services. Restrict who can change DAG code.

To rotate a password, stop the selected Airflow service during an idle period, replace the corresponding JSON value with a unique random password of at least 24 characters from a password manager, save as UTF-8 without BOM and start the service. The startup check rejects malformed or incomplete files. Existing sessions may remain valid until expiry.

## Upgrade a running legacy installation

Skip this section for new installations or environments already migrated. Before running Compose up with the new configuration, use this one-time migration from the project root for each running legacy environment. Substitute the actual DEV env file if different. Wait for running DAGs to finish.

```powershell
.\venv\Scripts\python.exe -m ingestion.migrate_airflow dev --env-file "./.env"
.\venv\Scripts\python.exe -m ingestion.migrate_airflow uat --env-file .env.uat
.\venv\Scripts\python.exe -m ingestion.migrate_airflow prod --env-file .env.prod
```

The helper stops the old standalone service, archives its metadata database and logs under `runtime/<environment>/airflow-migration/`, checks the copied database and recreates only Airflow. Keep these private archives until you have verified login, run counts and logs. If migration fails, inspect the existing container and volume before retrying. Never overwrite a populated volume.

Metadata and task logs now live in the Compose project's named `airflow-state` volume. Keep the same Compose project name. Avoid `docker compose down -v` because it deletes named volumes. Warehouse backups do not include Airflow state or credentials.
