"""Initialize the local Airflow Simple Auth Manager before starting the API."""
import json
import os
from pathlib import Path
import secrets

USERS = "operator:admin,reader:viewer"


def initialize(path, users, all_admins):
    if all_admins.lower() != "false" or users != USERS:
        raise ValueError("Unexpected Airflow login configuration")
    if path.is_symlink():
        raise ValueError("Refusing a linked credential file")
    if not path.exists():
        credentials = {user: secrets.token_urlsafe(32) for user in ("operator", "reader")}
        with open(path, "x", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600)) as stream:
            json.dump(credentials, stream)
        return
    credentials = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(credentials, dict) or set(credentials) != {"operator", "reader"}
            or not all(isinstance(v, str) and len(v) >= 24 for v in credentials.values())
            or credentials["operator"] == credentials["reader"]):
        raise ValueError("Invalid local Airflow credential file")


if __name__ == "__main__":
    initialize(Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"]),
               os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS"],
               os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS"])
