"""Initialize the local SimpleAuthManager password using the private environment."""
import json
import os
from pathlib import Path

path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
if not path.exists():
    password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        json.dump({"admin": password}, handle)
