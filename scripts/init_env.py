"""Create private local settings without overwriting existing credentials."""
from __future__ import annotations

import base64
import os
from pathlib import Path
import secrets
import sys
import uuid

SECRETS = {
    "KAFKA_CLUSTER_ID": lambda: base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("="),
    "AWS_ACCESS_KEY_ID": lambda: secrets.token_hex(10),
    "AWS_SECRET_ACCESS_KEY": lambda: secrets.token_urlsafe(32),
    "POSTGRES_PASSWORD": lambda: secrets.token_urlsafe(32),
    "AIRFLOW_ADMIN_PASSWORD": lambda: secrets.token_urlsafe(48),
    "AIRFLOW_DB_PASSWORD": lambda: secrets.token_urlsafe(48),
    "AIRFLOW_JWT_SECRET": lambda: secrets.token_urlsafe(48),
    "SUPERSET_ADMIN_PASSWORD": lambda: secrets.token_urlsafe(48),
    "SUPERSET_SECRET_KEY": lambda: secrets.token_urlsafe(48),
    "WAREHOUSE_READER_PASSWORD": lambda: secrets.token_urlsafe(48),
}


def initialize(root: Path) -> bool:
    target = root / ".env"
    template = root / ".env.example"
    if target.exists():
        existing = target.read_text(encoding="utf-8")
        # Refuse the example's placeholders instead of silently starting with them.
        if any(
            f"{name}=GENERATE_ME" in existing
            for name in SECRETS
        ):
            raise ValueError("Existing .env contains GENERATE_ME placeholders. Replace them with private values, or move the file aside and rerun make env.")
        # Upgrade older Phase 0 files without replacing any value or credential.
        present = {line.split("=", 1)[0].strip() for line in existing.splitlines()
                   if "=" in line and not line.lstrip().startswith("#")}
        new_lines = []
        for line in template.read_text(encoding="utf-8").splitlines():
            if not line or line.startswith("#") or "=" not in line:
                continue
            name, value = line.split("=", 1)
            if name not in present:
                new_lines.append(f"{name}={SECRETS[name]() if name in SECRETS else value}")
        if new_lines:
            with target.open("a", encoding="utf-8") as writer:
                writer.write("\n" + "\n".join(new_lines) + "\n")
            print("Added missing later-phase settings; existing values unchanged.")
        return False

    content = template.read_text(encoding="utf-8")
    for name, create in SECRETS.items():
        placeholder = f"{name}=GENERATE_ME"
        if content.count(placeholder) != 1:
            raise ValueError(f"Missing or duplicated template entry: {name}")
        content = content.replace(placeholder, f"{name}={create()}")
    # Exclusive creation prevents clobbering a concurrently created file.
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as writer:
        writer.write(content)
    return True


def main() -> int:
    try:
        created = initialize(Path(__file__).resolve().parents[1])
    except (OSError, ValueError) as exc:
        print(f"Could not initialize local settings: {exc}", file=sys.stderr)
        return 1
    print("Created private .env." if created else "Existing .env kept unchanged.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
