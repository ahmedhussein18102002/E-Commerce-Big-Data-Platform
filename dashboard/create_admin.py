"""Create an admin only on first launch; never overwrite an existing password."""
import os

from superset.app import create_app
from superset.extensions import appbuilder

app = create_app()
with app.app_context():
    manager = appbuilder.sm
    if not manager.find_user(username="admin"):
        role = manager.find_role("Admin")
        if role is None:
            raise RuntimeError("Superset Admin role missing; run superset init first")
        user = manager.add_user("admin", "Local", "Admin", "admin@example.invalid", role, os.environ["SUPERSET_ADMIN_PASSWORD"])
        if not user:
            raise RuntimeError("Unable to create Superset admin")
