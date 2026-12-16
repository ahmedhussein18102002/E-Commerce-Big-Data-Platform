"""Small, reproducible-format e-commerce session generator."""
from __future__ import annotations

import random
from datetime import datetime, timezone
from uuid import uuid4

EVENT_TYPES = ("view", "add_to_cart", "purchase")


def make_session(products, rng: random.Random, now=None, id_factory=None):
    if not products:
        raise ValueError("No products available")
    id_factory = id_factory or (lambda: str(uuid4()))
    now = now or (lambda: datetime.now(timezone.utc))
    product_id = rng.choice(products)
    session_id = id_factory()
    stages = ["view"]
    if rng.random() < 0.55:
        stages.append("add_to_cart")
        if rng.random() < 0.4:
            stages.append("purchase")
    return [
        {
            "event_id": id_factory(),
            "session_id": session_id,
            "product_id": product_id,
            "event_type": stage,
            "event_timestamp": now().isoformat(timespec="milliseconds"),
        }
        for stage in stages
    ]
