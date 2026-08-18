from __future__ import annotations

import os
from datetime import datetime, timezone

from pymongo import MongoClient


client = MongoClient(os.environ["MONGO_URI"])
collection = client["portfolio"]["customers"]
now = datetime.now(timezone.utc)
collection.update_one(
    {"_id": "customer-001"},
    {"$set": {"plan": "premium", "updated_at": now}},
)
collection.replace_one(
    {"_id": "customer-004"},
    {"_id": "customer-004", "email": "margaret@example.test", "plan": "standard", "updated_at": now},
    upsert=True,
)
collection.delete_one({"_id": "customer-003"})
print("applied one update, one insert, and one delete")
client.close()
