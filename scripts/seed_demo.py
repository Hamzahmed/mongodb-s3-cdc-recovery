from __future__ import annotations

import os
from datetime import datetime, timezone

from pymongo import MongoClient


client = MongoClient(os.environ["MONGO_URI"])
database = client["portfolio"]
customers = database["customers"]
reference = database["reference_data"]
now = datetime.now(timezone.utc)

for document in [
    {"_id": "customer-001", "email": "ada@example.test", "plan": "standard", "updated_at": now},
    {"_id": "customer-002", "email": "grace@example.test", "plan": "premium", "updated_at": now},
    {"_id": "customer-003", "email": "linus@example.test", "plan": "trial", "updated_at": now},
]:
    customers.replace_one({"_id": document["_id"]}, document, upsert=True)

reference.replace_one(
    {"_id": "plan-catalog"},
    {"_id": "plan-catalog", "plans": ["trial", "standard", "premium"], "updated_at": now},
    upsert=True,
)
print("seeded stream and batch demo collections")
client.close()
