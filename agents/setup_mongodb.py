"""
setup_mongodb.py — Verifies MongoDB Atlas connection (read-only on shared cluster).
Runbooks are stored locally in data/runbooks.json.
"""

import os
import json
from pathlib import Path

import certifi
from dotenv import load_dotenv
from pymongo import MongoClient

ENV_PATH = Path(__file__).parent.parent / ".env"
RUNBOOKS_PATH = Path(__file__).parent.parent / "data" / "runbooks.json"


def main():
    load_dotenv(ENV_PATH)

    mongo_uri = os.environ.get(
        "MONGODB_URI",
        "mongodb+srv://workshop-user:xr6PvJl9xZz1uoKa@cluster0.c79vrkg.mongodb.net/",
    )
    db_name = os.environ.get("MONGODB_DB", "vector_search")
    collection_name = os.environ.get("MONGODB_COLLECTION", "documents")

    print("[MONGODB] Connecting to Atlas cluster...")
    client = MongoClient(mongo_uri, tlsCAFile=certifi.where())
    db = client[db_name]
    collection = db[collection_name]

    # Verify read access — shared Atlas cluster is read-only for workshop-user
    count = collection.count_documents({})
    print(f"[MONGODB] Connected OK — {db_name}.{collection_name} has {count} documents (read-only)")

    client.close()

    # Show local runbooks that detector.py will use
    with open(RUNBOOKS_PATH) as f:
        runbooks = json.load(f)

    print(f"\n[RUNBOOKS] Loaded {len(runbooks)} local runbooks from data/runbooks.json:")
    for key, rb in runbooks.items():
        print(f"  - [{key}] {rb['title']} → {rb['recommended_action']}")

    print("\n[SETUP] Ready. MongoDB connection verified, runbooks loaded locally.")


if __name__ == "__main__":
    main()
