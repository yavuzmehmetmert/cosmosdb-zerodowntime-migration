"""
Change Stream Capture & Apply for Cosmos DB Migration

Usage:
  python 04-change-stream.py capture   # Phase 1: Watch SOURCE, buffer changes to file
  python 04-change-stream.py apply     # Phase 2: Apply buffer to TARGET + continue live sync

Flow:
  1. Start 'capture' BEFORE restore+move (keeps running during migration)
  2. Do restore+move in another terminal
  3. After move done, run 'apply' to push buffered changes to moved account
  4. 'apply' drains buffer then continues live sync until you Ctrl+C
  5. Cutover client in config.json, then stop this script
"""

import json
import sys
import os
import time
import subprocess
from datetime import datetime, timezone
from pymongo import MongoClient
from bson import json_util, Timestamp

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(SCRIPT_DIR, "config.json")
BUFFER_FILE = os.path.join(SCRIPT_DIR, "change_buffer.jsonl")
STATE_FILE = os.path.join(SCRIPT_DIR, "migration_state.json")

# --- Connection String (Azure CLI, cached) ---
_conn_cache = {}

def get_connection_string(account_name, resource_group, subscription):
    if account_name in _conn_cache:
        return _conn_cache[account_name]
    result = subprocess.run(
        ["az", "cosmosdb", "keys", "list",
         "--name", account_name,
         "--resource-group", resource_group,
         "--subscription", subscription,
         "--type", "connection-strings",
         "--query", "connectionStrings[0].connectionString",
         "-o", "tsv"],
        capture_output=True, text=True, timeout=30, shell=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Azure CLI error: {result.stderr.strip()}")
    conn = result.stdout.strip()
    _conn_cache[account_name] = conn
    return conn

def load_config():
    with open(CONFIG_PATH) as f:
        return json.load(f)

def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {}

# ============================================================
# CAPTURE MODE
# ============================================================
def capture_mode():
    """Watch SOURCE change stream, buffer all changes to JSONL file"""
    config = load_config()
    src = config["source"]

    print("Connecting to SOURCE...")
    conn_str = get_connection_string(src["account_name"], src["resource_group"], src["subscription"])
    client = MongoClient(conn_str)
    db = client[config["database"]]
    bookings = db[config["collection_bookings"]]

    # Record T1
    T1 = datetime.now(timezone.utc)
    T1_unix = int(T1.timestamp())

    save_state({
        "T1": T1_unix,
        "T1_iso": T1.isoformat() + "Z",
        "status": "capturing",
        "buffer_file": BUFFER_FILE
    })

    # Clear old buffer
    if os.path.exists(BUFFER_FILE):
        os.remove(BUFFER_FILE)

    print(f"{'='*70}")
    print(f"  CHANGE STREAM CAPTURE STARTED")
    print(f"  T1 = {T1.isoformat()}Z (unix: {T1_unix})")
    print(f"  Source: {src['account_name']} / {config['database']} / {config['collection_bookings']}")
    print(f"  Buffer: {BUFFER_FILE}")
    print(f"  Press Ctrl+C to stop")
    print(f"{'='*70}")

    counts = {"upsert": 0, "total": 0}

    # Cosmos DB MongoDB API requires $match + $project pipeline
    # Project can ONLY include: _id, fullDocument, ns, documentKey
    pipeline = [
        {"$match": {"operationType": {"$in": ["insert", "update", "replace"]}}},
        {"$project": {"_id": 1, "fullDocument": 1, "ns": 1, "documentKey": 1}}
    ]

    with open(BUFFER_FILE, "a") as buf:
        try:
            with bookings.watch(pipeline=pipeline, full_document="updateLookup") as stream:
                print(f"\n{'TIME':<12} | {'UPSERTS':>8} | {'TOTAL':>8} | STATUS")
                print("-" * 68)
                last_print = time.time()

                for change in stream:
                    # operationType not available in $project, detect from fullDocument
                    doc = change.get("fullDocument")
                    key = change.get("documentKey")
                    
                    # Determine op type: if doc has same _id as key, could be insert or update
                    # We'll treat all as upsert during apply, so exact type doesn't matter
                    op = "upsert"

                    # Build buffer entry
                    entry = {
                        "ts": time.time(),
                        "op": op,
                        "key": json_util.dumps(key),
                        "doc": json_util.dumps(doc) if doc else None,
                        "token": json_util.dumps(change.get("_id"))
                    }
                    buf.write(json.dumps(entry) + "\n")
                    buf.flush()

                    counts["upsert"] += 1
                    counts["total"] += 1

                    # Print every second
                    now = time.time()
                    if now - last_print >= 1.0:
                        ts = datetime.now().strftime("%H:%M:%S")
                        print(f"{ts:<12} | {counts['upsert']:>8} | {counts['total']:>8} | Capturing...")
                        last_print = now

        except KeyboardInterrupt:
            pass

    print(f"\n{'='*70}")
    print(f"  CAPTURE STOPPED")
    print(f"  Upserts: {counts['upsert']}  |  Total: {counts['total']}")
    print(f"  Buffer: {BUFFER_FILE}")
    print(f"{'='*70}")

    state = load_state()
    state["status"] = "capture_stopped"
    state["total_buffered"] = counts["total"]
    save_state(state)


# ============================================================
# APPLY MODE
# ============================================================
def apply_mode():
    """Apply buffered changes to TARGET, then switch to live sync"""
    config = load_config()
    tgt = config["target"]
    src = config["source"]

    # --- Phase 1: Apply buffer ---
    print("Connecting to TARGET...")
    tgt_conn = get_connection_string(tgt["account_name"], tgt["resource_group"], tgt["subscription"])
    tgt_client = MongoClient(tgt_conn)
    tgt_db = tgt_client[config["database"]]
    tgt_col = tgt_db[config["collection_bookings"]]

    print(f"\n{'='*70}")
    print(f"  PHASE 1: APPLYING BUFFER → TARGET")
    print(f"  Target: {tgt['account_name']}")
    print(f"  Buffer: {BUFFER_FILE}")
    print(f"{'='*70}")

    applied = 0
    skipped = 0
    errors = 0
    error_msgs = []
    last_token = None

    if os.path.exists(BUFFER_FILE):
        with open(BUFFER_FILE) as f:
            for line in f:
                entry = json.loads(line)
                op = entry.get("op")
                last_token = entry.get("token")

                if not entry.get("doc"):
                    skipped += 1
                    continue

                try:
                    doc = json_util.loads(entry["doc"])
                    if op in ("insert", "update", "replace", "upsert"):
                        tgt_col.replace_one(
                            {"_id": doc["_id"]},
                            doc,
                            upsert=True
                        )
                        applied += 1
                    else:
                        skipped += 1
                except Exception as e:
                    errors += 1
                    msg = f"{op}: {str(e)[:80]}"
                    if len(error_msgs) < 5:
                        error_msgs.append(msg)

                if applied % 500 == 0 and applied > 0:
                    print(f"  Applied: {applied} | Skipped: {skipped} | Errors: {errors}")
    else:
        print(f"  No buffer file found. Skipping to live sync.")

    print(f"\n  Buffer done: {applied} applied, {skipped} skipped, {errors} errors")
    for msg in error_msgs:
        print(f"  ✗ {msg}")

    # --- Phase 2: Live sync ---
    print(f"\n{'='*70}")
    print(f"  PHASE 2: LIVE SYNC (SOURCE → TARGET)")
    print(f"  Press Ctrl+C to stop when ready for cutover")
    print(f"{'='*70}")

    print("Connecting to SOURCE for live sync...")
    src_conn = get_connection_string(src["account_name"], src["resource_group"], src["subscription"])
    src_client = MongoClient(src_conn)
    src_db = src_client[config["database"]]
    src_col = src_db[config["collection_bookings"]]

    live_counts = {"upsert": 0, "total": 0, "errors": 0}

    # Cosmos DB MongoDB API requires $match + $project pipeline
    # Project can ONLY include: _id, fullDocument, ns, documentKey
    pipeline = [
        {"$match": {"operationType": {"$in": ["insert", "update", "replace"]}}},
        {"$project": {"_id": 1, "fullDocument": 1, "ns": 1, "documentKey": 1}}
    ]

    def format_lag(seconds):
        """Human-readable lag string"""
        if seconds < 5:
            return f"  ~0s ✅ READY FOR CUTOVER"
        elif seconds < 60:
            return f" {seconds:.0f}s ⏳ catching up..."
        elif seconds < 3600:
            return f" {seconds/60:.1f}m ⏳ catching up..."
        else:
            return f" {seconds/3600:.1f}h ⏳ catching up..."

    try:
        # Try to resume from last token
        watch_kwargs = {"pipeline": pipeline, "full_document": "updateLookup"}
        if last_token:
            try:
                watch_kwargs["resume_after"] = json_util.loads(last_token)
            except Exception:
                pass  # If token expired, start fresh

        with src_col.watch(**watch_kwargs) as stream:
            print(f"\n{'TIME':<12} | {'SYNCED':>8} | {'ERRORS':>8} | {'LAG':>28} | STATUS")
            print("-" * 82)
            last_print = time.time()
            current_lag = None

            for change in stream:
                doc = change.get("fullDocument")
                if doc:
                    try:
                        tgt_col.replace_one(
                            {"_id": doc["_id"]},
                            doc,
                            upsert=True
                        )
                        live_counts["upsert"] += 1
                        live_counts["total"] += 1

                        # Calculate lag from document timestamp
                        doc_time = doc.get("updated_at") or doc.get("created_at") or doc.get("createdAt")
                        if doc_time and isinstance(doc_time, datetime):
                            if doc_time.tzinfo is None:
                                doc_time = doc_time.replace(tzinfo=timezone.utc)
                            current_lag = (datetime.now(timezone.utc) - doc_time).total_seconds()

                    except Exception as e:
                        live_counts["errors"] += 1
                        if live_counts["errors"] <= 5:
                            print(f"  ✗ Sync error: {str(e)[:80]}")

                now = time.time()
                if now - last_print >= 1.0:
                    ts = datetime.now().strftime("%H:%M:%S")
                    lag_str = format_lag(current_lag) if current_lag is not None else " calculating..."
                    status = "READY" if current_lag is not None and current_lag < 5 else "syncing"
                    print(f"{ts:<12} | {live_counts['upsert']:>8} | {live_counts['errors']:>8} | {lag_str:>28} | {status}")
                    last_print = now

    except KeyboardInterrupt:
        pass

    final_lag = f"{current_lag:.1f}s" if current_lag is not None else "unknown"
    print(f"\n{'='*70}")
    print(f"  LIVE SYNC STOPPED")
    print(f"  Synced: {live_counts['total']} | Errors: {live_counts['errors']}")
    print(f"  Final lag: {final_lag}")
    print(f"  Total applied (buffer + live): {applied + live_counts['total']}")
    print(f"{'='*70}")

    state = load_state()
    state["status"] = "sync_stopped"
    state["total_applied"] = applied + live_counts["total"]
    save_state(state)


# ============================================================
# MAIN
# ============================================================
if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("capture", "apply"):
        print("Usage:")
        print("  python 04-change-stream.py capture   # Buffer SOURCE changes to file")
        print("  python 04-change-stream.py apply     # Apply buffer to TARGET + live sync")
        print()
        print("Migration flow:")
        print("  1. Terminal A: python client.py              (keep running)")
        print("  2. Terminal B: python 04-change-stream.py capture  (keep running)")
        print("  3. Terminal C: Do restore + move")
        print("  4. Terminal B: Ctrl+C to stop capture")
        print("  5. Terminal B: python 04-change-stream.py apply")
        print("  6. After sync caught up: edit config.json active_connection=target")
        print("  7. Terminal B: Ctrl+C to stop live sync")
        sys.exit(1)

    if sys.argv[1] == "capture":
        capture_mode()
    else:
        apply_mode()
