"""
Cosmos DB Live Client — Continuous Traffic Generator
Generates 100 TPS: 50 INSERT, 20 UPDATE, 30 READ
Reads config.json every second to detect connection switch (cutover)
"""

import json
import os
import time
import random
import string
import subprocess
import threading
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from pymongo import MongoClient
from pymongo.errors import PyMongoError
import os

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(SCRIPT_DIR, "config.json")

# --- Connection String Cache ---
_conn_cache = {}

def get_cosmos_connection_string(account_name, resource_group, subscription):
    """Fetch connection string from Azure CLI (cached per account)"""
    cache_key = account_name
    if cache_key in _conn_cache:
        return _conn_cache[cache_key]
    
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
        raise RuntimeError(f"Failed to get connection string for {account_name}: {result.stderr}")
    
    conn_str = result.stdout.strip()
    _conn_cache[cache_key] = conn_str
    return conn_str

# --- Config Management ---
def load_config():
    with open(CONFIG_PATH, "r") as f:
        return json.load(f)

def get_connection_string(config):
    if config["active_connection"] == "source":
        src = config["source"]
        conn = get_cosmos_connection_string(src["account_name"], src["resource_group"], src["subscription"])
        return conn, "SOURCE"
    else:
        tgt = config["target"]
        conn = get_cosmos_connection_string(tgt["account_name"], tgt["resource_group"], tgt["subscription"])
        return conn, "TARGET"

# --- Document Generators ---
def generate_booking():
    """~500 byte booking document"""
    now = datetime.now(timezone.utc)
    booking_id = f"BK-{''.join(random.choices(string.ascii_uppercase + string.digits, k=8))}"
    return {
        "bookingId": booking_id,
        "type": "booking",
        "pnr": ''.join(random.choices(string.ascii_uppercase + string.digits, k=6)),
        "passenger": {
            "first": random.choice(["Jan", "Marie", "Pieter", "Anne", "Bas", "Mart"]),
            "last": random.choice(["de Vries", "Jansen", "Bakker", "Visser", "Smit"]),
        },
        "flight": f"KL{random.randint(1000, 9999)}",
        "origin": random.choice(["AMS", "CDG", "LHR", "FRA", "BCN"]),
        "destination": random.choice(["JFK", "NRT", "SIN", "DXB", "LAX"]),
        "status": random.choice(["confirmed", "pending", "checked-in"]),
        "created_at": now,
        "updated_at": now,
        "seq": int(time.time() * 1000)
    }

# Keep track of recent bookingIds for efficient read/update (shard key filter)
recent_bookingIds = []
RECENT_IDS_MAX = 500

def do_insert(collection):
    doc = generate_booking()
    collection.insert_one(doc)
    recent_bookingIds.append(doc["bookingId"])
    if len(recent_bookingIds) > RECENT_IDS_MAX:
        recent_bookingIds.pop(0)
    return doc["bookingId"]

def do_update(collection):
    if not recent_bookingIds:
        return False
    bid = random.choice(recent_bookingIds)
    collection.update_one(
        {"bookingId": bid},
        {"$set": {
            "status": random.choice(["confirmed", "checked-in", "rebooked", "cancelled"]),
            "updated_at": datetime.now(timezone.utc)
        }}
    )
    return True

def do_read(collection):
    if not recent_bookingIds:
        return False
    bid = random.choice(recent_bookingIds)
    doc = collection.find_one({"bookingId": bid})
    return doc is not None

# --- Main Loop ---
def run_client():
    config = load_config()
    conn_str, db_label = get_connection_string(config)
    
    client = MongoClient(conn_str, serverSelectionTimeoutMS=5000)
    db = client[config["database"]]
    collection = db[config["collection_bookings"]]
    
    print("=" * 90)
    print(f"  COSMOS DB LIVE CLIENT — Connected to: {db_label}")
    print(f"  Target: 5 INSERT / 2 UPDATE / 3 READ per second")
    print("=" * 90)
    print(f"{'TIME':<12} | {'INSERT':^14} | {'UPDATE':^14} | {'READ':^14} | {'TOTAL':^18} | {'DB':^8}")
    print("-" * 90)

    while True:
        sec_start = time.time()
        
        # Check config for connection switch
        try:
            new_config = load_config()
            new_conn_str, new_label = get_connection_string(new_config)
            if new_label != db_label:
                # CONNECTION SWITCH!
                cutover_ts = datetime.now(timezone.utc)
                cutover_unix = int(cutover_ts.timestamp())
                print(f"\n{'='*90}")
                print(f"  >>> CUTOVER DETECTED! Switching to: {new_label} <<<")
                print(f"  >>> Cutover timestamp: {cutover_ts.isoformat()} (unix: {cutover_unix})")
                print(f"{'='*90}\n")
                
                # Save cutover timestamp to migration_state.json
                try:
                    state_file = os.path.join(os.path.dirname(__file__), "migration_state.json")
                    if os.path.exists(state_file):
                        with open(state_file, "r") as f:
                            state = json.load(f)
                    else:
                        state = {}
                    state["cutover_ts"] = cutover_unix
                    state["cutover_iso"] = cutover_ts.isoformat()
                    state["cutover_from"] = db_label
                    state["cutover_to"] = new_label
                    with open(state_file, "w") as f:
                        json.dump(state, f, indent=2)
                except Exception as e:
                    print(f"  Warning: could not save cutover state: {e}")
                
                client.close()
                conn_str = new_conn_str
                db_label = new_label
                config = new_config
                client = MongoClient(conn_str, serverSelectionTimeoutMS=5000)
                db = client[config["database"]]
                collection = db[config["collection_bookings"]]
                print(f"{'TIME':<12} | {'INSERT':^14} | {'UPDATE':^14} | {'READ':^14} | {'TOTAL':^18} | {'DB':^8}")
                print("-" * 90)
        except Exception:
            pass  # config read error, continue with current connection
        
        # Define operations for this second
        ops = (
            [("insert", do_insert, collection)] * 5 +
            [("update", do_update, collection)] * 2 +
            [("read", do_read, collection)] * 3
        )
        random.shuffle(ops)
        
        results = {"insert": [0, 0], "update": [0, 0], "read": [0, 0]}  # [success, fail]
        errors = []  # collect error messages
        
        with ThreadPoolExecutor(max_workers=20) as executor:
            futures = {}
            for op_type, op_func, col in ops:
                future = executor.submit(op_func, col)
                futures[future] = op_type
            
            for future in as_completed(futures):
                op_type = futures[future]
                try:
                    future.result()
                    results[op_type][0] += 1
                except Exception as e:
                    results[op_type][1] += 1
                    err_msg = str(e)[:120]  # truncate long errors
                    errors.append(f"  ✗ {op_type.upper()}: {err_msg}")
        
        # Stats
        i_ok, i_fail = results["insert"]
        u_ok, u_fail = results["update"]
        r_ok, r_fail = results["read"]
        total_ok = i_ok + u_ok + r_ok
        total_all = total_ok + i_fail + u_fail + r_fail
        pct = (total_ok / total_all * 100) if total_all > 0 else 0
        
        now = datetime.now().strftime("%H:%M:%S")
        
        i_str = f"{i_ok:>2}/{i_ok+i_fail:<2} {'✓' if i_fail==0 else '✗'}"
        u_str = f"{u_ok:>2}/{u_ok+u_fail:<2} {'✓' if u_fail==0 else '✗'}"
        r_str = f"{r_ok:>2}/{r_ok+r_fail:<2} {'✓' if r_fail==0 else '✗'}"
        t_str = f"{total_ok:>3}/{total_all:<3} ({pct:>5.1f}%)"
        
        print(f"{now:<12} | {i_str:^14} | {u_str:^14} | {r_str:^14} | {t_str:^18} | {db_label:^8}")
        
        # Print error details if any failures
        if errors:
            # Deduplicate similar errors
            unique_errors = list(dict.fromkeys(errors))
            for err in unique_errors[:5]:  # max 5 unique errors per second
                print(f"\033[91m{err}\033[0m")  # red text
        
        # Sleep remaining time to hit 1-second cadence
        elapsed = time.time() - sec_start
        if elapsed < 1.0:
            time.sleep(1.0 - elapsed)

if __name__ == "__main__":
    try:
        run_client()
    except KeyboardInterrupt:
        print("\n\nClient stopped.")
