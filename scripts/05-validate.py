import subprocess, json, time
from pymongo import MongoClient
from pymongo.errors import OperationFailure

BATCH = 500

def get_conn(account, rg, sub):
    r = subprocess.run(
        f'az cosmosdb keys list --name {account} --resource-group {rg} --subscription {sub} --type connection-strings',
        shell=True, capture_output=True, text=True
    )
    data = json.loads(r.stdout)
    return data['connectionStrings'][0]['connectionString']

def safe_find(col, query={}, projection=None, retries=5):
    """Fetch all _id values matching query with retry on 429."""
    ids = set()
    for attempt in range(retries):
        try:
            cursor = col.find(query, projection or {"_id": 1}).batch_size(BATCH)
            for doc in cursor:
                ids.add(str(doc["_id"]))
            return ids
        except OperationFailure as e:
            if '16500' in str(e):
                wait = 3 * (attempt + 1)
                print(f"    429 throttle, waiting {wait}s...")
                time.sleep(wait)
            else:
                raise
    return ids

with open('scripts/config.json') as f:
    config = json.load(f)

src = config['source']
tgt = config['target']

print("Connecting to SOURCE...")
src_conn = get_conn(src['account_name'], src['resource_group'], src['subscription'])
src_client = MongoClient(src_conn)
src_db = src_client[config['database']]

print("Connecting to TARGET...")
tgt_conn = get_conn(tgt['account_name'], tgt['resource_group'], tgt['subscription'])
tgt_client = MongoClient(tgt_conn)
tgt_db = tgt_client[config['database']]

print()
print("=" * 72)
print("  COSMOS DB MIGRATION — DATA LOSS ANALYSIS")
print(f"  SOURCE: {src['account_name']}")
print(f"  TARGET: {tgt['account_name']}")
print("=" * 72)

# ─── BOOKINGS ───
print()
print("-" * 72)
print("  BOOKINGS: SOURCE'da olan ama TARGET'ta olmayan kayıtlar")
print("-" * 72)
print("  Fetching SOURCE _ids...")
src_ids = safe_find(src_db['bookings'])
print(f"    SOURCE total: {len(src_ids):,}")

print("  Fetching TARGET _ids...")
tgt_ids = safe_find(tgt_db['bookings'])
print(f"    TARGET total: {len(tgt_ids):,}")

missing = src_ids - tgt_ids
extra = tgt_ids - src_ids

print()
print(f"  SOURCE'da olup TARGET'ta OLMAYAN: {len(missing):,}  ← KAYIP")
print(f"  TARGET'ta olup SOURCE'da OLMAYAN: {len(extra):,}  ← post-cutover (beklenen)")

if missing:
    # Kayıp kayıtların detayını çek
    print()
    print(f"  İlk 10 kayıp kaydın detayı:")
    from bson import ObjectId
    
    # Tüm kayıp kayıtların timestamp'lerini çek
    all_missing_ts = []
    print(f"\n  Tüm {len(missing):,} kayıp kaydın timestamp analizi...")
    missing_list = list(missing)
    batch_size = 100
    for i in range(0, len(missing_list), batch_size):
        batch = missing_list[i:i+batch_size]
        for mid in batch:
            for attempt in range(5):
                try:
                    doc = src_db['bookings'].find_one(
                        {"_id": ObjectId(mid)}, 
                        {"bookingId": 1, "created_at": 1, "createdAt": 1}
                    )
                    if doc:
                        ts = doc.get("created_at") or doc.get("createdAt")
                        all_missing_ts.append({"_id": mid, "ts": ts, "bid": doc.get("bookingId", "N/A")})
                    break
                except OperationFailure:
                    time.sleep(2)
        print(f"    ...{min(i+batch_size, len(missing_list))}/{len(missing_list)} scanned", end="\r")
    
    print()
    if all_missing_ts:
        # Sort by timestamp
        ts_sorted = sorted([x for x in all_missing_ts if x["ts"]], key=lambda x: x["ts"])
        if ts_sorted:
            earliest = ts_sorted[0]
            latest = ts_sorted[-1]
            print(f"  EN ERKEN KAYIP:  {earliest['ts']}  (_id: {earliest['_id']}  bookingId: {earliest['bid']})")
            print(f"  EN GEÇ KAYIP:    {latest['ts']}  (_id: {latest['_id']}  bookingId: {latest['bid']})")
            print(f"  KAYIP ARALIK:    {earliest['ts']} → {latest['ts']}")
            
            # 5 dakikalık bucket analizi
            from collections import Counter
            buckets = Counter()
            for x in ts_sorted:
                if x["ts"]:
                    bucket = x["ts"].strftime("%H:%M") if hasattr(x["ts"], "strftime") else str(x["ts"])[:16]
                    buckets[bucket] += 1
            
            print(f"\n  DAKİKA BAZLI KAYIP DAĞILIMI (UTC):")
            for bucket in sorted(buckets.keys()):
                bar = "█" * min(buckets[bucket], 50)
                print(f"    {bucket}  {buckets[bucket]:>4} kayıp  {bar}")
    
    print(f"\n  İlk 10 kayıp kayıt:")
    for x in (ts_sorted[:10] if ts_sorted else []):
        print(f"    _id: {x['_id']}  bookingId: {x['bid']}  timestamp: {x['ts']}")

# ─── SESSIONS ───
print()
print("-" * 72)
print("  SESSIONS: SOURCE'da olan ama TARGET'ta olmayan kayıtlar")
print("-" * 72)
print("  Fetching SOURCE _ids...")
src_sess_ids = safe_find(src_db['sessions'])
print(f"    SOURCE total: {len(src_sess_ids):,}")

print("  Fetching TARGET _ids...")
tgt_sess_ids = safe_find(tgt_db['sessions'])
print(f"    TARGET total: {len(tgt_sess_ids):,}")

sess_missing = src_sess_ids - tgt_sess_ids
sess_extra = tgt_sess_ids - src_sess_ids

print()
print(f"  SOURCE'da olup TARGET'ta OLMAYAN: {len(sess_missing):,}  ← KAYIP")
print(f"  TARGET'ta olup SOURCE'da OLMAYAN: {len(sess_extra):,}  ← post-cutover (beklenen)")

# ─── VERDICT ───
print()
print("=" * 72)
print("  VERDICT")
print("=" * 72)

total_loss = len(missing) + len(sess_missing)
if total_loss == 0:
    print("  ✅ ZERO DATA LOSS — SOURCE'daki her kayıt TARGET'ta mevcut")
else:
    print(f"  ❌ DATA LOSS DETECTED: {total_loss:,} kayıt SOURCE'da var, TARGET'ta YOK")
    print(f"     Bookings:  {len(missing):,} kayıp")
    print(f"     Sessions:  {len(sess_missing):,} kayıp")

print()
print(f"  Post-cutover (TARGET extra): bookings +{len(extra):,}, sessions +{len(sess_extra):,} (beklenen)")
print("=" * 72)

src_client.close()
tgt_client.close()
