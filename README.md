# Cosmos DB Zero-Downtime Cross-Subscription Migration

## Overview

Demonstrates a production-grade Cosmos DB (MongoDB API) migration between two Azure subscriptions with **zero downtime and zero data loss**, using continuous backup restore, cross-subscription account move, and change stream synchronization.

## Architecture

```
Source Subscription                        Target Subscription
┌────────────────────────────────┐         ┌────────────────────────────────┐
│ rg-cosmos-mig-src              │         │ rg-cosmos-mig-tgt              │
│                                │         │                                │
│ cosmos-src-{name}              │         │ cosmos-src-restored            │
│ (MongoDB API, Continuous BU)   │         │ (restored + moved from source) │
│                                │         │                                │
│ DB: migrationdb                │         │ DB: migrationdb                │
│ ├─ bookings (shard: bookingId) │         │ ├─ bookings                    │
│ └─ sessions (shard: sessionId) │         │ └─ sessions                    │
└────────────────────────────────┘         └────────────────────────────────┘
         ▲                                          ▲
         │ read/write                               │ read/write (after cutover)
         └──────────── Client ──────────────────────┘
                  (continuous 10 TPS)
```

## Configuration

All subscription IDs, account names, and resource group names are stored in `scripts/config.json`. Update these values before running:

```json
{
    "source": {
        "account_name": "<your-source-cosmos-account>",
        "resource_group": "rg-cosmos-mig-src",
        "subscription": "<source-subscription-id>"
    },
    "target": {
        "account_name": "cosmos-src-restored",
        "resource_group": "rg-cosmos-mig-tgt",
        "subscription": "<target-subscription-id>"
    },
    "active_connection": "source",
    "database": "migrationdb",
    "collection_bookings": "bookings",
    "collection_sessions": "sessions"
}
```

## Migration Strategy

```
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  Step 1-4:  Create infra + Seed SOURCE with ~100K docs (~1GB)      │
│  Step 5:    Start CLIENT (10 TPS continuous load)                  │
│  Step 6:    Start CHANGE STREAM CAPTURE (buffer to local file)     │
│  Step 7:    RESTORE SOURCE → COPY (same sub, point-in-time)       │
│  Step 8:    MOVE COPY → Target subscription (metadata only)        │
│  Step 9:    Update config target (NOT active_connection)           │
│  Step 10:   APPLY buffer to moved account + LIVE SYNC             │
│  Step 11:   Wait for LAG ≈ 0, then CUTOVER                       │
│  Step 12:   VALIDATE (zero data loss)                              │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Why Not mongodump?

For large production databases, mongodump is risky:

| Problem | Detail |
|---|---|
| **RU contention** | mongodump reads share the same RU pool as live traffic → production latency increases |
| **Cost** | Temporary RU increase (e.g., 400 → 10K RU/s) for hours = significant cost |
| **Duration** | 200GB at 10K RU/s = 6-12+ hours, unpredictable with throttling |
| **Network** | Data crosses network twice: Cosmos → client machine → Cosmos |
| **No checkpoint** | If it fails mid-way, start over |

**Restore uses backup storage → zero RU impact on production, Azure-internal, fast.**

### Why Not Cross-Subscription Restore Directly?

Azure Portal does not show cross-subscription targets in the restore dropdown. Official docs don't explicitly block it, but `same-sub restore + move` is the proven safe path. Move is metadata-only — data stays in the same region.

---

## Prerequisites

- Azure CLI logged in with access to both subscriptions
- Python 3.10+ with pymongo installed (`pip install pymongo`)
- ~$1 total cost for full demo (cleanup after)

---

## Project Files

| File | Purpose | When Used |
|---|---|---|
| `scripts/config.json` | Central configuration — subscription IDs, account names, database name, `active_connection` flag. All scripts read from this file. Cutover is triggered by changing `active_connection` from `"source"` to `"target"`. | Every step |
| `scripts/01-create-source.ps1` | Creates the Source Cosmos DB account in the source subscription with MongoDB API, continuous backup, and two sharded collections (`bookings`, `sessions`). | Step 1 (infra setup) |
| `scripts/02-create-target.ps1` | Creates the Target resource group in the target subscription. The actual target account will be the restored+moved copy, not a pre-created account. | Step 2 (infra setup) |
| `scripts/03-seed-data.py` | Seeds ~100K documents (~1GB) into the Source database — 50K bookings + 50K sessions with realistic payloads (passenger info, flight details, pricing). | Step 3 (data prep) |
| `scripts/client.py` | Continuous client generating 10 TPS (5 insert, 2 update, 3 read). Prints per-second success rate. Watches `config.json` every second — when `active_connection` changes to `"target"`, it automatically reconnects to the target account. No restart needed. | Steps 5–11 (runs continuously) |
| `scripts/04-change-stream.py` | Two modes: **`capture`** — listens to Source change stream and writes insert/update events to a local buffer file (`change_buffer.jsonl`). **`apply`** — replays the buffer to target, then opens a live sync from Source → Target with lag monitoring. | Steps 6, 10–11 |
| `scripts/change_buffer.jsonl` | Auto-generated buffer file. Each line is a JSON record of a change event captured from Source. Used as intermediate storage when the target account doesn't exist yet (during restore+move). | Auto-created in Step 6 |
| `scripts/migration_state.json` | Auto-generated state file. Stores T1 (capture start timestamp) and the last resume token. Used by `apply` mode to resume from the exact position where `capture` stopped. | Auto-created in Step 6 |
| `scripts/05-validate.py` | Post-migration validation. Compares Source vs Target by fetching all `_id` values and computing set difference: records in Source but missing in Target = data loss. Shows per-minute distribution of any gaps. | Step 12 (validation) |

### Terminal Layout

You will need **3 terminals** running simultaneously during migration:

```
┌─────────────────────────────────────────────────────────┐
│ Terminal A: CLIENT        │ Terminal B: CHANGE STREAM    │
│ python scripts/client.py  │ python scripts/04-...py      │
│ (runs entire migration)   │ (capture → apply → sync)     │
├───────────────────────────┴──────────────────────────────┤
│ Terminal C: INFRA / COMMANDS                             │
│ az cosmosdb restore ... / az resource move ...           │
│ (restore, move, validate, config edits)                  │
└──────────────────────────────────────────────────────────┘
```

---

## Step 1: Create Source Cosmos DB

**Terminal: infra**

Update `$SOURCE_SUB` in `scripts/01-create-source.ps1` if needed, then run:

```powershell
cd scripts
.\01-create-source.ps1
```

Or manually:

```powershell
az account set --subscription "<source-subscription-id>"

az group create --name rg-cosmos-mig-src --location germanywestcentral

az cosmosdb create `
  --name <your-source-account-name> `
  --resource-group rg-cosmos-mig-src `
  --kind MongoDB `
  --server-version "4.2" `
  --default-consistency-level Session `
  --locations regionName=germanywestcentral failoverPriority=0 isZoneRedundant=false `
  --backup-policy-type Continuous `
  --continuous-tier Continuous7Days `
  --enable-automatic-failover false
```

**Expected:** JSON blob with `"provisioningState": "Succeeded"` (~5-10 min)

> **Note:** West Europe may fail due to capacity constraints. Use another region like `germanywestcentral` if so.

---

## Step 2: Create Target Resource Group

**Terminal: infra**

```powershell
az account set --subscription "<target-subscription-id>"

az group create --name rg-cosmos-mig-tgt --location germanywestcentral
```

> We do NOT create a target Cosmos DB account. The restored+moved account will become our target.

---

## Step 3: Create Database and Collections on Source

**Terminal: infra**

```powershell
az account set --subscription "<source-subscription-id>"

# Create shared-throughput database (400 RU/s minimum)
az cosmosdb mongodb database create `
  --account-name <your-source-account-name> `
  --resource-group rg-cosmos-mig-src `
  --name migrationdb `
  --throughput 400

# Create bookings collection (sharded by bookingId)
az cosmosdb mongodb collection create `
  --account-name <your-source-account-name> `
  --resource-group rg-cosmos-mig-src `
  --database-name migrationdb `
  --name bookings `
  --shard "bookingId"

# Create sessions collection (sharded by sessionId)
az cosmosdb mongodb collection create `
  --account-name <your-source-account-name> `
  --resource-group rg-cosmos-mig-src `
  --database-name migrationdb `
  --name sessions `
  --shard "sessionId"
```

---

## Step 4: Seed Source with ~1GB Data

**Terminal: infra**

First, temporarily increase RU for faster seeding:

```powershell
az cosmosdb mongodb database throughput update `
  --account-name <your-source-account-name> `
  --resource-group rg-cosmos-mig-src `
  --name migrationdb `
  --throughput 4000
```

Then seed:

```powershell
python scripts/03-seed-data.py
```

**Expected output:**

```
Connecting to <your-source-account>...
Seeding bookings: 50000 documents...
  [500/50000] 142.3 docs/s
  [1000/50000] 145.1 docs/s
  ...
  [50000/50000] Done!
Seeding sessions: 50000 documents...
  ...
  [50000/50000] Done!

SEED COMPLETE: 100,000 documents in migrationdb
```

~7-10 minutes at 4000 RU/s.

---

## Step 5: Start Client (Continuous Load)

**Terminal A: client** — keep running throughout entire migration!

```powershell
python scripts/client.py
```

**Expected output:**

```
==========================================================================================
  COSMOS DB LIVE CLIENT — Connected to: SOURCE
  Target: 5 INSERT / 2 UPDATE / 3 READ per second
==========================================================================================
TIME         |     INSERT     |     UPDATE     |      READ      |       TOTAL        |    DB
------------------------------------------------------------------------------------------
14:47:40     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  SOURCE
14:47:41     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  SOURCE
```

Client reads `config.json` every second. When `active_connection` changes to `"target"`, client auto-switches. **Do not close this terminal.**

---

## Step 6: Start Change Stream Capture

**Terminal B: capture** — separate terminal

```powershell
python scripts/04-change-stream.py capture
```

**Expected output:**

```
======================================================================
  CHANGE STREAM CAPTURE STARTED
  T1 = 2026-04-08T11:51:32+00:00Z (unix: 1775638292)
  Source: <account> / migrationdb / bookings
  Buffer: scripts/change_buffer.jsonl
  Press Ctrl+C to stop
======================================================================
15:40:01     |        5 |        5 | Capturing...
15:40:02     |       12 |       12 | Capturing...
15:40:03     |       19 |       19 | Capturing...
```

Changes are buffered to `scripts/change_buffer.jsonl`. Resume token is saved in `scripts/migration_state.json` so apply can resume from exactly where capture stopped.

> **Cosmos DB MongoDB API limitation:** Change streams require `$match` + `$project` pipeline. Only `_id`, `fullDocument`, `ns`, `documentKey` are allowed in `$project`. `operationType` is NOT available — all changes are treated as upsert.

---

## Step 7: Restore (Same-Subscription Point-in-Time)

**Terminal C: restore** — separate terminal

```powershell
az account set --subscription "<source-subscription-id>"

$timestamp = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
Write-Host "Restore timestamp: $timestamp"

az cosmosdb restore `
  --account-name <your-source-account-name> `
  --target-database-account-name cosmos-src-restored `
  --resource-group rg-cosmos-mig-src `
  --restore-timestamp $timestamp `
  --location germanywestcentral `
  --databases-to-restore name=migrationdb collections=bookings sessions
```

**Expected:** JSON blob with `"provisioningState": "Succeeded"` (~5-15 min)

Key facts:
- Restore reads from backup storage — **zero RU impact on production**
- SOURCE continues running normally
- Client keeps writing to SOURCE
- Change stream capture keeps buffering

### Verify restore data:

```powershell
python -c "
import subprocess, json
r = subprocess.run('az cosmosdb keys list --name cosmos-src-restored --resource-group rg-cosmos-mig-src --type connection-strings', shell=True, capture_output=True, text=True)
cs = json.loads(r.stdout)['connectionStrings'][0]['connectionString']
from pymongo import MongoClient
c = MongoClient(cs)
db = c['migrationdb']
print(f'bookings: {db.bookings.count_documents({}):,}')
print(f'sessions: {db.sessions.count_documents({}):,}')
"
```

Should show 50,000+ bookings and 50,000 sessions.

---

## Step 8: Move Restored Account to Target Subscription

**Terminal C: move**

> **Important:** You must set the subscription context to the **source** subscription before running move. Otherwise you get `ResourceGroupNotFound`.

```powershell
az account set --subscription "<source-subscription-id>"

az resource move `
  --destination-subscription-id "<target-subscription-id>" `
  --destination-group "rg-cosmos-mig-tgt" `
  --ids "/subscriptions/<source-subscription-id>/resourceGroups/rg-cosmos-mig-src/providers/Microsoft.DocumentDB/databaseAccounts/cosmos-src-restored"
```

**Expected:** No output on success, returns to prompt in ~2-5 minutes. This is metadata-only — data stays in the same region.

### Verify move:

```powershell
az account set --subscription "<target-subscription-id>"
az cosmosdb show --name cosmos-src-restored --resource-group rg-cosmos-mig-tgt --query "{name:name, location:location}" -o table
```

Expected:

```
Name                  Location
--------------------  ----------------------
cosmos-src-restored   Germany West Central
```

---

## Step 9: Update Config Target + Increase Target RU

Update `scripts/config.json` — set target to the moved account. **Keep `active_connection` as `"source"`!**

```json
{
    "target": {
        "account_name": "cosmos-src-restored",
        "resource_group": "rg-cosmos-mig-tgt",
        "subscription": "<target-subscription-id>"
    },
    "active_connection": "source"
}
```

Increase RU on the moved account so apply/sync can keep up:

```powershell
az account set --subscription "<target-subscription-id>"
az cosmosdb mongodb database throughput update `
  --account-name cosmos-src-restored `
  --resource-group rg-cosmos-mig-tgt `
  --name migrationdb `
  --throughput 4000
```

---

## Step 10: Stop Capture → Start Apply

**Terminal B:**

1. Press `Ctrl+C` to stop capture
2. Run apply:

```powershell
python scripts/04-change-stream.py apply
```

**Expected output:**

```
======================================================================
  PHASE 1: APPLYING BUFFER → TARGET
  Target: cosmos-src-restored
  Buffer: scripts/change_buffer.jsonl
======================================================================
  Applied: 500 | Skipped: 0 | Errors: 0
  Applied: 1000 | Skipped: 0 | Errors: 0
  ...
  Applied: 19973 | Skipped: 0 | Errors: 0

  Buffer done: 19973 applied, 0 skipped, 0 errors

======================================================================
  PHASE 2: LIVE SYNC (SOURCE → TARGET)
  Press Ctrl+C to stop when ready for cutover
======================================================================

TIME         |   SYNCED |    TOTAL | STATUS
--------------------------------------------------------------------
15:44:00     |       49 |       49 | Live sync...
15:44:02     |       91 |       91 | Live sync...
```

**How it works:**
- **Phase 1:** Reads every line from `change_buffer.jsonl`, upserts each doc into TARGET
- **Phase 2:** Opens a new change stream on SOURCE using `resume_after` = last buffer token. This catches everything written after capture stopped. Then continues as live sync.

> Between capture stop and apply start, no data is lost. Change stream resume tokens allow resuming from the exact position. Changes accumulate server-side in Cosmos DB.

---

## Step 11: Cutover (ONLY when lag ≈ 0)

### ⚠️ CRITICAL: Verify Lag Before Cutover

**DO NOT cutover until live sync has caught up to real-time!**

The live sync output includes a real-time lag estimate. Watch for the lag to drop to `~0s` and the status to change to `READY`:

```
TIME         |   SYNCED |   ERRORS |                         LAG | STATUS
---------------------------------------------------------------------------
14:30:01     |       10 |        0 |                   ~18m 30s  | syncing
14:30:05     |       50 |        0 |                   ~15m 12s  | syncing
14:30:10     |      120 |        0 |                   ~10m 44s  | syncing
14:32:00     |     1500 |        0 |                    ~5m  3s  | syncing
14:35:00     |     3000 |        0 |                    ~2m 15s  | syncing
14:38:00     |     5000 |        0 |                      ~30s   | syncing
14:38:30     |     5200 |        0 |                       ~8s   | syncing
14:38:45     |     5300 |        0 |   ~0s ✅ READY FOR CUTOVER  | READY
14:38:46     |     5307 |        0 |   ~0s ✅ READY FOR CUTOVER  | READY
14:38:47     |     5314 |        0 |   ~0s ✅ READY FOR CUTOVER  | READY
```

**Wait until you see `READY FOR CUTOVER` consistently (multiple lines).** This means the change stream consumer has caught up to real-time and the lag is < 5 seconds.

> **Lesson Learned (Day 1):** We performed cutover while live sync still had ~18 minutes of lag. Result: 5,022 records in SOURCE were not yet synced to TARGET → data loss. On Day 2, we waited for `READY FOR CUTOVER` → zero data loss. **Never cutover with lag > 0.**

### Execute Cutover

When you see `READY FOR CUTOVER` in the live sync output, edit `scripts/config.json`:

```json
"active_connection": "target"
```

Note the exact timestamp when you save the file. This is your cutover timestamp.

**Expected client output:**

```
16:04:22     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  SOURCE
16:04:23     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  SOURCE

==========================================================================================
  >>> CUTOVER DETECTED! Switching to: TARGET <<<
==========================================================================================

16:04:31     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  TARGET
16:04:32     |     5/5  ✓     |     2/2  ✓     |     3/3  ✓     |   10/10  (100.0%)  |  TARGET
```

Observations:
- ~8 second gap between last SOURCE and first TARGET write (connection string fetch)
- **100% success rate on TARGET immediately**
- `DB` column switches from `SOURCE` to `TARGET`

After cutover, press `Ctrl+C` on Terminal B (live sync is no longer needed).

---

## Step 12: Validate (Zero Data Loss)

Stop the client (`Ctrl+C` on Terminal A), then run:

```powershell
python scripts/05-validate.py
```

**Expected output (zero data loss):**

```
========================================================================
  COSMOS DB MIGRATION — DATA LOSS ANALYSIS
  SOURCE: <your-source-account>
  TARGET: cosmos-src-restored
========================================================================

BOOKINGS: Records in SOURCE but missing in TARGET
------------------------------------------------------------------------
  Fetching SOURCE _ids...
    SOURCE total: 67,525
  Fetching TARGET _ids...
    TARGET total: 68,025

  In SOURCE but NOT in TARGET: 0  ← ZERO LOSS ✅
  In TARGET but NOT in SOURCE: 500  ← post-cutover writes (expected)

SESSIONS: Records in SOURCE but missing in TARGET
------------------------------------------------------------------------
  Fetching SOURCE _ids...
    SOURCE total: 50,000
  Fetching TARGET _ids...
    TARGET total: 50,000

  In SOURCE but NOT in TARGET: 0  ← ZERO LOSS ✅
  In TARGET but NOT in SOURCE: 0
```

**How to read the results:**

| Metric | Meaning |
|---|---|
| `In SOURCE but NOT in TARGET: 0` | **ZERO DATA LOSS** — every record from SOURCE exists in TARGET |
| `In TARGET but NOT in SOURCE: 500` | Expected — post-cutover writes went only to TARGET |
| TARGET total > SOURCE total | Normal — client continued writing to TARGET after cutover |

---

## Cleanup

```powershell
# Delete source resource group
az account set --subscription "<source-subscription-id>"
az group delete --name rg-cosmos-mig-src --yes --no-wait

# Delete target resource group
az account set --subscription "<target-subscription-id>"
az group delete --name rg-cosmos-mig-tgt --yes --no-wait
```

---

## File Reference

| File | Purpose |
|---|---|
| `scripts/config.json` | Connection config + active_connection flag (cutover switch) |
| `scripts/01-create-source.ps1` | Creates source Cosmos DB account |
| `scripts/02-create-target.ps1` | Creates target resource group |
| `scripts/03-seed-data.py` | Seeds ~100K docs (~1GB) into source |
| `scripts/client.py` | Continuous 10 TPS client (5 insert, 2 update, 3 read/sec) |
| `scripts/04-change-stream.py` | Change stream `capture` + `apply` modes |
| `scripts/05-validate.py` | Post-migration validation (_id set comparison) |
| `scripts/change_buffer.jsonl` | Change stream buffer (generated at runtime) |
| `scripts/migration_state.json` | T1 timestamp + resume tokens (generated at runtime) |

---

## Terminal Layout During Migration

```
┌─────────────────────────────────────────────────────────────────┐
│  Terminal A: client.py                                          │
│  (runs entire time — shows SOURCE → TARGET transition)          │
├─────────────────────────────────────────────────────────────────┤
│  Terminal B: 04-change-stream.py capture / apply                │
│  (capture during restore+move, then apply + live sync)          │
├─────────────────────────────────────────────────────────────────┤
│  Terminal C: az cosmosdb restore ... / az resource move ...     │
│  (restore, then move, then verify)                              │
└─────────────────────────────────────────────────────────────────┘
```

---

## Known Limitations — Cosmos DB MongoDB API

| Limitation | Impact | Workaround |
|---|---|---|
| Change stream requires `$match` + `$project` | Cannot use bare `collection.watch()` | Pipeline with specific projected fields |
| `$project` only allows `_id`, `fullDocument`, `ns`, `documentKey` | Cannot get `operationType` | Treat all changes as upsert (`replace_one` with `upsert=True`) |
| Change stream does not track deletes | Deleted documents are not captured | Rely on TTL-based expiry or soft-delete pattern |
| Portal doesn't show cross-subscription restore targets | Cannot restore cross-sub via portal | Use same-sub restore + `az resource move` |

---

## Lessons Learned

### What Works ✅
- Cosmos DB restore from continuous backup (~5 min for 1GB, zero RU impact on production)
- Cross-subscription move (metadata-only, ~2 min, data stays in same region)
- Client auto-detection of config change + seamless cutover (~8s reconnect gap, no data loss)
- 100% success rate on TARGET immediately after cutover
- Change stream buffer + apply mechanism with resume tokens (zero gap between capture stop and apply start)
- Lag monitoring in live sync — `READY FOR CUTOVER` indicator prevents premature cutover

### Day 1 vs Day 2 Comparison

| Metric | Day 1 (without lag check) | Day 2 (with lag check) |
|---|---|---|
| **Data loss** | 5,022 records | **0 records** |
| **Root cause** | Cutover while lag ~18min | Waited for lag ~0s |
| **Success rate** | ~93% | **100%** |
| **Downtime** | ~8s | ~8s |

### Key Risks ⚠️
- **Change stream lag:** If consumer speed < write speed, lag accumulates. **Never cutover until `READY FOR CUTOVER` is displayed.**
- **RU throttling:** Change stream reads and writes consume RU. Ensure sufficient RU (≥4000 for 10 TPS demo) on both accounts.
- **Config verification:** Always verify config target points to the correct (moved) account before running apply. Wrong target = writes to wrong account.
- **CLI subscription context:** `az resource move` requires the source subscription to be active. Always `az account set` before move.
- **Restore parameter format:** Use `name=... collections=...` not `DatabaseName=... CollectionNames=...`.

### Production Recommendations
- Use Azure Service Bus or Queue Storage instead of local file buffer (survive machine failure)
- Implement automated lag monitoring with threshold-based cutover gates (block cutover if lag > threshold)
- Run full rehearsal in non-prod measuring actual restore + move durations
- Temporarily increase RU on both accounts during migration window
- Plan cutover during off-peak hours to minimize delta data volume
- Keep SOURCE read-only for a rollback window before decommission
- For databases > 100GB: monitor RU consumption during change stream and adjust throughput accordingly

---

## Cost Summary

| Item | Duration | Cost |
|---|---|---|
| Source Cosmos DB (4000 RU/s) | ~4 hours | ~$0.50 |
| Target Cosmos DB (4000 RU/s) | ~2 hours | ~$0.25 |
| Restored account (400 RU/s) | ~1 hour | ~$0.03 |
| **Total** | | **~$0.78** |
