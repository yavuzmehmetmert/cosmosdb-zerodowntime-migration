"""
Step 3: Seed Source Cosmos DB with ~1GB of realistic test data
Simulates booking/session data for migration demo
Target: ~50K bookings (~15KB each) + ~50K sessions (~5KB each) ≈ ~1GB
"""
import pymongo
import random
import string
import time
import sys
import subprocess
import json
import os
from datetime import datetime, timedelta

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(SCRIPT_DIR, "config.json")

def get_source_connection_string():
    with open(CONFIG_PATH, "r") as f:
        config = json.load(f)
    src = config["source"]
    result = subprocess.run(
        ["az", "cosmosdb", "keys", "list",
         "--name", src["account_name"],
         "--resource-group", src["resource_group"],
         "--subscription", src["subscription"],
         "--type", "connection-strings",
         "--query", "connectionStrings[0].connectionString",
         "-o", "tsv"],
        capture_output=True, text=True, timeout=30, shell=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Failed to get connection string: {result.stderr}")
    return result.stdout.strip(), config["database"]

SOURCE_CONN, DB_NAME = get_source_connection_string()

BOOKING_COUNT = 50_000
SESSION_COUNT = 50_000
BATCH_SIZE = 100

AIRLINES = ["KL", "AF", "DL", "VS", "AZ", "MU", "CZ", "SU", "KE", "GA"]
AIRPORTS = ["AMS", "CDG", "JFK", "LAX", "LHR", "FRA", "BCN", "FCO", "NRT", "SIN",
            "DXB", "HKG", "ICN", "BKK", "SYD", "GRU", "MEX", "YYZ", "ORD", "ATL"]
STATUSES = ["confirmed", "checked-in", "boarding", "completed", "cancelled", "rebooking"]
CABINS = ["economy", "premium_economy", "business", "first"]
MEAL_PREFS = ["standard", "vegetarian", "vegan", "halal", "kosher", "gluten-free"]
SEAT_TYPES = ["window", "aisle", "middle"]
PAYMENT_METHODS = ["credit_card", "debit_card", "ideal", "paypal", "apple_pay", "miles"]
DEVICES = ["mobile_ios", "mobile_android", "desktop_chrome", "desktop_firefox", "desktop_safari", "tablet"]
CHANNELS = ["web", "app", "partner-amadeus", "partner-sabre", "partner-travelport", "direct-booking"]

def random_id(prefix, length=8):
    return f"{prefix}-{''.join(random.choices(string.ascii_uppercase + string.digits, k=length))}"

def random_pnr():
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=6))

def random_segments(count=None):
    """Generate 1-4 flight segments (multi-leg journey)"""
    if count is None:
        count = random.choices([1, 2, 3, 4], weights=[30, 40, 20, 10])[0]
    segments = []
    prev_arr = random.choice(AIRPORTS)
    for _ in range(count):
        dep = prev_arr
        arr = random.choice([a for a in AIRPORTS if a != dep])
        airline = random.choice(AIRLINES)
        seg_date = datetime.utcnow() + timedelta(days=random.randint(1, 180))
        segments.append({
            "flightNumber": f"{airline}{random.randint(100, 9999)}",
            "departure": {"airport": dep, "terminal": f"T{random.randint(1,5)}", "gate": f"{random.choice('ABCDEFG')}{random.randint(1,99)}"},
            "arrival": {"airport": arr, "terminal": f"T{random.randint(1,4)}"},
            "scheduledDeparture": seg_date.isoformat(),
            "scheduledArrival": (seg_date + timedelta(hours=random.randint(1, 14))).isoformat(),
            "aircraft": random.choice(["B777-300ER", "A350-900", "B787-9", "A330-300", "A380-800", "B737-800", "E190"]),
            "cabin": random.choice(CABINS),
            "bookingClass": random.choice("JCDBMYHKLQTEVNXOS"),
            "seatPreference": random.choice(SEAT_TYPES),
            "mealPreference": random.choice(MEAL_PREFS),
            "baggageAllowance": {"pieces": random.randint(0, 3), "weightKg": random.choice([23, 32, 46])},
            "operatingCarrier": random.choice(AIRLINES),
            "status": random.choice(["confirmed", "waitlisted", "checked-in"])
        })
        prev_arr = arr
    return segments

def generate_passengers(count=None):
    """Generate 1-6 passengers"""
    if count is None:
        count = random.choices([1, 2, 3, 4, 5, 6], weights=[35, 30, 15, 10, 5, 5])[0]
    passengers = []
    for j in range(count):
        passengers.append({
            "paxId": random_id("PAX"),
            "title": random.choice(["Mr", "Mrs", "Ms", "Dr"]),
            "firstName": f"{''.join(random.choices(string.ascii_uppercase, k=1))}{''.join(random.choices(string.ascii_lowercase, k=random.randint(4,10)))}",
            "lastName": f"{''.join(random.choices(string.ascii_uppercase, k=1))}{''.join(random.choices(string.ascii_lowercase, k=random.randint(5,12)))}",
            "dateOfBirth": f"{random.randint(1950,2020)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}",
            "email": f"pax{random.randint(1000,99999)}@{''.join(random.choices(string.ascii_lowercase, k=5))}.com",
            "phone": f"+{random.randint(1,99)}{random.randint(100000000, 999999999)}",
            "frequentFlyer": {"program": random.choice(["FlyingBlue", "SkyMiles", "MilesAndMore", "none"]),
                              "number": random_id("FF", 10) if random.random() > 0.4 else None,
                              "tier": random.choice(["Explorer", "Silver", "Gold", "Platinum", "Ultimate"])},
            "passport": {"number": random_id("P", 9), "country": random.choice(["NL", "FR", "DE", "US", "GB", "JP", "KR", "BR"]),
                         "expiry": f"{random.randint(2026,2035)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}"},
            "specialRequests": random.sample(["wheelchair", "unaccompanied_minor", "extra_legroom", "bassinet", "oxygen", "none"], k=random.randint(0, 2))
        })
    return passengers

def generate_booking(i):
    created = datetime.utcnow() - timedelta(days=random.randint(0, 365), hours=random.randint(0, 23))
    segments = random_segments()
    passengers = generate_passengers()
    base_price = round(random.uniform(89.0, 3500.0), 2)
    taxes = round(base_price * random.uniform(0.08, 0.25), 2)

    return {
        "bookingId": random_id("BK"),
        "pnr": random_pnr(),
        "passengers": passengers,
        "segments": segments,
        "pricing": {
            "baseFare": base_price,
            "taxes": taxes,
            "surcharges": round(random.uniform(0, 150), 2),
            "totalPrice": round(base_price + taxes + random.uniform(0, 150), 2),
            "currency": random.choice(["EUR", "USD", "GBP", "JPY", "BRL"]),
            "paymentMethod": random.choice(PAYMENT_METHODS),
            "paymentStatus": random.choice(["paid", "pending", "refunded", "partial_refund"]),
            "invoiceNumber": random_id("INV", 12)
        },
        "status": random.choice(STATUSES),
        "contact": {
            "email": f"contact{i}@example-test.com",
            "phone": f"+31-{random.randint(100000000, 999999999)}",
            "language": random.choice(["nl", "fr", "en", "de", "es", "pt", "ja"])
        },
        "ancillaries": random.sample([
            {"type": "extra_baggage", "price": 45.0},
            {"type": "seat_selection", "price": 25.0},
            {"type": "lounge_access", "price": 55.0},
            {"type": "travel_insurance", "price": 35.0},
            {"type": "meal_upgrade", "price": 18.0},
            {"type": "priority_boarding", "price": 15.0},
            {"type": "wifi_package", "price": 12.0}
        ], k=random.randint(0, 4)),
        "rebookingHistory": [{"date": (created + timedelta(days=d)).isoformat(),
                              "reason": random.choice(["schedule_change", "customer_request", "weather", "operational"]),
                              "oldFlight": f"{random.choice(AIRLINES)}{random.randint(100,9999)}",
                              "newFlight": f"{random.choice(AIRLINES)}{random.randint(100,9999)}"} for d in range(random.randint(0, 3))],
        "notifications": [{"type": random.choice(["email", "sms", "push"]),
                           "event": random.choice(["booking_confirmed", "checkin_open", "gate_change", "delay", "boarding"]),
                           "sentAt": (created + timedelta(hours=h)).isoformat()} for h in range(random.randint(0, 5))],
        "createdAt": created,
        "updatedAt": created + timedelta(hours=random.randint(0, 720)),
        "source": "seed-data",
        "version": random.randint(1, 5)
    }

def generate_session(i):
    created = datetime.utcnow() - timedelta(hours=random.randint(0, 720))
    actions = random.randint(3, 15)
    return {
        "sessionId": random_id("SES", 24),
        "userId": f"user-{random.randint(1000, 999999)}",
        "device": random.choice(DEVICES),
        "channel": random.choice(CHANNELS),
        "ipAddress": f"{random.randint(1,255)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}",
        "userAgent": f"Mozilla/5.0 ({random.choice(['Windows NT 10.0', 'Macintosh', 'Linux x86_64', 'iPhone', 'Android'])}) {''.join(random.choices(string.ascii_lowercase, k=20))}",
        "actions": [{"step": s+1,
                     "action": random.choice(["search", "select_flight", "add_passenger", "select_seat", "add_ancillary", "payment_init", "payment_confirm", "confirmation"]),
                     "timestamp": (created + timedelta(seconds=s*random.randint(5, 120))).isoformat(),
                     "metadata": {"origin": random.choice(AIRPORTS), "destination": random.choice(AIRPORTS),
                                  "paxCount": random.randint(1, 6), "cabin": random.choice(CABINS)}} for s in range(actions)],
        "searchQueries": [{"origin": random.choice(AIRPORTS), "destination": random.choice(AIRPORTS),
                           "departDate": (datetime.utcnow() + timedelta(days=random.randint(1, 90))).strftime("%Y-%m-%d"),
                           "returnDate": (datetime.utcnow() + timedelta(days=random.randint(5, 100))).strftime("%Y-%m-%d"),
                           "resultCount": random.randint(5, 200),
                           "lowestPrice": round(random.uniform(50, 800), 2),
                           "responseTimeMs": random.randint(200, 5000)} for _ in range(random.randint(1, 5))],
        "outcome": random.choice(["booking_completed", "abandoned_search", "abandoned_payment", "error", "timeout"]),
        "createdAt": created,
        "expiresAt": created + timedelta(hours=24),
        "source": "seed-data"
    }

def main():
    print("=== Step 3: Seeding Source Cosmos DB (~1GB) ===")
    print(f"    Target: {BOOKING_COUNT} bookings + {SESSION_COUNT} sessions")
    client = pymongo.MongoClient(SOURCE_CONN)
    db = client[DB_NAME]

    total_bytes = 0
    start_time = time.time()

    # Seed bookings
    bookings = db["bookings"]
    existing = bookings.count_documents({})
    if existing > 0:
        print(f"\n    ⚠ bookings already has {existing} docs. Skipping existing, adding new.")

    print(f"\n[1/2] Inserting {BOOKING_COUNT} bookings (~15KB each)...")
    batch = []
    for i in range(BOOKING_COUNT):
        doc = generate_booking(i)
        batch.append(doc)
        if len(batch) >= BATCH_SIZE:
            try:
                bookings.insert_many(batch, ordered=False)
                total_bytes += sum(sys.getsizeof(str(d)) for d in batch)
            except pymongo.errors.BulkWriteError:
                pass  # skip duplicates
            elapsed = time.time() - start_time
            rate = (i + 1) / elapsed if elapsed > 0 else 0
            mb = total_bytes / (1024 * 1024)
            print(f"\r       {i+1}/{BOOKING_COUNT} ({rate:.0f} docs/s, ~{mb:.1f} MB)", end="", flush=True)
            batch = []
            time.sleep(0.3)  # RU throttling prevention
    if batch:
        try:
            bookings.insert_many(batch, ordered=False)
        except pymongo.errors.BulkWriteError:
            pass
    print(f"\n       ✓ {bookings.count_documents({})} bookings total")

    # Seed sessions
    sessions = db["sessions"]
    existing_s = sessions.count_documents({})
    if existing_s > 0:
        print(f"\n    ⚠ sessions already has {existing_s} docs. Skipping existing, adding new.")

    print(f"\n[2/2] Inserting {SESSION_COUNT} sessions (~5KB each)...")
    batch = []
    for i in range(SESSION_COUNT):
        doc = generate_session(i)
        batch.append(doc)
        if len(batch) >= BATCH_SIZE:
            try:
                sessions.insert_many(batch, ordered=False)
                total_bytes += sum(sys.getsizeof(str(d)) for d in batch)
            except pymongo.errors.BulkWriteError:
                pass
            elapsed = time.time() - start_time
            mb = total_bytes / (1024 * 1024)
            print(f"\r       {i+1}/{SESSION_COUNT} (~{mb:.1f} MB total)", end="", flush=True)
            batch = []
            time.sleep(0.3)
    if batch:
        try:
            sessions.insert_many(batch, ordered=False)
        except pymongo.errors.BulkWriteError:
            pass
    print(f"\n       ✓ {sessions.count_documents({})} sessions total")

    elapsed = time.time() - start_time
    mb = total_bytes / (1024 * 1024)
    client.close()
    print(f"\n=== Seed Complete ===")
    print(f"    Total: ~{mb:.1f} MB estimated")
    print(f"    Duration: {elapsed/60:.1f} minutes")

if __name__ == "__main__":
    main()
