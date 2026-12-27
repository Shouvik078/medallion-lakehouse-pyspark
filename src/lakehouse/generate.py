"""Synthetic hotel-booking feeds from two fragmented Property Management Systems.

PMS_A and PMS_B describe the same business events with different column names,
date formats and status vocabularies. Batch 2 contains updates and cancellations
of batch-1 bookings, so the Silver layer has real changes to capture.
"""
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

PROPERTIES = {f"P{n:03d}": city for n, city in enumerate(
    ["Delhi", "Mumbai", "Bengaluru", "Pune", "Jaipur", "Goa", "Chennai", "Kolkata"], 1)}


def _booking(i, rng, start):
    check_in = start + timedelta(days=rng.randint(0, 40))
    nights = rng.randint(1, 5)
    rate = rng.choice([3200, 4500, 5200, 6800, 9000])
    return {
        "id": f"B{i:05d}", "property": rng.choice(list(PROPERTIES)),
        "check_in": check_in, "check_out": check_in + timedelta(days=nights),
        "amount": rate * nights, "status": "CONFIRMED",
        "ts": datetime(2026, 1, 1, rng.randint(0, 23), rng.randint(0, 59)),
    }


def _write(path, rows_a, rows_b):
    path.mkdir(parents=True, exist_ok=True)
    with open(path / "pms_a.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["booking_id", "property_id", "check_in", "check_out", "amount", "status", "updated_at"])
        for r in rows_a:
            w.writerow([r["id"], r["property"], r["check_in"].isoformat(), r["check_out"].isoformat(),
                        r["amount"], r["status"], r["ts"].strftime("%Y-%m-%d %H:%M:%S")])
    with open(path / "pms_b.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["res_id", "hotel", "arrival", "departure", "total", "state", "modified"])
        for r in rows_b:
            state = {"CONFIRMED": "BOOKED", "CANCELLED": "CXL", "CHECKED_OUT": "DONE"}[r["status"]]
            w.writerow([r["id"], r["property"], r["check_in"].strftime("%d-%m-%Y"), r["check_out"].strftime("%d-%m-%Y"),
                        r["amount"], state, r["ts"].strftime("%d-%m-%Y %H:%M")])


def generate(out_dir="data/raw", n=400, seed=7):
    rng = random.Random(seed)
    base = Path(out_dir)
    start = date(2026, 1, 10)
    bookings = [_booking(i, rng, start) for i in range(n)]
    split = lambda rows: ([r for r in rows if int(r["id"][1:]) % 2 == 0], [r for r in rows if int(r["id"][1:]) % 2])
    _write(base / "batch_1", *split(bookings))

    # Batch 2: ~15% updated (new dates/amount), ~10% cancelled, plus 30 new bookings.
    changed = []
    for b in rng.sample(bookings, int(n * 0.25)):
        c = dict(b)
        c["ts"] = b["ts"] + timedelta(days=2, hours=rng.randint(0, 5))
        if rng.random() < 0.4:
            c["status"] = "CANCELLED"
        else:
            c["check_out"] = b["check_out"] + timedelta(days=1)
            c["amount"] = int(b["amount"] * 1.2)
        changed.append(c)
    changed += [_booking(n + i, rng, start) | {"ts": datetime(2026, 1, 3, 9, i)} for i in range(30)]
    _write(base / "batch_2", *split(changed))
    # Re-delivered duplicate row, a realistic feed problem the pipeline must absorb.
    return base


if __name__ == "__main__":
    print("generated", generate())
