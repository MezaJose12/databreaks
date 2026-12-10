"""
make_synthetic_tlc.py - SOLO PARA PRUEBAS SIN INTERNET.

Genera archivos Parquet pequeños que imitan los esquemas reales de NYC TLC (yellow, green,
fhvhv) con errores inyectados a propósito, y un taxi_zone_lookup.csv de 265 zonas.
Permite probar el pipeline completo en minutos. En la entrega real se usan los archivos
oficiales descargados por el notebook 01.

Uso:  python tests/make_synthetic_tlc.py --root . --rows 4000
"""
import os
import argparse
import random
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

FILES = [("yellow", 2023, 1), ("yellow", 2023, 2), ("yellow", 2023, 3), ("yellow", 2023, 4),
         ("green", 2023, 1), ("green", 2023, 2), ("fhvhv", 2023, 1),
         ("yellow", 2022, 1), ("yellow", 2022, 2), ("yellow", 2021, 1), ("yellow", 2020, 1)]


def rand_trip(rng, y, m):
    start = datetime(y, m, 1) + timedelta(seconds=rng.randint(0, 27 * 86400))
    dist = round(rng.uniform(0.3, 18), 2)
    dur = int(dist / rng.uniform(6, 22) * 3600) + rng.randint(30, 240)   # velocidad urbana realista
    fare = round(3 + dist * 2.5 + dur / 60 * 0.5, 2)
    return start, start + timedelta(seconds=dur), dist, fare


def inject(rng, rec, kind, y, m):
    if kind == "null_pickup": rec["pu"] = None
    elif kind == "neg_fare": rec["fare"] = -abs(rec["fare"])
    elif kind == "zero_dist": rec["dist"] = 0.0
    elif kind == "inverted": rec["start"], rec["end"] = rec["end"], rec["start"]
    elif kind == "old_date": rec["start"] = datetime(2008, 12, 31, 23, 0); rec["end"] = rec["start"] + timedelta(minutes=20)
    elif kind == "future": rec["start"] = datetime(2027, 5, 1, 10, 0); rec["end"] = rec["start"] + timedelta(minutes=20)
    elif kind == "bad_zone": rec["pu_id"] = 999
    elif kind == "speed": rec["dist"] = 250.0
    elif kind == "long": rec["end"] = rec["start"] + timedelta(hours=10)
    elif kind == "big_tip": rec["tip"] = rec["fare"] * 2
    elif kind == "zero_total": rec["fare"] = 0.0; rec["zero_total"] = True
    elif kind == "unknown_zone": rec["pu_id"] = 264
    return rec


KINDS = ["null_pickup", "neg_fare", "zero_dist", "inverted", "old_date", "future", "bad_zone", "speed",
         "long", "big_tip", "zero_total", "unknown_zone"]


def build_records(rng, n, y, m):
    recs = []
    for i in range(n):
        s, e, d, f = rand_trip(rng, y, m)
        r = {"start": s, "end": e, "dist": d, "fare": f, "tip": round(f * rng.choice([0, 0.1, 0.2]), 2),
             "pu_id": rng.randint(1, 263), "do_id": rng.randint(1, 263), "pu": 1, "vendor": rng.choice([1, 2]),
             "pay": rng.choice([1, 1, 2, 2, 3, 4, 0]), "pax": rng.choice([1, 1, 2, 3, None, 0])}
        if rng.random() < 0.06:
            r = inject(rng, r, rng.choice(KINDS), y, m)
        recs.append(r)
    for i in range(0, n, 97):                     # duplicados técnicos (~1 %)
        recs.append(dict(recs[i]))
    return recs


def write_yellow(path, recs, y, m):
    extra = [0.5 if r["start"].hour >= 20 else 0.0 for r in recs]
    total = []
    for r, ex in zip(recs, extra):
        t = r["fare"] + ex + 0.5 + r["tip"] + 1.0 + 2.5
        total.append(0.0 if r.get("zero_total") else round(t, 2))
    pu = [None if r["pu"] is None else r["pu_id"] for r in recs]
    vendor_type = pa.float64() if (y, m) == (2021, 1) else pa.int64()   # deriva de tipos entre años
    airport_name = "airport_fee" if (y, m) == (2023, 1) else "Airport_fee"
    cols = {
        "VendorID": pa.array([float(r["vendor"]) if vendor_type == pa.float64() else r["vendor"] for r in recs], vendor_type),
        "tpep_pickup_datetime": pa.array([r["start"] for r in recs], pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array([r["end"] for r in recs], pa.timestamp("us")),
        "passenger_count": pa.array([None if r["pax"] is None else float(r["pax"]) for r in recs], pa.float64()),
        "trip_distance": pa.array([r["dist"] for r in recs], pa.float64()),
        "RatecodeID": pa.array([1.0] * len(recs), pa.float64()),
        "store_and_fwd_flag": pa.array(["N"] * len(recs)),
        "PULocationID": pa.array(pu, pa.int64()),
        "DOLocationID": pa.array([r["do_id"] for r in recs], pa.int64()),
        "payment_type": pa.array([r["pay"] for r in recs], pa.int64()),
        "fare_amount": pa.array([r["fare"] for r in recs], pa.float64()),
        "extra": pa.array(extra, pa.float64()),
        "mta_tax": pa.array([0.5] * len(recs), pa.float64()),
        "tip_amount": pa.array([r["tip"] for r in recs], pa.float64()),
        "tolls_amount": pa.array([0.0] * len(recs), pa.float64()),
        "improvement_surcharge": pa.array([1.0] * len(recs), pa.float64()),
        "total_amount": pa.array(total, pa.float64()),
        "congestion_surcharge": pa.array([2.5] * len(recs), pa.float64()),
        airport_name: pa.array([0.0] * len(recs), pa.float64())}
    pq.write_table(pa.table(cols), path)


def write_green(path, recs):
    total = [0.0 if r.get("zero_total") else round(r["fare"] + 0.5 + r["tip"] + 1.0, 2) for r in recs]
    cols = {
        "VendorID": pa.array([r["vendor"] for r in recs], pa.int64()),
        "lpep_pickup_datetime": pa.array([r["start"] for r in recs], pa.timestamp("us")),
        "lpep_dropoff_datetime": pa.array([r["end"] for r in recs], pa.timestamp("us")),
        "store_and_fwd_flag": pa.array(["N"] * len(recs)),
        "RatecodeID": pa.array([1.0] * len(recs), pa.float64()),
        "PULocationID": pa.array([None if r["pu"] is None else r["pu_id"] for r in recs], pa.int64()),
        "DOLocationID": pa.array([r["do_id"] for r in recs], pa.int64()),
        "passenger_count": pa.array([None if r["pax"] is None else float(r["pax"]) for r in recs], pa.float64()),
        "trip_distance": pa.array([r["dist"] for r in recs], pa.float64()),
        "fare_amount": pa.array([r["fare"] for r in recs], pa.float64()),
        "extra": pa.array([0.0] * len(recs), pa.float64()),
        "mta_tax": pa.array([0.5] * len(recs), pa.float64()),
        "tip_amount": pa.array([r["tip"] for r in recs], pa.float64()),
        "tolls_amount": pa.array([0.0] * len(recs), pa.float64()),
        "ehail_fee": pa.array([None] * len(recs), pa.null()),
        "improvement_surcharge": pa.array([1.0] * len(recs), pa.float64()),
        "total_amount": pa.array(total, pa.float64()),
        "payment_type": pa.array([float(r["pay"]) for r in recs], pa.float64()),
        "trip_type": pa.array([1.0] * len(recs), pa.float64()),
        "congestion_surcharge": pa.array([0.0] * len(recs), pa.float64())}
    pq.write_table(pa.table(cols), path)


def write_fhvhv(path, recs):
    n = len(recs)
    cols = {
        "hvfhs_license_num": pa.array([random.choice(["HV0003", "HV0005"]) for _ in recs]),
        "dispatching_base_num": pa.array(["B03404"] * n), "originating_base_num": pa.array(["B03404"] * n),
        "request_datetime": pa.array([r["start"] - timedelta(minutes=3) for r in recs], pa.timestamp("us")),
        "on_scene_datetime": pa.array([r["start"] - timedelta(minutes=1) for r in recs], pa.timestamp("us")),
        "pickup_datetime": pa.array([r["start"] for r in recs], pa.timestamp("us")),
        "dropoff_datetime": pa.array([r["end"] for r in recs], pa.timestamp("us")),
        "PULocationID": pa.array([None if r["pu"] is None else r["pu_id"] for r in recs], pa.int64()),
        "DOLocationID": pa.array([r["do_id"] for r in recs], pa.int64()),
        "trip_miles": pa.array([r["dist"] for r in recs], pa.float64()),
        "trip_time": pa.array([int((r["end"] - r["start"]).total_seconds()) for r in recs], pa.int64()),
        "base_passenger_fare": pa.array([r["fare"] for r in recs], pa.float64()),
        "tolls": pa.array([0.0] * n, pa.float64()), "bcf": pa.array([0.6] * n, pa.float64()),
        "sales_tax": pa.array([1.5] * n, pa.float64()), "congestion_surcharge": pa.array([2.75] * n, pa.float64()),
        "airport_fee": pa.array([0.0] * n, pa.float64()), "tips": pa.array([r["tip"] for r in recs], pa.float64()),
        "driver_pay": pa.array([r["fare"] * 0.7 for r in recs], pa.float64()),
        "shared_request_flag": pa.array(["N"] * n), "shared_match_flag": pa.array(["N"] * n),
        "access_a_ride_flag": pa.array([" "] * n), "wav_request_flag": pa.array(["N"] * n), "wav_match_flag": pa.array(["N"] * n)}
    pq.write_table(pa.table(cols), path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=".")
    ap.add_argument("--rows", type=int, default=4000)
    a = ap.parse_args()
    rng = random.Random(7)
    random.seed(7)
    raw = os.path.join(a.root, "data", "raw")
    for s, y, m in FILES:
        d = os.path.join(raw, s, f"year={y:04d}", f"month={m:02d}")
        os.makedirs(d, exist_ok=True)
        p = os.path.join(d, f"{s}_tripdata_{y:04d}-{m:02d}.parquet")
        recs = build_records(rng, a.rows * (3 if s == "fhvhv" else 1), y, m)
        {"yellow": lambda: write_yellow(p, recs, y, m), "green": lambda: write_green(p, recs), "fhvhv": lambda: write_fhvhv(p, recs)}[s]()
        print("ok", p, len(recs))
    ref = os.path.join(raw, "reference")
    os.makedirs(ref, exist_ok=True)
    with open(os.path.join(ref, "taxi_zone_lookup.csv"), "w") as f:
        f.write('"LocationID","Borough","Zone","service_zone"\n')
        boroughs = ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR"]
        for i in range(1, 266):
            b = "Unknown" if i >= 264 else boroughs[i % 6]
            f.write(f'{i},"{b}","Zona {i}","Boro Zone"\n')


if __name__ == "__main__":
    main()
