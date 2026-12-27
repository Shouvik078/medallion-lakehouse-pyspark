from datetime import date, datetime

from lakehouse import gold, quality, silver

COLS = ["booking_id", "property_id", "check_in", "check_out", "amount", "status", "updated_at"]


def rows(spark, data):
    return spark.createDataFrame(data, COLS)


def test_cdc_classifies_insert_update_cancel(spark):
    df = rows(spark, [
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CONFIRMED", datetime(2026, 1, 1)),
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 13), 6000.0, "CONFIRMED", datetime(2026, 1, 2)),
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 13), 6000.0, "CANCELLED", datetime(2026, 1, 3)),
    ])
    types = [r.change_type for r in silver.change_log(df).orderBy("updated_at").collect()]
    assert types == ["INSERT", "UPDATE", "CANCEL"]


def test_current_state_keeps_latest_version(spark):
    df = rows(spark, [
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CONFIRMED", datetime(2026, 1, 1)),
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CANCELLED", datetime(2026, 1, 3)),
    ])
    cur = silver.current_state(silver.change_log(df)).collect()
    assert len(cur) == 1 and cur[0].status == "CANCELLED"


def test_validation_quarantines_bad_rows_with_reason(spark):
    df = rows(spark, [
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CONFIRMED", datetime(2026, 1, 1)),
        ("B2", "P001", date(2026, 1, 12), date(2026, 1, 10), 5000.0, "CONFIRMED", datetime(2026, 1, 1)),
        ("B3", "P001", date(2026, 1, 10), date(2026, 1, 12), -1.0, "CONFIRMED", datetime(2026, 1, 1)),
    ])
    valid, rejected = silver.validate(df)
    assert valid.count() == 1
    assert {r._reject_reason for r in rejected.collect()} == {"checkout_before_checkin", "bad_amount"}


def test_duplicate_delivery_is_absorbed(spark):
    row = ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CONFIRMED", datetime(2026, 1, 1))
    assert silver.dedupe(rows(spark, [row, row])).count() == 1


def test_gold_kpis_exclude_cancelled_and_compute_adr(spark):
    cur = rows(spark, [
        ("B1", "P001", date(2026, 1, 10), date(2026, 1, 12), 5000.0, "CONFIRMED", datetime(2026, 1, 1)),
        ("B2", "P001", date(2026, 1, 10), date(2026, 1, 11), 9999.0, "CANCELLED", datetime(2026, 1, 1)),
    ])
    k = gold.daily_kpis(cur).collect()[0]
    assert (k.bookings, k.revenue, k.room_nights, k.adr) == (1, 5000.0, 2, 2500.0)


def test_quality_check_flags_low_fill_rate(spark):
    df = spark.createDataFrame([("B1", None, None, 1.0), ("B2", "P1", None, 2.0)],
                               "booking_id string, property_id string, check_in date, amount double")
    result = quality.check(df)
    assert not result["passed"] and "check_in" in result["failures"]


def test_end_to_end_on_generated_data(spark, tmp_path):
    """Whole flow on the synthetic feeds, in memory: conform -> validate -> CDC -> gold."""
    from pyspark.sql import functions as F

    from lakehouse.generate import generate

    raw = generate(str(tmp_path / "raw"))
    read = lambda batch, src: spark.read.option("header", True).csv(str(raw / batch / f"{src}.csv")) \
        .withColumn("_source", F.lit(src)).withColumn("_batch_id", F.lit(batch))
    a = read("batch_1", "pms_a").unionByName(read("batch_2", "pms_a"))
    b = read("batch_1", "pms_b").unionByName(read("batch_2", "pms_b"))

    valid, rejected = silver.validate(silver.conform_frames(a, b))
    assert rejected.count() == 0, "synthetic data should be clean"
    changes = silver.change_log(silver.dedupe(valid))
    current = silver.current_state(changes)

    assert current.count() == 430                      # 400 originals + 30 new bookings
    types = {r.change_type for r in changes.select("change_type").distinct().collect()}
    assert types == {"INSERT", "UPDATE", "CANCEL"}     # batch 2 really changed bookings
    assert current.filter("status = 'CANCELLED'").count() > 0
    assert quality.check(current)["passed"]

    fact = gold.fact_booking(current, gold.dim_property(spark))
    assert fact.count() == 430
    assert fact.filter("property_key IS NULL").count() == 0   # every booking joins to a property
    assert gold.daily_kpis(current).agg(F.sum("revenue")).first()[0] > 0
