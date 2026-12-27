"""CLI: python -m lakehouse.run  (from the src/ directory, or pip install -e .)"""
import argparse
import json
import shutil
from pathlib import Path

from . import bronze, gold, quality, silver
from .generate import generate
from .spark import get_spark


def main():
    p = argparse.ArgumentParser(description="Run the Bronze -> Silver -> Gold pipeline on synthetic data.")
    p.add_argument("--workdir", default="data")
    p.add_argument("--clean", action="store_true", help="delete previous output first")
    args = p.parse_args()

    root = Path(args.workdir)
    if args.clean and root.exists():
        shutil.rmtree(root)
    raw, b, s, g = (str(root / x) for x in ("raw", "bronze", "silver", "gold"))
    generate(raw)
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    for batch in ("batch_1", "batch_2"):
        print(f"[bronze] {batch}:", bronze.ingest(spark, raw, b, batch))
    print("[silver]", silver.build(spark, b, s))
    dq = quality.check(spark.read.parquet(f"{s}/bookings_current"))
    print("[quality]", json.dumps({"passed": dq["passed"], "failures": dq["failures"]}))
    print("[gold]", gold.build(spark, s, g))
    spark.stop()


if __name__ == "__main__":
    main()
