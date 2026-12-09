"""Export prepared C-MAPSS trajectories for Engine Explorer."""

import argparse
import csv
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import SparkSession

COLUMNS = (
    "engine_id", "cycle",
    *(f"operational_setting_{number}" for number in range(1, 4)),
    *(f"sensor_{number}" for number in range(1, 22)),
)


def export_history(spark, dataset: str, split: str, output_dir: Path) -> None:
    table = f"cmapss_prepared.{dataset.lower()}_{split}"
    destination = output_dir / f"{dataset}-{split}.csv"
    rows = spark.table(table).select(*COLUMNS).orderBy("engine_id", "cycle")
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=output_dir, delete=False
    ) as file:
        temporary_path = Path(file.name)
    try:
        with temporary_path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(COLUMNS)
            count = 0
            for row in rows.toLocalIterator():
                writer.writerow(row)
                count += 1
        if count == 0:
            raise ValueError(f"{table} is empty")
        temporary_path.replace(destination)
    finally:
        temporary_path.unlink(missing_ok=True)
    print(f"{table}: {count} cycles exported to {destination}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", nargs="+", choices=("FD001", "FD002", "FD003", "FD004"), default=["FD001"])
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    spark = SparkSession.builder.appName("Export C-MAPSS engine history").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for dataset in args.dataset:
            for split in ("train", "test"):
                export_history(spark, dataset, split, args.output_dir)
    finally:
        spark.stop()
