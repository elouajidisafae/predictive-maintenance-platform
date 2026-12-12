"""Compare the exact FD001 classifier inputs against a reference fingerprint."""

import argparse
import json
import math
from hashlib import sha256
from pathlib import Path
from struct import pack

from pyspark.sql import SparkSession

from train_classifier import LABEL, feature_columns

TABLE = "cmapss_features.fd001_w5_h30_train_features"
KEYS = ("engine_id", "cycle")
FEATURES = feature_columns(5)


def fingerprint(frame):
    required = [*KEYS, LABEL, *FEATURES]
    feature_set = set(FEATURES)
    observed = [name for name in frame.columns if name in feature_set]
    if observed != FEATURES:
        missing = sorted(feature_set - set(observed))
        raise ValueError(f"Unexpected feature columns or order; missing={missing}")
    key_hash = sha256()
    hashes = {name: sha256() for name in [LABEL, *FEATURES]}
    previous = None
    row_count = 0
    for row in frame.select(*required).orderBy(*KEYS).toLocalIterator():
        engine, cycle, label, *values = row
        key = (engine, cycle)
        if any(type(value) is not int or value < 1 for value in key) or key == previous:
            raise ValueError(f"Invalid or duplicate engine/cycle key: {key}")
        if label not in (0, 1):
            raise ValueError(f"Invalid risk label at {key}: {label}")
        key_hash.update(pack(">qq", *key))
        hashes[LABEL].update(bytes((int(label),)))
        for name, value in zip(FEATURES, values):
            if value is None or not math.isfinite(value):
                raise ValueError(f"Invalid feature {name} at {key}: {value}")
            hashes[name].update(pack(">d", value))
        previous = key
        row_count += 1
    if row_count == 0:
        raise ValueError("No FD001 rows to compare")
    return {
        "rows": row_count,
        "keys_sha256": key_hash.hexdigest(),
        "columns": {name: digest.hexdigest() for name, digest in hashes.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--reference-parquet", help="Create the manifest from the original FD001 Parquet.")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fd001-feature-parity").enableHiveSupport().getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        if args.reference_parquet:
            actual = fingerprint(spark.read.parquet(args.reference_parquet))
            with args.manifest.open("x", encoding="utf-8") as stream:
                json.dump(actual, stream, indent=2)
                stream.write("\n")
            return

        expected = json.loads(args.manifest.read_text(encoding="utf-8"))
        actual = fingerprint(spark.table(TABLE))
        if (expected["rows"], expected["keys_sha256"]) != (actual["rows"], actual["keys_sha256"]):
            raise SystemExit(f"FD001 key mismatch: {expected['rows']} reference rows, {actual['rows']} Hive rows")
        changed = [name for name, digest in actual["columns"].items()
                   if expected["columns"].get(name) != digest]
        if changed:
            raise SystemExit(f"FD001 differs in {len(changed)} columns: {', '.join(changed)}")
        print(f"FD001 parity passed: {actual['rows']} rows, matching keys, label and {len(FEATURES)} features.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
