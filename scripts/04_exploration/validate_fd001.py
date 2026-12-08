"""Validate the structure of the original NASA C-MAPSS files."""

import argparse
from pathlib import Path
import sys

TRAJECTORY_COLUMNS = 26
# Each tuple contains the number of data rows and engines for the split.
DATASETS = {
    "FD001": {"train": (20_631, 100), "test": (13_096, 100), "rul": (100, 100)},
    "FD002": {"train": (53_759, 260), "test": (33_991, 259), "rul": (259, 259)},
    "FD003": {"train": (24_720, 100), "test": (16_596, 100), "rul": (100, 100)},
    "FD004": {"train": (61_249, 249), "test": (41_214, 248), "rul": (248, 248)},
}


def validate_trajectory(path, expected_rows, expected_engines):
    engine_ids = set(range(1, expected_engines + 1))
    last_cycle = {}
    row_count = 0
    with path.open(encoding="utf-8-sig") as source:
        for line_number, line in enumerate(source, start=1):
            fields = line.split()
            if not fields:
                continue

            location = f"{path.name}:{line_number}"
            if len(fields) != TRAJECTORY_COLUMNS:
                raise ValueError(
                    f"{location}: expected {TRAJECTORY_COLUMNS} columns, got {len(fields)}"
                )
            try:
                engine, cycle = map(int, fields[:2])
            except ValueError as exc:
                raise ValueError(f"{location}: engine and cycle must be integers") from exc
            if engine not in engine_ids:
                raise ValueError(f"{location}: unexpected engine ID {engine}")

            expected_cycle = last_cycle.get(engine, 0) + 1
            if cycle != expected_cycle:
                raise ValueError(
                    f"{location}: engine {engine}, expected cycle {expected_cycle}, got {cycle}"
                )
            last_cycle[engine] = cycle
            row_count += 1

    if row_count != expected_rows:
        raise ValueError(f"{path.name}: expected {expected_rows} rows, got {row_count}")
    missing = engine_ids - last_cycle.keys()
    if missing:
        raise ValueError(f"{path.name}: missing engine IDs {sorted(missing)}")
    print(f"{path.name}: {row_count} rows, {TRAJECTORY_COLUMNS} columns, {len(last_cycle)} engines")


def validate_rul(path, expected_rows):
    with path.open(encoding="utf-8-sig") as source:
        row_count = 0
        for row_count, line in enumerate(source, start=1):
            value = line.strip()
            if not value.isascii() or not value.isdecimal():
                raise ValueError(f"{path.name}:{row_count}: expected one non-negative integer")

    if row_count != expected_rows:
        raise ValueError(f"{path.name}: expected {expected_rows} RUL values, got {row_count}")
    print(f"{path.name}: {row_count} rows, 1 column, all RUL values valid")


def validate_dataset(raw_dir, dataset):
    paths = []
    for split, (rows, engines) in DATASETS[dataset].items():
        if split == "rul":
            path = raw_dir / f"RUL_{dataset}.txt"
            validate_rul(path, rows)
        else:
            path = raw_dir / f"{split}_{dataset}.txt"
            validate_trajectory(path, rows, engines)
        paths.append(path)
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--dataset", type=str.upper, choices=DATASETS, default="FD001")
    args = parser.parse_args()

    try:
        validate_dataset(args.raw_dir, args.dataset)
    except (OSError, ValueError) as exc:
        print(f"{args.dataset} validation failed: {exc}", file=sys.stderr)
        return 1

    print(f"{args.dataset} validation passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
