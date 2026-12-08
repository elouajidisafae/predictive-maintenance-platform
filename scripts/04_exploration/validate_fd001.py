"""Validate the structure of the original NASA C-MAPSS FD001 files."""

import argparse
from pathlib import Path
import sys

ENGINE_IDS = set(range(1, 101))
TRAJECTORY_COLUMNS = 26
TRAJECTORIES = (
    ("train_FD001.txt", 20_631),
    ("test_FD001.txt", 13_096),
)


def validate_trajectory(path, expected_rows):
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
            if engine not in ENGINE_IDS:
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
    missing = ENGINE_IDS - last_cycle.keys()
    if missing:
        raise ValueError(f"{path.name}: missing engine IDs {sorted(missing)}")
    print(f"{path.name}: {row_count} rows, {TRAJECTORY_COLUMNS} columns, {len(last_cycle)} engines")


def validate_rul(path):
    with path.open(encoding="utf-8-sig") as source:
        row_count = 0
        for row_count, line in enumerate(source, start=1):
            value = line.strip()
            if not value.isascii() or not value.isdecimal():
                raise ValueError(f"{path.name}:{row_count}: expected one non-negative integer")

    if row_count != len(ENGINE_IDS):
        raise ValueError(f"{path.name}: expected {len(ENGINE_IDS)} RUL values, got {row_count}")
    print(f"{path.name}: {row_count} rows, 1 column, all RUL values valid")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    try:
        for name, row_count in TRAJECTORIES:
            validate_trajectory(args.raw_dir / name, row_count)
        validate_rul(args.raw_dir / "RUL_FD001.txt")
    except (OSError, ValueError) as exc:
        print(f"FD001 validation failed: {exc}", file=sys.stderr)
        return 1

    print("FD001 validation passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
