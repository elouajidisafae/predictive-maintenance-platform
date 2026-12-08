"""Convert validated NASA C-MAPSS text files into CSV files."""

import argparse
import csv
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "04_exploration"))
from validate_fd001 import DATASETS, validate_dataset

TRAJECTORY_HEADER = (
    "engine_id",
    "cycle",
    *(f"operational_setting_{index}" for index in range(1, 4)),
    *(f"sensor_{index}" for index in range(1, 22)),
)


def write_csv(source_path, destination_path):
    with (
        source_path.open(encoding="utf-8-sig") as source,
        destination_path.open("w", encoding="utf-8", newline="") as destination,
    ):
        writer = csv.writer(destination, lineterminator="\n")
        if source_path.name.startswith("RUL_"):
            writer.writerow(("engine_id", "rul"))
            writer.writerows((engine_id, line.strip()) for engine_id, line in enumerate(source, 1))
        else:
            writer.writerow(TRAJECTORY_HEADER)
            writer.writerows(line.split() for line in source if line.strip())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/staging"))
    parser.add_argument("--dataset", type=str.upper, choices=DATASETS, default="FD001")
    args = parser.parse_args()

    try:
        sources = validate_dataset(args.raw_dir, args.dataset)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=f".{args.dataset.lower()}-", dir=args.output_dir) as temporary:
            outputs = []
            for source in sources:
                staged = Path(temporary) / source.with_suffix(".csv").name
                write_csv(source, staged)
                outputs.append(staged)

            for staged in outputs:
                destination = args.output_dir / staged.name
                staged.replace(destination)
                print(f"Wrote {destination}")
    except (OSError, ValueError) as exc:
        print(f"{args.dataset} conversion failed: {exc}", file=sys.stderr)
        return 1

    print(f"{args.dataset} conversion completed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
