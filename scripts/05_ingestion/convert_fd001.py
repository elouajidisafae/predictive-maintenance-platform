"""Convert validated NASA C-MAPSS FD001 text files into CSV files."""

import argparse
import csv
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "04_exploration"))
from validate_fd001 import TRAJECTORIES, validate_rul, validate_trajectory

TRAJECTORY_HEADER = (
    "engine_id",
    "cycle",
    *(f"operational_setting_{index}" for index in range(1, 4)),
    *(f"sensor_{index}" for index in range(1, 22)),
)
RUL_FILE = "RUL_FD001.txt"


def write_csv(source_path, destination_path):
    with (
        source_path.open(encoding="utf-8-sig") as source,
        destination_path.open("w", encoding="utf-8", newline="") as destination,
    ):
        writer = csv.writer(destination, lineterminator="\n")
        if source_path.name == RUL_FILE:
            writer.writerow(("engine_id", "rul"))
            writer.writerows((engine_id, line.strip()) for engine_id, line in enumerate(source, 1))
        else:
            writer.writerow(TRAJECTORY_HEADER)
            writer.writerows(line.split() for line in source if line.strip())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/staging"))
    args = parser.parse_args()

    try:
        for name, row_count in TRAJECTORIES:
            validate_trajectory(args.raw_dir / name, row_count)
        validate_rul(args.raw_dir / RUL_FILE)

        sources = [args.raw_dir / name for name, _ in TRAJECTORIES]
        sources.append(args.raw_dir / RUL_FILE)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=".fd001-", dir=args.output_dir) as temporary:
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
        print(f"FD001 conversion failed: {exc}", file=sys.stderr)
        return 1

    print("FD001 conversion completed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
