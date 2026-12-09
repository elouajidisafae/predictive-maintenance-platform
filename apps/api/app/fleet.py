"""Descriptive statistics from a local export of prepared trajectories."""

from collections import defaultdict
from csv import DictReader
from dataclasses import dataclass

from fastapi import HTTPException
from pydantic import BaseModel

from .engines import Split, check_signal, history_path


@dataclass
class Aggregate:
    count: int = 0
    total: float = 0.0
    minimum: float = float("inf")
    maximum: float = float("-inf")

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        self.minimum = min(self.minimum, value)
        self.maximum = max(self.maximum, value)


class FleetCycle(BaseModel):
    cycle: int
    engines: int
    mean: float
    minimum: float
    maximum: float


class EngineSummary(BaseModel):
    engine_id: int
    cycles: int
    mean: float
    minimum: float
    maximum: float


class FleetSummary(BaseModel):
    rows: int
    engines: list[EngineSummary]
    timeline: list[FleetCycle]


def summarize_fleet(dataset: str, split: Split, sensor: str, selection: set[int]) -> FleetSummary:
    by_cycle: dict[int, Aggregate] = defaultdict(Aggregate)
    by_engine: dict[int, Aggregate] = defaultdict(Aggregate)
    with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
        reader = DictReader(file)
        check_signal(reader, sensor)
        for row in reader:
            engine_id = int(row["engine_id"])
            if selection and engine_id not in selection:
                continue
            value = float(row[sensor])
            by_engine[engine_id].add(value)
            by_cycle[int(row["cycle"])].add(value)

    if selection - by_engine.keys():
        raise HTTPException(status_code=404, detail="Un moteur sélectionné est absent de cet export.")

    return FleetSummary(
        rows=sum(item.count for item in by_engine.values()),
        engines=[
            EngineSummary(engine_id=engine_id, cycles=item.count, mean=item.total / item.count,
                          minimum=item.minimum, maximum=item.maximum)
            for engine_id, item in sorted(by_engine.items())
        ],
        timeline=[
            FleetCycle(cycle=cycle, engines=item.count, mean=item.total / item.count,
                       minimum=item.minimum, maximum=item.maximum)
            for cycle, item in sorted(by_cycle.items())
        ],
    )
