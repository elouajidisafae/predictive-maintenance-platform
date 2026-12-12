from csv import DictReader
from enum import Enum
from pathlib import Path
from statistics import StatisticsError, correlation

from fastapi import HTTPException
from pydantic import BaseModel
from .history_store import FIELDS, read
import logging


def history(key):
    try:
        return read(key)
    except (OSError, ValueError, KeyError, IndexError):
        logging.warning("HBase unavailable for %s, using local CSV", key)
        return None


class Split(str, Enum):
    train = "train"
    test = "test"


class Cycle(BaseModel):
    cycle: int
    value: float


SETTINGS = tuple(f"operational_setting_{number}" for number in range(1, 4))
SENSORS = tuple(f"sensor_{number}" for number in range(1, 22))
HISTORY = Path(__file__).resolve().parents[3] / "data" / "visualisation"


def history_path(dataset: str, split: Split) -> Path:
    path = HISTORY / f"{dataset}-{split.value}.csv"
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"Historique {dataset} ({split.value}) indisponible. Lancez l’export depuis Hive.",
        )
    return path


def list_engines(dataset: str, split: Split) -> dict[str, list[int] | list[str]]:
    engines = history(f"{dataset}-{split.value}-index")
    if engines is not None:
        return {"engines": engines, "sensors": [*SENSORS, *SETTINGS]}
    with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
        reader = DictReader(file)
        available = [field for field in (*SENSORS, *SETTINGS) if field in (reader.fieldnames or [])]
        return {"engines": sorted({int(row["engine_id"]) for row in reader}), "sensors": available}


def check_signal(reader: DictReader, sensor: str) -> None:
    if sensor not in (*SENSORS, *SETTINGS):
        raise HTTPException(status_code=422, detail="Signal inconnu.")
    if sensor not in (reader.fieldnames or []):
        raise HTTPException(status_code=422, detail="Signal absent de cet export. Relancez l’export depuis Hive.")


def read_sensor(dataset: str, split: Split, engine_id: int, sensor: str) -> list[Cycle]:
    if sensor not in FIELDS:
        raise HTTPException(status_code=422, detail="Signal inconnu.")
    rows = history(f"{dataset}-{split.value}-{engine_id}")
    if rows is not None:
        index = FIELDS.index(sensor)
        return [Cycle(cycle=i, value=row[index]) for i, row in enumerate(rows, 1)]
    with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
        reader = DictReader(file)
        check_signal(reader, sensor)
        cycles = [
            Cycle(cycle=int(row["cycle"]), value=float(row[sensor]))
            for row in reader
            if int(row["engine_id"]) == engine_id
        ]
    if not cycles:
        raise HTTPException(status_code=404, detail="Moteur introuvable dans cette sélection.")
    return sorted(cycles, key=lambda item: item.cycle)


class CorrelationMatrix(BaseModel):
    signals: list[str]
    values: list[list[float | None]]


def read_correlation(dataset: str, split: Split, engine_id: int) -> CorrelationMatrix:
    rows = history(f"{dataset}-{split.value}-{engine_id}")
    if rows is not None:
        signals = [*SENSORS, *SETTINGS]
        samples = {key: [row[FIELDS.index(key)] for row in rows] for key in signals}
    else:
        with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
            reader = DictReader(file)
            signals = [key for key in (*SENSORS, *SETTINGS) if key in (reader.fieldnames or [])]
            samples = {key: [] for key in signals}
            for row in reader:
                if int(row["engine_id"]) == engine_id:
                    for key in signals:
                        samples[key].append(float(row[key]))

    def pearson(first: str, second: str) -> float | None:
        try:
            return max(-1, min(1, correlation(samples[first], samples[second])))
        except StatisticsError:
            return None

    return CorrelationMatrix(signals=signals, values=[[pearson(first, second) for second in signals] for first in signals])
