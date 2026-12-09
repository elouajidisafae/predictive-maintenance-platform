from csv import DictReader
from enum import Enum
from pathlib import Path

from fastapi import HTTPException
from pydantic import BaseModel


class Split(str, Enum):
    train = "train"
    test = "test"


class Cycle(BaseModel):
    cycle: int
    value: float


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


def list_engines(dataset: str, split: Split) -> list[int]:
    with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
        return sorted({int(row["engine_id"]) for row in DictReader(file)})


def read_sensor(dataset: str, split: Split, engine_id: int, sensor: str) -> list[Cycle]:
    if sensor not in SENSORS:
        raise HTTPException(status_code=422, detail="Capteur inconnu. Choisissez un capteur de 1 à 21.")
    with history_path(dataset, split).open(encoding="utf-8", newline="") as file:
        cycles = [
            Cycle(cycle=int(row["cycle"]), value=float(row[sensor]))
            for row in DictReader(file)
            if int(row["engine_id"]) == engine_id
        ]
    if not cycles:
        raise HTTPException(status_code=404, detail="Moteur introuvable dans cette sélection.")
    return sorted(cycles, key=lambda item: item.cycle)
