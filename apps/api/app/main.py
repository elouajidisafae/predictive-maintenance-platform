from csv import DictReader
from enum import Enum
from pathlib import Path
from statistics import median

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel

from .engines import CorrelationMatrix, Cycle, Split, list_engines, read_correlation, read_sensor
from .fleet import FleetSummary, summarize_fleet
from .predictions import router as predictions_router
from .ml_benchmarks import router as benchmarks_router
from .model_results import ModelMetric, Target, read_model_metrics


class Study(str, Enum):
    stockage = "stockage"
    acces = "acces"
    scalabilite = "scalabilite"


class Dataset(str, Enum):
    fd001 = "FD001"
    fd002 = "FD002"
    fd003 = "FD003"
    fd004 = "FD004"


class Metrics(BaseModel):
    bytes: int | None = None
    write_ms: float
    read_ms: float | None = None
    query_ms: float | None = None
    point_ms: float | None = None
    history_ms: float | None = None
    full_ms: float | None = None


class Measurement(BaseModel):
    factor: int
    repetition: int
    rows: int
    format: str
    metrics: Metrics


class Summary(BaseModel):
    factor: int
    format: str
    rows: int
    repetitions: int
    metrics: Metrics


class Result(BaseModel):
    dataset: Dataset
    study: Study
    measurements: list[Measurement]
    summaries: list[Summary]


RESULTS = Path(__file__).resolve().parents[3] / "docs" / "resultats-benchmarks"
METRIC_FIELDS = {
    Study.stockage: ("bytes", "write_ms", "read_ms", "query_ms"),
    Study.acces: ("write_ms", "point_ms", "history_ms", "full_ms"),
    Study.scalabilite: ("write_ms", "point_ms", "history_ms", "full_ms"),
}


def csv_path(study: Study, dataset: Dataset) -> Path:
    path = RESULTS / study.value / f"{dataset.value}.csv"
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Résultats indisponibles pour cette sélection.")
    return path


app = FastAPI(title="Benchmark Explorer API", version="0.1.0")
app.include_router(predictions_router)
app.include_router(benchmarks_router)


@app.get("/api/benchmarks/{study}/{dataset}", response_model=Result, response_model_exclude_none=True)
def get_benchmark(study: Study, dataset: Dataset) -> Result:
    fields = METRIC_FIELDS[study]
    groups: dict[tuple[int, str], list[Measurement]] = {}
    with csv_path(study, dataset).open(encoding="utf-8-sig", newline="") as file:
        measurements = [
            Measurement(
                factor=int(row.get("factor", 1)),
                repetition=int(row["repetition"]),
                rows=int(row["rows"]),
                format=row["format"],
                metrics=Metrics(**{field: row[field] for field in fields}),
            )
            for row in DictReader(file)
        ]

    for measurement in measurements:
        groups.setdefault((measurement.factor, measurement.format), []).append(measurement)

    summaries = [
        Summary(
            factor=factor,
            format=format_name,
            rows=group[0].rows,
            repetitions=len(group),
            metrics=Metrics(**{
                field: median(getattr(row.metrics, field) for row in group)
                for field in fields
            }),
        )
        for (factor, format_name), group in sorted(groups.items())
    ]
    return Result(dataset=dataset, study=study, measurements=measurements, summaries=summaries)


@app.get("/api/benchmarks/{study}/{dataset}/csv")
def download_benchmark(study: Study, dataset: Dataset) -> FileResponse:
    return FileResponse(csv_path(study, dataset), media_type="text/csv", filename=f"{study.value}-{dataset.value}.csv")


@app.get("/api/engines/{dataset}/{split}")
def get_engines(dataset: Dataset, split: Split) -> dict[str, list[int] | list[str]]:
    return list_engines(dataset.value, split)


@app.get("/api/engines/{dataset}/{split}/{engine_id}/{sensor}")
def get_sensor_history(dataset: Dataset, split: Split, engine_id: int, sensor: str) -> list[Cycle]:
    return read_sensor(dataset.value, split, engine_id, sensor)


@app.get("/api/models/{dataset}/{target}")
def get_model_metrics(dataset: Dataset, target: Target) -> list[ModelMetric]:
    return read_model_metrics(dataset.value, target)


@app.get("/api/fleet/{dataset}/{split}/{sensor}")
def get_fleet(
    dataset: Dataset, split: Split, sensor: str,
    engine_id: list[int] | None = Query(default=None),
) -> FleetSummary:
    return summarize_fleet(dataset.value, split, sensor, set(engine_id or ()))


@app.get("/api/correlations/{dataset}/{split}/{engine_id}")
def get_correlation(dataset: Dataset, split: Split, engine_id: int) -> CorrelationMatrix:
    return read_correlation(dataset.value, split, engine_id)
