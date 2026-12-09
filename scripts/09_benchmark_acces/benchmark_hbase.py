"""Compare indexed HBase access and Spark queries on equivalent Parquet data."""

import argparse
from base64 import b64decode, b64encode
from collections import defaultdict
import json
from statistics import median
from time import perf_counter
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4
from xml.etree.ElementTree import Element, tostring

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType


def encode(value):
    return b64encode(value).decode("ascii")


def row_key(engine, cycle):
    return f"{engine:012d}:{cycle:09d}".encode("ascii")


class HBase:
    def __init__(self, address):
        self.address = address.rstrip("/")

    def request(self, path, method="GET", body=None, content_type="application/json"):
        request = Request(
            self.address + path,
            data=body,
            method=method,
            headers={"Accept": "application/json", "Content-Type": content_type},
        )
        try:
            with urlopen(request, timeout=60) as response:
                return response.read(), response.headers.get("Location")
        except HTTPError as exc:
            raise RuntimeError(f"HBase {method} {path}: HTTP {exc.code}: {exc.read()!r}") from exc

    def create(self, table):
        self.request(
            f"/{table}/schema", "PUT",
            f'<TableSchema name="{table}"><ColumnSchema name="d"/></TableSchema>'.encode(),
            "text/xml",
        )

    def write(self, table, records):
        for start in range(0, len(records), 500):
            rows = [
                {"key": encode(key), "Cell": [{"column": encode(b"d:row"), "$": encode(value)}]}
                for key, value in records[start:start + 500]
            ]
            self.request(f"/{table}/multiraw", "PUT", json.dumps({"Row": rows}).encode())

    @staticmethod
    def decode(payload):
        return [
            (b64decode(row["key"]), b64decode(row["Cell"][0]["$"]))
            for row in json.loads(payload)["Row"]
        ] if payload else []

    def get(self, table, key):
        return self.decode(self.request(f"/{table}/{key.decode()}/d:row")[0])

    def scan(self, table, first=None, stop=None):
        attributes = {"batch": "500"}
        if first is not None:
            attributes.update(startRow=encode(first), endRow=encode(stop))
        _, location = self.request(
            f"/{table}/scanner", "PUT", tostring(Element("Scanner", attributes)), "text/xml"
        )
        # The server returns an absolute Location on the Compose network.
        if not location:
            raise RuntimeError("HBase did not return a scanner location")
        path = urlsplit(location).path
        try:
            while True:
                page = self.decode(self.request(path)[0])
                if not page:
                    break
                yield from page
        finally:
            self.request(path, "DELETE")


def records_for(rows):
    return sorted(
        (row_key(row[0], row[1]), json.dumps(list(row), separators=(",", ":")).encode())
        for row in rows
    )


def timed(action):
    start = perf_counter()
    result = action()
    return (perf_counter() - start) * 1000, result


def benchmark(spark, hbase, args):
    source = spark.table(f"cmapss_prepared.{args.dataset.lower()}_train")
    engine, cycle = "engine_id", "cycle"
    source = source.select(engine, cycle, *(column for column in source.columns if column not in (engine, cycle)))
    stride = source.agg(F.max(engine)).first()[0]
    if stride is None:
        raise ValueError("The prepared training table is empty")
    run_id = uuid4().hex
    root = f"hdfs://namenode:8020/data/benchmarks/access/{args.dataset.lower()}/{run_id}"
    results = []
    for factor in args.factors:
        replicas = spark.range(factor).withColumnRenamed("id", "_replica")
        expanded = source.crossJoin(replicas).withColumn(
            engine, (F.col(engine) + F.col("_replica") * stride).cast(LongType())
        ).drop("_replica")
        expected = records_for(expanded.collect())
        first_engine = int(expected[0][0].split(b":")[0])
        first_key = expected[0][0]
        history_start, history_stop = row_key(first_engine, 0), row_key(first_engine + 1, 0)
        history = [record for record in expected if history_start <= record[0] < history_stop]

        for repetition in range(1, args.repetitions + 1):
            table = f"bench_{run_id}_{factor}_{repetition}"
            path = f"{root}/{factor}/{repetition}"
            frame = spark.createDataFrame(
                [tuple(json.loads(value)) for _, value in expected], expanded.schema
            )
            hbase.create(table)

            def run_parquet():
                write_ms, _ = timed(lambda: frame.coalesce(1).write.parquet(path))
                stored = spark.read.parquet(path).select(*frame.columns)
                full = lambda: records_for(stored.collect())
                point = lambda: records_for(
                    stored.where((F.col(engine) == first_engine) &
                                 (F.col(cycle) == int(first_key.split(b":")[1]))).collect()
                )
                historical = lambda: records_for(stored.where(F.col(engine) == first_engine).collect())
                return write_ms, point, historical, full

            def run_hbase():
                write_ms, _ = timed(lambda: hbase.write(table, expected))
                return (
                    write_ms, lambda: hbase.get(table, first_key),
                    lambda: list(hbase.scan(table, history_start, history_stop)),
                    lambda: list(hbase.scan(table)),
                )

            formats = [("parquet", run_parquet), ("hbase", run_hbase)]
            if repetition % 2 == 0:
                formats.reverse()
            try:
                for name, write in formats:
                    write_ms, point, historical, full = write()
                    timings = []
                    for query, target in ((point, expected[:1]), (historical, history), (full, expected)):
                        elapsed, actual = timed(query)
                        if actual != target:
                            raise RuntimeError(f"{name} returned different rows for factor {factor}")
                        timings.append(elapsed)
                    values = (write_ms, *timings)
                    results.append((factor, repetition, len(expected), name, *values))
                    print(f"x{factor} {name} #{repetition}, {len(expected)} rows: "
                          f"write {write_ms:.2f}, point {timings[0]:.2f}, "
                          f"history {timings[1]:.2f}, full {timings[2]:.2f} ms", flush=True)
            finally:
                hbase.request(f"/{table}/schema", "DELETE")

    groups = defaultdict(list)
    for factor, _, _, name, *values in results:
        groups[factor, name].append(values)
    for (factor, name), values in sorted(groups.items()):
        print(f"x{factor} {name} medians (write, point, history, full ms): "
              + ", ".join(f"{median(metric):.2f}" for metric in zip(*values)))
    columns = ["factor", "repetition", "rows", "format", "write_ms", "point_ms", "history_ms", "full_ms"]
    spark.createDataFrame(results, columns).coalesce(1).write.option("header", True).csv(f"{root}/results")
    print(f"Benchmark results: {root}/results")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=str.upper, choices=("FD001", "FD002", "FD003", "FD004"), default="FD001")
    parser.add_argument("--hbase-url", default="http://hbase:8080")
    parser.add_argument("--factors", nargs="+", type=int, default=[1, 2, 4])
    parser.add_argument("--repetitions", type=int, default=3)
    args = parser.parse_args()
    if min(args.factors) < 1 or len(set(args.factors)) != len(args.factors) or args.repetitions < 1:
        parser.error("factors must be unique positive integers and repetitions must be positive")
    spark = SparkSession.builder.appName("C-MAPSS Parquet vs HBase").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        benchmark(spark, HBase(args.hbase_url), args)
    finally:
        spark.stop()
