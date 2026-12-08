"""Compare Avro, ORC and Parquet on prepared NASA C-MAPSS training data."""

import argparse
from statistics import median
from time import perf_counter
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

FORMATS = ("avro", "orc", "parquet")
DATASETS = ("FD001", "FD002", "FD003", "FD004")
OUTPUT_ROOT = "hdfs://namenode:8020/data/benchmarks/cmapss"
QUERY = """
    SELECT engine_id, COUNT(*) AS cycles, MAX(sensor_2) AS max_sensor_2
    FROM benchmark_data
    WHERE engine_id BETWEEN 1 AND 10
    GROUP BY engine_id
    ORDER BY engine_id
"""


def scan_summary(frame):
    # Referencing every column forces a full scan, including for columnar formats.
    return frame.agg(
        F.count("*"),
        F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")),
    ).first()


def query(spark, frame):
    frame.createOrReplaceTempView("benchmark_data")
    return spark.sql(QUERY).collect()


def measure(operation):
    start = perf_counter()
    result = operation()
    return result, round((perf_counter() - start) * 1000, 3)


def measure_format(spark, source, fingerprint, expected_query, file_format, path, repetition):
    _, write_ms = measure(
        lambda: source.write.format(file_format).option("compression", "snappy").save(path)
    )

    def load():
        return spark.read.schema(source.schema).format(file_format).load(path)

    observed, read_ms = measure(lambda: scan_summary(load()))
    query_result, query_ms = measure(lambda: query(spark, load()))
    if observed != fingerprint or query_result != expected_query:
        raise RuntimeError(f"{file_format}: data verification failed for repetition {repetition}")

    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    size_bytes = filesystem.getContentSummary(hadoop_path).getLength()
    print(
        f"{file_format} repetition {repetition}: {observed[0]} rows, {size_bytes} bytes, "
        f"write {write_ms} ms, full scan {read_ms} ms, SQL {query_ms} ms",
        flush=True,
    )
    return (file_format, repetition, observed[0], size_bytes, write_ms, read_ms, query_ms)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=DATASETS, default="FD001")
    parser.add_argument("--repetitions", type=int, default=3)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be at least 1")

    spark = (
        SparkSession.builder.appName("cmapss-storage-benchmark")
        .config("spark.sql.shuffle.partitions", "4")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        dataset = args.dataset.lower()
        source = spark.table(f"cmapss_prepared.{dataset}_train").coalesce(1).cache()
        baseline = scan_summary(source)
        expected_query = query(spark, source)
        if not baseline[0] or not expected_query:
            raise ValueError(f"{args.dataset}: missing training rows or benchmark query results")

        output = f"{OUTPUT_ROOT}/{dataset}/{uuid4().hex}"
        results = []
        for index in range(args.repetitions):
            offset = index % len(FORMATS)
            for file_format in FORMATS[offset:] + FORMATS[:offset]:
                repetition = index + 1
                results.append(measure_format(
                    spark, source, baseline, expected_query, file_format,
                    f"{output}/data/{file_format}/{repetition}", repetition,
                ))

        columns = ["format", "repetition", "rows", "bytes", "write_ms", "read_ms", "query_ms"]
        spark.createDataFrame(results, columns).coalesce(1).write.option("header", True).csv(f"{output}/results")
        for file_format in FORMATS:
            measures = [row[3:] for row in results if row[0] == file_format]
            size, write, read, sql = map(median, zip(*measures))
            print(f"{file_format} median: {size:g} bytes, write {write:g} ms, full scan {read:g} ms, SQL {sql:g} ms")
        print(f"Benchmark results: {output}/results")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
