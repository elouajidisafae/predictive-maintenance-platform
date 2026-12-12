"""Local HBase REST store. Run as a script to import and verify the eight exports."""
import csv
import json
import math
from base64 import b64encode, b64decode
from itertools import groupby
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

URL = "http://127.0.0.1:18080/cmapss_history_v1/"
FIELDS = [f"operational_setting_{i}" for i in range(1, 4)] + [f"sensor_{i}" for i in range(1, 22)]


def request(path, payload=None):
    body = None if payload is None else json.dumps(payload, allow_nan=False).encode()
    req = Request(URL + path, data=body, method="GET" if body is None else "PUT",
                  headers={"Accept": "application/json", "Content-Type": "application/json"})
    with urlopen(req, timeout=10) as response:
        return response.read()


def encode(data):
    return b64encode(data.encode()).decode()


def read(key):
    data = json.loads(request(key + "/m:data"))["Row"][0]
    if data["key"] != encode(key):
        raise ValueError("Unexpected row")
    return json.loads(b64decode(data["Cell"][0]["$"]))


def load():
    folder = Path(__file__).resolve().parents[3] / "data/visualisation"
    try:
        request("schema")
    except HTTPError as exc:
        if exc.code != 404:
            raise
        request("schema", {"name": "cmapss_history_v1", "ColumnSchema": [{"name": "m", "VERSIONS": "1"}]})
    for i, sizes in enumerate([(20631,13096),(53759,33991),(24720,16596),(61249,41214)], 1):
        for split, size in zip(("train", "test"), sizes):
            prefix = f"FD00{i}-{split}"
            records = {}
            with (folder / (prefix + ".csv")).open(encoding="utf8") as f:
                for engine, rows in groupby(csv.DictReader(f), lambda r: int(r["engine_id"])):
                    if engine in records:
                        raise ValueError("Unsorted export")
                    samples = records[engine] = []
                    for cycle, row in enumerate(rows, 1):
                        values = [float(row[k]) for k in FIELDS]
                        if int(row["cycle"]) != cycle or not all(map(math.isfinite, values)):
                            raise ValueError(prefix)
                        samples.append(values)
            if sum(map(len, records.values())) != size:
                raise ValueError(prefix)
            items = [(f"{prefix}-{e}", rows) for e, rows in records.items()]
            items.append((prefix + "-index", list(records)))
            pending = []
            for key, rows in items:
                try:
                    if read(key) != rows:
                        raise ValueError(f"Conflicting history: {key}")
                except HTTPError as exc:
                    if exc.code != 404:
                        raise
                    pending.append({"key": encode(key), "Cell": [{"column": encode("m:data"),
                                    "$": encode(json.dumps(rows, separators=(",", ":")))}]})
            for start in range(0, len(pending), 10):
                request("batch", {"Row": pending[start:start+10]})
            for key, rows in items:
                if read(key) != rows:
                    raise ValueError(key)
            print(prefix, len(records), size, "verified", flush=True)


if __name__ == "__main__":
    load()
