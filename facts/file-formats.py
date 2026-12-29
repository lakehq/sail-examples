# /// script
# dependencies = ["fastavro>=1.9"]
# ///
FACT = {
    "id": "file-formats",
    "title": "Choose a supported file format",
    "category": "data-sources",
    "core": True,
    "text": """Parquet, CSV, JSON, text, Avro and Delta Lake read and write with the standard `spark.read`
        and `df.write` calls and need no extra packages. ORC (read or write) and the `image` source are not
        available.""",
    "engines": ["sail"],
    "order": 2,
}

import tempfile
from pathlib import Path

import fastavro
import pyarrow as pa
from pyarrow import orc


def attempt(action) -> str | None:
    try:
        action()
    except Exception as error:  # noqa: BLE001
        return " ".join(str(error).split())
    return None


def check(spark, engine):
    work = Path(tempfile.mkdtemp())
    df = spark.range(5).selectExpr("id", "cast(id AS string) AS s")
    for fmt in ("parquet", "csv", "json", "avro", "delta"):
        path = str(work / fmt)
        df.write.format(fmt).option("header", "true").save(path)
        got = spark.read.format(fmt).option("header", "true").load(path).select("id", "s").collect()
        rows = sorted((int(r.id), r.s) for r in got)
        assert rows == [(i, str(i)) for i in range(5)], f"{fmt} round trip gave {rows}"
    df.select("s").write.text(str(work / "text"))
    text = sorted(r.value for r in spark.read.text(str(work / "text")).collect())
    assert text == ["0", "1", "2", "3", "4"], f"text round trip gave {text}"

    (work / "avro-in").mkdir()
    schema = {"type": "record", "name": "r", "fields": [{"name": "id", "type": "long"}]}
    with open(work / "avro-in" / "part.avro", "wb") as f:
        fastavro.writer(f, schema, [{"id": 1}, {"id": 2}, {"id": 3}])
    avro_ids = sorted(r.id for r in spark.read.format("avro").load(str(work / "avro-in")).collect())
    assert avro_ids == [1, 2, 3], f"Avro read gave {avro_ids}"

    (work / "columnar-in").mkdir()
    orc.write_table(pa.table({"id": [1, 2]}), str(work / "columnar-in" / "part.bin"))
    failures = {
        "orc read": attempt(lambda: spark.read.orc(str(work / "columnar-in")).collect()),
        "orc write": attempt(lambda: df.write.orc(str(work / "columnar-out"))),
        "image read": attempt(lambda: spark.read.format("image").load(str(work / "parquet")).collect()),
    }
    now_working = [name for name, error in failures.items() if error is None]
    assert not now_working, f"now available: {now_working}; update this fact"
    # Each error must be about the feature itself; the exact wording may change between releases.
    expected = {"orc read": "orc", "orc write": "orc", "image read": "image"}
    wrong = {k: failures[k] for k, text in expected.items() if text not in failures[k].lower()}
    assert not wrong, f"failed for other reasons: {wrong}"
    return {
        "round_trip": ["parquet", "csv", "json", "avro", "delta", "text"],
        "avro_read_rows": len(avro_ids),
        "unavailable": failures,
    }
