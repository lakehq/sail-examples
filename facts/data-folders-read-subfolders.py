FACT = {
    "id": "data-folders-read-subfolders",
    "title": "Keep other files out of a data folder",
    "category": "silent-behavior",
    "core": True,
    "text": """Reading a folder on Sail also reads the files in its subfolders, and a `*` in a glob matches
        across folders: `data/2024-*.parquet` also reads `data/2024-old/x.parquet`. By default, Apache
        Spark reads only the files directly in the folder and those in partition folders such as `month=1`.
        Keep backups and older files outside the folder you read.""",
    "engines": ["sail", "spark"],
    "order": 8,
}

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def check(spark, engine):
    root = Path(tempfile.mkdtemp())
    for value, folder in enumerate((".", "2024-old", "2024-old/deep"), start=1):
        for fmt in ("parquet", "csv", "json"):
            (root / fmt / folder).mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"v": [value]}), root / "parquet" / folder / "2024-x.parquet")
        (root / "csv" / folder / "2024-x.csv").write_text(f"{value}\n")
        (root / "json" / folder / "2024-x.json").write_text(f'{{"v": {value}}}\n')
    observed = {}
    for fmt in ("parquet", "csv", "json"):
        for kind, path in (("folder", root / fmt), ("glob", root / fmt / f"2024-*.{fmt}")):
            rows = spark.read.schema("v BIGINT").format(fmt).load(str(path)).collect()
            observed[f"{fmt} {kind}"] = sorted(r.v for r in rows)
    # Both engines read partition folders.
    (root / "parts" / "month=1").mkdir(parents=True)
    pq.write_table(pa.table({"v": [4]}), root / "parts" / "month=1" / "x.parquet")
    assert [r.v for r in spark.read.parquet(str(root / "parts")).collect()] == [4], "partition folder skipped"
    expected = [1, 2, 3] if engine == "sail" else [1]
    assert observed == dict.fromkeys(observed, expected), f"files read on {engine}: {observed}"
    return observed
