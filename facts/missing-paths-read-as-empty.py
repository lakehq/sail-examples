FACT = {
    "id": "missing-paths-read-as-empty",
    "title": "Check that input paths exist",
    "category": "silent-behavior",
    "core": True,
    "text": """Reading a path that does not exist, or a glob that matches no files, returns 0 rows on
        Sail for Parquet, CSV and JSON, where Apache Spark fails with `PATH_NOT_FOUND`. A mistyped path therefore looks like an empty table. Check
        that the path exists, or that the row count is not 0, before using the result.""",
    "engines": ["sail", "spark"],
    "order": 6,
}

import tempfile
from pathlib import Path


def check(spark, engine):
    directory = Path(tempfile.mkdtemp())
    spark.range(3).write.parquet(str(directory / "present"))
    assert spark.read.parquet(str(directory / "present")).count() == 3, "an existing path should read 3 rows"
    observed = {}
    for fmt in ("parquet", "csv", "json"):
        for name in ("absent", "absent-*"):
            try:
                observed[fmt, name] = spark.read.format(fmt).load(str(directory / name)).count()
            except Exception as error:  # noqa: BLE001
                assert "PATH_NOT_FOUND" in str(error), f"{fmt} failed for another reason: {error}"
                observed[fmt, name] = "PATH_NOT_FOUND"
    expected = 0 if engine == "sail" else "PATH_NOT_FOUND"
    assert observed == dict.fromkeys(observed, expected), f"missing paths on {engine}: {observed}"
    return {" ".join(key): value for key, value in observed.items()}
