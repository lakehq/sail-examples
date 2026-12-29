FACT = {
    "id": "schema-inference",
    "title": "Declare schemas when types or column order matter",
    "category": "data-sources",
    "core": True,
    "text": """Inferred schemas can differ from Apache Spark's. CSV `inferSchema` reads whole numbers as
        `BIGINT` (Spark: `INT`) and timestamps as `TIMESTAMP_NTZ`, with any UTC offset converted to UTC
        and dropped (Spark: `TIMESTAMP`). JSON keeps columns in file order (Spark sorts them by name). A column with no values is
        `VOID` (Spark: `STRING`). Partition columns of a partitioned directory come back as strings (Spark
        infers numbers and dates). Pass an explicit schema (`spark.read.schema(...)`) when types or column order matter.""",
    "engines": ["sail", "spark"],
    "order": 2,
}

import tempfile
from datetime import date, datetime
from pathlib import Path


def check(spark, engine):
    directory = Path(tempfile.mkdtemp())
    (directory / "t.csv").write_text("i,f,s\n1,1.5,x\n2,2.5,y\n")
    (directory / "t.json").write_text('{"i": 1, "f": 1.5, "s": "x"}\n')
    (directory / "times.csv").write_text("t,z,e\n2024-01-01 00:00:00,2024-01-01T00:00:00+05:30,\n")
    (directory / "empty.json").write_text('{"i": 1, "e": null}\n')
    spark.createDataFrame([(1.5, 1, "2024-01-01")], "x double, i int, d string").selectExpr(
        "x", "i", "CAST(d AS DATE) AS d"
    ).write.partitionBy("i", "d").parquet(str(directory / "parts"))

    csv = spark.read.csv(str(directory / "t.csv"), header=True, inferSchema=True).schema.simpleString()
    json = spark.read.json(str(directory / "t.json")).schema.simpleString()
    parts = spark.read.parquet(str(directory / "parts")).schema.simpleString()
    timed = spark.read.csv(str(directory / "times.csv"), header=True, inferSchema=True)
    times = timed.schema.simpleString()
    if engine == "sail":
        assert timed.first().z == datetime(2023, 12, 31, 18, 30), f"+05:30 gave {timed.first().z}"
    empty = spark.read.json(str(directory / "empty.json")).schema["e"].dataType.simpleString()
    explicit = spark.read.schema("x double, i int, d date").parquet(str(directory / "parts"))
    assert explicit.schema.simpleString() == "struct<x:double,i:int,d:date>", f"gave {explicit.schema}"
    assert [tuple(r) for r in explicit.collect()] == [(1.5, 1, date(2024, 1, 1))], explicit.collect()
    observed = {"csv": csv, "json": json, "partitioned": parts, "times": times, "empty_json": empty}

    if engine == "spark":
        expected = {
            "csv": "struct<i:int,f:double,s:string>",
            "json": "struct<f:double,i:bigint,s:string>",
            "partitioned": "struct<x:double,i:int,d:date>",
            "times": "struct<t:timestamp,z:timestamp,e:string>",
            "empty_json": "string",
        }
    else:
        expected = {
            "csv": "struct<i:bigint,f:double,s:string>",
            "json": "struct<i:bigint,f:double,s:string>",
            "partitioned": "struct<x:double,i:string,d:string>",
            "times": "struct<t:timestamp_ntz,z:timestamp_ntz,e:void>",
            "empty_json": "void",
        }
    assert observed == expected, f"inferred schemas changed on {engine}: {observed}"
    return observed
