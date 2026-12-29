FACT = {
    "id": "delta-lake-support",
    "title": "Read and update Delta Lake tables directly",
    "category": "data-sources",
    "text": """Sail reads and writes Delta Lake with no extra package: `format("delta")` writes
        (`partitionBy`, append, `replaceWhere`), `CREATE TABLE ... USING delta LOCATION '...'` (a location is
        needed with the default catalog), `UPDATE`, `DELETE`,
        `MERGE INTO`, time travel (`versionAsOf`, `VERSION AS OF`), `ALTER TABLE ... ADD COLUMNS`,
        `DESCRIBE HISTORY`, `OPTIMIZE` (without `ZORDER BY`) and `VACUUM`. A `mergeSchema` append adds a
        column when the table's columns are nullable, as in a table created with a column list.
        Make the new column nullable too, as an aggregate is, or run `ALTER TABLE ... ADD COLUMNS` first:
        after a non-nullable one, such as a literal, older rows read 0, false or 1970-01-01 instead of NULL,
        and with a string the table can no longer be read. `RESTORE` is not supported;
        read the old version with `versionAsOf` instead. Apache Spark needs `delta-spark` with its
        session extension and catalog (per the Delta Lake docs).""",
    "engines": ["sail", "spark"],
    "spark_extras": ["delta"],
    "order": 1,
    "timeout": 300,
}

import tempfile
from pathlib import Path

# Maintenance commands both engines run. ADD COLUMNS goes last so the others see the original schema.
SUPPORTED = {
    "describe_history": "DESCRIBE HISTORY delta_fact",
    "optimize": "OPTIMIZE delta_fact",
    "vacuum": "VACUUM delta_fact RETAIN 168 HOURS",
    "alter_add_columns": "ALTER TABLE delta_fact ADD COLUMNS (note STRING)",
}
RESTORE = "RESTORE TABLE delta_fact TO VERSION AS OF 0"


def error_for(spark, sql: str) -> str | None:
    try:
        spark.sql(sql).collect()
    except Exception as error:  # noqa: BLE001
        return " ".join(str(error).split())
    return None


def check(spark, engine):
    path = str(Path(tempfile.mkdtemp()) / "t")
    rows = spark.createDataFrame([(1, "a", "m1"), (2, "b", "m2")], "id int, v string, month string")
    rows.write.format("delta").partitionBy("month").save(path)
    assert (Path(path) / "month=m1").is_dir(), "partitionBy did not write partition folders"
    rows.limit(1).selectExpr("3 AS id", "'c' AS v", "'m3' AS month").write.format("delta").mode(
        "append"
    ).save(path)
    replacement = spark.createDataFrame([(9, "z", "m1")], "id int, v string, month string")
    replacement.write.format("delta").mode("overwrite").option("replaceWhere", "month = 'm1'").save(path)
    spark.sql(f"CREATE TABLE delta_fact USING delta LOCATION '{path}'")
    spark.sql("UPDATE delta_fact SET v = 'B' WHERE id = 2")
    spark.sql("DELETE FROM delta_fact WHERE id = 3")
    spark.sql(
        "MERGE INTO delta_fact t USING (SELECT 4 AS id, 'd' AS v, 'm4' AS month "
        "UNION ALL SELECT 9, 'y', 'm1') s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    current = sorted(tuple(r) for r in spark.table("delta_fact").select("id", "v", "month").collect())
    assert current == [(2, "B", "m2"), (4, "d", "m4"), (9, "y", "m1")], f"table is {current}"
    # Row counts after: create, append, replaceWhere, UPDATE, DELETE, MERGE.
    versions = [spark.read.format("delta").option("versionAsOf", v).load(path).count() for v in range(6)]
    assert versions == [2, 3, 3, 3, 2, 3], f"versions {versions}"
    sql_v0 = spark.sql(f"SELECT count(*) FROM delta.`{path}` VERSION AS OF 0").first()[0]
    assert sql_v0 == 2, f"VERSION AS OF 0 gave {sql_v0}"

    # Versions stay readable once the log has a checkpoint.
    long_path = str(Path(tempfile.mkdtemp()) / "long")
    for v in range(12):
        spark.range(v, v + 1).write.format("delta").mode("append").save(long_path)
    assert list(Path(long_path, "_delta_log").glob("*.checkpoint*.parquet")), "no checkpoint was written"
    long_versions = [
        spark.read.format("delta").option("versionAsOf", v).load(long_path).count() for v in range(12)
    ]
    assert long_versions == list(range(1, 13)), f"versions after a checkpoint {long_versions}"

    # Adding a column: a declared table, then a mergeSchema append whose new column is computed.
    declared = str(Path(tempfile.mkdtemp()) / "d")
    spark.sql(f"CREATE TABLE delta_declared (k INT, v DOUBLE) USING delta LOCATION '{declared}'")
    nullable = [field.nullable for field in spark.table("delta_declared").schema.fields]
    assert nullable == [True, True], f"declared columns have nullable {nullable}"
    spark.sql("SELECT 1 AS k, sum(1.0D) AS v").write.format("delta").mode("append").save(declared)
    added = spark.sql("SELECT 2 AS k, sum(2.0D) AS v, sum(0.5D) AS x")
    added.write.format("delta").mode("append").option("mergeSchema", "true").save(declared)
    evolved = sorted(tuple(r) for r in spark.read.format("delta").load(declared).collect())
    assert evolved == [(1, 1.0, None), (2, 2.0, 0.5)], f"schema evolution gave {evolved}"

    # A new column that cannot be NULL, here a literal, fills the older rows with 0 on Sail.
    literal = spark.sql("SELECT 3 AS k, 3.0D AS v, 1.0D AS x, 7 AS n")
    literal.write.format("delta").mode("append").option("mergeSchema", "true").save(declared)
    older = {r.n for r in spark.read.format("delta").load(declared).where("k < 3").collect()}
    assert older == ({0} if engine == "sail" else {None}), f"older rows of a literal column: {older}"
    # A string literal leaves a table that cannot be read on Sail; ADD COLUMNS first avoids it.
    text = {}
    for name, first in (("literal", None), ("added", "ALTER TABLE delta_added ADD COLUMNS (s STRING)")):
        text_path = str(Path(tempfile.mkdtemp()) / name)
        spark.sql(f"CREATE TABLE delta_{name} (k INT) USING delta LOCATION '{text_path}'")
        spark.sql("SELECT 1 AS k").write.format("delta").mode("append").save(text_path)
        if first:
            spark.sql(first)
        new = spark.sql("SELECT 2 AS k, 'x' AS s").write.format("delta").mode("append")
        new.option("mergeSchema", "true").save(text_path)
        try:
            text[name] = [r.s for r in spark.read.format("delta").load(text_path).orderBy("k").collect()]
        except Exception as error:  # noqa: BLE001
            assert "expected Utf8 but found Null" in str(error), f"failed for another reason: {error}"
            text[name] = "unreadable"
    unread = "unreadable" if engine == "sail" else [None, "x"]
    assert text == {"literal": unread, "added": [None, "x"]}, f"string columns on {engine}: {text}"
    if engine == "sail":  # Spark would create the table, in a warehouse folder that outlives this check
        bare = error_for(spark, "CREATE TABLE delta_no_location (k INT) USING delta")
        assert bare and "location must be an absolute path" in bare, f"without LOCATION: {bare}"
    # A table saved from a DataFrame with a non-nullable column does not accept a new one on Sail.
    strict = str(Path(tempfile.mkdtemp()) / "s")
    spark.range(1).write.format("delta").save(strict)
    try:
        spark.sql("SELECT 2L AS id, sum(1) AS x").write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(strict)
        rejected = None
    except Exception as error:  # noqa: BLE001
        rejected = str(error)
    if engine == "sail":
        assert rejected and "column not found in target table" in rejected, f"strict table: {rejected}"
    else:
        assert rejected is None, f"Spark rejected the new column: {rejected}"

    # Twelve small files give OPTIMIZE something to do; the history shows that both commands ran.
    spark.sql(f"OPTIMIZE delta.`{long_path}`").collect()
    spark.sql(f"VACUUM delta.`{long_path}` RETAIN 168 HOURS").collect()
    operations = {r.operation for r in spark.sql(f"DESCRIBE HISTORY delta.`{long_path}`").collect()}
    assert {"OPTIMIZE", "VACUUM END"} <= operations, f"history lists {sorted(operations)}"
    compacted = sorted(r.id for r in spark.read.format("delta").load(long_path).collect())
    assert compacted == list(range(12)), f"OPTIMIZE changed the rows: {compacted}"
    zorder = error_for(spark, f"OPTIMIZE delta.`{long_path}` ZORDER BY (id)")
    if engine == "sail":
        assert zorder and "ZORDER are not implemented" in zorder, f"ZORDER BY on Sail: {zorder}"
    else:
        assert zorder is None, f"ZORDER BY failed on Spark: {zorder}"

    errors = {name: error_for(spark, sql) for name, sql in SUPPORTED.items()}
    assert not any(errors.values()), f"{engine} rejected a maintenance command: {errors}"
    history = {r.version for r in spark.sql("DESCRIBE HISTORY delta_fact").collect()}
    assert set(range(6)) <= history, f"DESCRIBE HISTORY lists versions {sorted(history)}"
    columns = spark.table("delta_fact").columns
    assert columns == ["id", "v", "month", "note"], f"ADD COLUMNS left columns {columns}"

    restore = error_for(spark, RESTORE)
    if engine == "spark":
        assert restore is None, f"Spark with delta-spark rejected RESTORE: {restore[:200]}"
        return {"versions": versions, "commands": "all supported"}
    assert restore is not None, "RESTORE now works on Sail; update this fact"
    assert "RESTORE" in restore, f"RESTORE failed for another reason: {restore[:200]}"
    return {"versions": versions, "history_versions": len(history), "unsupported": ["restore"]}
