FACT = {
    "id": "approximate-results-differ",
    "title": "Approximate results can differ",
    "category": "silent-behavior",
    "text": """Approximate results can differ from Apache Spark's: `percentile_approx`,
        `approx_count_distinct` and the percentiles from `df.summary()`. When results must match, use
        `percentile`, `median` and `count(DISTINCT ...)`. `sample(fraction, seed)` and
        `randomSplit(weights, seed)` pick the rows Spark picks when the input has the same partitions. To pick
        the same rows whatever the partitioning, filter on a hash of a key. `hash` and `xxhash64` return
        the same values on both for integer, string and date keys, but can differ for DECIMAL: cast it to
        STRING first.""",
    "engines": ["sail", "spark"],
    "order": 4,
    # Sail's approximation depends on its parallelism, which otherwise follows the machine's cores.
    "env": {"SAIL_EXECUTION__DEFAULT_PARALLELISM": "16"},
}

from pyspark.sql import functions as F

# Results of the same calls on Apache Spark 4.2 (deterministic for this data). Rows picked at random are
# compared by their count and the sum of their keys.
SPARK = {
    "percentile_approx": 49887.0,
    "approx_count_distinct": 9854,
    "summary_50": "49.0",
    "sample_rows": (114, 54865),
    "split_rows": [(814, 409473), (186, 90027)],
}
SAME = {"sample_rows", "split_rows"}


def check(spark, engine):
    # Four explicit partitions, so the data's layout does not depend on the host's core count.
    df = spark.range(0, 1000, 1, 4).select(
        (F.col("id") % 100).cast("double").alias("x"), F.col("id").alias("k")
    )
    row = df.select(
        F.expr("percentile(x, 0.5)").alias("exact"),
        F.median("x").alias("median"),
    ).first()
    # Enough distinct values, and a low accuracy, for the approximation to show.
    spread = spark.range(0, 300000, 1, 4).select(((F.col("id") * 7919) % 100003).cast("double").alias("x"))
    approx = spread.select(F.percentile_approx("x", 0.5, 100)).first()[0]
    big = spark.range(0, 10000).select((F.col("id") * 7919 % 100003).alias("v"))
    approx_distinct = big.select(F.approx_count_distinct("v")).first()[0]
    exact_distinct = big.select(F.countDistinct("v")).first()[0]
    summary_50 = {r.summary: r.x for r in df.select("x").summary("50%").collect()}["50%"]
    samples = [sorted(r.k for r in df.sample(fraction=0.1, seed=7).collect()) for _ in range(2)]
    splits = [
        [sorted(r.k for r in part.collect()) for part in df.randomSplit([0.8, 0.2], seed=7)] for _ in range(2)
    ]

    hashes = spark.sql("SELECT hash(42), hash('a'), xxhash64('a'), pmod(hash('key-1'), 10)").first()
    assert tuple(hashes) == (29417773, 1485273170, -8582455328737087284, 5), (
        f"hash values on {engine}: {hashes}"
    )
    dates = spark.sql("SELECT hash(DATE'2024-01-01'), xxhash64(DATE'2024-01-01')").first()
    assert tuple(dates) == (-456589419, 3242891694566951137), f"date hashes on {engine}: {dates}"
    decimal = spark.sql(
        "SELECT hash(d), hash(CAST(d AS STRING)), hash('1.23') FROM (SELECT CAST(1.23 AS DECIMAL(10,2)) AS d)"
    ).first()
    assert decimal[1] == decimal[2], f"a DECIMAL cast to STRING hashes differently on {engine}: {decimal}"
    expected = {"spark": -46242105, "sail": 93356439}[engine]
    assert decimal[0] == expected, f"DECIMAL hash on {engine}: {decimal[0]}"
    # The exact forms agree on both engines.
    assert (row.exact, row.median, exact_distinct) == (49.5, 49.5, 10000), (row, exact_distinct)
    assert samples[0] == samples[1], f"sample(seed) did not pick the same rows twice on {engine}"
    assert splits[0] == splits[1], f"randomSplit(seed) did not pick the same rows twice on {engine}"
    observed = {
        "percentile_approx": approx,
        "approx_count_distinct": approx_distinct,
        "summary_50": summary_50,
        "sample_rows": (len(samples[0]), sum(samples[0])),
        "split_rows": [(len(part), sum(part)) for part in splits[0]],
    }
    if engine == "spark":
        assert observed == SPARK, f"Spark's approximations changed: {observed}"
        return observed
    same = {k for k in SPARK if observed[k] == SPARK[k]}
    assert same == SAME, f"Sail matches Spark for {sorted(same)}: {observed}; update this fact"
    return observed
