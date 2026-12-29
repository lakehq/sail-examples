FACT = {
    "id": "vector-functions",
    "title": "Store embeddings as arrays of floats",
    "category": "ai-functions",
    "core": True,
    "text": """For embeddings, store vectors as `ARRAY<FLOAT>` and use `vector_cosine_similarity`,
        `vector_inner_product` and `vector_l2_distance` (Spark 4.2 has them too). Both engines reject
        `ARRAY<DOUBLE>`; `CAST(col AS ARRAY<FLOAT>)` first. Fixed-size lists of 32-bit floats, as
        PyArrow can write, work directly.""",
    "engines": ["sail", "spark"],
    "order": 1,
}

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

V = "ARRAY(CAST({} AS FLOAT), CAST({} AS FLOAT))"
D = "ARRAY(CAST({} AS DOUBLE), CAST({} AS DOUBLE))"


def scalar(spark, sql):
    return spark.sql(sql).collect()[0][0]


def rejected(spark, sql) -> bool:
    try:
        spark.sql(sql).collect()
    except Exception as error:  # noqa: BLE001
        return "ARRAY<FLOAT>" in str(error) or "expects" in str(error)
    return False


def check(spark, engine):
    try:
        cosine = scalar(spark, f"SELECT vector_cosine_similarity({V.format(3, 4)}, {V.format(3, 4)})")
    except Exception as error:
        raise AssertionError(f"vector functions are unavailable on {engine}: {str(error)[:200]}") from error
    orthogonal = scalar(spark, f"SELECT vector_cosine_similarity({V.format(1, 0)}, {V.format(0, 1)})")
    inner = scalar(spark, f"SELECT vector_inner_product({V.format(1, 2)}, {V.format(2, 0)})")
    l2 = scalar(spark, f"SELECT vector_l2_distance({V.format(0, 0)}, {V.format(3, 4)})")
    assert abs(cosine - 1.0) < 1e-6 and abs(orthogonal) < 1e-6, (cosine, orthogonal)
    assert abs(inner - 2.0) < 1e-6 and abs(l2 - 5.0) < 1e-6, (inner, l2)

    path = Path(tempfile.mkdtemp()) / "fsl.parquet"
    pq.write_table(pa.table({"e": pa.array([[1.0, 0.0]], pa.list_(pa.float32(), 2))}), path)
    spark.read.parquet(str(path)).createOrReplaceTempView("fsl")
    names = ("vector_cosine_similarity", "vector_inner_product", "vector_l2_distance")
    double_rejected = all(
        rejected(spark, f"SELECT {name}({D.format(1, 0)}, {D.format(1, 0)})") for name in names
    )
    assert double_rejected, f"ARRAY<DOUBLE> handling changed on {engine}; update this fact"
    # No cast, and the values are compared, so any failure here fails the check.
    fixed_size = {name: scalar(spark, f"SELECT {name}(e, e) FROM fsl") for name in names}
    expected = {"vector_cosine_similarity": 1.0, "vector_inner_product": 1.0, "vector_l2_distance": 0.0}
    assert fixed_size == expected, fixed_size
    return {"double_rejected": double_rejected, "fixed_size_list": fixed_size}
