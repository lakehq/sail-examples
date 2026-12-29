FACT = {
    "id": "udfs-need-a-session",
    "title": "Create Python UDFs after starting the session",
    "category": "python-udfs",
    "text": """Create UDFs after the Spark session exists. With PySpark 4 clients, `@udf`,
        `@pandas_udf` and `@arrow_udf` with a return type written as a string, such as `@udf("double")`, fail
        at import time, before any session, with `NO_ACTIVE_OR_DEFAULT_SESSION` (or
        `SESSION_OR_CONTEXT_NOT_EXISTS`). A type object such as `DoubleType()` avoids the error with `pyspark-client`. The safest form works
        with any client: keep plain functions at
        module level and wrap them, for example `F.udf(fn, "double")`, once the session is up.""",
    "engines": ["sail", "spark"],
    "order": 3,
}

import subprocess
import sys

PROBE = """
import pandas as pd
import pyarrow as pa
from pyspark.sql import functions as F
from pyspark.sql.functions import arrow_udf, pandas_udf
from pyspark.sql.types import DoubleType
def f(a: pd.Series) -> pd.Series:
    return a
def g(a: pa.Array) -> pa.Array:
    return a
KINDS = ((F.udf, lambda x: x), (pandas_udf, f), (arrow_udf, g))
for make in [lambda k=k, fn=fn, t=t: k(t)(fn) for t in ("double", DoubleType()) for k, fn in KINDS]:
    try:
        make()
        print("CREATED")
    except Exception as error:
        print("FAILED", " ".join(str(error).split())[:120])
"""


def check(spark, engine):
    # A fresh interpreter in this engine's environment, with no session in it.
    probe = [sys.executable, "-c", PROBE]
    out = subprocess.run(probe, capture_output=True, text=True, timeout=120, check=False).stdout
    lines = [line for line in out.splitlines() if line.startswith(("CREATED", "FAILED"))]
    assert len(lines) == 6, f"probe did not report: {out[-300:]}"
    strings, objects = lines[:3], lines[3:]
    assert all(line.startswith("FAILED") for line in strings), f"created without a session: {strings}"
    assert all("SESSION" in line for line in strings), f"failed for another reason: {strings}"
    assert objects == ["CREATED"] * 3, f"a type object needed a session: {objects}"
    return {"without_session": [line[:80] for line in lines]}
