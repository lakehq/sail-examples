FACT = {
    "id": "escape-quotes-in-sql",
    "title": "Escape quotes in SQL strings with a backslash",
    "category": "silent-behavior",
    "core": True,
    "text": """Write a quote inside a SQL string as `\\'`. A doubled quote is dropped without an error:
        `SELECT 'It''s'` gives `Its` on Sail and `It's` on Apache Spark 4.2, while `'It\\'s'` gives `It's` on
        both. For values from Python, pass them as parameters: `spark.sql(query, args={...})`.""",
    "engines": ["sail", "spark"],
    "order": 7,
}


def check(spark, engine):
    doubled = spark.sql("SELECT 'It''s'").first()[0]
    backslash = spark.sql(r"SELECT 'It\'s'").first()[0]
    parameter = spark.sql("SELECT :value", args={"value": r"It's a \ b"}).first()[0]
    assert backslash == "It's", f"a backslash escape gave {backslash!r} on {engine}"
    assert parameter == r"It's a \ b", f"a parameter gave {parameter!r} on {engine}"
    expected = {"sail": "Its", "spark": "It's"}[engine]
    assert doubled == expected, f"a doubled quote gave {doubled!r} on {engine}; update this fact"
    return {"doubled": doubled, "backslash": backslash, "parameter": parameter}
