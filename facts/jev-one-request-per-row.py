FACT = {
    "id": "jev-one-request-per-row",
    "title": "Deduplicate inputs before calling Jev",
    "category": "ai-functions",
    "text": """A Jev function asks one question per row it evaluates. Adjacent rows with the same text
        share one request, but each row is still its own question, and the same text in rows that are not
        adjacent is sent again. Apply Jev to `SELECT DISTINCT` inputs, save the answers, and join them back
        to ask once per distinct value. The endpoint comes from `TYPESAFE_BASE_URL` (per the Sail Jev docs).""",
    "engines": ["sail"],
    "order": 3,
}

import sys
from pathlib import Path

JEV = "jev_choice(t, 'Route', map('billing', 'Payments', 'bug', 'Errors')).choice"


def ask(spark, service, sql: str) -> tuple[int, int, int]:
    service.requests.clear()
    rows = len(spark.sql(sql).collect())
    questions = sum(len(r["questions"]) for r in service.requests)
    return rows, len(service.requests), questions


def check(spark, engine):
    # The stand-in service lives in the example that this fact supports.
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ai" / "jev-sql-routing"))
    from main import stand_in

    with stand_in() as service:
        adjacent = ask(spark, service, f"SELECT {JEV} FROM (SELECT 'same text' AS t FROM range(5))")
        alternating = ask(
            spark,
            service,
            f"SELECT {JEV} FROM (SELECT IF(id % 2 = 0, 'text a', 'text b') AS t FROM range(10))",
        )
    assert adjacent == (5, 1, 5), f"5 adjacent identical rows: (rows, requests, questions) = {adjacent}"
    assert alternating == (10, 10, 10), f"10 alternating rows: (rows, requests, questions) = {alternating}"
    return {"adjacent_identical": adjacent, "alternating_two_texts": alternating}
