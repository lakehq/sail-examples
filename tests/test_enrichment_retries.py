"""The enrichment example must survive a model service that loses connections."""

from pathlib import Path

import pytest
from harness import run

pytestmark = pytest.mark.examples("enrich-with-a-model")


def test_lost_connections_are_retried(tmp_path):
    check = Path(__file__).with_name("enrichment_retry_checks.py")
    meta = run("sail", "fact", check, tmp_path / "sail", [], 120)
    assert meta["status"] == "ok", f"[{meta['status']}]: {meta.get('message')}"
