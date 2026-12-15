import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def messages() -> list[dict]:
    lines = (FIXTURES / "messages.jsonl").read_text().splitlines()
    return [json.loads(line) for line in lines if line]
