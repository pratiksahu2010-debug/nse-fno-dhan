import pytest

from bot.ratelimit import gate


@pytest.fixture(autouse=True)
def _clean_rate_gate():
    gate.configure(None)
    yield
    gate.configure(None)
