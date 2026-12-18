from bot.kotak_quotes import quote_rows
from bot.kotak_universe import _quote_turnover


def test_quote_rows_accepts_documented_list():
    rows = [{"exchange_token": "123", "last_volume": "10"}]
    assert quote_rows(rows) == rows


def test_quote_rows_accepts_wrapped_rows():
    rows = [{"exchange_token": "123"}]
    assert quote_rows({"data": {"quotes": rows}}) == rows


def test_quote_rows_surfaces_kotak_fault_message():
    try:
        quote_rows({"fault": {"code": "400", "description": "Please set the Neo symbol max value to 50."}})
    except RuntimeError as exc:
        assert "Please set the Neo symbol max value to 50." in str(exc)
    else:
        raise AssertionError("Expected broker fault to be surfaced")


def test_quote_turnover_uses_batches_of_25_and_combines_all_results(monkeypatch):
    calls = []

    class Client:
        def quotes(self, instrument_tokens, quote_type):
            calls.append(instrument_tokens)
            return [
                {"exchange_token": item["instrument_token"], "last_volume": "10", "avg_cost": "5"}
                for item in instrument_tokens
            ]

    candidates = {
        f"S{i}": {"security_id": str(i), "symbol": f"NSE:S{i}-EQ"}
        for i in range(60)
    }
    monkeypatch.setattr("bot.kotak_universe.time.sleep", lambda _seconds: None)
    result = _quote_turnover(Client(), candidates)
    assert [len(batch) for batch in calls] == [25, 25, 10]
    assert len(result) == 60
    assert all(value == 50 for value in result.values())
