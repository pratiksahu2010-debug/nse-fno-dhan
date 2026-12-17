from bot.diagnostics import SignalDiagnostics


def test_signal_diagnostics_counts_and_resets():
    diagnostics = SignalDiagnostics()
    diagnostics.inc("engine_a_evaluations")
    diagnostics.inc("engine_a_evaluations")
    diagnostics.inc("engine_a_reject_score")
    snapshot = diagnostics.snapshot()
    assert snapshot["counts"] == {
        "engine_a_evaluations": 2,
        "engine_a_reject_score": 1,
    }
    assert "engine_a_evaluations=2" in diagnostics.render()
    diagnostics.reset()
    assert diagnostics.snapshot()["counts"] == {}
    assert diagnostics.render() == "no completed-candle evaluations in interval"
