"""Tests for the dashboard's \"Reset all desks\" strategy factory reset."""
import asyncio
import json

import pytest

from backend import main as m
from backend.trade_manager import _STRATEGY_SCOPES


def test_defaults_cover_every_scope_with_one_lot():
    d = m.default_strategies()
    assert set(d) == set(_STRATEGY_SCOPES)
    for scope, cfg in d.items():
        assert cfg["lots"] == 1, scope
        assert cfg["slMode"] == "signal_trail", scope
        assert len(cfg["snapLevels"]) == 3, scope
        assert cfg["entryTimerMins"] >= 1 and cfg["exitTimerMins"] >= 1, scope


def test_default_points_scale_with_premium():
    """A flat 5-pt activation would stop GOLDM out on the first tick."""
    d = m.default_strategies()
    assert d["GOLDM"]["activationPoints"] > d["NIFTY"]["activationPoints"]
    assert d["NATGASMINI"]["activationPoints"] < d["NIFTY"]["activationPoints"]
    assert d["GOLDM"]["snapLevels"][2]["snapPts"] > d["NIFTY"]["snapLevels"][2]["snapPts"]


def test_reset_all_overwrites_file_and_keeps_backup(tmp_path, monkeypatch):
    target = tmp_path / "strategy.json"
    target.write_text(json.dumps({
        "default": {"lots": 4, "activationPoints": 9.0},
        "NIFTY": {"lots": 3},
    }))

    sent = {}

    class _WS:
        async def broadcast(self, msg):
            sent.update(msg)

    monkeypatch.setattr(m, "STRATEGY_FILE", str(target))
    monkeypatch.setattr(m, "ws_manager", _WS())
    # Restore the live singleton after the test.
    monkeypatch.setattr(m.manager, "strategies", m.manager.strategies)
    monkeypatch.setattr(m.manager, "strategy", m.manager.strategy)
    monkeypatch.setattr(m.manager, "lot_size", m.manager.lot_size)

    res = asyncio.run(m.reset_all_strategies())

    assert res["status"] == "ok"
    assert res["lot_size"] == 1
    saved = json.loads(target.read_text())
    assert set(saved) == set(_STRATEGY_SCOPES)
    assert all(v["lots"] == 1 for v in saved.values())
    assert m.manager.lot_size == 1
    assert m.manager.strategy["lots"] == 1

    backups = list(tmp_path.glob("strategy.json.bak-*"))
    assert len(backups) == 1
    assert json.loads(backups[0].read_text())["NIFTY"]["lots"] == 3
    assert sent["type"] == "settings_update"
    assert sent["data"]["lot_size"] == 1
