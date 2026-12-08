"""Phase 2/3 tests: multi-segment resolve + generic trade_manager pipeline."""
import pytest
from datetime import date, timedelta
from unittest.mock import MagicMock, AsyncMock, patch

from backend.contract_master import ContractMaster
from backend.instruments import parse_instrument_signal


def _expiry():
    return (date.today() + timedelta(days=2)).strftime("%d-%b-%Y")


def _opt_row(symbol, strike100, opt):
    return {
        "pTrdSymbol": symbol, "pSymbol": "TKN", "pStrikePrice": str(strike100),
        "pOptionType": opt, "pExpiryDate": _expiry(), "lLotSize": "65",
    }


@pytest.fixture
def master():
    c = ContractMaster()
    c._segments = {
        "nse_fo": [
            _opt_row("NIFTY13OCT2522500CE", 2250000, "CE"),
            _opt_row("NIFTY13OCT2522500PE", 2250000, "PE"),
            {"pTrdSymbol": "NIFTY13OCT25FUT", "pSymbol": "F1",
             "pStrikePrice": "0", "pOptionType": "", "pExpiryDate": _expiry()},
        ],
        "nse_cm": [
            {"pTrdSymbol": "RELIANCE", "pSymbol": "R1", "lLotSize": "1"},
        ],
        "bse_fo": [
            _opt_row("SENSEX13OCT2580000CE", 8000000, "CE"),
        ],
    }
    return c


def test_resolve_nifty_opt(master):
    r = master.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22500",
                    "option_type": "CE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == "NIFTY13OCT2522500CE"
    assert r["exchange_segment"] == "nse_fo" and r["lot_size"] == "65"


def test_slim_drops_fat_csv_columns_but_resolves():
    c = ContractMaster()
    fat = dict(_opt_row("NIFTY13OCT2522500CE", 2250000, "CE"))
    for i in range(30):
        fat[f"junkCol{i}"] = "x" * 50
    slimmed = c._slim([fat])
    assert len(slimmed) == 1
    assert not any(k.startswith("junkCol") for k in slimmed[0])
    assert slimmed[0]["pTrdSymbol"] == "NIFTY13OCT2522500CE"
    c._segments = {"nse_fo": slimmed}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22500",
                   "option_type": "CE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == "NIFTY13OCT2522500CE"


def test_parse_scrip_master_returns_slim_rows():
    c = ContractMaster()
    csv_text = ("pTrdSymbol,pSymbol,pStrikePrice,pOptionType,pExpiryDate,"
                "lLotSize,junkA,junkB\n"
                "NIFTY13OCT2522500CE,TKN,2250000,CE,30-Dec-2026,65,zzz,yyy\n")
    rows = c._parse_scrip_master(csv_text)
    assert len(rows) == 1 and "junkA" not in rows[0]
    assert rows[0]["pTrdSymbol"] == "NIFTY13OCT2522500CE"


def test_resolve_future(master):
    r = master.resolve({"kind": "FUT", "underlying": "NIFTY",
                    "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == "NIFTY13OCT25FUT"


def test_resolve_future_never_returns_option():
    c = ContractMaster()
    c._segments = {"nse_fo": [
        _opt_row("NIFTY13OCT2522500CE", 2250000, "CE"),
        _opt_row("NIFTY13OCT2522500PE", 2250000, "PE"),
    ]}
    assert c.resolve({"kind": "FUT", "underlying": "NIFTY",
                      "exchange_segment": "nse_fo"}) is None


def test_resolve_equity(master):
    r = master.resolve({"kind": "EQ", "underlying": "RELIANCE",
                    "exchange_segment": "nse_cm"})
    assert r and r["trading_symbol"] == "RELIANCE"


def test_resolve_unknown_returns_none(master):
    assert master.resolve({"kind": "EQ", "underlying": "NOPE",
                       "exchange_segment": "nse_cm"}) is None
    assert master.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "99999",
                       "option_type": "CE", "exchange_segment": "nse_fo"}) is None


def _manager(mock_resolve):
    with patch("backend.trade_manager.KotakTrader"), \
         patch("backend.trade_manager.MarketFeed") as MockMF, \
         patch("backend.trade_manager.PaperTrader") as MockPT, \
         patch("backend.trade_manager.RealTrader") as MockRT, \
         patch("backend.trade_manager.ContractMaster") as MockCM:
        from backend.trade_manager import TradeManager
        tm = TradeManager()
        tm.market_feed = MagicMock()
        tm.market_feed.is_running = True
        tm.market_feed._subscriptions = {}
        tm.market_feed.get_ltp.return_value = 0
        tm.contract_master = MagicMock()
        tm.contract_master.resolve.side_effect = mock_resolve
        tm.paper_trader = MagicMock()
        tm.paper_trader._open_positions = []
        tm.paper_trader._pending_orders = []
        tm.paper_trader.place_order = AsyncMock(
            return_value={"status": "pending", "trade_id": 7, "order": {}})
        tm.real_trader = MagicMock()
        tm.real_trader._open_positions = []
        tm.real_trader._pending_orders = []
        tm.mode = "paper"
        return tm


def _db():
    p = patch("backend.trade_manager.db")
    m = p.start()
    m.save_message = AsyncMock(return_value=1)
    m.save_signal = AsyncMock(return_value=2)
    m.save_trade = AsyncMock(return_value=3)
    m.update_trade = AsyncMock()
    m.get_signals = AsyncMock(return_value=[])
    return p


@pytest.mark.asyncio
async def test_nifty_flows_to_paper_with_segment():
    tm = _manager(lambda sig: {"instrument_token": "T1", "trading_symbol": "NIFTY13OCT2522500CE",
                               "exchange_segment": "nse_fo", "lot_size": "65"})
    dbp = _db()
    try:
        out = await tm.process_message("NIFTY\n25600CE\nPRICE @ 120-128\nSL 115\nTARGETS 150/200", "T")
    finally:
        dbp.stop()
    assert out["trade"]["status"] == "pending"
    tm.market_feed.subscribe_instrument.assert_called_with("T1", "NIFTY13OCT2522500CE", "nse_fo")
    sig, _ = tm.paper_trader.place_order.call_args[0]
    assert sig["trading_symbol"] == "NIFTY13OCT2522500CE"
    assert sig["exchange_segment"] == "nse_fo"


@pytest.mark.asyncio
async def test_short_term_holding_skipped():
    tm = _manager(lambda sig: None)
    dbp = _db()
    try:
        out = await tm.process_message("SHORT TERM BUY KPRMILL 1135, Targets 1175/1200", "T")
    finally:
        dbp.stop()
    assert out["skipped"] == "non_intraday"
    tm.paper_trader.place_order.assert_not_called()


@pytest.mark.asyncio
async def test_dedup_equity_by_symbol():
    tm = _manager(lambda sig: {"instrument_token": "R1", "trading_symbol": "RELIANCE",
                               "exchange_segment": "nse_cm", "lot_size": "1"})
    tm.paper_trader._open_positions = [{"trading_symbol": "RELIANCE", "strike": "",
                                        "option_type": ""}]
    dbp = _db()
    try:
        out = await tm.process_message("INTRADAY BUY RELIANCE 2950 SL 2930 TGT 2990", "T")
    finally:
        dbp.stop()
    assert out["skipped"] == "position_open"
    tm.paper_trader.place_order.assert_not_called()


def test_update_signal_ltp_matches_broker_symbols():
    """LIKE prefix+suffix matcher hits expiry-affixed symbols, exact never did."""
    import sqlite3
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE signals (id INTEGER PRIMARY KEY, idx TEXT, strike TEXT, option_type TEXT, status TEXT, last_ltp REAL)")
    c.executemany("INSERT INTO signals (idx, strike, option_type, status) VALUES (?,?,?,?)", [
        ("SENSEX", "71500", "CE", "valid"),
        ("NIFTY", "22500", "PE", "valid"),
        ("RELIANCE", "", "", "valid"),
        ("SENSEX", "71500", "CE", "ignored"),
    ])
    def upd(sym, ltp):
        c.execute("""UPDATE signals SET last_ltp = ?
           WHERE status = 'valid'
           AND ? LIKE (idx || '%' || strike || option_type)""", (ltp, sym))
    upd("SENSEX26O1571500CE", 100.0)
    upd("NIFTY26O1322500PE", 150.0)
    upd("RELIANCE-EQ", 2955.0)
    rows = dict((r[0], r[1]) for r in c.execute("SELECT id, last_ltp FROM signals"))
    assert rows == {1: 100.0, 2: 150.0, 3: 2955.0, 4: None}


def test_resolve_never_confuses_nifty_with_finnifty():
    """Live bug 2026-10-12: NIFTY 22600PE resolved to FINNIFTY26NOV22600PE."""
    from backend.contract_master import ContractMaster
    c = ContractMaster()
    c._segments = {"nse_fo": [
        {"pTrdSymbol": "FINNIFTY26NOV22600PE", "pSymbol": "F1",
         "pStrikePrice": "2260000", "pOptionType": "PE", "pExpiryDate": "13-Oct-2026"},
        {"pTrdSymbol": "NIFTY26O1322600PE", "pSymbol": "N1",
         "pStrikePrice": "2260000", "pOptionType": "PE", "pExpiryDate": "13-Oct-2026"},
        {"pTrdSymbol": "BANKNIFTY26OCT22600PE", "pSymbol": "B1",
         "pStrikePrice": "2260000", "pOptionType": "PE", "pExpiryDate": "13-Oct-2026"},
    ]}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22600",
                   "option_type": "PE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == "NIFTY26O1322600PE"
    r = c.resolve({"kind": "OPT", "underlying": "BANKNIFTY", "strike": "22600",
                   "option_type": "PE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == "BANKNIFTY26OCT22600PE"


def _dated_row(symbol, strike100, opt, exp):
    return {"pTrdSymbol": symbol, "pSymbol": "T", "pStrikePrice": str(strike100),
            "pOptionType": opt, "pExpiryDate": exp}

def _next_tuesday():
    """Next Tuesday strictly after today — always a future weekly expiry."""
    from datetime import date, timedelta
    d = date.today() + timedelta(days=1)
    while d.weekday() != 1:  # Monday == 0
        d += timedelta(days=1)
    return d

def _weekly_parts(strike="22450", opt="CE"):
    """Dynamic weekly row parts (symbol-mid, row-date, hint) that never expire."""
    tue = _next_tuesday()
    yy = f"{tue.year % 100:02d}"
    mon_char = {1: "F", 2: "G", 3: "H", 4: "J", 5: "K", 6: "M", 7: "N", 8: "Q", 9: "U", 10: "O", 11: "X", 12: "Z"}[tue.month]
    mid = f"NIFTY{yy}{mon_char}{tue.day}{strike}{opt}"
    exp = f"{tue.day}-{tue.strftime('%b')}-{tue.year}"
    hint = f"{tue.day} {tue.strftime('%B')} expiry"
    return mid, exp, hint

def _monthly_parts(strike="22450", opt="CE"):
    """Monthly row in a later month than the next Tuesday — always farther out."""
    from datetime import date
    tue = _next_tuesday()
    # First day two months ahead, then back up to a safe day-28 in that month.
    m = tue.month + 2
    y = tue.year + (m - 1) // 12
    m = (m - 1) % 12 + 1
    exp_date = date(y, m, 28)
    yy = f"{exp_date.year % 100:02d}"
    mid = f"NIFTY{yy}{exp_date.strftime('%b').upper()}{strike}{opt}"
    return mid, f"28-{exp_date.strftime('%b')}-{exp_date.year}"

def test_resolve_honours_signal_expiry():
    """Weekly signal must not take the monthly row (dates roll forward forever)."""
    from backend.contract_master import ContractMaster
    w_sym, w_exp, w_hint = _weekly_parts()
    m_sym, m_exp = _monthly_parts()
    c = ContractMaster()
    c._segments = {"nse_fo": [
        _dated_row(m_sym, 2245000, "CE", m_exp),
        _dated_row(w_sym, 2245000, "CE", w_exp),
    ]}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22450",
                   "option_type": "CE", "exchange_segment": "nse_fo",
                   "expiry": w_hint})
    assert r and r["trading_symbol"] == w_sym

def test_resolve_refuses_unmatched_expiry():
    from backend.contract_master import ContractMaster
    c = ContractMaster()
    c._segments = {"nse_fo": [_dated_row("NIFTY26OCT22450CE", 2245000, "CE", "30-Oct-2026")]}
    assert c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22450",
                      "option_type": "CE", "exchange_segment": "nse_fo",
                      "expiry": "13 october expiry"}) is None

def test_resolve_no_hint_falls_back_to_nearest():
    from backend.contract_master import ContractMaster
    w_sym, w_exp, _ = _weekly_parts()
    m_sym, m_exp = _monthly_parts()
    c = ContractMaster()
    c._segments = {"nse_fo": [
        _dated_row(m_sym, 2245000, "CE", m_exp),
        _dated_row(w_sym, 2245000, "CE", w_exp),
    ]}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22450",
                   "option_type": "CE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == w_sym


def test_symbol_embedded_expiry_beats_stale_row_dates():
    """Live case: rows carry 2016 timestamps; symbols carry the true date."""
    from backend.contract_master import ContractMaster
    w_sym, _, w_hint = _weekly_parts()
    m_sym, _ = _monthly_parts()
    c = ContractMaster()
    c._segments = {"nse_fo": [
        {"pTrdSymbol": m_sym, "pSymbol": "M",
         "pStrikePrice": "2245000", "pOptionType": "CE", "pExpiryDate": "1478701800"},
        {"pTrdSymbol": w_sym, "pSymbol": "W",
         "pStrikePrice": "2245000", "pOptionType": "CE", "pExpiryDate": "1476369000"},
    ]}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22450",
                   "option_type": "CE", "exchange_segment": "nse_fo",
                   "expiry": w_hint})
    assert r and r["trading_symbol"] == w_sym
    assert r["instrument_token"] == "W"

def test_symbol_expiry_parsing():
    from backend.contract_master import ContractMaster as CM
    assert CM._symbol_expiry("NIFTY26OCT22450CE", "NIFTY") == (2026, 10, None)
    assert CM._symbol_expiry("NIFTY26O1322450CE", "NIFTY") == (2026, 10, 13)
    assert CM._symbol_expiry("BANKNIFTY26OCT58000PE", "BANKNIFTY") == (2026, 10, None)
    assert CM._symbol_expiry("SENSEX26O1580000CE", "SENSEX") == (2026, 10, 15)


def test_update_signal_ltp_scoped_to_traded_contract():
    """Two expiries of one strike must not overwrite each other's cards."""
    import sqlite3
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE signals (id INTEGER PRIMARY KEY, idx TEXT, strike TEXT, option_type TEXT, status TEXT, last_ltp REAL)")
    c.execute("CREATE TABLE trades (id INTEGER PRIMARY KEY, signal_id INTEGER, trading_symbol TEXT, status TEXT)")
    c.executemany("INSERT INTO signals (idx, strike, option_type, status) VALUES (?,?,?,?)", [
        ("NIFTY", "22450", "CE", "valid"),
        ("NIFTY", "22450", "CE", "valid"),
    ])
    c.executemany("INSERT INTO trades (signal_id, trading_symbol, status) VALUES (?,?,?)", [
        (1, "NIFTY26O1322450CE", "pending"),
        (2, "NIFTY26OCT22450CE", "pending"),
    ])
    def upd(sym, ltp):
        c.execute("""UPDATE signals SET last_ltp = ?
           WHERE status = 'valid' AND id IN (
               SELECT signal_id FROM trades WHERE trading_symbol = ?
           )""", (ltp, sym))
    upd("NIFTY26O1322450CE", 60.85)
    upd("NIFTY26OCT22450CE", 257.0)
    rows = dict((r[0], r[1]) for r in c.execute("SELECT id, last_ltp FROM signals"))
    assert rows == {1: 60.85, 2: 257.0}


def test_no_hint_prefers_symbol_nearest_expiry():
    """No-hint fallback reads dates from symbols, not stale row fields."""
    from backend.contract_master import ContractMaster
    w_sym, _, _ = _weekly_parts()
    m_sym, _ = _monthly_parts()
    c = ContractMaster()
    c._segments = {"nse_fo": [
        {"pTrdSymbol": m_sym, "pSymbol": "M",
         "pStrikePrice": "2245000", "pOptionType": "CE", "pExpiryDate": "1478701800"},
        {"pTrdSymbol": w_sym, "pSymbol": "W",
         "pStrikePrice": "2245000", "pOptionType": "CE", "pExpiryDate": "1476369000"},
    ]}
    r = c.resolve({"kind": "OPT", "underlying": "NIFTY", "strike": "22450",
                   "option_type": "CE", "exchange_segment": "nse_fo"})
    assert r and r["trading_symbol"] == w_sym


def test_feed_freshness_flags_stale_books():
    """Dashboard Feed Freshness source: only ticked-then-silent = stale."""
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    now = datetime.now(timezone.utc)
    iso = lambda s: (now - timedelta(seconds=s)).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {
        "IDX:SENSEX": {"symbol": "SENSEX", "last_update": iso(5)},
        "nse_fo|CRUDEOIL1DECCE": {"symbol": "CRUDEOIL", "last_update": iso(300)},
        "nse_fo|GOLDM": {"symbol": "GOLDM", "last_update": ""},
        "nse_fo|X": {},
    }
    out = feed.feed_freshness()
    assert out["worst_age_secs"] == 300.0
    assert out["stale_symbols"] == ["CRUDEOIL"] and out["stale_count"] == 1
    # never ticked is informational only — must not be counted stale
    assert out["never_symbols"] == ["GOLDM"] and out["never_ticked_count"] == 1


def test_feed_freshness_pre_open_is_not_stale():
    """9:00 IST: subscribed but not yet printing → red bulb would be a lie."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed._subscriptions = {
        str(i): {"symbol": f"S{i}", "last_update": ""} for i in range(19)
    }
    out = feed.feed_freshness()
    assert out["stale_count"] == 0
    assert out["never_ticked_count"] == 19


def test_feed_freshness_all_live():
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    iso = (datetime.now(timezone.utc) - timedelta(seconds=3)).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {"A": {"symbol": "NIFTY", "last_update": iso}}
    out = feed.feed_freshness()
    assert out["stale_count"] == 0 and out["worst_age_secs"] < 60
    assert out["never_ticked_count"] == 0


def test_feed_freshness_option_legs_cannot_turn_a_book_red():
    """Live 2026-11-06: the panel read "8 WENT SILENT" while every book ticked.

    The silent instruments were option legs of an expired BSE weekly. A book's
    health is its own spot/futures leg; legs are reported, never blamed.
    """
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    now = datetime.now(timezone.utc)
    iso = lambda s: (now - timedelta(seconds=s)).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {
        "nse_cm|1": {"symbol": "HDFCBANK", "last_update": iso(4),
                     "exchange_segment": "nse_cm"},
        "bse_fo|77500CE": {"symbol": "SENSEX26N0577500CE", "last_update": iso(1300),
                           "exchange_segment": "bse_fo"},
        "bse_fo|78800PE": {"symbol": "SENSEX26N0578800PE", "last_update": iso(1300),
                           "exchange_segment": "bse_fo"},
        "nse_fo|ATMCE": {"symbol": "NIFTY26NOV24450CE", "last_update": iso(2),
                         "exchange_segment": "nse_fo"},
    }
    out = feed.feed_freshness()
    assert out["stale_count"] == 0 and out["stale_symbols"] == []
    assert out["leg_stale_count"] == 2
    assert out["leg_stale_symbols"] == ["SENSEX26N0577500CE", "SENSEX26N0578800PE"]
    assert out["leg_count"] == 3
    # worst_age is now a BOOK number, so a silent leg cannot fake a dead feed
    assert out["worst_age_secs"] < 60


def test_feed_freshness_commodity_futures_are_books_not_legs():
    """mcx_fo CRUDEOIL is the book's own tape: silence there IS a failure."""
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    iso = (datetime.now(timezone.utc) - timedelta(seconds=900)).isoformat() \
        .replace("+00:00", "Z")
    feed._subscriptions = {
        "mcx_fo|10297": {"symbol": "CRUDEOIL", "last_update": iso,
                         "exchange_segment": "mcx_fo"},
    }
    out = feed.feed_freshness()
    assert out["stale_count"] == 1 and out["stale_symbols"] == ["CRUDEOIL"]
    assert out["leg_stale_count"] == 0


def test_feed_freshness_frozen_book_packets_without_trades():
    """Arrival-time freshness alone cannot see a stuck price."""
    import time as _t
    from datetime import datetime, timezone
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    fresh = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {
        "nse_cm|1": {"symbol": "RELIANCE", "last_update": fresh,
                     "last_trade_ts": _t.time() - 900,
                     "exchange_segment": "nse_cm"},
        "nse_cm|2": {"symbol": "TCS", "last_update": fresh,
                     "last_trade_ts": _t.time() - 5,
                     "exchange_segment": "nse_cm"},
    }
    out = feed.feed_freshness()
    assert out["stale_count"] == 0            # packets are arriving
    assert out["frozen_count"] == 1
    assert out["frozen_symbols"] == ["RELIANCE"]


def test_feed_freshness_rolled_contract_cannot_mask_live_book():
    """Live 2026-12-08: GOLDM/NATGASMINI read stale for 80+ minutes.

    The expired Nov futures were still in the registry under the canonical
    symbol, while the rolled Feb/Dec contracts ticked normally. A book is
    healthy if ANY of its subscriptions is fresh.
    """
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    now = datetime.now(timezone.utc)
    iso = lambda s: (now - timedelta(seconds=s)).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {
        "495213": {"symbol": "GOLDM", "last_update": iso(4916),
                   "exchange_segment": "mcx_fo"},
        "559933": {"symbol": "GOLDM", "last_update": iso(2),
                   "exchange_segment": "mcx_fo"},
        "574319": {"symbol": "NATGASMINI", "last_update": iso(4916),
                   "exchange_segment": "mcx_fo"},
        "578249": {"symbol": "NATGASMINI", "last_update": iso(3),
                   "exchange_segment": "mcx_fo"},
    }
    out = feed.feed_freshness()
    assert out["stale_count"] == 0 and out["stale_symbols"] == []
    assert out["worst_age_secs"] < 60


def test_feed_freshness_stale_only_when_every_contract_is_silent():
    """Dedup must not hide a genuinely dead book."""
    from datetime import datetime, timezone, timedelta
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    now = datetime.now(timezone.utc)
    iso = lambda s: (now - timedelta(seconds=s)).isoformat().replace("+00:00", "Z")
    feed._subscriptions = {
        "a": {"symbol": "GOLDM", "last_update": iso(900)},
        "b": {"symbol": "GOLDM", "last_update": iso(1200)},
        "c": {"symbol": "GOLDM", "last_update": ""},
    }
    out = feed.feed_freshness()
    assert out["stale_symbols"] == ["GOLDM"] and out["stale_count"] == 1
    assert out["worst_age_secs"] == 900.0


def test_underlying_sub_rollover_drops_superseded_contract():
    """A rolled front month must be unsubscribed, not left as a corpse."""
    from types import SimpleNamespace
    import backend.autotrender as at

    class _Feed:
        def __init__(self):
            self._subscriptions = {
                "OLD": {"symbol": "GOLDM", "exchange_segment": "mcx_fo"},
                "LEG": {"symbol": "GOLD27NOV26121000CE", "exchange_segment": "mcx_fo"},
            }
            self.subscribed = []
            self.unsubscribed = []

        def subscribe_instrument(self, token, symbol, segment="mcx_fo"):
            self._subscriptions[str(token)] = {"symbol": symbol,
                                               "exchange_segment": segment}
            self.subscribed.append((str(token), symbol))

        def unsubscribe_instrument(self, token):
            self._subscriptions.pop(str(token), None)
            self.unsubscribed.append(str(token))

    class _CM:
        def resolve(self, sig):
            return {"instrument_token": "NEW", "exchange_segment": "mcx_fo"}

    feed = _Feed()
    at.set_manager(SimpleNamespace(market_feed=feed, contract_master=_CM()))
    try:
        at._ensure_underlying_sub({"symbol": "GOLDM", "fut": "GOLD",
                                   "segment": "mcx_fo"})
    finally:
        at.set_manager(None)

    assert feed.subscribed == [("NEW", "GOLDM")]
    assert feed.unsubscribed == ["OLD"]
    assert "LEG" in feed._subscriptions      # option legs are not touched
    assert feed._subscriptions["NEW"]["symbol"] == "GOLDM"


def test_unsubscribe_drops_queued_subscription():
    """Unsubscribing before the socket connects must not resurrect the token."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed._pending_subs = [{"instrument_token": "7", "exchange_segment": "mcx_fo"}]
    feed._subscriptions = {"7": {"symbol": "X", "exchange_segment": "mcx_fo"}}
    feed.unsubscribe_instrument("7")
    assert feed._pending_subs == []
    assert "7" not in feed._subscriptions


def test_process_tick_records_exchange_trade_time():
    """The frozen check depends on the SDK's last_trade_time surviving."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed._subscriptions = {"7": {"symbol": "SBIN", "ltp": 0, "last_update": None,
                                 "last_trade_ts": None,
                                 "exchange_segment": "nse_cm"}}
    feed._process_tick({"tk": "7", "ltp": 991.5, "v": 1000, "avg": 990.0,
                        "ltt": 1_793_900_000})
    assert feed._subscriptions["7"]["last_trade_ts"] == 1_793_900_000.0
    # 0 / missing = "never traded" — must not be mistaken for frozen
    feed._subscriptions["7"]["last_trade_ts"] = None
    feed._process_tick({"tk": "7", "ltp": 991.6, "v": 1000, "ltt": 0})
    assert feed._subscriptions["7"]["last_trade_ts"] is None


def test_expired_legs_are_never_subscribed():
    """The restart re-subscribe reads the signals table and would otherwise
    pull expired weeklies back forever (2026-11-06: 8 permanently-red legs)."""
    import time as _t
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    past = _t.time() - 86400 * 3
    live = _t.time() + 86400 * 20
    assert feed.subscribe_instrument("T_past", "SENSEX26N0577500CE", "bse_fo",
                                     expiry=str(int(past))) is False
    assert "T_past" not in feed._subscriptions
    assert feed.subscribe_instrument("T_live", "NIFTY26NOV24450CE", "nse_fo",
                                     expiry=str(int(live))) is True
    assert "T_live" in feed._subscriptions
    # Unknown / unparseable expiry subscribes as before: a stale contract
    # master must never orphan a book we are tracking.
    assert feed.subscribe_instrument("T_none", "INFY26NOV1140CE", "nse_fo") is True
    assert feed.subscribe_instrument("T_text", "TATAMOTORS1CE", "nse_fo",
                                     expiry="5th nov EXPIRY") is True
    assert feed.subscribe_instrument("T_zero", "XYZ", "nse_fo", expiry="0") is True
    # Live fire 2026-11-06: the cached nse_fo master stamps 2016-11-23 on
    # Nov-2026 contracts (row ref key says 23NOV26). That is a corrupt column,
    # not an expiry, and must never take a live leg off the tape.
    assert feed.subscribe_instrument("T_bad", "INFY26NOV1140CE", "nse_fo",
                                     expiry="1479911400") is True
    assert feed.subscribe_instrument("T_bad2", "NIFTY26NOV24450CE", "nse_fo",
                                     expiry=1485354600) is True
    assert "T_bad" in feed._subscriptions and "T_bad2" in feed._subscriptions
    # A genuinely expired BSE weekly (yesterday) is still pruned
    assert MarketFeed._expiry_passed(str(int(past))) is True


def test_expiry_of_reads_the_contract_row():
    """Signal.expiry is Telegram free text; the master's epoch is the truth."""
    from backend.trade_manager import _expiry_of

    assert _expiry_of({"raw": {"pExpiryDate": "1794508199"}}) == "1794508199"
    assert _expiry_of({"raw": {
        "expiry_date": "2026-11-12", "pExpiryDate": "1794508199"}}) == "1794508199"
    assert _expiry_of({"raw": "not-a-row", "expiry": None}) is None
    assert _expiry_of(None) is None


def test_market_feed_is_connected_reports_socket():
    """is_running stays true across nightly socket drops — is_connected must not."""
    from backend.market_feed import MarketFeed

    class _Ws:
        def __init__(self, up):
            self.is_connected = up

    feed = MarketFeed()
    assert feed.is_connected is False                    # no socket at all
    feed._sfeed_ws = object()                             # stale handle, no attr
    assert feed.is_connected is False
    feed._sfeed_ws = _Ws(False)                           # peer dropped it
    assert feed.is_connected is False
    feed._sfeed_ws = _Ws(True)
    assert feed.is_connected is True


def test_health_gate_requires_socket_only_in_market_hours():
    import importlib.util
    from datetime import datetime, timezone, timedelta
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "health_gate", Path(__file__).resolve().parents[1] / "scripts" / "health_gate.py")
    hg = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hg)

    IST = timezone(timedelta(hours=5, minutes=30))
    assert hg.market_hours(datetime(2026, 11, 6, 11, 0, tzinfo=IST)) is True
    assert hg.market_hours(datetime(2026, 11, 6, 2, 50, tzinfo=IST)) is False
    assert hg.market_hours(datetime(2026, 11, 8, 11, 0, tzinfo=IST)) is False  # Sunday

    payloads = {
        "/api/health": {"ok": True, "market_feed": True},
        "/api/status": {"market_feed": True, "feed_connected": False},
        "/api/autotrender/engine-status": {"scheduler": {"running": True}},
    }
    hg.get = lambda p: payloads[p]

    class _Clock:
        fixed = None

        @classmethod
        def now(cls, tz=None):
            return cls.fixed

    _Clock.fixed = datetime(2026, 11, 6, 2, 50, tzinfo=IST)
    hg.datetime = _Clock
    assert hg.main() == 0                       # night: socket down is fine

    _Clock.fixed = datetime(2026, 11, 6, 11, 0, tzinfo=IST)
    failed = None
    try:
        hg.main()
    except AssertionError as e:
        failed = str(e)
    assert failed == "market is open but the Kotak socket is down"


def test_get_status_carries_feed_fields_for_ws_init():
    """WS `init` uses manager.get_status() directly — the feed fields must be
    there, not bolted on by the /api/status route (regression 2026-11-06:
    route-only injection meant reconnecting clients lost Feed Freshness)."""
    from unittest.mock import MagicMock, patch
    with patch("backend.trade_manager.KotakTrader"), \
         patch("backend.trade_manager.MarketFeed"), \
         patch("backend.trade_manager.PaperTrader"), \
         patch("backend.trade_manager.RealTrader"), \
         patch("backend.trade_manager.ContractMaster"):
        from backend.trade_manager import TradeManager
        tm = TradeManager()
        fresh = {"worst_age_secs": 3.0, "stale_symbols": [], "stale_count": 0,
                 "never_symbols": [], "never_ticked_count": 0}
        tm.market_feed = MagicMock()
        tm.market_feed.is_running = True
        tm.market_feed.is_connected = False
        tm.market_feed.feed_freshness.return_value = fresh
        tm.kotak.get_status.return_value = {"authenticated": True}
        st = tm.get_status()
        assert st["feed_freshness"] == fresh
        assert st["feed_connected"] is False


def test_tick_handler_folds_volume_and_atm(monkeypatch):
    """market_feed key names <-> autotrender handler coupling is silent."""
    from backend import autotrender as at
    from backend.candle_builder import CandleBuilder
    monkeypatch.setattr(at, "_in_session", lambda sym: True)
    monkeypatch.setattr(at, "_candles", CandleBuilder(timeframe_secs=60))
    at._tick_handler("1", 1700.0, {"symbol": "HDFCBANK", "v": 50_000, "avg": 1698.0})
    at._tick_handler("1", 1702.0, {"symbol": "HDFCBANK", "v": 62_000, "avg": 1700.5})
    bar = at._candles.get_candles("HDFCBANK")[-1]
    assert bar["q"] == 12_000
    assert bar["atm"] == 1700.5


def test_kotak_scrip_still_exposes_the_fields_we_read():
    """Fails loudly if a neo_api_client upgrade renames the VWAP/volume fields."""
    from neo_api_client.websocket.feed.models import SFeedIndex, SFeedScrip
    assert {"volume_traded_today", "average_trade_price"} <= set(SFeedScrip.model_fields)
    # Indices genuinely have neither — the fallback path must stay alive.
    assert not ({"volume_traded_today", "average_trade_price"}
                & set(SFeedIndex.model_fields))


def test_index_routing_prefers_the_arriving_exchange():
    """SENSEX is subscribed on two segments; name-only matching always landed
    its prints in the first entry, so the second could never tick and the
    freshness panel reported a live book as awaiting its first print."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed.subscribe_index_name()  # key SENSEX, default nse_cm
    feed.subscribe_index_name(key="SENSEX-BSE", name="SENSEX", exchange_segment="bse_cm")
    feed.subscribe_index_name(key="NIFTY", name="Nifty 50", symbol="NIFTY")

    assert feed._index_key_for("SENSEX", "bse_cm") == "SENSEX-BSE"
    assert feed._index_key_for("SENSEX", "nse_cm") == "SENSEX"
    # Unknown segment must still route, exactly as before the fix.
    assert feed._index_key_for("SENSEX", "") == "SENSEX"
    assert feed._index_key_for("NIFTY50", "nse_cm") == "NIFTY"
    assert feed._index_key_for("INDIA VIX", "nse_cm") is None


def test_sfeed_index_carries_the_exchange_we_route_on():
    from neo_api_client.websocket.feed.models import SFeedIndex
    assert "exchange_segment" in SFeedIndex.model_fields


def _split_feed():
    """Feed with one book and one option leg registered."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed._subscriptions = {
        "1001": {"symbol": "NIFTY", "exchange_segment": "nse_cm", "ltp": 0,
                 "last_update": None},
        "2002": {"symbol": "NIFTY26NOV24500CE", "exchange_segment": "nse_fo",
                 "ltp": 0, "last_update": None},
    }
    return feed


def test_book_clock_ignores_option_legs():
    """The watchdog and the SL-gap alert judge books, so a leg packet must
    not age the book clock down."""
    feed = _split_feed()
    assert feed.seconds_since_last_book_tick == float("inf")
    assert feed.seconds_since_last_tick == float("inf")

    feed._process_tick({"tk": "2002", "ltp": 55.0})
    assert feed.seconds_since_last_tick < 5          # global moved...
    assert feed.seconds_since_last_book_tick == float("inf")  # ...book did not

    feed._process_tick({"tk": "1001", "ltp": 24500.0})
    assert feed.seconds_since_last_book_tick < 5


def test_index_packets_count_as_books():
    """IDX:* entries are spot/index data, never legs — they must keep the
    book clock alive or a quiet derivatives tape looks like a dead feed."""
    from backend.market_feed import MarketFeed

    feed = MarketFeed()
    feed.subscribe_index_name(key="SENSEX", name="SENSEX", exchange_segment="bse_cm")
    feed._process_tick({"tk": "IDX:SENSEX", "ltp": 80199.33})
    assert feed.seconds_since_last_book_tick < 5


def test_stale_feed_alert_uses_the_book_clock():
    """check_feed_health must fire on a dead session even while legs print,
    and must not fire on an illiquid silent leg alone."""
    import asyncio
    from backend.real_trader import RealTrader

    feed = _split_feed()
    feed._process_tick({"tk": "2002", "ltp": 55.0})   # legs alive, books dead
    trader = RealTrader.__new__(RealTrader)
    trader.market_feed = feed
    trader._open_positions = [{"status": "open", "trading_symbol": "X"}]
    trader._ws_broadcast = None
    trader._broadcast = lambda *a, **k: asyncio.sleep(0)
    out = asyncio.get_event_loop_policy().new_event_loop().run_until_complete(
        trader.check_feed_health(stale_threshold_s=90.0))
    assert out["status"] == "stale", out

    feed._process_tick({"tk": "1001", "ltp": 24500.0})
    out = asyncio.get_event_loop_policy().new_event_loop().run_until_complete(
        trader.check_feed_health(stale_threshold_s=90.0))
    assert out["status"] == "ok", out
