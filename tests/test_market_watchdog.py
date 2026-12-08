"""Watchdog book-staleness gating (no network, no credentials)."""
import time

from backend.market_feed import MarketFeed, _segment_family


def _feed(open_fams, subs, index_tick=0.0):
    f = MarketFeed.__new__(MarketFeed)          # no sockets, no threads
    f._subscriptions = subs
    f._last_index_tick_time = index_tick
    f._segment_families_open = lambda: set(open_fams)
    return f


def _sub(seg, symbol, age=None):
    d = {"exchange_segment": seg, "symbol": symbol}
    if age is not None:
        d["last_tick_ts"] = time.time() - age
    return d


def test_segment_family():
    assert _segment_family("mcx_fo") == "commodity"
    assert _segment_family("MCX_FO") == "commodity"
    assert _segment_family("nse_fo") == "equity"
    assert _segment_family("") == "equity"


def test_option_legs_in_open_family_are_not_judged():
    """19:00 IST: commodity open, but the desk only holds MCX CE/PE legs.

    Nothing is judgeable there, so the answer is None (skip), not an age that
    triggers a reconnect every 75 s until MCX closes.
    """
    subs = {
        "1": _sub("mcx_fo", "GOLDM26DEC120000CE", age=5),
        "2": _sub("nse_fo", "NIFTY26DEC25800PE", age=5),
    }
    assert _feed({"commodity"}, subs)._open_book_tick_age() is None


def test_stale_book_in_open_family_is_reported():
    subs = {"1": _sub("mcx_fo", "CRUDEOIL", age=600)}
    age = _feed({"commodity"}, subs)._open_book_tick_age()
    assert age is not None and 595 < age < 620


def test_books_of_closed_family_are_ignored():
    """An old NSE index print must not keep a closed session 'fresh'."""
    subs = {"1": _sub("nse_fo", "NIFTY", age=7200),
            "2": _sub("mcx_fo", "CRUDEOIL", age=8)}
    age = _feed({"commodity"}, subs, index_tick=time.time() - 7200)._open_book_tick_age()
    assert age is not None and age < 30


def test_index_channel_counts_as_equity_book():
    age = _feed({"equity"}, {}, index_tick=time.time() - 12)._open_book_tick_age()
    assert age is not None and 10 < age < 20


def test_nothing_open_means_nothing_to_judge():
    assert _feed(set(), {"1": _sub("nse_fo", "NIFTY", age=1)})._open_book_tick_age() is None
