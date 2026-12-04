#!/usr/bin/env python3
"""
bsyftdb classification loader — fetches Yahoo Finance sector/industry per ticker.

This is the ONLY Yahoo download bsyftdb does. Prices, company names and market
caps all come from bssetdb's nightly sync in the shared MySQL database.

Incremental: only tickers that are active (recent price in price_history) AND
  - have no yf_classification row yet, or
  - are 'ok' but older than REFRESH_DAYS, or
  - are 'none' (Yahoo had no sector: funds, shells...) and older than RETRY_NONE_DAYS.
Safe to interrupt and rerun — progress is saved every SAVE_EVERY tickers.

Usage:
  venv/bin/python3 classify.py              # fetch what is needed
  venv/bin/python3 classify.py --limit 200  # first 200 only (testing)
  venv/bin/python3 classify.py --dry-run    # just count
"""
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import yfinance as yf

import db

WORKERS         = 2
MIN_INTERVAL    = 0.25    # seconds between request starts, all workers combined (~4/s)
MAX_INTERVAL    = 2.0     # adaptive slowdown ceiling after rate limits
SAVE_EVERY      = 100
REFRESH_DAYS    = 90      # sectors rarely change
RETRY_NONE_DAYS = 7
RATE_WAIT       = 90      # base pause after a rate-limit hit (grows with each hit)
MAX_RATE_HITS   = 15      # give up (resume next run) after this many pauses
APP_URL         = 'http://127.0.0.1:5003/api/admin/reload-cache'


def log(msg: str) -> None:
    print(f'[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}', flush=True)


class RateLimited(Exception):
    pass


_interval   = MIN_INTERVAL
_next_start = 0.0
_throttle   = threading.Lock()


def _wait_turn() -> None:
    """Space request starts at least _interval seconds apart across all threads."""
    global _next_start
    with _throttle:
        now = time.monotonic()
        start = max(now, _next_start)
        _next_start = start + _interval
    if start > now:
        time.sleep(start - now)


def fetch_one(ticker: str):
    """-> (ticker, sector, industry, quote_type, status). Raises RateLimited."""
    _wait_turn()
    try:
        info = yf.Ticker(ticker).info or {}
    except Exception as e:
        if 'RateLimit' in type(e).__name__ or 'Too Many Requests' in str(e):
            raise RateLimited(ticker)
        return (ticker, None, None, None, 'none')
    sector = info.get('sector')
    if sector:
        return (ticker, sector, info.get('industry'), info.get('quoteType'), 'ok')
    return (ticker, None, None, info.get('quoteType'), 'none')


def needed() -> list:
    titles = db.companies_load()
    active = db.active_tickers()
    state  = db.classification_state()
    now    = datetime.now()
    out = []
    for t in sorted(active & set(titles)):
        st = state.get(t)
        if st is None:
            out.append(t)
        elif st[0] == 'ok' and now - st[1] > timedelta(days=REFRESH_DAYS):
            out.append(t)
        elif st[0] == 'none' and now - st[1] > timedelta(days=RETRY_NONE_DAYS):
            out.append(t)
    return out


def main(limit: int | None, dry_run: bool) -> None:
    db.init_tables()
    todo = needed()
    log(f'{len(todo):,} tickers need classification.')
    if limit:
        todo = todo[:limit]
    if dry_run or not todo:
        return

    done = ok = none = rate_hits = 0
    buf: list = []
    i = 0
    while i < len(todo):
        chunk = todo[i:i + WORKERS * 5]
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = [ex.submit(fetch_one, t) for t in chunk]
            limited = False
            for f in futs:
                try:
                    r = f.result()
                except RateLimited:
                    limited = True
                    continue
                buf.append(r)
                done += 1
                ok += r[4] == 'ok'
                none += r[4] == 'none'
        if limited:
            rate_hits += 1
            db.classification_save(buf); buf = []
            if rate_hits >= MAX_RATE_HITS:
                log(f'Rate limited {rate_hits} times — stopping; rerun later to resume.')
                break
            global _interval
            _interval = min(MAX_INTERVAL, _interval * 1.5)     # slow down for the rest of the run
            pause = RATE_WAIT * min(rate_hits, 4)
            log(f'Rate limited — pausing {pause}s, request spacing now '
                f'{_interval:.2f}s ({rate_hits}/{MAX_RATE_HITS})')
            time.sleep(pause)
            continue          # retry the same chunk (successes are already saved; they re-fetch cheaply)
        i += len(chunk)
        if len(buf) >= SAVE_EVERY:
            db.classification_save(buf); buf = []
            log(f'  {done:,}/{len(todo):,} done ({ok:,} classified, {none:,} none)')
    db.classification_save(buf)
    log(f'Finished: {done:,} fetched — {ok:,} classified, {none:,} without sector.')

    try:
        urllib.request.urlopen(urllib.request.Request(APP_URL, data=b'', method='POST'),
                               timeout=5)
        log('App cache cleared.')
    except Exception as e:
        log(f'Cache clear skipped (app may be stopped): {e}')


if __name__ == '__main__':
    lim = None
    if '--limit' in sys.argv:
        lim = int(sys.argv[sys.argv.index('--limit') + 1])
    main(lim, '--dry-run' in sys.argv)
