#!/usr/bin/env python3
"""
bsyftdb database layer.

Shares the MySQL database with bssetdb and READS its tables (companies,
price_history, market_caps), which bssetdb's nightly sync keeps fresh. The only
table owned by bsyftdb is yf_classification (Yahoo Finance sector/industry).
bsyftdb never writes to price_history.
"""
import os
from datetime import date, datetime, timedelta

import mysql.connector
import pandas as pd

_DB_OPTS = {
    'option_files': os.path.expanduser('~/.my.cnf'),
    'database': 'stocks20260416',
}


def _conn():
    return mysql.connector.connect(**_DB_OPTS)


def period_start(period: str) -> date:
    today = date.today()
    if period == 'ytd':
        return date(today.year, 1, 1)
    days = {'1mo': 35, '3mo': 95, '6mo': 185, '1y': 370}
    return today - timedelta(days=days.get(period, 35))


# ── Own table ─────────────────────────────────────────────────────────────────
def init_tables() -> None:
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS yf_classification (
              ticker      VARCHAR(20)  NOT NULL,
              sector      VARCHAR(60),
              industry    VARCHAR(100),
              quote_type  VARCHAR(20),
              status      ENUM('ok','none') NOT NULL,
              fetched_at  DATETIME     NOT NULL,
              PRIMARY KEY (ticker),
              INDEX idx_sector (sector, industry),
              INDEX idx_status (status, fetched_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """)
        cn.commit()
    finally:
        cn.close()


def classification_load() -> dict:
    """{TICKER: {'sector', 'industry'}} for status='ok' rows."""
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute("SELECT ticker, sector, industry FROM yf_classification "
                    "WHERE status = 'ok'")
        return {r[0].upper(): {'sector': r[1], 'industry': r[2]}
                for r in cur.fetchall()}
    finally:
        cn.close()


def classification_state() -> dict:
    """{TICKER: (status, fetched_at)} for every row — used to pick what to fetch."""
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute("SELECT ticker, status, fetched_at FROM yf_classification")
        return {r[0].upper(): (r[1], r[2]) for r in cur.fetchall()}
    finally:
        cn.close()


def classification_save(rows: list) -> None:
    """rows: [(ticker, sector, industry, quote_type, status), ...]"""
    if not rows:
        return
    now = datetime.now()
    data = [(t, s, i, q, st, now) for t, s, i, q, st in rows]
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.executemany("""
            INSERT INTO yf_classification
              (ticker, sector, industry, quote_type, status, fetched_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
              sector=VALUES(sector), industry=VALUES(industry),
              quote_type=VALUES(quote_type), status=VALUES(status),
              fetched_at=VALUES(fetched_at)
        """, data)
        cn.commit()
    finally:
        cn.close()


# ── Read-only access to bssetdb data ──────────────────────────────────────────
def companies_load() -> dict:
    """{TICKER: title} from bssetdb's companies table."""
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute("SELECT ticker, title FROM companies")
        return {r[0].upper(): r[1] for r in cur.fetchall()}
    finally:
        cn.close()


def active_tickers(days: int = 10) -> set:
    """Tickers with a stored price in the last `days` days (drops delisted)."""
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute("SELECT DISTINCT ticker FROM price_history WHERE price_date >= %s",
                    (date.today() - timedelta(days=days),))
        return {r[0].upper() for r in cur.fetchall()}
    finally:
        cn.close()


def prices_get(tickers: list, since: date) -> pd.DataFrame:
    if not tickers:
        return pd.DataFrame()
    parts = []
    cn = _conn()
    try:
        cur = cn.cursor()
        for i in range(0, len(tickers), 2000):          # keep IN-lists bounded
            chunk = tickers[i:i + 2000]
            ph = ','.join(['%s'] * len(chunk))
            cur.execute(f"""
                SELECT ticker, price_date, close_price FROM price_history
                WHERE ticker IN ({ph}) AND price_date >= %s
                ORDER BY price_date
            """, chunk + [since])
            parts.extend(cur.fetchall())
    finally:
        cn.close()
    if not parts:
        return pd.DataFrame()
    df = pd.DataFrame(parts, columns=['ticker', 'date', 'price'])
    df['price'] = df['price'].astype(float)
    pivot = df.pivot(index='date', columns='ticker', values='price')
    pivot.index = pd.to_datetime(pivot.index)
    pivot.columns.name = None
    return pivot


def caps_get(tickers: list) -> dict:
    """Market caps fresh within 24 h (shared with bssetdb)."""
    if not tickers:
        return {}
    ph = ','.join(['%s'] * len(tickers))
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.execute(f"""
            SELECT ticker, market_cap FROM market_caps
            WHERE ticker IN ({ph}) AND fetched_at >= NOW() - INTERVAL 24 HOUR
        """, tickers)
        return {r[0]: r[1] for r in cur.fetchall()}
    finally:
        cn.close()


def caps_save(caps: dict) -> None:
    if not caps:
        return
    rows = [(t, v, datetime.now()) for t, v in caps.items()]
    cn = _conn()
    try:
        cur = cn.cursor()
        cur.executemany("""
            INSERT INTO market_caps (ticker, market_cap, fetched_at)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
              market_cap = VALUES(market_cap), fetched_at = VALUES(fetched_at)
        """, rows)
        cn.commit()
    finally:
        cn.close()
