# bsyftdb — Blue Sky Yahoo Finance Ticker Browser

Browse tickers by Yahoo Finance **sector → industry → ticker** (close to GICS,
not identical) with performance charts vs. the Dow, NASDAQ and S&P 500.
Sibling of [bssetdb](https://github.com/tonydshen/bssetdb) (SEC SIC taxonomy); the
two are separate apps that share one MySQL database.

## Data flow
- **Prices, company names, market caps** — read from MySQL tables that bssetdb's
  nightly `sync.py` maintains. bsyftdb never downloads or writes prices.
- **Sector / industry** — `classify.py` fetches them from Yahoo Finance once per
  ticker into `yf_classification` (the only table bsyftdb owns). Incremental:
  new tickers immediately, sectors refreshed every 90 days, "no sector" tickers
  (ETFs, shells) retried weekly. Tickers with no sector appear under *Unclassified*.

## Run
    python3 -m venv venv && venv/bin/pip install -r requirements.txt
    venv/bin/python3 classify.py        # first run ~10-15 min, resumable
    venv/bin/python3 app.py             # http://127.0.0.1:5003/

Needs `~/.my.cnf` with access to database `stocks20260416` (same as bssetdb).

## Deploy (server, user `stocks`, behind Apache at /bsyftdb/)
- `bsyftdb.service` → `/etc/systemd/system/`, then `sudo systemctl enable --now bsyftdb`
- Apache (next to the /bssetdb/ block):

      RedirectMatch 301 ^/bsyftdb$ /bsyftdb/
      ProxyPass        /bsyftdb/ http://127.0.0.1:5003/
      ProxyPassReverse /bsyftdb/ http://127.0.0.1:5003/

- cron, after bssetdb's 02:00 sync finishes:
  `30 3 * * * cd /home/stocks/agents/bsyftdb && venv/bin/python3 classify.py >> logs/classify.log 2>&1`
- `./update.sh` commits and pushes from the dev box; `./deploy.sh` pulls on the server.
