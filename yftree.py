"""
Builds the Sector -> Industry -> Company tree from Yahoo Finance classification.

The tree has the same shape bssetdb uses (so the chart/API code is shared):
    tree[sector_code] = {'name': str,
                         'industries': {industry_id: {'name': str,
                                                      'companies': [{'ticker','title'}]}}}
Sector codes are short strings; industry ids are stable ints derived from the
industry name, so bookmarked URLs survive reloads.
"""
import zlib

import db

UNCLASSIFIED = 'NONE'

# Yahoo Finance's 11 sectors (close to, but not identical to, GICS).
SECTORS = {
    'TECH': 'Technology',
    'HLTH': 'Healthcare',
    'FINL': 'Financial Services',
    'CCYC': 'Consumer Cyclical',
    'CDEF': 'Consumer Defensive',
    'COMM': 'Communication Services',
    'INDU': 'Industrials',
    'ENGY': 'Energy',
    'MATL': 'Basic Materials',
    'REAL': 'Real Estate',
    'UTIL': 'Utilities',
}
_NAME_TO_CODE = {v: k for k, v in SECTORS.items()}
UNCLASSIFIED_NAME = 'Unclassified'


def industry_id(sector_code: str, industry: str) -> int:
    return zlib.crc32(f'{sector_code}|{industry}'.encode()) % 1_000_000


def build_tree() -> dict:
    titles = db.companies_load()
    active = db.active_tickers()
    cls    = db.classification_load()

    tree: dict = {}
    seen_ids: dict = {}

    def bucket(code: str, name: str, ind_name: str) -> list:
        sec = tree.setdefault(code, {'name': name, 'industries': {}})
        iid = industry_id(code, ind_name)
        while seen_ids.get(iid, (code, ind_name)) != (code, ind_name):
            iid += 1                                  # resolve (rare) crc32 collision
        seen_ids[iid] = (code, ind_name)
        ind = sec['industries'].setdefault(iid, {'name': ind_name, 'companies': []})
        return ind['companies']

    for ticker in sorted(active & set(titles)):
        c = cls.get(ticker)
        if c and c['sector'] in _NAME_TO_CODE:
            code = _NAME_TO_CODE[c['sector']]
            bucket(code, c['sector'], c['industry'] or 'Other')\
                .append({'ticker': ticker, 'title': titles[ticker]})
        else:
            bucket(UNCLASSIFIED, UNCLASSIFIED_NAME, 'No Yahoo sector')\
                .append({'ticker': ticker, 'title': titles[ticker]})
    return tree


def industry_name(tree: dict, sector_code: str, iid: int) -> str:
    return (tree.get(sector_code, {}).get('industries', {})
            .get(iid, {}).get('name', f'Industry {iid}'))
