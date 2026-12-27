#!/usr/bin/env python3
"""
desk.py — Jamie's Multi-Timeframe Trade Desk engine  (v1.3, Dec 2026)

Pulls live candles straight from the venues (no screenshots), builds all eight
timeframes (3M, M, W, D, 12H, 6H, 4H, 15m), reads structure/levels/candle state
on each, runs the Sweep & Reclaim (S1–S7) and Break & Retest (B1–B7) detectors,
grades the result through the Regime → Bias → Setup → Trigger hierarchy and
prints the Part-8 report plus a JSON dump for Claude to reason over.

USAGE
  python3 desk.py BTC                      FULL report for one name
  python3 desk.py BTC ETH SOL              FULL report for several names
  python3 desk.py SCAN                     one-line ranking of the whole universe
  python3 desk.py SCAN crypto|equity|metals   bucket scan
  python3 desk.py BTC --account 100000 --risk 0.5 --losses-today 0 --pnl-today 0
  python3 desk.py BTC --json               print the JSON instead of the text report

DATA SOURCES (all public, read-only)
  Kraken Futures   candles + funding + OI for every crypto perp, XAU and XAG perps
  Hyperliquid      second-venue funding/OI for crypto
  Deribit          BTC DVOL (implied vol) — read INVERTED per Jamie's rule
  Twelve Data      US stocks/ETFs (needs a free key in twelvedata.txt or $TWELVEDATA_KEY)

The engine never invents a number: every level in the report is computed from
candles it fetched, or it is not printed.  Analysis, not advice.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import datetime as dt
from zoneinfo import ZoneInfo

import urllib.request
import urllib.parse

try:
    import pandas as pd
    import numpy as np
except ImportError:  # pragma: no cover
    sys.exit("pip install pandas numpy   (needed by desk.py)")

UTC = dt.timezone.utc
SYD = ZoneInfo("Australia/Sydney")
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE_DIR = os.path.join(HERE, "desk_cache")
OUT_DIR = os.path.join(HERE, "desk_out")
os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(OUT_DIR, exist_ok=True)

# ───────────────────────────────────────────────────────────────────────────────
# UNIVERSE
# ───────────────────────────────────────────────────────────────────────────────
# src: kf = Kraken Futures perp, td = Twelve Data (stock / ETF)
# dp: decimals to print.  tv: the TradingView symbol Jamie charts.
UNIVERSE = {
    "BTC":  dict(src="kf", sym="PF_XBTUSD", hl="BTC",   bucket="CRYPTO", dp=1,  tv="BTCUSDT.P"),
    "ETH":  dict(src="kf", sym="PF_ETHUSD", hl="ETH",   bucket="CRYPTO", dp=2,  tv="ETHUSDT.P"),
    "SOL":  dict(src="kf", sym="PF_SOLUSD", hl="SOL",   bucket="CRYPTO", dp=2,  tv="SOLUSDT.P"),
    "LINK": dict(src="kf", sym="PF_LINKUSD", hl="LINK", bucket="CRYPTO", dp=3,  tv="LINKUSDT.P"),
    "XRP":  dict(src="kf", sym="PF_XRPUSD", hl="XRP",   bucket="CRYPTO", dp=4,  tv="XRPUSDT.P"),
    "ZEC":  dict(src="kf", sym="PF_ZECUSD", hl="ZEC",   bucket="CRYPTO", dp=2,  tv="ZECUSD"),
    "TAO":  dict(src="kf", sym="PF_TAOUSD", hl="TAO",   bucket="CRYPTO", dp=2,  tv="TAOUSDT.P"),
    "NEAR": dict(src="kf", sym="PF_NEARUSD", hl="NEAR", bucket="CRYPTO", dp=4,  tv="NEARUSD.PM"),
    "UNI":  dict(src="kf", sym="PF_UNIUSD", hl="UNI",   bucket="CRYPTO", dp=3,  tv="UNIUSD.PM"),
    "SUI":  dict(src="kf", sym="PF_SUIUSD", hl="SUI",   bucket="CRYPTO", dp=4,  tv="SUIUSDT.P"),
    "PEPE": dict(src="kf", sym="PF_PEPEUSD", hl="kPEPE", bucket="CRYPTO", dp=10, tv="PEPEUSD.PM", high_beta=True),
    "HYPE": dict(src="kf", sym="PF_HYPEUSD", hl="HYPE", bucket="CRYPTO", dp=3,  tv="HYPEUSDT.P"),
    "XAU":  dict(src="kf", sym="PF_XAUUSD", hl=None,    bucket="METALS", dp=2,  tv="XAUUSDT.P"),
    "XAG":  dict(src="kf", sym="PF_XAGUSD", hl=None,    bucket="METALS", dp=3,  tv="XAGUSDT.P"),
    "NVDA": dict(src="td", sym="NVDA",  bucket="US EQUITY", dp=2, tv="NVDA"),
    "SPCX": dict(src="td", sym="SPCX",  bucket="US EQUITY", dp=2, tv="SPCX"),
    "ANT":  dict(src="td", sym="ANT",   bucket="US EQUITY", dp=2, tv="ANT"),
    "AMZN": dict(src="td", sym="AMZN",  bucket="US EQUITY", dp=2, tv="AMZNUSDT.P"),
    "GOOGL": dict(src="td", sym="GOOGL", bucket="US EQUITY", dp=2, tv="GOOGLUSDT.P"),
    "META": dict(src="td", sym="META",  bucket="US EQUITY", dp=2, tv="METAUSDT.P"),
    "MSTR": dict(src="td", sym="MSTR",  bucket="US EQUITY", dp=2, tv="MSTRUSDT.P", also_bucket="CRYPTO"),
    "TSLA": dict(src="td", sym="TSLA",  bucket="US EQUITY", dp=2, tv="TSLAUSDT.P"),
    "SPY":  dict(src="td", sym="SPY",   bucket="US EQUITY", dp=2, tv="SPYUSDT.P"),
    "QQQ":  dict(src="td", sym="QQQ",   bucket="US EQUITY", dp=2, tv="QQQUSDT.P"),
}
ALIASES = {"BITCOIN": "BTC", "GOLD": "XAU", "SILVER": "XAG", "GOOG": "GOOGL", "GOOGLE": "GOOGL",
           "ETHEREUM": "ETH", "SOLANA": "SOL", "CHAINLINK": "LINK", "ZCASH": "ZEC"}
BUCKET_WORDS = {"CRYPTO": "crypto", "US EQUITY": "equity", "METALS": "metals"}

TFS = ["3M", "M", "W", "D", "12H", "6H", "4H", "15m"]
TF_SECONDS = {"15m": 900, "4H": 14400, "6H": 21600, "12H": 43200, "D": 86400, "W": 604800}
REGIME_TFS, BIAS_TFS, SETUP_TFS, TRIGGER_TF = ["3M", "M", "W"], ["D", "12H", "6H"], ["W", "D", "12H", "6H", "4H"], "15m"

# ── Accounts: one prop account per setup timeframe (numbers are passed in with --acct, never stored here) ──
# --acct NAME:TF:EQUITY:DAILY_FLOOR:DD_FLOOR[:TARGET]   e.g. --acct Goose:W:104330:101200:94000:110000
# Risk ladder by grade, % of that account's equity:   --ladder A+=2.5,A=1.5,B=1,C=0   (0 = not traded)
DEFAULT_LADDER = {"A+": 2.5, "A": 1.5, "B": 1.0, "C": 0.0}
MIN_RISK_PCT = 1.0          # Jamie's floor: a trade below this is not worth taking
DAILY_BUFFER_PCT = 0.25     # fees/slippage buffer under the daily-loss room
DD_FRACTION = 0.5           # one trade may use at most half the remaining max-drawdown room

def parse_accounts(items):
    out = {}
    for it in items or []:
        parts = it.split(":")
        if len(parts) < 5:
            raise SystemExit(f"--acct needs NAME:TF:EQUITY:DAILY_FLOOR:DD_FLOOR[:TARGET], got {it}")
        name, tf = parts[0], parts[1].upper().replace("1D", "D").replace("1W", "W")
        f = lambda x: None if x in ("-", "", "none", "None") else float(x.replace(",", ""))
        out[name] = dict(tf=tf, equity=f(parts[2]), daily_floor=f(parts[3]), dd_floor=f(parts[4]),
                         target=f(parts[5]) if len(parts) > 5 else None)
    return out

def parse_ladder(txt):
    lad = dict(DEFAULT_LADDER)
    if txt:
        for kv in txt.split(","):
            k, v = kv.split("="); lad[k.strip().upper()] = float(v)
    return lad

def account_room(a, ladder_max=None):
    """room to each floor as % of equity, and the max risk % one trade may take right now"""
    eq = a["equity"]
    daily = 100 * (eq - a["daily_floor"]) / eq if a.get("daily_floor") else None
    dd = 100 * (eq - a["dd_floor"]) / eq if a.get("dd_floor") else None
    caps = []
    if daily is not None: caps.append(("daily-loss room minus %.2f%% buffer" % DAILY_BUFFER_PCT, daily - DAILY_BUFFER_PCT))
    if dd is not None: caps.append(("%d%% of max-drawdown room" % round(DD_FRACTION * 100), DD_FRACTION * dd))
    if caps:
        why, cap = min(caps, key=lambda x: x[1])
    else:
        why, cap = "no floors given — ladder max only", (ladder_max or max(DEFAULT_LADDER.values()))
    to_target = 100 * (a["target"] - eq) / eq if a.get("target") else None
    return dict(daily_room_pct=None if daily is None else round(daily, 2), dd_room_pct=None if dd is None else round(dd, 2),
                max_risk_pct=round(max(cap, 0), 2), cap_reason=why, to_target_pct=None if to_target is None else round(to_target, 2),
                open=cap >= MIN_RISK_PCT)

# ───────────────────────────────────────────────────────────────────────────────
# HTTP + CACHE
# ───────────────────────────────────────────────────────────────────────────────
def _get(url, timeout=25, data=None, headers=None):
    req = urllib.request.Request(url, data=data, headers=headers or {"User-Agent": "desk.py/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def _cache_path(key):
    return os.path.join(CACHE_DIR, key.replace("/", "_") + ".json")

def cached(key, ttl, fetch):
    p = _cache_path(key)
    if os.path.exists(p) and time.time() - os.path.getmtime(p) < ttl:
        with open(p) as f:
            return json.load(f)
    data = fetch()
    with open(p, "w") as f:
        json.dump(data, f)
    return data

def _df(rows):
    """rows: list of (ts_seconds, o, h, l, c, v)"""
    df = pd.DataFrame(rows, columns=["t", "open", "high", "low", "close", "volume"])
    df["t"] = pd.to_datetime(df["t"], unit="s", utc=True)
    df = df.set_index("t").sort_index()
    df = df[~df.index.duplicated(keep="last")]
    return df.astype(float)

# ── Kraken Futures ─────────────────────────────────────────────────────────────
KF_BASE = "https://futures.kraken.com"
KF_RES = {"15m": "15m", "1h": "1h", "4h": "4h", "12h": "12h", "1d": "1d", "1w": "1w"}
KF_SEC = {"15m": 900, "1h": 3600, "4h": 14400, "12h": 43200, "1d": 86400, "1w": 604800}

def kf_candles(sym, res, since_days):
    sec = KF_SEC[res]
    def fetch():
        now = int(time.time())
        frm = now - since_days * 86400
        rows = []
        while True:
            url = f"{KF_BASE}/api/charts/v1/trade/{sym}/{KF_RES[res]}?from={frm}&to={now}"
            d = _get(url)
            c = d.get("candles", [])
            rows += [(int(x["time"]) // 1000, float(x["open"]), float(x["high"]), float(x["low"]),
                      float(x["close"]), float(x["volume"])) for x in c]
            if not d.get("more_candles") or not c:
                break
            frm = int(c[-1]["time"]) // 1000 + 1
            if len(rows) > 60000:
                break
        return rows
    rows = cached(f"kf_{sym}_{res}", ttl=min(sec / 4, 900), fetch=fetch)
    return _df(rows)

def kf_ticker(sym):
    d = cached("kf_tickers", ttl=120, fetch=lambda: _get(f"{KF_BASE}/derivatives/api/v3/tickers"))
    for x in d.get("tickers", []):
        if x["symbol"] == sym:
            return x
    return {}

# ── Hyperliquid (second-venue funding / OI) ────────────────────────────────────
def hl_ctx(coin):
    if not coin:
        return {}
    def fetch():
        body = json.dumps({"type": "metaAndAssetCtxs"}).encode()
        return _get("https://api.hyperliquid.xyz/info", data=body,
                    headers={"Content-Type": "application/json", "User-Agent": "desk.py/1.0"})
    try:
        meta, ctx = cached("hl_ctx", ttl=120, fetch=fetch)
        names = [u["name"] for u in meta["universe"]]
        if coin in names:
            c = ctx[names.index(coin)]
            return dict(mark=float(c["markPx"]), funding_1h=float(c["funding"]),
                        oi=float(c["openInterest"]), prem=float(c.get("premium") or 0))
    except Exception as e:  # pragma: no cover
        return {"error": str(e)[:80]}
    return {}

# ── Deribit DVOL ───────────────────────────────────────────────────────────────
def dvol():
    def fetch():
        now = int(time.time() * 1000)
        url = ("https://www.deribit.com/api/v2/public/get_volatility_index_data"
               f"?currency=BTC&start_timestamp={now - 35 * 86400000}&end_timestamp={now}&resolution=86400")
        return _get(url)["result"]["data"]
    try:
        rows = cached("dvol_1d", ttl=1800, fetch=fetch)
        closes = [r[4] for r in rows]
        cur = closes[-1]
        return dict(dvol=round(cur, 2),
                    chg_1d=round(cur - closes[-2], 2) if len(closes) > 1 else None,
                    chg_7d=round(cur - closes[-8], 2) if len(closes) > 7 else None,
                    pct_30d=round(100 * sum(c < cur for c in closes) / len(closes)),
                    read="bullish (vol falling)" if len(closes) > 7 and cur < closes[-8] else "bearish (vol rising)")
    except Exception as e:
        return {"error": str(e)[:80]}

# ── Twelve Data (stocks) ───────────────────────────────────────────────────────
TD_LOG = os.path.join(CACHE_DIR, "td_calls.json")   # shared across processes (scan, then full)

def _td_throttle():
    """free tier: 8 credits per minute — wait until a slot is free, then record this call"""
    while True:
        try:
            calls = json.load(open(TD_LOG)) if os.path.exists(TD_LOG) else []
        except Exception:
            calls = []
        now = time.time()
        calls = [t for t in calls if now - t < 61]
        if len(calls) < 8:
            calls.append(now)
            with open(TD_LOG, "w") as f:
                json.dump(calls, f)
            return
        time.sleep(61 - (now - calls[0]) + 0.5)

def td_key():
    k = os.environ.get("TWELVEDATA_KEY")
    if k:
        return k.strip()
    import glob
    cands = [os.path.join(HERE, "twelvedata.txt"), os.path.join(os.getcwd(), "twelvedata.txt")]
    cands += sorted(glob.glob("/mnt/user-data/uploads/*twelvedata.txt")) + sorted(glob.glob("/mnt/user-data/uploads/**/*twelvedata.txt", recursive=True))
    for p in cands:
        if os.path.exists(p):
            txt = open(p).read().strip()
            if txt:
                return txt.split()[0]
    return None

def td_series(sym, interval, outputsize):
    key = td_key()
    if not key:
        raise RuntimeError("no Twelve Data key (twelvedata.txt or $TWELVEDATA_KEY)")
    def fetch():
        q = urllib.parse.urlencode(dict(symbol=sym, interval=interval, outputsize=outputsize,
                                        timezone="UTC", apikey=key))
        for attempt in range(3):
            _td_throttle()
            d = _get(f"https://api.twelvedata.com/time_series?{q}")
            if d.get("status") != "error":
                break
            msg = str(d.get("message", ""))
            if attempt < 2 and ("minute" in msg.lower() or "credits" in msg.lower() or d.get("code") == 429):
                time.sleep(62)          # minute limit hit by another process — wait it out once
                continue
            raise RuntimeError(f"Twelve Data: {msg}")
        rows = []
        for v in d["values"]:
            ts = v["datetime"]
            t = dt.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S" if len(ts) > 10 else "%Y-%m-%d").replace(tzinfo=UTC)
            rows.append((int(t.timestamp()), float(v["open"]), float(v["high"]), float(v["low"]),
                         float(v["close"]), float(v.get("volume") or 0)))
        return rows
    sec = {"15min": 900, "1h": 3600, "4h": 14400, "1day": 86400, "1week": 604800, "1month": 2592000}[interval]
    return _df(cached(f"td_{sym}_{interval}", ttl=min(sec / 4, 900), fetch=fetch))

# ── Kraken spot (deep history for the regime timeframes) ───────────────────────
SPOT_PAIR = {"BTC": "XBTUSD", "ETH": "ETHUSD", "SOL": "SOLUSD", "LINK": "LINKUSD", "XRP": "XRPUSD", "ZEC": "ZECUSD",
             "TAO": "TAOUSD", "NEAR": "NEARUSD", "UNI": "UNIUSD", "SUI": "SUIUSD", "PEPE": "PEPEUSD", "HYPE": "HYPEUSD",
             "XAU": "PAXGUSD"}

def kraken_spot(pair, interval_min):
    def fetch():
        d = _get(f"https://api.kraken.com/0/public/OHLC?pair={pair}&interval={interval_min}")
        if d.get("error"):
            raise RuntimeError(str(d["error"]))
        key = [k for k in d["result"] if k != "last"][0]
        return [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[6])) for r in d["result"][key]]
    return _df(cached(f"ks_{pair}_{interval_min}", ttl=3600, fetch=fetch))

# ───────────────────────────────────────────────────────────────────────────────
# TIMEFRAME ASSEMBLY
# ───────────────────────────────────────────────────────────────────────────────
OHLC_AGG = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}

def resample(df, rule, **kw):
    out = df.resample(rule, closed="left", label="left", **kw).agg(OHLC_AGG).dropna(subset=["open"])
    return out

def _prepend(new_old, cur, gap):
    """prepend older candles, dropping any that overlap the first current candle (gap = seconds of slack)"""
    if new_old is None or not len(new_old) or cur is None or not len(cur):
        return cur
    cutoff = cur.index[0] - pd.Timedelta(seconds=gap)
    old = new_old[new_old.index < cutoff]
    if not len(old):
        return cur
    return pd.concat([old, cur]).sort_index()

def extend_history(name, fr):
    """Perp history on Kraken Futures starts 2022 (later for new listings). For the REGIME timeframes
    (W / M / 3M) prepend older candles: Twelve Data XAU/XAG when a key exists, else Kraken spot
    (PAXG for gold). Levels from the recent perp data stay exact; only older structure is extended."""
    u = UNIVERSE[name]
    try:
        if u["bucket"] == "METALS" and td_key():
            # gold: XAU/USD spot history is on the free plan. silver: XAG/USD is not, so SLV (the silver ETF)
            # is rescaled onto the perp's price level over the overlap — structure is right, levels are ±1%.
            sym = "XAU/USD" if name == "XAU" else "SLV"
            try:
                d_old = td_series(sym, "1day", 1500); w_old = td_series(sym, "1week", 800); m_old = td_series(sym, "1month", 300)
                scale = 1.0
                if sym == "SLV":
                    perp_d = fr["D"]
                    both = perp_d.join(d_old, lsuffix="_p", rsuffix="_s", how="inner")
                    both = both.dropna()
                    if len(both) >= 20:
                        scale = float(both["close_p"].mean() / both["close_s"].mean())
                    cols = ["open", "high", "low", "close"]
                    d_old = d_old.copy(); w_old = w_old.copy(); m_old = m_old.copy()
                    for df_ in (d_old, w_old, m_old):
                        df_[cols] = df_[cols] * scale
                fr["W"] = _prepend(w_old, fr["W"], 6 * 86400)
                fr["M"] = _prepend(m_old, fr["M"], 27 * 86400)
                fr["3M"] = _prepend(resample(d_old, "QS-JAN"), fr["3M"], 85 * 86400)
                fr["_notes"].append(f"W/M/3M history before the perp listing from Twelve Data {sym}"
                                    + (f" rescaled x{scale:.3f} onto the perp (levels in that period are approximate, ±1%)" if sym == "SLV" else " (spot)"))
                return
            except Exception as e:
                fr["_notes"].append(f"Twelve Data history for {sym} unavailable ({str(e)[:40]}); trying Kraken spot")
        pair = SPOT_PAIR.get(name)
        if not pair:
            return
        d_spot = kraken_spot(pair, 1440)       # ~2 years, exact days
        w_spot = kraken_spot(pair, 10080)      # ~13 years, Thursday-aligned weeks
        if len(fr["W"]) < 80:
            fr["W"] = _prepend(resample(d_spot, "W-MON"), fr["W"], 6 * 86400)
        m_old = _prepend(resample(w_spot, "MS"), resample(d_spot, "MS"), 27 * 86400)
        q_old = _prepend(resample(w_spot, "QS-JAN"), resample(d_spot, "QS-JAN"), 85 * 86400)
        fr["M"] = _prepend(m_old, fr["M"], 27 * 86400)
        fr["3M"] = _prepend(q_old, fr["3M"], 85 * 86400)
        fr["_notes"].append(f"M/3M history before perp listing from Kraken spot {pair} (month boundaries ±3 days where built from weekly bars)")
    except Exception as e:
        fr["_notes"].append(f"history extension unavailable: {str(e)[:60]}")

def build_frames(name, light=False):
    """Return dict TF -> DataFrame (UTC index = candle OPEN time; last row = forming candle).
    light=True (SCAN on stocks): skips the 15m and 1month calls to stay inside the free-tier rate limit."""
    u = UNIVERSE[name]
    fr = {}
    if u["src"] == "kf":
        s = u["sym"]
        m15 = kf_candles(s, "15m", 12)
        h1 = kf_candles(s, "1h", 70)
        h4 = kf_candles(s, "4h", 400)
        h12 = kf_candles(s, "12h", 900)
        d1 = kf_candles(s, "1d", 2000)
        w1 = kf_candles(s, "1w", 2000)
        fr["15m"], fr["4H"], fr["12H"], fr["D"] = m15, h4, h12, d1
        fr["6H"] = resample(h1, "6h", origin="epoch")
        # weekly: trust native only if it opens on Monday 00:00 UTC, else rebuild from daily
        if len(w1) and all(ts.weekday() == 0 for ts in w1.index[-5:]):
            fr["W"] = w1
        else:
            fr["W"] = resample(d1, "W-MON")
        fr["M"] = resample(d1, "MS")
        fr["3M"] = resample(d1, "QS-JAN")
        fr["_notes"] = ["Kraken Futures perp candles (trade price)"]
        extend_history(name, fr)
    else:
        s = u["sym"]
        h1 = td_series(s, "1h", 800)
        fr["4H"] = td_series(s, "4h", 800)
        fr["D"] = td_series(s, "1day", 1500)
        fr["W"] = td_series(s, "1week", 800)
        if light:
            fr["15m"] = h1.tail(200)
            fr["M"] = resample(fr["D"], "MS")
        else:
            fr["15m"] = td_series(s, "15min", 800)
            fr["M"] = td_series(s, "1month", 300)
        fr["6H"] = resample(h1, "6h", origin="epoch")
        fr["12H"] = resample(h1, "12h", origin="epoch")
        fr["3M"] = resample(fr["D"], "QS-JAN")
        fr["_notes"] = ["Twelve Data stock candles (US cash session; 6H/12H aggregated from 1h)"]
    return fr

# ───────────────────────────────────────────────────────────────────────────────
# INDICATOR MATHS
# ───────────────────────────────────────────────────────────────────────────────
def ema(s, n):   return s.ewm(span=n, adjust=False).mean()
def sma(s, n):   return s.rolling(n).mean()
def rma(s, n):   return s.ewm(alpha=1 / n, adjust=False).mean()

def atr(df, n=14):
    pc = df.close.shift(1)
    tr = pd.concat([df.high - df.low, (df.high - pc).abs(), (df.low - pc).abs()], axis=1).max(axis=1)
    return rma(tr, n)

def rsi(s, n=14):
    d = s.diff()
    up, dn = d.clip(lower=0), (-d).clip(lower=0)
    rs = rma(up, n) / rma(dn, n).replace(0, np.nan)
    return 100 - 100 / (1 + rs)

def wavetrend(df, n1=10, n2=21):
    ap = (df.high + df.low + df.close) / 3
    esa = ema(ap, n1)
    d = ema((ap - esa).abs(), n1)
    ci = (ap - esa) / (0.015 * d.replace(0, np.nan))
    wt1 = ema(ci, n2)
    wt2 = sma(wt1, 4)
    return wt1, wt2

def tmo(df, length=14, calc=5, smooth=3):
    """True Momentum Oscillator (Mobius): count of opens below/above close over `length`."""
    c = df.close.values; o = df.open.values; n = len(c)
    data = np.zeros(n)
    for i in range(n):
        lo = max(0, i - length + 1)
        data[i] = np.sign(c[i] - o[lo:i + 1]).sum()
    s = pd.Series(data, index=df.index)
    main = ema(ema(s, calc), smooth)
    signal = ema(main, smooth)
    return main, signal

def bb_state(close, L, k=1.0):
    basis = sma(close, L); sd = close.rolling(L).std(ddof=0)
    pb = (close - basis) / (2 * k * sd.replace(0, np.nan))   # -0.5 .. +0.5 inside the band
    return pb

def heatmap_proxy(df):
    """Jamie's Bollinger-heatmap idea, approximated: lengths 8/30/120, std 1.0."""
    out = {}
    for L in (8, 30, 120):
        if len(df) < L + 2:
            out[L] = None; continue
        pb = bb_state(df.close, L)
        v = pb.iloc[-2]   # last COMPLETED candle
        prev = pb.iloc[-3] if len(pb) > 2 else np.nan
        state = "BULL" if v > 0.5 else "BEAR" if v < -0.5 else ("lean-bull" if v > 0 else "lean-bear")
        flipped = (np.sign(v) != np.sign(prev)) if not (np.isnan(v) or np.isnan(prev)) else False
        out[L] = dict(pctb=round(float(v), 2), state=state, flipped_last_bar=bool(flipped))
    states = [o["state"] for o in out.values() if o]
    bull = sum(s.startswith("BULL") or s == "lean-bull" for s in states)
    bear = sum(s.startswith("BEAR") or s == "lean-bear" for s in states)
    trend = "BULL" if bull == 3 else "BEAR" if bear == 3 else "MIXED"
    pattern = None
    if out.get(8) and out.get(30) and out.get(120):
        s8, s30, s120 = out[8]["state"], out[30]["state"], out[120]["state"]
        if "bull" in s30.lower() and "bull" in s120.lower() and "bear" in s8.lower():
            pattern = "pullback in uptrend (8 against, 30/120 hold)"
        elif "bear" in s30.lower() and "bear" in s120.lower() and "bull" in s8.lower():
            pattern = "pullback in downtrend (8 against, 30/120 hold)"
        elif out[8]["flipped_last_bar"] and "bull" in s30.lower() and "bull" in s120.lower() and "bull" in s8.lower():
            pattern = "8 flipped back bullish — continuation trigger"
        elif out[8]["flipped_last_bar"] and "bear" in s30.lower() and "bear" in s120.lower() and "bear" in s8.lower():
            pattern = "8 flipped back bearish — continuation trigger"
    return dict(lengths=out, trend=trend, pattern=pattern)

# ───────────────────────────────────────────────────────────────────────────────
# STRUCTURE
# ───────────────────────────────────────────────────────────────────────────────
def pivots(df, k):
    h = df.high.values; l = df.low.values; n = len(df)
    ph, pl = [], []
    for i in range(k, n - k):
        wh = h[i - k:i + k + 1]
        if h[i] == wh.max() and (wh == h[i]).sum() == 1:
            ph.append((i, float(h[i])))
        wl = l[i - k:i + k + 1]
        if l[i] == wl.min() and (wl == l[i]).sum() == 1:
            pl.append((i, float(l[i])))
    return ph, pl

def structure(df, k):
    """Structure read on COMPLETED candles (df excludes the forming candle)."""
    if len(df) < 2 * k + 5:
        return dict(trend="NO READ", note=f"only {len(df)} candles")
    ph, pl = pivots(df, k)
    if len(ph) < 2 or len(pl) < 2:
        return dict(trend="NO READ", note="not enough swings")
    (i_h1, h1), (i_h2, h2) = ph[-2], ph[-1]
    (i_l1, l1), (i_l2, l2) = pl[-2], pl[-1]
    hh, hl, lh, ll = h2 > h1, l2 > l1, h2 < h1, l2 < l1
    trend = "BULL" if (hh and hl) else "BEAR" if (lh and ll) else "RANGE"
    closes = df.close.values
    last_high_i, last_low_i = ph[-1][0], pl[-1][0]
    broke_up = bool((closes[last_high_i + 1:] > h2).any()) if last_high_i + 1 < len(closes) else False
    broke_dn = bool((closes[last_low_i + 1:] < l2).any()) if last_low_i + 1 < len(closes) else False
    event = None
    if broke_up and not broke_dn:
        event = "BOS up (close > last swing high)" if trend != "BEAR" else "CHoCH up (close > last lower high)"
    elif broke_dn and not broke_up:
        event = "BOS down (close < last swing low)" if trend != "BULL" else "CHoCH down (close < last higher low)"
    elif broke_up and broke_dn:
        event = "both sides broken — chop"
    return dict(trend=trend, swings=dict(high=h2, prev_high=h1, low=l2, prev_low=l1),
                hh=bool(hh), hl=bool(hl), lh=bool(lh), ll=bool(ll), last_event=event,
                last_swing_high=h2, last_swing_low=l2, ph=ph, pl=pl)

def equal_levels(piv, tol):
    """cluster pivot prices within tol -> [(price_mean, count, last_idx)]"""
    out = []
    for i, p in sorted(piv, key=lambda x: x[1]):
        if out and abs(p - out[-1][0]) <= tol:
            m, c, li = out[-1]; out[-1] = ((m * c + p) / (c + 1), c + 1, max(li, i))
        else:
            out.append((p, 1, i))
    return [(round(m, 10), c, li) for m, c, li in out if c >= 2]

def fvgs(df, a, price, max_dist_atr=4.0, keep=4):
    """unfilled 3-candle imbalances near price (completed candles)."""
    h = df.high.values; l = df.low.values; n = len(df)
    out = []
    for i in range(1, n - 1):
        if l[i + 1] > h[i - 1]:                        # bullish FVG
            top, bot = l[i + 1], h[i - 1]
            later_min = l[i + 2:].min() if i + 2 < n else np.inf
            if later_min > bot:                        # not fully filled
                status = "untested" if later_min > top else "partially filled"
                out.append(dict(kind="bull FVG", lo=float(bot), hi=float(top), status=status, idx=i))
        if h[i + 1] < l[i - 1]:                        # bearish FVG
            top, bot = l[i - 1], h[i + 1]
            later_max = h[i + 2:].max() if i + 2 < n else -np.inf
            if later_max < top:
                status = "untested" if later_max < bot else "partially filled"
                out.append(dict(kind="bear FVG", lo=float(bot), hi=float(top), status=status, idx=i))
    out = [f for f in out if abs((f["lo"] + f["hi"]) / 2 - price) <= max_dist_atr * a]
    out.sort(key=lambda f: abs((f["lo"] + f["hi"]) / 2 - price))
    return out[:keep]

# ───────────────────────────────────────────────────────────────────────────────
# PER-TIMEFRAME READ
# ───────────────────────────────────────────────────────────────────────────────
PIVOT_K = {"15m": 3, "4H": 3, "6H": 3, "12H": 2, "D": 2, "W": 2, "M": 1, "3M": 1}
RANGE_N = {"15m": 48, "4H": 42, "6H": 40, "12H": 40, "D": 40, "W": 26, "M": 12, "3M": 8}

NY = ZoneInfo("America/New_York")

def _period_end(tf, open_ts):
    if tf in TF_SECONDS:
        return open_ts + dt.timedelta(seconds=TF_SECONDS[tf])
    if tf == "M":
        return (open_ts.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
    m = open_ts.month + 3   # 3M
    return open_ts.replace(year=open_ts.year + (m > 12), month=(m - 1) % 12 + 1, day=1)

def candle_window(tf, open_ts, src):
    """(effective_open, close_time) in UTC. Stocks: clipped to the US cash session."""
    if src != "td":
        return open_ts, _period_end(tf, open_ts)
    d = open_ts.astimezone(UTC).date() if tf in ("D", "W", "M", "3M") else open_ts.astimezone(NY).date()
    if tf in ("15m", "4H", "6H", "12H"):
        sess_close = dt.datetime.combine(d, dt.time(16, 0), tzinfo=NY).astimezone(UTC)
        return open_ts, min(_period_end(tf, open_ts), sess_close)
    if tf == "D":
        o = dt.datetime.combine(d, dt.time(9, 30), tzinfo=NY).astimezone(UTC)
        return o, dt.datetime.combine(d, dt.time(16, 0), tzinfo=NY).astimezone(UTC)
    if tf == "W":
        o = dt.datetime.combine(d, dt.time(9, 30), tzinfo=NY).astimezone(UTC)
        return o, dt.datetime.combine(d + dt.timedelta(days=4), dt.time(16, 0), tzinfo=NY).astimezone(UTC)
    end = _period_end(tf, open_ts).astimezone(UTC).date() - dt.timedelta(days=1)
    o = dt.datetime.combine(d, dt.time(9, 30), tzinfo=NY).astimezone(UTC)
    return o, dt.datetime.combine(end, dt.time(16, 0), tzinfo=NY).astimezone(UTC)

def elapsed_frac(tf, open_ts, now, src="kf"):
    o, c = candle_window(tf, open_ts, src)
    if now <= o:
        return 0.0, c
    return min(1.0, (now - o).total_seconds() / max(1, (c - o).total_seconds())), c

def read_tf(tf, df, now, dp, src="kf"):
    if df is None or len(df) < 10:
        return dict(tf=tf, verdict="NO READ", note="insufficient data")
    full = df.copy()
    _, last_close_t = candle_window(tf, full.index[-1].to_pydatetime(), src)
    forming = now < last_close_t                # stocks: the last candle is complete once the session has closed
    comp = full.iloc[:-1] if forming else full  # completed candles
    cur = full.iloc[-1]                         # forming (or, if the market is shut, the last complete) candle
    price = float(cur.close)
    a_series = atr(comp)
    a = float(a_series.iloc[-1]) if len(a_series.dropna()) else float((comp.high - comp.low).tail(14).mean())
    st = structure(comp, PIVOT_K[tf])
    n = min(RANGE_N[tf], len(comp))
    rng_hi, rng_lo = float(comp.high.tail(n).max()), float(comp.low.tail(n).min())
    pos = (price - rng_lo) / (rng_hi - rng_lo) if rng_hi > rng_lo else 0.5
    third = "upper third (premium)" if pos > 0.667 else "lower third (discount)" if pos < 0.333 else "middle (equilibrium)"
    prev = comp.iloc[-1] if forming else comp.iloc[-2]
    frac, close_at = elapsed_frac(tf, full.index[-1].to_pydatetime(), now, src)
    swept_prev_high = bool(cur.high > prev.high)
    swept_prev_low = bool(cur.low < prev.low)
    cand_state = [] if forming else ["market closed — last candle complete"]
    if swept_prev_high and price < prev.high:
        cand_state.append("swept prior high, trading back below it (rejection so far)")
    elif swept_prev_high:
        cand_state.append("trading above prior high (acceptance so far)")
    if swept_prev_low and price > prev.low:
        cand_state.append("swept prior low, trading back above it (reclaim so far)")
    elif swept_prev_low:
        cand_state.append("trading below prior low (acceptance so far)")
    if not cand_state:
        cand_state.append("inside prior candle's range")
    # indicators on completed candles
    ind = {}
    try:
        r = rsi(comp.close); ind["rsi14"] = round(float(r.iloc[-1]), 1)
        wt1, wt2 = wavetrend(comp)
        ind["wt"] = dict(wt1=round(float(wt1.iloc[-1]), 1), wt2=round(float(wt2.iloc[-1]), 1),
                         cross=("green dot (wt1 crossed above wt2)" if wt1.iloc[-1] > wt2.iloc[-1] and wt1.iloc[-2] <= wt2.iloc[-2]
                                else "red dot (wt1 crossed below wt2)" if wt1.iloc[-1] < wt2.iloc[-1] and wt1.iloc[-2] >= wt2.iloc[-2]
                                else "bull" if wt1.iloc[-1] > wt2.iloc[-1] else "bear"))
        m, s = tmo(comp)
        ind["tmo"] = dict(main=round(float(m.iloc[-1]), 2), signal=round(float(s.iloc[-1]), 2),
                          state=("bull cross" if m.iloc[-1] > s.iloc[-1] and m.iloc[-2] <= s.iloc[-2]
                                 else "bear cross" if m.iloc[-1] < s.iloc[-1] and m.iloc[-2] >= s.iloc[-2]
                                 else "bull" if m.iloc[-1] > s.iloc[-1] else "bear"),
                          zone=("OB" if m.iloc[-1] > 9.8 else "OS" if m.iloc[-1] < -9.8 else "mid"))
        ind["heatmap_proxy"] = heatmap_proxy(full)
        v20 = comp.volume.tail(20).mean()
        ind["vol_vs_20"] = round(float(prev.volume / v20), 2) if v20 else None
    except Exception as e:  # pragma: no cover
        ind["error"] = str(e)[:80]
    # verdict: structure first, then a confirmed break on close overrides the swing label
    trend = st.get("trend", "NO READ")
    verdict = trend
    if st.get("trend") == "NO READ":
        return dict(tf=tf, verdict="NO READ", note=st.get("note", ""), price=price, atr=a, n_candles=len(full))
    note = st.get("last_event") or ""
    ev = note
    if ev.startswith(("CHoCH down", "BOS down")) and trend != "BEAR":
        verdict = "BEAR"; note = f"{ev} — {trend.lower()} structure broken on close"
    elif ev.startswith(("CHoCH up", "BOS up")) and trend != "BULL":
        verdict = "BULL"; note = f"{ev} — {trend.lower()} structure broken on close"
    elif ev.startswith("both"):
        verdict = "RANGE"
    flip = None
    if verdict == "BULL":
        ref = st['last_swing_low']
        flip = f"{tf} close below {fmt(ref, dp)} (last swing low) → bearish"
    elif verdict == "BEAR":
        ref = st['last_swing_high']
        flip = f"{tf} close above {fmt(ref, dp)} (last swing high) → bullish"
    elif verdict == "RANGE":
        flip = f"{tf} close above {fmt(st['last_swing_high'], dp)} = bull / below {fmt(st['last_swing_low'], dp)} = bear"
    return dict(tf=tf, verdict=verdict, structure=st, price=price, atr=a,
                range=dict(hi=rng_hi, lo=rng_lo, pos=round(pos, 2), third=third, bars=n),
                prev_candle=dict(open=float(prev.open), high=float(prev.high), low=float(prev.low), close=float(prev.close)),
                candle=dict(open_utc=full.index[-1].isoformat(), elapsed_pct=round(100 * frac), forming=bool(forming),
                            closes_at_syd=(("closes " if forming else "closed ") +
                                           close_at.astimezone(SYD).strftime("%a %d %b %I:%M%p").replace(" 0", " ")),
                            state="; ".join(cand_state)),
                fvgs=fvgs(comp, a, price), indicators=ind, note=note, flip=flip,
                eq_highs=equal_levels(st.get("ph", []), 0.15 * a), eq_lows=equal_levels(st.get("pl", []), 0.15 * a),
                n_candles=len(full))

# ───────────────────────────────────────────────────────────────────────────────
# LEVEL POOL
# ───────────────────────────────────────────────────────────────────────────────
def fmt(x, dp):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "n/a"
    if dp >= 8:
        return f"{x:.{dp}f}"
    return f"{x:,.{dp}f}"

def level_pool(frames, reads, price, dp):
    """Named levels from the higher timeframes + MAs.
    Each: price, label, weight, valid_from (UTC time from which a candle may legitimately sweep/break it;
    None = always). Forming-period highs/lows and closes are display-only (weight < 3)."""
    L = []
    def add(p, label, w, valid_from=None):
        if p is not None and not (isinstance(p, float) and math.isnan(p)) and p > 0:
            L.append(dict(price=float(p), label=label, w=w, valid_from=valid_from))
    for tf, pre in (("D", "PD"), ("W", "PW"), ("M", "PM"), ("3M", "PQ")):
        df = frames.get(tf)
        if df is None or len(df) < 2:
            continue
        pc = df.iloc[-2]; cc = df.iloc[-1]
        cur_open = df.index[-1]
        w = {"D": 3, "W": 4, "M": 5, "3M": 5}[tf]
        add(pc.high, f"{pre}H", w, cur_open); add(pc.low, f"{pre}L", w, cur_open); add(pc.close, f"{pre}C", 2, cur_open)
        add(cc.high, f"{tf} high (forming)", 1); add(cc.low, f"{tf} low (forming)", 1)
    for tf in ("12H", "D", "W", "M", "3M"):
        r = reads.get(tf, {}); st = r.get("structure", {})
        df = frames.get(tf)
        if df is None or not st.get("ph"):
            continue
        comp_idx = df.index[:-1]; k = PIVOT_K[tf]
        def conf_time(i):   # pivot confirmed k candles later
            j = min(i + k, len(comp_idx) - 1)
            return comp_idx[j]
        w = {"12H": 2, "D": 3, "W": 4, "M": 5, "3M": 5}[tf]
        ph, pl = st["ph"], st["pl"]
        def when(i):
            t = comp_idx[i]
            if tf in ("12H", "D"): return t.strftime("%d %b")
            if tf == "W": return "wk " + t.strftime("%d %b")
            if tf == "M": return t.strftime("%b %Y")
            return f"Q{(t.month - 1) // 3 + 1} {t.year}"
        add(ph[-1][1], f"{tf} swing high ({when(ph[-1][0])})", w, conf_time(ph[-1][0]))
        add(pl[-1][1], f"{tf} swing low ({when(pl[-1][0])})", w, conf_time(pl[-1][0]))
        if len(ph) > 1: add(ph[-2][1], f"{tf} prior swing high ({when(ph[-2][0])})", w - 1, conf_time(ph[-2][0]))
        if len(pl) > 1: add(pl[-2][1], f"{tf} prior swing low ({when(pl[-2][0])})", w - 1, conf_time(pl[-2][0]))
        for p, c, li in r.get("eq_highs", []): add(p, f"{tf} equal highs x{c} (liquidity)", w, conf_time(li))
        for p, c, li in r.get("eq_lows", []):  add(p, f"{tf} equal lows x{c} (liquidity)", w, conf_time(li))
    # Tier-1 moving averages (Jamie's SMA Nodes list)
    d = frames.get("D"); wk = frames.get("W"); h4 = frames.get("4H")
    if d is not None and len(d) > 210:
        add(sma(d.close, 200).iloc[-1], "D 200 SMA", 4); add(ema(d.close, 200).iloc[-1], "D 200 EMA", 4)
        add(sma(d.close, 50).iloc[-1], "D 50 SMA", 3); add(ema(d.close, 21).iloc[-1], "D 21 EMA", 2)
        add(sma(d.close, 100).iloc[-1], "D 100 SMA", 2)
    if wk is not None and len(wk) > 55:
        add(sma(wk.close, 20).iloc[-1], "W 20 SMA (BMSB)", 4); add(ema(wk.close, 21).iloc[-1], "W 21 EMA (BMSB)", 4)
        add(sma(wk.close, 50).iloc[-1], "W 50 SMA", 4)
        if len(wk) > 205: add(sma(wk.close, 200).iloc[-1], "W 200 SMA", 5)
    if h4 is not None and len(h4) > 210:
        add(ema(h4.close, 200).iloc[-1], "4H 200 EMA", 2); add(ema(h4.close, 21).iloc[-1], "4H 21 EMA", 1)
    # round numbers (display only)
    mag = 10 ** math.floor(math.log10(price)) if price > 0 else 1
    seen = set()
    for step in (mag, mag / 2, mag / 4):
        for k in (-2, -1, 0, 1, 2):
            rn = round((math.floor(price / step) + k) * step, 12)
            if rn > 0 and rn not in seen:
                seen.add(rn); add(rn, "round number", 1)
    # exact-duplicate removal
    uniq = {}
    for x in L:
        key = (round(x["price"], 12), x["label"])
        if key not in uniq or (x["w"] > uniq[key]["w"]):
            uniq[key] = x
    L = sorted(uniq.values(), key=lambda x: x["price"])
    return L

def nearest_levels(pool, price, a, n=4):
    above = [x for x in pool if x["price"] > price]
    below = [x for x in pool if x["price"] <= price]
    above.sort(key=lambda x: x["price"]); below.sort(key=lambda x: -x["price"])
    def squash(lst):
        out = []
        for x in lst:
            if out and abs(x["price"] - out[-1]["price"]) <= 0.12 * a:
                if x["label"] not in out[-1]["label"]:
                    out[-1]["label"] += " / " + x["label"]
                out[-1]["w"] = max(out[-1]["w"], x["w"])
            else:
                out.append(dict(x))
        return out[:n]
    return squash(above), squash(below)

# ───────────────────────────────────────────────────────────────────────────────
# SETUP DETECTION
# ───────────────────────────────────────────────────────────────────────────────
LOOKBACK = {"W": 16, "12H": 30, "6H": 40, "4H": 60, "D": 20}   # max completed candles scanned back
FRESH = {"W": 4, "12H": 8, "6H": 10, "4H": 14, "D": 6}          # beyond this a finished setup is "history"

def _start_idx(comp, lv, n, tf):
    """first candle index allowed to interact with this level"""
    s = max(1, n - LOOKBACK[tf])
    vf = lv.get("valid_from")
    if vf is not None:
        s = max(s, int(comp.index.searchsorted(pd.Timestamp(vf))))
    return s

def detect_sweeps(tf, df, pool, price, dp, forming=True):
    """Model A — Sweep & Reclaim on a setup timeframe. Uses completed candles."""
    comp = df.iloc[:-1] if forming else df
    if len(comp) < 40:
        return []
    a = float(atr(comp).iloc[-1])
    o, h, l, c = comp.open.values, comp.high.values, comp.low.values, comp.close.values
    n = len(comp)
    out = []
    levels = [x for x in pool if x["w"] >= 3 and abs(x["price"] - price) <= 6 * a]
    for lv in levels:
        L = lv["price"]
        s0 = _start_idx(comp, lv, n, tf)
        for side in ("low", "high"):
            for i in range(s0, n):
                if side == "low":
                    breached = l[i] < L
                    reclaimed_same = breached and c[i] > L
                else:
                    breached = h[i] > L
                    reclaimed_same = breached and c[i] < L
                if not breached:
                    continue
                # reclaim within 1–3 candles
                rec = None
                if reclaimed_same:
                    rec = i
                else:
                    for j in range(i + 1, min(i + 3, n)):
                        if (side == "low" and c[j] > L) or (side == "high" and c[j] < L):
                            rec = j; break
                        if (side == "low" and c[j] < L - 0.5 * a) or (side == "high" and c[j] > L + 0.5 * a):
                            break
                if rec is None:
                    continue
                # must still be valid: no close back beyond the level after reclaim
                later = c[rec + 1:]
                if side == "low" and len(later) and (later < L - 0.1 * a).any():
                    continue
                if side == "high" and len(later) and (later > L + 0.1 * a).any():
                    continue
                wick = float(l[i:rec + 1].min()) if side == "low" else float(h[i:rec + 1].max())
                # displacement (S4): strong body in direction that breaks MINOR structure —
                # the high (low) of the candle before the sweep through the reclaim candle
                disp = None
                def ref_before(m):   # minor structure = extreme of the candles from just before the sweep up to m-1
                    lo_i = max(0, i - 1); hi_i = max(lo_i, m - 1)
                    return float(h[lo_i:hi_i + 1].max()) if side == "low" else float(l[lo_i:hi_i + 1].min())
                for m in range(rec, min(rec + 5, n)):
                    body = c[m] - o[m] if side == "low" else o[m] - c[m]
                    ref = ref_before(m)
                    thresh = 1.3 * a if (m == rec and rec == i) else 0.9 * a   # a single sweep+reclaim candle must be big
                    if body >= thresh and ((side == "low" and c[m] > ref) or (side == "high" and c[m] < ref)):
                        disp = m; break
                minor = ref_before(n)   # the level a future candle must close through
                cand = dict(model="A", side="LONG" if side == "low" else "SHORT", tf=tf, level=L, level_label=lv["label"],
                            level_w=lv["w"], sweep_idx=int(i), reclaim_idx=int(rec), sweep_wick=wick, atr=a,
                            sweep_time=comp.index[i].isoformat(), age_candles=int(n - 1 - rec))
                buf = max(0.1 * a, 10 ** (-dp) * 3)
                if disp is None:
                    beyond = (price > minor) if side == "low" else (price < minor)
                    cand.update(status="S4 PENDING", stop=wick - buf if side == "low" else wick + buf, trigger=minor,
                                note=f"need a strong-bodied {tf} close {'above' if side=='low' else 'below'} {fmt(minor, dp)}"
                                     + (" — the forming candle is already beyond it; it confirms on the close" if beyond else ""))
                    if n - 1 - rec > 4:
                        cand["status"] = "EXPIRED (no displacement within 4 candles)"
                else:
                    leg_lo = wick if side == "low" else float(c[disp])
                    leg_hi = float(c[disp]) if side == "low" else wick
                    # FVG left by displacement candle?
                    z = None
                    if disp + 1 < n:
                        if side == "low" and l[disp + 1] > h[disp - 1]:
                            z = (float(h[disp - 1]), float(l[disp + 1])); ztype = "displacement FVG"
                        if side == "high" and h[disp + 1] < l[disp - 1]:
                            z = (float(h[disp + 1]), float(l[disp - 1])); ztype = "displacement FVG"
                    if z is None:
                        mid = leg_lo + 0.5 * (leg_hi - leg_lo)
                        z = (min(mid, leg_lo + 0.382 * (leg_hi - leg_lo)), max(mid, leg_lo + 0.382 * (leg_hi - leg_lo))) if side == "low" \
                            else (min(mid, leg_hi - 0.382 * (leg_hi - leg_lo)), max(mid, leg_hi - 0.382 * (leg_hi - leg_lo)))
                        ztype = "50% of displacement leg"
                    entry = z[1] if side == "low" else z[0]          # first touch of the zone
                    stop = wick - buf if side == "low" else wick + buf
                    R = abs(entry - stop)
                    tp1 = entry + 2 * R if side == "low" else entry - 2 * R
                    # has price retraced into the zone since displacement?
                    after = comp.iloc[disp + 1:]
                    touched = bool((after.low <= z[1]).any()) if side == "low" else bool((after.high >= z[0]).any())
                    invalid = bool((after.low < stop).any()) if side == "low" else bool((after.high > stop).any())
                    hit_tp1 = bool((after.high >= tp1).any()) if side == "low" else bool((after.low <= tp1).any())
                    in_zone = z[0] <= price <= z[1]
                    if (side == "low" and price < stop) or (side == "high" and price > stop):
                        invalid = True
                    if invalid:
                        status = "INVALIDATED (stop traded through)"
                    elif hit_tp1:
                        status = "PLAYED OUT (TP1 already hit)"
                    elif in_zone:
                        status = "ACTIVE — price in entry zone now"
                    elif touched:
                        status = "FILLED EARLIER — manage, don't chase"
                    elif (side == "low" and price > z[1]) or (side == "high" and price < z[0]):
                        status = "WAIT — limit resting, no retrace yet"
                    else:
                        status = "WAIT"
                    if n - 1 - rec > FRESH[tf] and not status.startswith(("ACTIVE", "WAIT")):
                        status = "HISTORY — " + status
                    cand.update(status=status, disp_idx=int(disp), zone=dict(lo=z[0], hi=z[1], type=ztype),
                                entry=entry, stop=stop, R=R, tp1=tp1)
                out.append(cand)
                break   # one sweep per level/side
    return out

def detect_breaks(tf, df, pool, price, dp, forming=True):
    """Model B — Break & Retest on a setup timeframe."""
    comp = df.iloc[:-1] if forming else df
    if len(comp) < 40:
        return []
    a = float(atr(comp).iloc[-1])
    o, h, l, c = comp.open.values, comp.high.values, comp.low.values, comp.close.values
    n = len(comp); N = FRESH[tf]
    out = []
    levels = [x for x in pool if x["w"] >= 3 and abs(x["price"] - price) <= 6 * a]
    for lv in levels:
        L = lv["price"]
        s0 = _start_idx(comp, lv, n, tf)
        for side in ("up", "down"):
            for i in range(s0, n):
                body = c[i] - o[i] if side == "up" else o[i] - c[i]
                broke = (c[i] > L and o[i] <= L + 0.1 * a and body >= 0.9 * a) if side == "up" else \
                        (c[i] < L and o[i] >= L - 0.1 * a and body >= 0.9 * a)
                if not broke:
                    continue
                later = comp.iloc[i + 1:]
                failed = bool((later.close < L - 0.15 * a).any()) if side == "up" else bool((later.close > L + 0.15 * a).any())
                if failed:
                    out.append(dict(model="B", side="LONG" if side == "up" else "SHORT", tf=tf, level=L, level_label=lv["label"],
                                    level_w=lv["w"], break_idx=int(i), status="FAILED BREAK (closed back inside) — look for the mirror sweep",
                                    atr=a, age_candles=int(n - 1 - i)))
                    break
                retest = bool((later.low <= L + 0.3 * a).any()) if side == "up" else bool((later.high >= L - 0.3 * a).any())
                buf = max(0.1 * a, 10 ** (-dp) * 3)
                if retest:
                    swing = float(later.low.min()) if side == "up" else float(later.high.max())
                    stop = swing - buf if side == "up" else swing + buf
                else:
                    stop = L - 0.6 * a if side == "up" else L + 0.6 * a
                entry = L
                R = abs(entry - stop)
                tp1 = entry + 2 * R if side == "up" else entry - 2 * R
                near = abs(price - L) <= 0.3 * a
                dist_R = abs(price - L) / R if R else 99
                hit_tp1 = bool((later.high >= tp1).any()) if side == "up" else bool((later.low <= tp1).any())
                beyond_stop = (price < stop) if side == "up" else (price > stop)
                overshoot = (price < L - 0.1 * a) if side == "up" else (price > L + 0.1 * a)
                if beyond_stop:
                    status = "INVALIDATED (price through the stop)"
                elif hit_tp1 and not near:
                    status = "PLAYED OUT (TP1 already hit)"
                elif overshoot:
                    status = f"RETEST OVERSHOOT — price back {'below' if side=='up' else 'above'} the level intracandle; needs a {tf} close back {'above' if side=='up' else 'below'} {fmt(L, dp)} or it's a failed break"
                elif near:
                    status = "ACTIVE — retesting the level now"
                elif retest and dist_R <= 1.0:
                    status = "WAIT — retest held, price within 1R; limit at the level"
                elif retest:
                    status = "WAIT — retest held but price has left (%.1fR away); limit at the level for a second test, lower odds" % dist_R
                else:
                    status = "WAIT — broke, no retest yet; limit at the level"
                if n - 1 - i > N and not status.startswith(("ACTIVE", "RETEST")):
                    status = "STALE — " + status
                out.append(dict(model="B", side="LONG" if side == "up" else "SHORT", tf=tf, level=L, level_label=lv["label"],
                                level_w=lv["w"], break_idx=int(i), break_time=comp.index[i].isoformat(), atr=a,
                                status=status, entry=entry, stop=stop, R=R, tp1=tp1, retested=retest,
                                age_candles=int(n - 1 - i)))
                break
    return out

# ───────────────────────────────────────────────────────────────────────────────
# HIERARCHY, GRADING, VERDICT
# ───────────────────────────────────────────────────────────────────────────────
def vote(reads, tfs):
    vs = [reads.get(t, {}).get("verdict") for t in tfs]
    b, s = vs.count("BULL"), vs.count("BEAR")
    if b >= 2 and b > s: return "BULL"
    if s >= 2 and s > b: return "BEAR"
    return "RANGE"

def opposing_liquidity(cand, pool, dp):
    """TP2: nearest meaningful level beyond TP1 in the trade direction, capped at 4R."""
    e, R = cand["entry"], cand["R"]
    if cand["side"] == "LONG":
        cap = e + 4 * R
        c = [x for x in pool if x["price"] > cand["tp1"] and x["price"] <= cap and x["w"] >= 3]
        c.sort(key=lambda x: x["price"])
    else:
        cap = e - 4 * R
        c = [x for x in pool if x["price"] < cand["tp1"] and x["price"] >= cap and x["w"] >= 3]
        c.sort(key=lambda x: -x["price"])
    if c:
        return c[0]["price"], c[0]["label"]
    return cap, "4R cap (no clean liquidity before it)"

def grade(cand, regime, bias, trig_ok, counter_level_ok):
    d = cand["side"]
    want = "BULL" if d == "LONG" else "BEAR"
    opp = "BEAR" if d == "LONG" else "BULL"
    confirmed = cand["model"] == "B" or cand.get("disp_idx") is not None
    if regime == want and bias == want and confirmed:
        return "A", "regime + bias aligned, setup confirmed" + (", 15m trigger ok" if trig_ok else ", 15m trigger not yet")
    if regime == "RANGE" and bias == want and confirmed:
        return "B", "range regime, bias aligned at a level"
    if regime == want and bias == "RANGE" and confirmed:
        return "B", "regime aligned, bias neutral"
    if regime == opp:
        if cand["model"] == "A" and counter_level_ok and confirmed:
            return "C", "COUNTER-REGIME sweep of a W/M level — 0.25% risk, TP1 at first opposing level, flat before weekly close"
        return "X", f"counter-regime ({regime}) and not a W/M-level sweep — not in the playbook"
    if not confirmed:
        return "P", "pending confirmation (S4)"
    if bias == opp:
        return "X", f"bias ({bias}) against the trade"
    return "X", "alignment insufficient"

GRADE_RANK = {"A": 0, "B": 1, "C": 2, "P": 3, "X": 9}
STATUS_RANK = lambda s: 0 if s.startswith("ACTIVE") else 1 if s.startswith("WAIT") else 2 if s.startswith("S4") else 5

def next_session_open(now):
    d = now.astimezone(NY)
    cand = d.replace(hour=9, minute=30, second=0, microsecond=0)
    while cand <= d or cand.weekday() >= 5:
        cand = (cand + dt.timedelta(days=1)).replace(hour=9, minute=30)
    return cand.astimezone(UTC)

def next_close_syd(tf, frames, now, src="kf"):
    df = frames.get(tf)
    if df is None or not len(df):
        return "?"
    _, nxt = elapsed_frac(tf, df.index[-1].to_pydatetime(), now, src)
    if nxt <= now and src == "td":
        return "market closed; next session opens " + next_session_open(now).astimezone(SYD).strftime("%a %d %b %I:%M%p").replace(" 0", " ")
    return nxt.astimezone(SYD).strftime("%a %d %b %I:%M%p").replace(" 0", " ")

def analyse(name, frames, args, accounts=None, ladder=None):
    accounts = accounts if accounts is not None else parse_accounts(getattr(args, "acct", None))
    ladder = ladder if ladder is not None else parse_ladder(getattr(args, "ladder", None))
    u = UNIVERSE[name]; dp = u["dp"]
    now = dt.datetime.now(UTC)
    reads = {tf: read_tf(tf, frames.get(tf), now, dp, u["src"]) for tf in TFS}
    notes = frames.get("_notes", [])
    price = float(frames["15m"].close.iloc[-1]) if frames.get("15m") is not None and len(frames["15m"]) else reads["4H"]["price"]
    pool = level_pool(frames, reads, price, dp)
    a4 = reads["4H"].get("atr") or reads["D"].get("atr")
    above, below = nearest_levels(pool, price, a4)
    regime, bias = vote(reads, REGIME_TFS), vote(reads, BIAS_TFS)
    setup_v = reads["4H"].get("verdict")
    btc_bias = None
    if u["bucket"] == "CRYPTO" and name != "BTC":
        try:
            bf = {tf: kf_candles("PF_XBTUSD", r, d) for tf, r, d in (("D", "1d", 400), ("12H", "12h", 200))}
            bf["6H"] = resample(kf_candles("PF_XBTUSD", "1h", 70), "6h", origin="epoch")
            btc_bias = vote({tf: read_tf(tf, bf[tf], now, 1) for tf in BIAS_TFS}, BIAS_TFS)
        except Exception:
            btc_bias = None
    trig = reads["15m"]
    # candidates
    cands = []
    for tf in SETUP_TFS:
        if frames.get(tf) is None: continue
        fm = reads[tf].get("candle", {}).get("forming", True)
        cands += detect_sweeps(tf, frames[tf], pool, price, dp, fm)
        cands += detect_breaks(tf, frames[tf], pool, price, dp, fm)
    # dedupe: same side/tf/candle from several near-identical levels → keep the heaviest label
    seen = {}
    for cd in cands:
        key = (cd["model"], cd["side"], cd["tf"], cd.get("sweep_idx", cd.get("break_idx")))
        if key not in seen or cd["level_w"] > seen[key]["level_w"]:
            if key in seen and seen[key]["level_label"] not in cd["level_label"]:
                cd["level_label"] += " / " + seen[key]["level_label"]
            seen[key] = cd
        elif cd["level_label"] not in seen[key]["level_label"]:
            seen[key]["level_label"] += " / " + cd["level_label"]
    cands = list(seen.values())
    # grade
    for cd in cands:
        trig_ok = (trig.get("verdict") == ("BULL" if cd["side"] == "LONG" else "BEAR")) or \
                  (str(trig.get("structure", {}).get("last_event", "")).startswith(("CHoCH up", "BOS up")) if cd["side"] == "LONG"
                   else str(trig.get("structure", {}).get("last_event", "")).startswith(("CHoCH down", "BOS down")))
        counter_ok = any(k in cd["level_label"] for k in ("PW", "PM", "PQ", "W swing", "M swing", "3M swing", "W equal", "W 50", "W 200"))
        # hierarchy depends on the setup timeframe: a weekly setup answers to 3M/M and the daily, not to 6H noise
        if cd["tf"] == "W":
            r2 = [reads[t].get("verdict") for t in ("3M", "M")]
            c_regime = r2[0] if r2[0] == r2[1] and r2[0] in ("BULL", "BEAR") else "RANGE"
            c_bias = reads["D"].get("verdict") if reads["D"].get("verdict") in ("BULL", "BEAR") else "RANGE"
            trig_ok = reads["4H"].get("verdict") == ("BULL" if cd["side"] == "LONG" else "BEAR")
        elif cd["tf"] == "D":
            c_regime = regime
            b2 = [reads[t].get("verdict") for t in ("12H", "6H")]
            c_bias = b2[0] if b2[0] == b2[1] and b2[0] in ("BULL", "BEAR") else "RANGE"
        else:
            c_regime, c_bias = regime, bias
        cd.update(c_regime=c_regime, c_bias=c_bias)
        g, why = grade(cd, c_regime, c_bias, trig_ok, counter_ok)
        # structural stop too wide → position too small to matter → not a trade (Part 2 rule)
        if cd.get("R") and cd.get("atr") and cd["R"] > 4.0 * cd["atr"] and g in ("A", "B", "C"):
            g, why = "X", why + f" — stop is {cd['R'] / cd['atr']:.1f}x the {cd['tf']} ATR: too wide to size, wait for a tighter structure"
        if name == "BTC" and cd["side"] == "SHORT" and g in ("B", "C"):
            g, why = "X", why + " — BTC shorts need A-grade (no systematic short edge)"
        if btc_bias == "BEAR" and cd["side"] == "LONG" and g in ("A", "B", "C"):
            g, why = "X", why + " — BLOCKED: no alt longs while BTC bias is BEAR"
        # A+ = A-grade, trigger confirmed, and the setup-TF indicators agree (2 of 3: WaveTrend, TMO, heatmap)
        aplus = False
        if g == "A" and trig_ok:
            ind = reads[cd["tf"]].get("indicators", {})
            want = "bull" if cd["side"] == "LONG" else "bear"
            score = sum([
                want in str(ind.get("wt", {}).get("cross", "")).lower(),
                want in str(ind.get("tmo", {}).get("state", "")).lower(),
                str(ind.get("heatmap_proxy", {}).get("trend", "")).lower() == want,
            ])
            aplus = score >= 2
            cd["ind_score"] = f"{score}/3"
        cd.update(grade=g, grade_why=why, trigger_ok=bool(trig_ok), aplus=bool(aplus),
                  grade_label=("A+" if aplus else g))
        if cd.get("entry") is not None and cd.get("R"):
            tp2, tp2_label = opposing_liquidity(cd, pool, dp)
            cd.update(tp2=tp2, tp2_label=tp2_label, tp2_R=round(abs(tp2 - cd["entry"]) / cd["R"], 1))
            # which account trades this timeframe?
            acct_name = next((n for n, a in accounts.items() if a["tf"] == cd["tf"]), None)
            if acct_name:
                a = accounts[acct_name]; room = account_room(a, max(ladder.values())); equity = a["equity"]
                requested = ladder.get(cd["grade_label"], ladder.get(g, 0.0))
                if u.get("high_beta"): requested = min(requested, ladder.get("B", 1.0))
                allowed = min(requested, room["max_risk_pct"])
                capped_by = room["cap_reason"] if allowed < requested else None
                if requested <= 0:
                    size_note = f"grade {cd['grade_label']} is not traded on the ladder"
                elif allowed < MIN_RISK_PCT:
                    size_note = f"ACCOUNT CLOSED for new trades — max risk now {room['max_risk_pct']}% < {MIN_RISK_PCT}% minimum ({room['cap_reason']})"
                    allowed = 0.0
                else:
                    size_note = f"risk {allowed}%" + (f" (requested {requested}%, capped by {capped_by})" if capped_by else "")
                cd.update(account=acct_name, account_equity=equity, risk_requested_pct=requested, risk_pct=allowed, size_note=size_note)
            else:
                equity, allowed = args.account, args.risk
                cd.update(account=f"(no account mapped to {cd['tf']}; using --account)", account_equity=equity, risk_pct=allowed,
                          size_note=f"risk {allowed}%")
            risk_usd = equity * (cd["risk_pct"] or 0) / 100
            units = risk_usd / cd["R"]
            cd.update(risk_usd=round(risk_usd, 2), units=units, notional=round(units * cd["entry"], 2),
                      leverage=round(units * cd["entry"] / equity, 2) if equity else None)
    live = [c for c in cands if c["grade"] in ("A", "B", "C") and not c["status"].startswith(("INVALID", "PLAYED", "EXPIRED", "STALE", "FAILED", "FILLED", "HISTORY", "RETEST"))]
    pend = [c for c in cands if c["grade"] == "P" and c["status"].startswith("S4")]
    live.sort(key=lambda c: (GRADE_RANK[c["grade"]], STATUS_RANK(c["status"]), -c["level_w"], TFS.index(c["tf"])))
    pend.sort(key=lambda c: (abs(c["trigger"] - price) / max(c["atr"], 1e-12), -c["level_w"]))
    # verdict
    desk_closed = (args.losses_today >= args.max_losses)
    # a live candidate whose account has no room is not live
    for c in list(live):
        if c.get("size_note", "").startswith("ACCOUNT CLOSED") or (c.get("risk_pct") == 0 and c.get("account")):
            c["status"] = "BLOCKED — " + c["size_note"]; live.remove(c)
    if desk_closed:
        verdict, vwhy = "DESK CLOSED", f"{args.losses_today} losses today (max {args.max_losses})"
    elif live and live[0]["status"].startswith("ACTIVE"):
        verdict, vwhy = live[0]["side"], f"model {live[0]['model']}, grade {live[0]['grade']}, on {live[0]['tf']} at {live[0]['level_label']}"
    elif live:
        verdict, vwhy = "WAIT", f"{live[0]['side']} grade {live[0]['grade']} on {live[0]['tf']}: {live[0]['status']}"
    elif pend:
        p = pend[0]
        verdict, vwhy = "WAIT", (f"{p['side']} sweep of {p['level_label']} on {p['tf']} reclaimed; {p['note']}"
                                 f" ({p['tf']} closes {next_close_syd(p['tf'], frames, now, u['src'])})")
    else:
        reason = []
        dq = [c for c in cands if c["grade"] == "X" and c["status"].startswith(("ACTIVE", "WAIT", "S4"))]
        at_level = any(abs(x["price"] - price) <= 0.5 * a4 and x["w"] >= 3 for x in pool)
        if dq:
            d0 = sorted(dq, key=lambda c: (STATUS_RANK(c["status"]), -c["level_w"]))[0]
            reason.append(f"a {d0['side']} setup exists on {d0['tf']} but is disqualified: {d0['grade_why']}")
        elif not at_level: reason.append("price not at a marked level (S2)")
        else: reason.append("at a level but no sweep/reclaim or break/retest has printed (S3/B2)")
        if regime != bias and bias != "RANGE": reason.append(f"regime {regime} vs bias {bias} conflict")
        verdict, vwhy = "NO TRADE", "; ".join(reason)
    # weekend / session flags — and the hard rules that go with them
    syd_now = now.astimezone(SYD)
    wknd = syd_now.weekday() >= 5 or (syd_now.weekday() == 0 and syd_now.hour < 8)
    flags = []
    if u["bucket"] == "METALS" and wknd:
        flags.append("weekend: no new XAU/XAG positions (index freezes)")
        if verdict in ("LONG", "SHORT"):
            verdict, vwhy = "WAIT", f"weekend rule — {vwhy}; re-check after Monday 8am Sydney"
    if u["src"] == "td":
        ny = now.astimezone(ZoneInfo("America/New_York"))
        rth = ny.weekday() < 5 and (ny.hour, ny.minute) >= (9, 30) and ny.hour < 16
        flags.append("US cash session OPEN" if rth else "US cash session CLOSED — 15m read is stale; plan only")
        if not rth and verdict in ("LONG", "SHORT"):
            verdict, vwhy = "WAIT", (f"market closed — plan only: {vwhy}; next session opens "
                                     f"{next_session_open(now).astimezone(SYD).strftime('%a %d %b %I:%M%p').replace(' 0', ' ')} Sydney")
    if u.get("high_beta") and reads["D"].get("verdict") == "BEAR":
        flags.append("high-beta alt with bearish daily — no longs")
    if btc_bias:
        flags.append(f"BTC bias (D/12H/6H) is {btc_bias}" + (" — alt longs blocked" if btc_bias == "BEAR" else ""))
    # context
    ctx = {}
    if u["src"] == "kf":
        t = kf_ticker(u["sym"])
        if t:
            ctx["kraken"] = dict(mark=t.get("markPrice"), index=t.get("indexPrice"),
                                 funding_8h_pct=round(float(t.get("relativeFundingRate") or 0) * 8 * 100, 4),
                                 funding_pred_8h_pct=round(float(t.get("relativeFundingRatePrediction") or 0) * 8 * 100, 4),
                                 oi_contracts=t.get("openInterest"), vol24h=t.get("vol24h"))
        if u.get("hl"):
            hc = hl_ctx(u["hl"])
            if hc and "mark" in hc:
                ctx["hyperliquid"] = dict(mark=hc["mark"], funding_8h_pct=round(hc["funding_1h"] * 8 * 100, 4), oi=hc["oi"])
        if u["bucket"] == "CRYPTO":
            ctx["dvol"] = dvol()
    f8 = ctx.get("kraken", {}).get("funding_8h_pct")
    if f8 is not None:
        flags.append("funding crowded LONG (>0.03%/8h)" if f8 > 0.03 else "funding crowded SHORT (<-0.01%/8h)" if f8 < -0.01 else "funding neutral")
    # alerts
    alerts = []
    best = live[0] if live else (pend[0] if pend else None)
    if best:
        if best.get("entry"): alerts.append(f"{fmt(best['entry'], dp)} — entry zone touch ({best['side']})")
        if best.get("trigger"): alerts.append(f"{fmt(best['trigger'], dp)} — S4 trigger level ({best['tf']} close)")
        if best.get("stop"): alerts.append(f"{fmt(best['stop'], dp)} — invalidation")
        if best.get("tp1"): alerts.append(f"{fmt(best['tp1'], dp)} — TP1 (+2R)")
        if best.get("tp2"): alerts.append(f"{fmt(best['tp2'], dp)} — TP2 ({best['tp2_label']})")
    for x in above[:2]: alerts.append(f"{fmt(x['price'], dp)} — {x['label']} (above)")
    for x in below[:2]: alerts.append(f"{fmt(x['price'], dp)} — {x['label']} (below)")
    htf_map = sorted([x for x in pool if x["w"] >= 4 and abs(x["price"] - price) / price <= 0.25 and "forming" not in x["label"]],
                     key=lambda x: -x["price"])
    acct_view = {n: dict(tf=a["tf"], equity=a["equity"], **account_room(a, max(ladder.values()))) for n, a in accounts.items()}
    by_tf = {}
    for tf in SETUP_TFS:
        acct = next((n for n, a in accounts.items() if a["tf"] == tf), None)
        lv = [c for c in live if c["tf"] == tf]; pd_ = [c for c in pend if c["tf"] == tf]
        if lv:
            c = lv[0]
            line = (f"{c['side']} {c['model']}-{c.get('grade_label', c['grade'])} @ {short_label(c['level_label'])} {fmt(c['level'], dp)} — {c['status']}"
                    + (f" — {c.get('size_note')}" if c.get("size_note") else ""))
            state = "LIVE" if c["status"].startswith("ACTIVE") else "WAIT"
        elif pd_:
            c = pd_[0]
            line = f"{c['side']} sweep of {short_label(c['level_label'])} {fmt(c['level'], dp)} reclaimed; {c['note']}"
            state = "PENDING"
        else:
            blocked = [c for c in cands if c["tf"] == tf and c["grade"] == "X" and c["status"].startswith(("ACTIVE", "WAIT", "S4", "BLOCKED"))]
            line = (f"setup exists but disqualified: {blocked[0]['grade_why']}" if blocked else "no setup")
            state = "NO TRADE"
        by_tf[tf] = dict(account=acct, state=state, line=line)
    return dict(name=name, tv=u["tv"], bucket=u["bucket"], price=price, dp=dp, now_utc=now.isoformat(), htf_map=htf_map, data_notes=notes,
                accounts=acct_view, ladder=ladder, by_tf=by_tf,
                now_syd=syd_now.strftime("%a %d %b %Y %I:%M%p"), reads=reads, regime=regime, bias=bias, setup_tf_verdict=setup_v,
                alignment=" | ".join(f"{tf} {reads[tf].get('verdict')}" for tf in TFS),
                levels_above=above, levels_below=below, candidates=cands, live=live, pending=pend,
                verdict=verdict, verdict_why=vwhy, flags=flags, context=ctx, alerts=alerts,
                next_closes={tf: next_close_syd(tf, frames, now, u["src"]) for tf in ("4H", "6H", "12H", "D", "W")},
                candles_per_tf={tf: int(len(frames[tf])) for tf in TFS if frames.get(tf) is not None})

# ───────────────────────────────────────────────────────────────────────────────
# REPORT
# ───────────────────────────────────────────────────────────────────────────────
def report(A, args):
    dp = A["dp"]; p = A["price"]; L = []
    w = L.append
    w(f"═══ {A['name']}  ({A['tv']})  {fmt(p, dp)}  |  {A['now_syd']} Sydney  |  mode FULL")
    w("data: " + "; ".join(A["data_notes"]) + " — reads use completed candles; the forming candle is flagged")
    w("")
    w("── TIMEFRAME READS (3M → 15m)")
    for tf in TFS:
        r = A["reads"][tf]
        if r.get("verdict") == "NO READ":
            w(f"{tf:>3}: NO READ — {r.get('note')}"); continue
        st = r["structure"]; c = r["candle"]
        w(f"{tf:>3}: {r['verdict']:<5} | {r['range']['third']} | candle {c['elapsed_pct']}% done, {c['closes_at_syd']}")
        w(f"     prior H/L/C {fmt(r['prev_candle']['high'], dp)} / {fmt(r['prev_candle']['low'], dp)} / {fmt(r['prev_candle']['close'], dp)}"
          f" | swings H {fmt(st.get('last_swing_high'), dp)} L {fmt(st.get('last_swing_low'), dp)}")
        w(f"     state: {c['state']}" + (f" | last event: {st.get('last_event')}" if st.get("last_event") else ""))
        ind = r.get("indicators", {})
        hp = ind.get("heatmap_proxy", {})
        hl = ", ".join(f"{k}:{v['state']}" for k, v in (hp.get("lengths") or {}).items() if v)
        w(f"     ind: RSI {ind.get('rsi14')} | WT {ind.get('wt', {}).get('cross')} | TMO {ind.get('tmo', {}).get('state')} {ind.get('tmo', {}).get('zone')}"
          f" | heat {hp.get('trend')} [{hl}]" + (f" ← {hp['pattern']}" if hp.get("pattern") else "") + f" | vol {ind.get('vol_vs_20')}x")
        if r.get("fvgs"):
            w("     FVG: " + "; ".join(f"{f['kind']} {fmt(f['lo'], dp)}–{fmt(f['hi'], dp)} ({f['status']})" for f in r["fvgs"][:2]))
        if r.get("flip"): w(f"     flip: {r['flip']}")
    w("")
    w("── ALIGNMENT")
    w(A["alignment"])
    w(f"REGIME (3M/M/W) {A['regime']}  |  BIAS (D/12H/6H) {A['bias']}  |  SETUP (4H) {A['setup_tf_verdict']}  |  TRIGGER (15m) {A['reads']['15m'].get('verdict')}")
    w("")
    w("── LEVELS NEAREST PRICE")
    for x in A["levels_above"][::-1]: w(f"  ▲ {fmt(x['price'], dp):>14}  {x['label']}")
    w(f"  ● {fmt(p, dp):>14}  PRICE")
    for x in A["levels_below"]: w(f"  ▼ {fmt(x['price'], dp):>14}  {x['label']}")
    w("")
    w("── HTF MAP (W / M / 3M levels within 25%)")
    for x in A["htf_map"]:
        d = 100 * (x["price"] - p) / p
        w(f"  {fmt(x['price'], dp):>14}  {d:+6.1f}%  {x['label']}")
    if A.get("by_tf"):
        w("")
        w("── BY TIMEFRAME / ACCOUNT")
        for tf, b in A["by_tf"].items():
            w(f"  {tf:>3} ({b['account'] or 'no account'}): {b['state']:<8} {b['line']}")
    w("")
    w(f"── VERDICT: {A['verdict']}  —  {short_label(A['verdict_why'], 3)}")
    for f in A["flags"]: w(f"   flag: {f}")
    def plan(c):
        age_h = c.get("age_candles", 0) * {"15m": 0.25, "4H": 4, "6H": 6, "12H": 12, "D": 24, "W": 168}.get(c["tf"], 24)
        age = f"{age_h / 24:.1f} days" if age_h >= 48 else f"{age_h:.0f} h"
        w(f"   Model {c['model']} {c['side']} on {c['tf']} | grade {c.get('grade_label', c['grade'])} ({c['grade_why']}"
          + (f"; indicators {c['ind_score']}" if c.get("ind_score") else "") + f") | status {c['status']} | setup age {age}")
        if c.get("c_regime"): w(f"   hierarchy for a {c['tf']} setup: regime {c['c_regime']} | bias {c['c_bias']}")
        w(f"   level: {short_label(c['level_label'], 3)} {fmt(c['level'], dp)}" + (f" | sweep wick {fmt(c['sweep_wick'], dp)} ({c['sweep_time'][:16]}Z)" if c.get("sweep_wick") else ""))
        if c.get("zone"):
            w(f"   entry zone: {fmt(c['zone']['lo'], dp)}–{fmt(c['zone']['hi'], dp)} ({c['zone']['type']}) → limit {fmt(c['entry'], dp)}")
        elif c.get("entry") is not None:
            w(f"   entry: limit at {fmt(c['entry'], dp)}" + (" (retest confirmed)" if c.get("retested") else " (awaiting retest)"))
        if c.get("trigger"): w(f"   S4 trigger: {c['note']}")
        if c.get("stop") is not None:
            w(f"   stop: {fmt(c['stop'], dp)}" + (f"  (R = {fmt(c['R'], dp)}, {100*c['R']/c['entry']:.2f}%)" if c.get("R") else ""))
        if c.get("tp1"):
            w(f"   TP1 {fmt(c['tp1'], dp)} (+2R, 50% off, stop → BE) | TP2 {fmt(c['tp2'], dp)} (+{c['tp2_R']}R, {c['tp2_label']})")
            w(f"   account: {c.get('account')} (${c.get('account_equity') or 0:,.0f}) — {c.get('size_note')}")
            if c.get("risk_pct"):
                w(f"   size: ${c['risk_usd']:,.2f} risk → {c['units']:,.4f} units, notional ${c['notional']:,.0f}, {c['leverage']}x")
        w(f"   15m trigger: {'confirmed' if c.get('trigger_ok') else 'not confirmed — wait for a 15m structure break in direction'}")
    def kill(c):
        w("── KILL SWITCHES (cancel before entry if any prints)")
        if c.get("stop") is not None:
            w(f"   • price trades through {fmt(c['stop'], dp)} before filling (idea already wrong)")
        seen_f = set()
        for tf in (c["tf"], "D", "W"):
            f = A["reads"].get(tf, {}).get("flip")
            if f and f not in seen_f:
                seen_f.add(f); w(f"   • {f}")
        for fl in A["flags"]:
            if "crowded" in fl or "weekend" in fl or "CLOSED" in fl: w(f"   • {fl}")
    if A["live"]:
        w("── PLAN (best candidate)"); plan(A["live"][0]); kill(A["live"][0])
        if len(A["live"]) > 1:
            w("   other live candidates: " + "; ".join(f"{c['side']} model {c['model']} grade {c['grade']} {c['tf']} @ {c['level_label']} [{c['status']}]" for c in A["live"][1:4]))
    elif A["pending"]:
        w("── PENDING (S4 not printed yet)"); plan(A["pending"][0]); kill(A["pending"][0])
    others = [c for c in A["candidates"] if c not in A["live"] and c not in A["pending"]]
    if others:
        w("── DISQUALIFIED / HISTORY")
        for c in others[:6]:
            w(f"   {c['side']} {c['model']} {c['tf']} @ {short_label(c['level_label'])} {fmt(c['level'], dp)} — {c['status']} — grade {c['grade']}: {c['grade_why']}")
    if A.get("accounts"):
        w("")
        w("── ACCOUNTS (one per setup timeframe; figures as given with --acct)")
        for n, a in A["accounts"].items():
            w(f"   {a['tf']:>3} → {n:<10} ${a['equity']:>12,.0f} | daily room {a['daily_room_pct']}% | DD room {a['dd_room_pct']}% | "
              f"to target {a['to_target_pct']}% | max risk now {a['max_risk_pct']}% ({a['cap_reason']}) | {'OPEN' if a['open'] else 'CLOSED <1%'}")
        w(f"   ladder: " + ", ".join(f"{k} {v}%" for k, v in A["ladder"].items()) + f" | minimum trade {MIN_RISK_PCT}%")
    w("")
    w("── CONTEXT")
    k = A["context"].get("kraken")
    if k: w(f"   Kraken perp: mark {fmt(k['mark'], dp)} | funding {k['funding_8h_pct']:+.4f}%/8h (pred {k['funding_pred_8h_pct']:+.4f}%) | OI {float(k['oi_contracts']):,.0f} {A['name']}")
    h = A["context"].get("hyperliquid")
    if h: w(f"   Hyperliquid: mark {fmt(h['mark'], dp)} | funding {h['funding_8h_pct']:+.4f}%/8h | OI {h['oi']:,.0f}")
    d = A["context"].get("dvol")
    if d and "dvol" in d: w(f"   DVOL {d['dvol']} ({d['chg_1d']:+} 1d, {d['chg_7d']:+} 7d, rank {d['pct_30d']}/100 of last 30d) → inverted read: {d['read']}")
    w(f"   next closes (Sydney): " + ", ".join(f"{tf} {t}" for tf, t in A["next_closes"].items()))
    w("")
    w("── ALERTS TO SET")
    for a_ in A["alerts"]: w(f"   • {a_}")
    w("")
    w("Analysis, not advice — your call, your risk.")
    return "\n".join(L)

def short_label(lbl, n=2):
    parts = lbl.split(" / ")
    return " / ".join(parts[:n]) + (f" +{len(parts) - n}" if len(parts) > n else "")

def scan_line(A):
    dp = A["dp"]
    best = A["live"][0] if A["live"] else (A["pending"][0] if A["pending"] else None)
    if best:
        rpct = f" R {100 * best['R'] / best['entry']:.2f}%" if best.get("R") else ""
        trg = " 15m✓" if best.get("trigger_ok") else ""
        acct = f" → {best['account']} {best['risk_pct']}%" if best.get("account") and best.get("risk_pct") else ""
        tail = (f"{best['side']} {best['model']}-{best.get('grade_label', best['grade'])} {best['tf']} @ {short_label(best['level_label'])} {fmt(best['level'], dp)}"
                f"{rpct}{trg}{acct} [{best['status']}]")
    else:
        tail = A["verdict_why"]
    return f"{A['name']:<5} {fmt(A['price'], dp):>14} | R {A['regime']:<5} B {A['bias']:<5} 4H {str(A['setup_tf_verdict']):<5} | {A['verdict']:<9} | {tail}"


# ───────────────────────────────────────────────────────────────────────────────
# JOURNAL — signal tracking, open-trade monitoring, win rate, post-mortems
# Stored as journal.json in a PRIVATE GitHub repo that the session attaches with add_repo (push access) and
# clones; pass the clone with --journal-dir. Plain git commit/push, no tokens. Without it: local file only.
# ───────────────────────────────────────────────────────────────────────────────
import base64

JOURNAL_LOCAL = os.path.join(HERE, "desk_journal.json")
EMPTY_JOURNAL = {"version": 1, "signals": [], "trades": [], "notes": []}

class Journal:
    """journal.json kept in a PRIVATE GitHub repo that the session has attached (add_repo with push access),
    passed in as --journal-dir <path of the clone>. Plain git commit/push inside that clone; the session's own
    GitHub credentials do the rest. No tokens anywhere. Without --journal-dir it falls back to a local file."""
    def __init__(self, repo_dir=None):
        self.dir, self.error = repo_dir, None
        self.where = "github" if (repo_dir and os.path.isdir(os.path.join(repo_dir, ".git"))) else "local"
        if repo_dir and self.where == "local":
            self.error = f"{repo_dir} is not a git clone"
        self.path = os.path.join(self.dir, "journal.json") if self.where == "github" else JOURNAL_LOCAL
        try:
            self.data = self._load()
        except Exception as e:                             # never crash a run over the journal
            self.error = str(e)[:120]; self.where = "local"; self.path = JOURNAL_LOCAL
            self.data = json.load(open(JOURNAL_LOCAL)) if os.path.exists(JOURNAL_LOCAL) else dict(EMPTY_JOURNAL)

    def _git(self, *args, check=True):
        import subprocess
        r = subprocess.run(["git", "-C", self.dir, *args], capture_output=True, text=True, timeout=90,
                           env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})
        if check and r.returncode != 0:
            raise RuntimeError((r.stderr or r.stdout).strip()[:160])
        return r

    def _load(self):
        if self.where == "github":
            self._git("pull", "-q", "--ff-only", check=False)
            self._git("config", "user.name", "trade-desk"); self._git("config", "user.email", "desk@local")
        if os.path.exists(self.path):
            return json.load(open(self.path))
        return dict(EMPTY_JOURNAL)

    def save(self, msg="desk journal update"):
        txt = json.dumps(to_jsonable(self.data), indent=1)
        open(self.path, "w").write(txt)
        if self.where != "github":
            return
        try:
            self._git("add", "journal.json")
            if self._git("diff", "--cached", "--quiet", check=False).returncode == 0:
                return                                     # nothing changed
            self._git("commit", "-q", "-m", msg)
            if self._git("push", "-q", check=False).returncode != 0:
                self._git("pull", "-q", "--rebase"); self._git("push", "-q")
        except Exception as e:
            self.error = f"push failed: {str(e)[:100]}"

def signal_id(c, name):
    return f"{name}|{c['tf']}|{c['model']}|{c['side']}|{c.get('sweep_time') or c.get('break_time') or ''}|{round(c['level'], 10)}"

def record_signals(J, A, now):
    """every LONG/SHORT verdict (price in zone / retesting now) becomes a tracked signal — once"""
    new = []
    if A["verdict"] not in ("LONG", "SHORT") or not A["live"]:
        return new
    c = A["live"][0]
    sid = signal_id(c, A["name"])
    if any(s["id"] == sid for s in J.data["signals"]):
        return new
    r = A["reads"].get(c["tf"], {})
    sig = dict(id=sid, created_utc=now.isoformat(), name=A["name"], tf=c["tf"], model=c["model"], side=c["side"],
               grade=c["grade"], grade_label=c.get("grade_label", c["grade"]), account=c.get("account"), risk_pct=c.get("risk_pct"),
               level=c["level"], level_label=short_label(c["level_label"], 2), entry=c["entry"], stop=c["stop"], tp1=c["tp1"],
               tp2=c.get("tp2"), R=c["R"], status="open", filled=False, fill_utc=None, outcome="open", result_R=None,
               mfe_R=0.0, mae_R=0.0, closed_utc=None,
               features=dict(regime=c.get("c_regime", A["regime"]), bias=c.get("c_bias", A["bias"]), trigger_ok=c.get("trigger_ok"),
                             ind_score=c.get("ind_score"), setup_age_candles=c.get("age_candles"), level_w=c.get("level_w"),
                             flags=A.get("flags", []), session=A["now_syd"][-7:], weekday=now.astimezone(SYD).strftime("%a"),
                             setup_tf_verdict=A.get("setup_tf_verdict"), heat=(r.get("indicators", {}).get("heatmap_proxy") or {}).get("trend"),
                             funding_8h=(A.get("context", {}).get("kraken") or {}).get("funding_8h_pct")))
    J.data["signals"].append(sig); new.append(sig)
    return new

def _walk(sig, df, tf_seconds):
    """replay candles since the signal was issued: fill, MFE/MAE, stop / TP1 / TP2 / time stop"""
    created = pd.Timestamp(sig["created_utc"])
    cand = df[df.index > created]
    if not len(cand):
        return
    long = sig["side"] == "LONG"
    e, st, tp1, tp2, R = sig["entry"], sig["stop"], sig["tp1"], sig.get("tp2") or sig["tp1"], sig["R"]
    be_armed = sig.get("tp1_hit", False)
    max_unfilled = 8 * tf_seconds            # cancel a resting limit after 8 setup-TF candles
    max_open = 12 * tf_seconds               # time stop: 12 setup-TF candles without TP1
    for ts, row in cand.iterrows():
        hi, lo, close = float(row.high), float(row.low), float(row.close)
        if not sig["filled"]:
            if (long and lo <= e) or (not long and hi >= e):
                sig["filled"] = True; sig["fill_utc"] = ts.isoformat()
            elif (long and hi >= tp1) or (not long and lo <= tp1):
                sig.update(status="closed", outcome="MISSED (ran to TP1 without filling)", closed_utc=ts.isoformat()); return
            elif (long and lo <= st) or (not long and hi >= st):
                sig.update(status="closed", outcome="CANCELLED (invalidated before fill)", closed_utc=ts.isoformat()); return
            elif (ts - created).total_seconds() > max_unfilled:
                sig.update(status="closed", outcome="CANCELLED (unfilled time stop)", closed_utc=ts.isoformat()); return
            else:
                continue
        # filled from here on
        fav = (hi - e) / R if long else (e - lo) / R
        adv = (e - lo) / R if long else (hi - e) / R
        sig["mfe_R"] = round(max(sig["mfe_R"], fav), 2); sig["mae_R"] = round(max(sig["mae_R"], adv), 2)
        stop_hit = (lo <= st) if long else (hi >= st)
        be_hit = ((lo <= e) if long else (hi >= e)) if be_armed else False
        tp1_hit = (hi >= tp1) if long else (lo <= tp1)
        tp2_hit = (hi >= tp2) if long else (lo <= tp2)
        if stop_hit and not be_armed:                       # conservative: stop before targets in the same candle
            sig.update(status="closed", outcome="STOP", result_R=-1.0, closed_utc=ts.isoformat()); return
        if be_armed and be_hit and not tp2_hit:
            sig.update(status="closed", outcome="TP1 then breakeven", result_R=1.0, closed_utc=ts.isoformat()); return
        if tp2_hit:
            tp2_R = abs(tp2 - e) / R
            sig.update(status="closed", outcome="TP2", result_R=round(0.5 * 2 + 0.5 * tp2_R, 2), closed_utc=ts.isoformat()); return
        if tp1_hit and not be_armed:
            be_armed = True; sig["tp1_hit"] = True; sig["tp1_utc"] = ts.isoformat()
        if (ts - pd.Timestamp(sig["fill_utc"])).total_seconds() > max_open and not be_armed:
            res = (close - e) / R if long else (e - close) / R
            sig.update(status="closed", outcome="TIME STOP", result_R=round(res, 2), closed_utc=ts.isoformat()); return
    # still open: unrealised
    last = float(cand.close.iloc[-1])
    sig["last_price"] = last
    sig["unrealised_R"] = round(((last - e) / R if long else (e - last) / R), 2) if sig["filled"] else None
    sig["be_armed"] = be_armed

def update_signals(J, frames_by_name, now):
    for sig in J.data["signals"]:
        if sig["status"] != "open" or sig["name"] not in frames_by_name:
            continue
        fr = frames_by_name[sig["name"]]
        created = pd.Timestamp(sig["created_utc"])
        df = fr.get("15m") if (fr.get("15m") is not None and len(fr["15m"]) and fr["15m"].index[0] <= created) else fr.get("4H")
        if df is None: continue
        _walk(sig, df, TF_SECONDS.get(sig["tf"], 86400))

def monitor_lines(J, dp_by_name):
    out = []
    for sig in J.data["signals"]:
        if sig["status"] != "open": continue
        dp = dp_by_name.get(sig["name"], 2)
        if not sig["filled"]:
            out.append(f"   {sig['name']} {sig['side']} {sig['tf']} ({sig['account']}): limit {fmt(sig['entry'], dp)} resting, stop {fmt(sig['stop'], dp)} — not filled")
            continue
        ur = sig.get("unrealised_R")
        act = ("TP1 hit → stop is at breakeven; let TP2 work" if sig.get("tp1_hit") else
               "beyond +1R → consider stop to breakeven" if (ur or 0) >= 1 else
               "near the stop — nothing to do but let the stop decide" if (ur or 0) <= -0.7 else "hold; plan unchanged")
        out.append(f"   {sig['name']} {sig['side']} {sig['tf']} ({sig['account']}, {sig['risk_pct']}%): filled {sig['fill_utc'][:16]}Z | "
                   f"now {ur:+.2f}R | MFE +{sig['mfe_R']}R MAE -{sig['mae_R']}R | stop {fmt(sig['stop'], dp)} TP1 {fmt(sig['tp1'], dp)} TP2 {fmt(sig['tp2'], dp)} → {act}")
    return out

def stats(J):
    closed = [s for s in J.data["signals"] if s["status"] == "closed" and s["result_R"] is not None]
    def agg(rows):
        if not rows: return None
        wins = [r for r in rows if r["result_R"] > 0]
        return dict(n=len(rows), win_pct=round(100 * len(wins) / len(rows)), avg_R=round(sum(r["result_R"] for r in rows) / len(rows), 2),
                    total_R=round(sum(r["result_R"] for r in rows), 1))
    by = lambda key: {k: agg([r for r in closed if (r.get(key) if key in r else r["features"].get(key)) == k])
                      for k in sorted({(r.get(key) if key in r else r["features"].get(key)) for r in closed}, key=str)}
    return dict(overall=agg(closed), by_grade=by("grade_label"), by_tf=by("tf"), by_model=by("model"), by_name=by("name"),
                by_trigger=by("trigger_ok"), by_regime=by("regime"),
                missed=sum(1 for s in J.data["signals"] if s["outcome"].startswith("MISSED")),
                cancelled=sum(1 for s in J.data["signals"] if s["outcome"].startswith("CANCELLED")),
                open=sum(1 for s in J.data["signals"] if s["status"] == "open"))

def postmortem(sig):
    """why did this one lose? name the rule-level facts that were present at signal time"""
    f = sig["features"]; issues = []
    if sig["grade_label"] in ("B", "C"): issues.append(f"grade {sig['grade_label']} (not A)")
    if not f.get("trigger_ok"): issues.append("trigger not confirmed at signal time")
    if f.get("regime") == "RANGE": issues.append("ranging regime")
    if f.get("bias") not in ("BULL", "BEAR"): issues.append("neutral bias")
    if f.get("ind_score") and f["ind_score"].startswith(("0", "1")): issues.append(f"indicators {f['ind_score']} against")
    if any("crowded" in x for x in f.get("flags", [])): issues.append("funding crowded")
    if any("BTC bias" in x and "BEAR" in x for x in f.get("flags", [])) and sig["side"] == "LONG": issues.append("BTC bias bearish")
    if (f.get("setup_age_candles") or 0) > 6: issues.append(f"stale setup ({f['setup_age_candles']} candles old)")
    if (f.get("level_w") or 0) < 4: issues.append("minor level (weight < 4)")
    if sig["mfe_R"] >= 1.0: issues.append(f"was +{sig['mfe_R']}R in profit before reversing — management, not entry")
    if sig["outcome"] == "TIME STOP": issues.append("went nowhere — no displacement follow-through")
    mode = ("management: stop never moved to BE after +1R" if sig["mfe_R"] >= 1.0 else
            "entry quality: " + ", ".join(issues[:3]) if issues else "clean A-grade loss — part of the expectancy")
    return mode

def lessons(J):
    """aggregate: which features separate winners from losers (needs n ≥ 8 per side to say anything)"""
    closed = [s for s in J.data["signals"] if s["status"] == "closed" and s["result_R"] is not None]
    out = []
    def split(label, pred):
        a = [s for s in closed if pred(s)]; b = [s for s in closed if not pred(s)]
        if len(a) >= 8 and len(b) >= 8:
            wa = 100 * sum(s["result_R"] > 0 for s in a) / len(a); wb = 100 * sum(s["result_R"] > 0 for s in b) / len(b)
            if abs(wa - wb) >= 15:
                out.append(f"{label}: {wa:.0f}% win (n={len(a)}) vs {wb:.0f}% without (n={len(b)}) → "
                           + ("keep requiring it" if wa > wb else "it is hurting — review the rule"))
    split("trigger confirmed", lambda s: bool(s["features"].get("trigger_ok")))
    split("A/A+ grade", lambda s: s["grade_label"] in ("A", "A+"))
    split("Model A (sweep)", lambda s: s["model"] == "A")
    split("regime aligned (not RANGE)", lambda s: s["features"].get("regime") != "RANGE")
    split("weekday Mon–Fri", lambda s: s["features"].get("weekday") not in ("Sat", "Sun"))
    for tf in ("W", "D", "12H", "6H", "4H"):
        split(f"{tf} setups", lambda s, tf=tf: s["tf"] == tf)
    if len(closed) < 16:
        out.append(f"only {len(closed)} closed signals — lessons below 16 are noise; keep taking the rules as written")
    return out

def journal_report(J, dp_by_name):
    L = []
    st = stats(J); o = st["overall"]
    L.append("── OPEN TRADES (signals the engine issued; the engine fills and exits them on the candles)")
    L += monitor_lines(J, dp_by_name) or ["   none open"]
    L.append("── SIGNAL TRACK RECORD")
    if o:
        L.append(f"   closed {o['n']} | win {o['win_pct']}% | avg {o['avg_R']:+.2f}R | total {o['total_R']:+.1f}R | missed {st['missed']} | cancelled {st['cancelled']} | open {st['open']}")
        for k, lab in (("by_grade", "grade"), ("by_tf", "tf"), ("by_model", "model"), ("by_trigger", "trigger ok")):
            L.append(f"   by {lab}: " + "; ".join(f"{kk}: {v['win_pct']}% / {v['avg_R']:+.2f}R (n={v['n']})" for kk, v in st[k].items() if v))
    else:
        L.append(f"   no closed signals yet (open {st['open']}, missed {st['missed']}, cancelled {st['cancelled']})")
    losers = [s for s in J.data["signals"] if s["status"] == "closed" and (s["result_R"] or 0) < 0]
    if losers:
        L.append("── LAST LOSERS — what went wrong")
        for s in losers[-3:]:
            s["postmortem"] = postmortem(s)
            L.append(f"   {s['name']} {s['side']} {s['tf']} {s['grade_label']} {s['closed_utc'][:10]}: {s['outcome']} {s['result_R']:+.1f}R (MFE +{s['mfe_R']}R) → {s['postmortem']}")
    les = lessons(J)
    if les:
        L.append("── LESSONS"); L += [f"   • {x}" for x in les]
    return L

def manual_log(J, args, now):
    """LOG name side entry= stop= size= account= [signal=ID]   /   CLOSE trade_id exit= [pct=100]"""
    kv = dict(x.split("=", 1) for x in args.names[3:] if "=" in x) if args.names[0].upper() == "LOG" else dict(x.split("=", 1) for x in args.names[2:] if "=" in x)
    if args.names[0].upper() == "LOG":
        name, side = args.names[1].upper(), args.names[2].upper()
        t = dict(id=f"T{len(J.data['trades']) + 1:03d}", name=name, side=side, entry=float(kv["entry"]), stop=float(kv["stop"]),
                 size=float(kv.get("size", 0)), account=kv.get("account"), signal=kv.get("signal"), opened_utc=now.isoformat(),
                 status="open", exits=[], note=kv.get("note", ""))
        t["R"] = abs(t["entry"] - t["stop"])
        J.data["trades"].append(t); return f"logged {t['id']}: {name} {side} entry {t['entry']} stop {t['stop']} size {t['size']} ({t['account']})"
    tid = args.names[1].upper()
    t = next((x for x in J.data["trades"] if x["id"] == tid), None)
    if not t: return f"no trade {tid}"
    px, pct = float(kv["exit"]), float(kv.get("pct", 100))
    t["exits"].append(dict(price=px, pct=pct, utc=now.isoformat()))
    done = sum(e["pct"] for e in t["exits"]) >= 99.9
    if done:
        rr = sum(((e["price"] - t["entry"]) if t["side"] == "LONG" else (t["entry"] - e["price"])) / t["R"] * e["pct"] / 100 for e in t["exits"])
        t.update(status="closed", result_R=round(rr, 2), closed_utc=now.isoformat())
        return f"closed {tid}: {t['result_R']:+.2f}R"
    return f"partial exit on {tid}: {pct}% at {px}"

# ───────────────────────────────────────────────────────────────────────────────
# MAIN
# ───────────────────────────────────────────────────────────────────────────────
def to_jsonable(o):
    if isinstance(o, dict): return {k: to_jsonable(v) for k, v in o.items() if k not in ("ph", "pl")}
    if isinstance(o, (list, tuple)): return [to_jsonable(x) for x in o]
    if isinstance(o, (np.floating, np.integer)): return o.item()
    if isinstance(o, (pd.Timestamp, dt.datetime)): return o.isoformat()
    if isinstance(o, float) and math.isnan(o): return None
    return o

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("names", nargs="+")
    ap.add_argument("--account", type=float, default=100000)
    ap.add_argument("--risk", type=float, default=0.5, help="risk %% per trade")
    ap.add_argument("--daily-limit", type=float, default=3.0, help="daily loss limit %%")
    ap.add_argument("--max-losses", type=int, default=2)
    ap.add_argument("--losses-today", type=int, default=0)
    ap.add_argument("--pnl-today", type=float, default=0.0)
    ap.add_argument("--acct", action="append", help="NAME:TF:EQUITY:DAILY_FLOOR:DD_FLOOR[:TARGET] (repeat per account)")
    ap.add_argument("--ladder", help="risk %% by grade, e.g. A+=2.5,A=1.5,B=1,C=0")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--journal-dir", help="path of the attached clone of the PRIVATE journal repo (add_repo with push access, then git clone)")
    ap.add_argument("--no-journal", action="store_true")
    args = ap.parse_args()
    names = [n.upper() for n in args.names]
    now = dt.datetime.now(UTC)
    J = None if args.no_journal else Journal(args.journal_dir)
    if names[0] in ("LOG", "CLOSE"):
        print(manual_log(J, args, now)); J.save(f"desk {names[0].lower()}"); return
    if names[0] == "STATS":
        dp_by = {n: u["dp"] for n, u in UNIVERSE.items()}
        print("\n".join(journal_report(J, dp_by))); J.save("desk stats"); return
    if names[0] == "SCAN":
        sel = names[1].lower() if len(names) > 1 else "all"
        todo = [n for n, u in UNIVERSE.items() if sel == "all" or BUCKET_WORDS[u["bucket"]] == sel]
        if sel != "all" and not todo:
            todo = [n for n in names[1:] if n in UNIVERSE]
        lines = []; results = {}; frames_by = {}
        for n in todo:
            try:
                fr = build_frames(n, light=True); frames_by[n] = fr
                A = analyse(n, fr, args); results[n] = A; lines.append((A, scan_line(A)))
            except Exception as e:
                lines.append((None, f"{n:<5} ERROR {str(e)[:90]}"))
        rank = lambda x: (9, 9) if x[0] is None else (
            0 if x[0]["verdict"] in ("LONG", "SHORT") else 1 if x[0]["verdict"] == "WAIT" else 2,
            GRADE_RANK[x[0]["live"][0]["grade"]] if x[0]["live"] else 5)
        lines.sort(key=rank)
        print(f"═══ SCAN {sel}  {dt.datetime.now(SYD).strftime('%a %d %b %Y %I:%M%p')} Sydney  (ranked: live > wait > no trade)")
        for _, ln in lines: print(ln)
        picks = {}
        for A, _ in lines:
            if A and A["verdict"] in ("LONG", "SHORT", "WAIT") and A["live"] and A["bucket"] not in picks:
                picks[A["bucket"]] = A
        if picks:
            print("── one live idea per bucket (max): " + "; ".join(f"{b}: {A['name']} {A['live'][0]['side']} {A['live'][0]['grade']}" for b, A in picks.items()))
        if J is not None:
            try:
                update_signals(J, frames_by, now)
                new_sigs = [sg for A in results.values() for sg in record_signals(J, A, now)]
                print("\n".join(journal_report(J, {n: UNIVERSE[n]["dp"] for n in UNIVERSE})))
                if new_sigs: print("   new signals tracked: " + ", ".join(f"{sg['name']} {sg['side']} {sg['tf']}" for sg in new_sigs))
                J.save(f"desk scan {sel} {now.strftime('%Y-%m-%d %H:%M')}Z")
                print(f"   journal: {J.where}" + (f" ({J.dir})" if J.where == "github" else " (local file — not shared between runs"
                      + (f"; {J.error}" if J.error else "") + ")") + (f" — WARNING {J.error}" if (J.where == "github" and J.error) else ""))
            except Exception as e:
                print(f"   journal error: {str(e)[:120]}")
        print("Analysis, not advice — your call, your risk.")
        with open(os.path.join(OUT_DIR, "scan.json"), "w") as f:
            json.dump(to_jsonable(results), f)
        return
    for n in names:
        n = ALIASES.get(n, n)
        if n not in UNIVERSE:
            print(f"unknown name {n}; known: {', '.join(UNIVERSE)}"); continue
        fr = build_frames(n)
        A = analyse(n, fr, args)
        with open(os.path.join(OUT_DIR, f"{n}.json"), "w") as f:
            json.dump(to_jsonable(A), f, indent=1)
        if args.json:
            print(json.dumps(to_jsonable(A), indent=1))
        else:
            print(report(A, args))
        if J is not None:
            try:
                update_signals(J, {n: fr}, now)
                new_sigs = record_signals(J, A, now)
                mine = [sg for sg in J.data["signals"] if sg["name"] == n and sg["status"] == "open"]
                if mine or new_sigs:
                    print("── JOURNAL for " + n); print("\n".join(monitor_lines(J, {n: UNIVERSE[n]["dp"]})))
                    if new_sigs: print("   new signal tracked: " + new_sigs[0]["id"])
                J.save(f"desk {n} {now.strftime('%Y-%m-%d %H:%M')}Z")
            except Exception as e:
                print(f"   journal error: {str(e)[:120]}")
        print()

if __name__ == "__main__":
    main()
