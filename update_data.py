#!/usr/bin/env python3
"""Incremental data updater for 汪汪队ETF跟踪器 (Fixed Edition).

Zero external dependencies (Python 3 stdlib only).
Data sources:
  - Official SSE daily ETF shares: query.sse.com.cn (COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L)
  - Official SZSE daily ETF shares: www.szse.cn (CATALOGID=scsj_fund_jjgm)
  - Daily K-line (exact amount): EastMoney push2his.eastmoney.com (fallback: Sina)
  - 5-min intraday profile: Sina quotes.sina.cn
  - Live quotes: Tencent qt.gtimg.cn
"""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import json
import pathlib
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

from etf_config import CORE_CODES, DATA_SOURCE, ETFS, HUIJIN_BASIS, SH_CODES, SZ_CODES

BASE_DIR = pathlib.Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
SHARES_CACHE_PATH = DATA_DIR / "shares_history.json"
SNAPSHOT_JSON_PATH = DATA_DIR / "snapshot.json"
SNAPSHOT_JS_PATH = DATA_DIR / "snapshot.js"

BJ_TZ = dt.timezone(dt.timedelta(hours=8))
SSL_CTX = ssl.create_default_context()

# Standard 48 five-minute slots in an A-share trading day
SLOTS_5M: list[str] = []
for _h in (9, 10, 11):
    for _m in range(0, 60, 5):
        _t = _h * 60 + _m
        if 9 * 60 + 35 <= _t <= 11 * 60 + 30:
            SLOTS_5M.append(f"{_h:02d}:{_m:02d}")
for _h in (13, 14, 15):
    for _m in range(0, 60, 5):
        _t = _h * 60 + _m
        if 13 * 60 + 5 <= _t <= 15 * 60:
            SLOTS_5M.append(f"{_h:02d}:{_m:02d}")

TAIL_SLOTS = {"14:35", "14:40", "14:45", "14:50", "14:55", "15:00"}


def bj_now() -> dt.datetime:
    return dt.datetime.now(BJ_TZ)


def http_get(
    url: str,
    *,
    referer: str | None = None,
    encoding: str = "utf-8",
    timeout: float = 20.0,
    retries: int = 4,
    backoff: float = 1.5,
) -> str:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }
    if referer:
        headers["Referer"] = referer
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                raw = resp.read()
            return raw.decode(encoding, errors="ignore")
        except Exception as exc:
            last_err = exc
            if attempt < retries - 1:
                time.sleep(backoff * (attempt + 1))
    raise RuntimeError(f"HTTP GET failed for {url}: {last_err}")


# ---------------------------------------------------------------------------
# 1. Live quotes (Tencent qt.gtimg.cn)
# ---------------------------------------------------------------------------
def fetch_tencent_quotes() -> dict[str, dict[str, Any]]:
    tcodes = ",".join(e.tcode for e in ETFS)
    url = f"https://qt.gtimg.cn/q={tcodes}&r={int(time.time() * 1000)}"
    text = http_get(url, encoding="gbk", timeout=12.0)
    out: dict[str, dict[str, Any]] = {}

    def num(arr: list[str], idx: int) -> float:
        if idx >= len(arr) or not arr[idx]:
            return 0.0
        try:
            return float(arr[idx])
        except ValueError:
            return 0.0

    for line in text.strip().splitlines():
        if '="' not in line:
            continue
        body = line.split('="', 1)[1].rstrip('"; ')
        parts = body.split("~")
        if len(parts) < 46:
            continue
        code = parts[2].strip()
        ts = parts[30].strip() if len(parts) > 30 else ""
        shares = num(parts, 72)
        amt_wan = num(parts, 37)
        out[code] = {
            "code": code,
            "price": num(parts, 3),
            "prev_close": num(parts, 4),
            "volume_lots": num(parts, 6),
            "outer_lots": num(parts, 7),
            "inner_lots": num(parts, 8),
            "pct": num(parts, 32),
            "amount_wan": amt_wan,
            "amount_yi": round(amt_wan / 1e4, 4),
            "turnover": num(parts, 38),
            "mktcap_yi": num(parts, 45),
            "shares": shares,
            "shares_yi": round(shares / 1e8, 2) if shares else 0.0,
            "ts": ts,
            "date": ts[:8] if len(ts) >= 8 else "",
        }
    return out


# ---------------------------------------------------------------------------
# 2. Daily K-lines (EastMoney primary, Sina fallback)
# ---------------------------------------------------------------------------
def fetch_daily_kline(etf) -> list[dict[str, Any]]:
    # Primary: EastMoney (exact official daily turnover amount)
    em_url = (
        "https://push2his.eastmoney.com/api/qt/stock/kline/get?"
        f"secid={etf.em_secid}&fields1=f1,f2,f3,f4,f5,f6"
        "&fields2=f51,f52,f53,f54,f55,f56,f57&klt=101&fqt=0&lmt=50&end=20500101"
    )
    try:
        payload = json.loads(http_get(em_url, referer="https://quote.eastmoney.com/", timeout=12.0))
        klines = (payload.get("data") or {}).get("klines") or []
        rows: list[dict[str, Any]] = []
        for line in klines:
            p = line.split(",")
            if len(p) < 7:
                continue
            rows.append(
                {
                    "date": p[0],
                    "open": float(p[1]),
                    "close": float(p[2]),
                    "high": float(p[3]),
                    "low": float(p[4]),
                    "volume_lots": float(p[5]),
                    "amount_yi": round(float(p[6]) / 1e8, 4),
                }
            )
        if rows:
            return rows
    except Exception:
        pass

    # Fallback 2: Tencent daily K-line (friendly to overseas GitHub Actions IPs)
    tx_url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={etf.tcode},day,,,50,qfq"
    try:
        sina_url = (
            "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData?"
            f"symbol={etf.tcode}&scale=240&ma=no&datalen=50"
        )
        payload = json.loads(http_get(sina_url, referer="https://finance.sina.com.cn/", timeout=18.0))
        rows = []
        for item in payload or []:
            o = float(item["open"])
            h = float(item["high"])
            lo = float(item["low"])
            c = float(item["close"])
            vol_shares = float(item["volume"])
            avg_p = (o + h + lo + c) / 4.0
            rows.append(
                {
                    "date": item["day"][:10],
                    "open": o,
                    "close": c,
                    "high": h,
                    "low": lo,
                    "volume_lots": round(vol_shares / 100.0, 1),
                    "amount_yi": round(vol_shares * avg_p / 1e8, 4),
                }
            )
        if rows:
            return rows
    except Exception:
        pass

    payload = json.loads(http_get(tx_url, timeout=18.0))
    day_list = ((payload.get("data") or {}).get(etf.tcode) or {})
    raw_days = day_list.get("qfqday") or day_list.get("day") or []
    rows = []
    for item in raw_days:
        if len(item) < 6:
            continue
        o, c, h, lo, vol_lots = float(item[1]), float(item[2]), float(item[3]), float(item[4]), float(item[5])
        avg_p = (o + h + lo + c) / 4.0
        rows.append(
            {
                "date": str(item[0])[:10],
                "open": o,
                "close": c,
                "high": h,
                "low": lo,
                "volume_lots": round(vol_lots, 1),
                "amount_yi": round(vol_lots * 100.0 * avg_p / 1e8, 4),
            }
        )
    return rows


# ---------------------------------------------------------------------------
# 3. 5-minute K-line -> intraday volume shape & tail_ratio (Sina)
# ---------------------------------------------------------------------------
def fetch_intraday_profile(etf, trade_date_iso: str) -> dict[str, Any]:
    url = (
        "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData?"
        f"symbol={etf.tcode}&scale=5&ma=no&datalen=1023"
    )
    payload = json.loads(http_get(url, referer="https://finance.sina.com.cn/", timeout=15.0))
    if not isinstance(payload, list) or not payload:
        return {}

    by_day: dict[str, dict[str, float]] = {}
    for row in payload:
        day_str = str(row.get("day", ""))
        if len(day_str) < 16:
            continue
        d = day_str[:10]
        hhmm = day_str[11:16]
        amt = float(row.get("amount") or 0.0)
        if amt <= 0:
            vol = float(row.get("volume") or 0.0)
            close = float(row.get("close") or 0.0)
            amt = vol * close
        by_day.setdefault(d, {})[hhmm] = amt

    # Full trading days (>= 44 five-minute bars)
    full_days = sorted(d for d, slots in by_day.items() if len(slots) >= 44)
    if not full_days:
        return {}

    # Tail ratio on trade_date_iso only if trade_date_iso is completed (>= 44 bars and has 15:00)
    tail_ratio = None
    if trade_date_iso in by_day and len(by_day[trade_date_iso]) >= 44 and "15:00" in by_day[trade_date_iso]:
        day_tot = sum(by_day[trade_date_iso].values())
        if day_tot > 0:
            tail_amt = sum(v for k, v in by_day[trade_date_iso].items() if k in TAIL_SLOTS)
            tail_ratio = round(tail_amt / day_tot, 4)

    # Baseline days: up to 20 full completed days before trade_date_iso (fallback include all)
    base_days = [d for d in full_days if d < trade_date_iso][-20:]
    if len(base_days) < 5:
        base_days = full_days[-20:]

    slot_ratios: dict[str, list[float]] = {s: [] for s in SLOTS_5M}
    tail_ratios: list[float] = []

    for d in base_days:
        slots = by_day[d]
        total = sum(slots.values())
        if total <= 0:
            continue
        cum = 0.0
        for s in SLOTS_5M:
            cum += slots.get(s, 0.0)
            slot_ratios[s].append(cum / total)
        tail_amt = sum(v for k, v in slots.items() if k in TAIL_SLOTS)
        tail_ratios.append(tail_amt / total)

    shape: list[list[Any]] = []
    for s in SLOTS_5M:
        vals = slot_ratios[s]
        avg = sum(vals) / len(vals) if vals else 0.0
        shape.append([s, round(avg, 5)])
    if shape:
        shape[-1][1] = 1.0

    tail_ratio_base = round(sum(tail_ratios) / len(tail_ratios), 4) if tail_ratios else None
    return {
        "shape": shape,
        "tail_ratio": tail_ratio,
        "tail_ratio_base": tail_ratio_base,
    }


# ---------------------------------------------------------------------------
# 4. Official Exchange Daily ETF Shares (SSE + SZSE)
# ---------------------------------------------------------------------------
def fetch_sse_shares_for_date(date_iso: str) -> dict[str, float]:
    """Fetch official Shanghai Stock Exchange ETF shares (亿份) for a single date."""
    params = urllib.parse.urlencode(
        {
            "isPagination": "false",
            "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L",
            "STAT_DATE": date_iso,
        }
    )
    url = f"https://query.sse.com.cn/commonQuery.do?{params}"
    raw = http_get(
        url,
        referer="https://www.sse.com.cn/market/funddata/volumn/etfvolumn/",
        timeout=18.0,
        retries=3,
    )
    payload = json.loads(raw)
    rows = payload.get("result") or []
    wanted = set(SH_CODES)
    out: dict[str, float] = {}
    for row in rows:
        code = str(row.get("SEC_CODE", "")).strip()
        if code in wanted:
            vol_wan = str(row.get("TOT_VOL", "")).replace(",", "").strip()
            if vol_wan and vol_wan != "-":
                out[code] = round(float(vol_wan) / 10000.0, 4)
    return out


def fetch_szse_shares_range(code: str, start_iso: str, end_iso: str) -> dict[str, float]:
    """Fetch official Shenzhen Stock Exchange ETF shares (亿份) for one code across [start_iso, end_iso]."""
    out: dict[str, float] = {}
    start_d = dt.date.fromisoformat(start_iso)
    end_d = dt.date.fromisoformat(end_iso)

    cur = start_d
    while cur <= end_d:
        chunk_end = min(cur + dt.timedelta(days=175), end_d)
        page = 1
        while True:
            params = urllib.parse.urlencode(
                {
                    "SHOWTYPE": "JSON",
                    "CATALOGID": "scsj_fund_jjgm",
                    "jjlb": "ETF",
                    "TABKEY": "tab1",
                    "PAGENO": str(page),
                    "txtStart": cur.isoformat(),
                    "txtEnd": chunk_end.isoformat(),
                    "txtDm": code,
                }
            )
            url = f"https://www.szse.cn/api/report/ShowReport/data?{params}"
            raw = http_get(
                url,
                referer="https://www.szse.cn/market/fund/volume/etf/index.html",
                timeout=18.0,
                retries=3,
            )
            payload = json.loads(raw)
            if not isinstance(payload, list) or not payload:
                break
            meta = payload[0].get("metadata") or {}
            rows = payload[0].get("data") or []
            for row in rows:
                d_str = str(row.get("size_date", "")).strip().replace("-", "")
                sz_str = str(row.get("current_size", "")).replace(",", "").strip()
                if len(d_str) == 8 and sz_str and sz_str != "-":
                    out[d_str] = round(float(sz_str) / 10000.0, 4)
            page_count = int(meta.get("pagecount") or 0)
            if page >= page_count or not rows:
                break
            page += 1
            time.sleep(0.25)
        cur = chunk_end + dt.timedelta(days=1)
        time.sleep(0.25)
    return out


def update_shares_history(
    trading_dates_iso: list[str],
    log: Callable[[str], None] = print,
) -> dict[str, dict[str, float]]:
    """Incrementally backfill missing trading dates from official SSE & SZSE APIs."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if SHARES_CACHE_PATH.exists():
        history: dict[str, dict[str, float]] = json.loads(SHARES_CACHE_PATH.read_text(encoding="utf-8"))
    else:
        history = {}

    sh_core = [c for c in CORE_CODES if c in SH_CODES]
    sz_core = [c for c in CORE_CODES if c in SZ_CODES]

    # Determine which trading dates need SH or SZ backfill
    # Start checking from the earliest trading date after the last complete date (or last 60 days)
    sorted_cached = sorted(history.keys())
    if sorted_cached:
        # Find last date that has all 20 core ETFs
        last_complete = None
        for d in reversed(sorted_cached):
            row = history[d]
            if all(c in row for c in CORE_CODES):
                last_complete = d
                break
        cutoff = last_complete or sorted_cached[-1]
        # Also re-check last complete date's successors up to today
        target_dates_iso = [d for d in trading_dates_iso if d.replace("-", "") > cutoff]
    else:
        target_dates_iso = trading_dates_iso[-60:]

    # Also check if any recent cached date (last 10 trading days) is missing SH or SZ
    recent_iso = trading_dates_iso[-10:]
    missing_sh_iso: list[str] = []
    missing_sz_iso: list[str] = []
    check_set = sorted(set(target_dates_iso) | set(recent_iso))
    for d_iso in check_set:
        d_key = d_iso.replace("-", "")
        row = history.get(d_key, {})
        if not all(c in row for c in sh_core):
            missing_sh_iso.append(d_iso)
        if not all(c in row for c in sz_core):
            missing_sz_iso.append(d_iso)

    # 1) Backfill SSE (1 request per missing date, fast!)
    if missing_sh_iso:
        log(f"[SSE] 正在拉取 {len(missing_sh_iso)} 个交易日的上交所官方 ETF 份额 ({missing_sh_iso[0]} ~ {missing_sh_iso[-1]})...")

        def _fetch_one_sse(d_iso: str) -> tuple[str, dict[str, float]]:
            try:
                return d_iso, fetch_sse_shares_for_date(d_iso)
            except Exception as exc:
                log(f"  [SSE] {d_iso} 跳过/失败: {exc}")
                return d_iso, {}

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            for d_iso, res in pool.map(_fetch_one_sse, missing_sh_iso):
                if res:
                    d_key = d_iso.replace("-", "")
                    history.setdefault(d_key, {}).update(res)
        log(f"[SSE] 上交所份额拉取完成。")
    else:
        log("[SSE] 上交所份额已是最新，无需补拉。")

    # 2) Backfill SZSE (query each SZ ETF over [min_missing, max_missing])
    if missing_sz_iso:
        sz_start = missing_sz_iso[0]
        sz_end = missing_sz_iso[-1]
        log(f"[SZSE] 正在拉取 {len(SZ_CODES)} 只深市 ETF 官方份额 ({sz_start} ~ {sz_end})...")
        for code in SZ_CODES:
            try:
                series = fetch_szse_shares_range(code, sz_start, sz_end)
                for d_key, val in series.items():
                    history.setdefault(d_key, {})[code] = val
                log(f"  [SZSE] {code}: +{len(series)} 条")
            except Exception as exc:
                log(f"  [SZSE] {code} 失败: {exc}")
            time.sleep(0.35)
        log("[SZSE] 深交所份额拉取完成。")
    else:
        log("[SZSE] 深交所份额已是最新，无需补拉。")

    # Save raw cache (sorted by date)
    ordered = {k: history[k] for k in sorted(history.keys())}
    SHARES_CACHE_PATH.write_text(json.dumps(ordered, ensure_ascii=False, indent=2), encoding="utf-8")
    return ordered


def build_clean_shares_history(raw_history: dict[str, dict[str, float]]) -> dict[str, dict[str, float]]:
    """Filter shares_history to dates where both SH and SZ core ETFs are present (>=18/20 core)."""
    sh_core = set(c for c in CORE_CODES if c in SH_CODES)
    sz_core = set(c for c in CORE_CODES if c in SZ_CODES)
    clean: dict[str, dict[str, float]] = {}
    for d in sorted(raw_history.keys()):
        row = raw_history[d]
        sh_cnt = sum(1 for c in sh_core if c in row)
        sz_cnt = sum(1 for c in sz_core if c in row)
        if sh_cnt >= len(sh_core) - 1 and sz_cnt >= len(sz_core) - 1:
            clean[d] = {c: round(float(row[c]), 4) for c in CORE_CODES if c in row}
    # Keep last 360 trading days
    dates = sorted(clean.keys())[-360:]
    return {d: clean[d] for d in dates}


# ---------------------------------------------------------------------------
# 5. Main sync entry point
# ---------------------------------------------------------------------------
def run_update(log: Callable[[str], None] = print) -> dict[str, Any]:
    t0 = time.time()
    now = bj_now()
    log(f"开始更新数据 ({now.strftime('%Y-%m-%d %H:%M:%S')} 北京时间)...")

    prev_snapshot: dict[str, Any] = {}
    if SNAPSHOT_JSON_PATH.exists():
        try:
            prev_snapshot = json.loads(SNAPSHOT_JSON_PATH.read_text(encoding="utf-8"))
        except Exception:
            prev_snapshot = {}
    prev_by_code = {it["code"]: it for it in prev_snapshot.get("items", [])}

    # Step 1: Fetch live quotes from Tencent
    log("[1/4] 拉取腾讯实时行情...")
    quotes = fetch_tencent_quotes()
    log(f"      已获取 {len(quotes)}/{len(ETFS)} 只 ETF 实时行情。")

    # Step 2: Fetch daily K-lines in parallel (EastMoney + Sina fallback)
    log("[2/4] 拉取 24 只 ETF 日 K 线（计算精确 20 日均额与 30 日走势）...")
    daily_map: dict[str, list[dict[str, Any]]] = {}

    def _fetch_d(etf):
        try:
            return etf.code, fetch_daily_kline(etf)
        except Exception as exc:
            log(f"      日 K 失败 {etf.code}: {exc}")
            return etf.code, []

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for code, rows in pool.map(_fetch_d, ETFS):
            daily_map[code] = rows

    # Build authoritative trading calendar from 510300 (or longest kline)
    cal_rows = daily_map.get("510300") or max(daily_map.values(), key=len, default=[])
    trading_dates_iso = sorted({r["date"] for r in cal_rows if len(r["date"]) == 10})
    if not trading_dates_iso:
        raise RuntimeError("无法获取交易日历（日 K 线全部拉取失败）")

    # Determine snapshot trade_date (YYYYMMDD)
    q_dates = [q["date"] for q in quotes.values() if len(q.get("date", "")) == 8]
    trade_date = max(q_dates) if q_dates else trading_dates_iso[-1].replace("-", "")
    trade_date_iso = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:8]}"
    if trade_date_iso not in trading_dates_iso and now.weekday() < 5:
        trading_dates_iso.append(trade_date_iso)
        trading_dates_iso.sort()

    # Step 3: Fetch 5-min K-line intraday profiles in parallel
    log("[3/4] 拉取新浪 5 分钟 K 线（计算日内成交分布与尾盘占比）...")
    profile_map: dict[str, dict[str, Any]] = {}

    def _fetch_p(etf):
        try:
            return etf.code, fetch_intraday_profile(etf, trade_date_iso)
        except Exception as exc:
            log(f"      5m K 线失败 {etf.code}: {exc}")
            return etf.code, {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for code, prof in pool.map(_fetch_p, ETFS):
            profile_map[code] = prof

    # Step 4: Incrementally update official SSE + SZSE daily ETF shares
    log("[4/4] 同步上交所 + 深交所官方每日 ETF 份额历史...")
    raw_shares = update_shares_history(trading_dates_iso, log=log)
    clean_shares = build_clean_shares_history(raw_shares)
    clean_dates = sorted(clean_shares.keys())
    latest_share_date = clean_dates[-1] if clean_dates else ""
    prev_share_date = clean_dates[-2] if len(clean_dates) >= 2 else ""

    # Assemble items
    items: list[dict[str, Any]] = []
    for etf in ETFS:
        q = quotes.get(etf.code, {})
        prev_it = prev_by_code.get(etf.code, {})
        klines = daily_map.get(etf.code, [])
        prof = profile_map.get(etf.code, {})

        # Compute avg20_yi (strictly before trade_date_iso)
        prior_klines = [r for r in klines if r["date"] < trade_date_iso]
        if len(prior_klines) >= 10:
            last20 = prior_klines[-20:]
            avg20_yi = round(sum(r["amount_yi"] for r in last20) / len(last20), 4)
        else:
            avg20_yi = prev_it.get("avg20_yi", 0.0)

        # 30-day sparkline hist
        if klines:
            hist = [
                {
                    "date": r["date"],
                    "amount_yi": round(r["amount_yi"], 4),
                    "volume_lots": r["volume_lots"],
                }
                for r in klines[-30:]
            ]
        else:
            hist = prev_it.get("hist", [])

        price = q.get("price") or prev_it.get("price", 0.0)
        prev_close = q.get("prev_close") or prev_it.get("prev_close", 0.0)
        pct = q.get("pct", prev_it.get("pct", 0.0))
        amount_wan = q.get("amount_wan", prev_it.get("amount_wan", 0.0))
        amount_yi = q.get("amount_yi", prev_it.get("amount_yi", 0.0))

        # Authoritative official exchange shares (use raw_shares so watch ETFs also benefit!)
        ex_latest_yi = raw_shares.get(latest_share_date, {}).get(etf.code) if latest_share_date else None
        ex_prev_yi = raw_shares.get(prev_share_date, {}).get(etf.code) if prev_share_date else None

        # Prefer exchange-disclosed shares when available; fallback to live Tencent shares
        shares_yi = round(ex_latest_yi, 2) if ex_latest_yi is not None else (q.get("shares_yi") or prev_it.get("shares_yi", 0.0))
        shares_raw = round(ex_latest_yi * 1e8) if ex_latest_yi is not None else (q.get("shares") or prev_it.get("shares", 0.0))
        prev_shares_raw = round(ex_prev_yi * 1e8) if ex_prev_yi is not None else prev_it.get("prev_shares")

        if ex_latest_yi is not None and ex_prev_yi is not None and price > 0:
            share_delta_yi = round(ex_latest_yi - ex_prev_yi, 4)
            subscr_net_yi = round(share_delta_yi * price, 2)
        else:
            share_delta_yi = None
            subscr_net_yi = None

        mktcap_yi = q.get("mktcap_yi") or (round(shares_yi * price, 2) if shares_yi and price else prev_it.get("mktcap_yi", 0.0))

        items.append(
            {
                "code": etf.code,
                "tcode": etf.tcode,
                "exchange": etf.exchange,
                "name": etf.name,
                "index": etf.index,
                "group": etf.group,
                "huijin_yi": etf.huijin_yi,
                "price": price,
                "prev_close": prev_close,
                "pct": pct,
                "amount_yi": round(amount_yi, 4),
                "amount_wan": round(amount_wan, 2),
                "mktcap_yi": round(mktcap_yi, 2),
                "shares": shares_raw,
                "shares_yi": shares_yi,
                "share_delta_yi": share_delta_yi,
                "subscr_net_yi": subscr_net_yi,
                "prev_shares": prev_shares_raw,
                "outer_lots": q.get("outer_lots", prev_it.get("outer_lots", 0.0)),
                "inner_lots": q.get("inner_lots", prev_it.get("inner_lots", 0.0)),
                "turnover": q.get("turnover", prev_it.get("turnover", 0.0)),
                "ts": q.get("ts") or prev_it.get("ts", ""),
                "date": q.get("date") or trade_date,
                "avg20_yi": avg20_yi,
                "tail_ratio": prof.get("tail_ratio"),
                "tail_ratio_base": prof.get("tail_ratio_base") if prof.get("tail_ratio_base") is not None else prev_it.get("tail_ratio_base"),
                "shape": prof.get("shape") or prev_it.get("shape", []),
                "hist": hist,
            }
        )

    snapshot = {
        "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "trade_date": trade_date,
        "source": DATA_SOURCE,
        "huijin_basis": HUIJIN_BASIS,
        "latest_share_date": latest_share_date,
        "prev_share_date": prev_share_date,
        "share_source": "official_exchange",
        "items": items,
        "shares_history": clean_shares,
    }

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    json_str = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    SNAPSHOT_JSON_PATH.write_text(json_str, encoding="utf-8")
    SNAPSHOT_JS_PATH.write_text(f"window.SNAPSHOT = {json_str};\n", encoding="utf-8")

    elapsed = time.time() - t0
    log(
        f"更新完成！耗时 {elapsed:.1f}s · 交易日 {trade_date} · "
        f"份额历史 {clean_dates[0] if clean_dates else '-'} ~ {latest_share_date} ({len(clean_dates)} 个交易日)"
    )
    return snapshot


if __name__ == "__main__":
    try:
        run_update()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)
