import os
import re
import json
import time
import socket
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo
import requests
import urllib3.util.connection as urllib3_cn

# GitHub Actions 机房无公网 IPv6 出口，强制走 IPv4 彻底避免连 Telegram 报 Errno 101
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET

# ================= 配置区（由 GitHub Secrets 自动注入） =================
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()
FRED_API_KEY = os.getenv("FRED_API_KEY", "").strip()

# 方案 C：锁定主力模型绝不降级；遇 503/429 拥堵每 5 分钟重试一次，共试 5 次（等待 20 分钟）
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen").strip()
_raw_retry = os.getenv("GEMINI_RETRY_WAIT_SECONDS", "300,300,300,300")
GEMINI_RETRY_WAIT_SECONDS = [
    int(x.strip()) for x in _raw_retry.split(",") if x.strip().isdigit()
] or [300, 300, 300, 300]
ENABLE_GOOGLE_SEARCH = os.getenv("ENABLE_GOOGLE_SEARCH", "false").lower() == "true"

# 运行模式：daily_brief（早间全量） / premarket_brief（晚间盘前） / radar_scan（24h静默雷达）
RUN_MODE = os.getenv("RUN_MODE", "daily_brief").strip().lower() or "daily_brief"
IS_SCHEDULED = os.getenv("IS_SCHEDULED", "false").lower() == "true"

OUTPUT_JSON_PATH = "latest_report.json"
STATE_JSON_PATH = "alert_state.json"
HISTORY_DIR = "history"
HISTORY_INDEX_PATH = os.path.join(HISTORY_DIR, "index.json")
HISTORY_RETENTION_DAYS = 30  # 自动保留最近 30 天历史归档
RADAR_COOLDOWN_HOURS = 4     # 同一方向警报 4 小时内不重复刷屏

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json,text/csv,application/xml,*/*",
}


def get_us_eastern_now() -> datetime:
    """获取当前美东时间，用于准确区分交易日、周末、期货休市与 T+N 计算"""
    try:
        return datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        return datetime.now(timezone(timedelta(hours=-5)))


def to_us_eastern(dt_obj: datetime) -> datetime:
    try:
        return dt_obj.astimezone(ZoneInfo("America/New_York"))
    except Exception:
        return dt_obj.astimezone(timezone(timedelta(hours=-5)))


def to_beijing(dt_obj: datetime) -> datetime:
    return dt_obj.astimezone(timezone(timedelta(hours=8)))


def is_cme_futures_closed(us_now: datetime) -> bool:
    """判断美股/黄金期货是否处于周末休市（美东周五 17:00 至 周日 18:00）"""
    wd = us_now.weekday()  # 4=周五, 5=周六, 6=周日
    if wd == 5:
        return True
    if wd == 4 and us_now.hour >= 17:
        return True
    if wd == 6 and us_now.hour < 18:
        return True
    return False


def calc_trading_day_lag(date_str: str, us_now: datetime) -> int:
    """计算数据日期距离当前美东基准交易日相差几个交易日（T+N）"""
    if not date_str:
        return -1
    ref_date = us_now.date()
    while ref_date.weekday() >= 5:
        ref_date -= timedelta(days=1)
    try:
        d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d").date()
    except ValueError:
        return -1
    if d >= ref_date:
        return 0
    lag = 0
    cur = d
    while cur < ref_date:
        cur += timedelta(days=1)
        if cur.weekday() < 5:
            lag += 1
    return lag


def format_delayed_tag(date_str: str, us_now: datetime, cadence: str = "") -> str:
    """统一生成延迟标注，例如：2026-12-08, T+1 或 周频 2026-12-02, T+5"""
    lag = calc_trading_day_lag(date_str, us_now)
    prefix = f"{cadence} " if cadence else ""
    if lag < 0:
        return f"{prefix}日期未知"
    return f"{prefix}{str(date_str)[:10]}, T+{lag}"


def format_market_freshness(quote_dt_utc: datetime, us_now: datetime, is_24h: bool = False) -> dict:
    """根据实时行情时间戳判断是 T+0 实时还是闭市最新收盘"""
    now_utc = datetime.now(timezone.utc)
    if quote_dt_utc is None:
        return {
            "is_realtime": False,
            "date": None,
            "quote_time_et": None,
            "quote_time_bjt": None,
            "freshness_tag": "时间戳缺失",
        }

    et_dt = to_us_eastern(quote_dt_utc)
    bjt_dt = to_beijing(quote_dt_utc)
    age_minutes = max(0, int((now_utc - quote_dt_utc).total_seconds() // 60))
    date_str = et_dt.strftime("%Y-%m-%d")
    lag = calc_trading_day_lag(date_str, us_now)

    if age_minutes <= 30:
        tag = f"实时 T+0 ({bjt_dt.strftime('%m-%d %H:%M')} BJT)"
        is_rt = True
    elif is_24h and age_minutes <= 90:
        tag = f"近实时 T+0 ({bjt_dt.strftime('%m-%d %H:%M')} BJT)"
        is_rt = True
    else:
        tag = f"最新收盘/延时 ({date_str} {et_dt.strftime('%H:%M')} ET, T+{max(0, lag)})"
        is_rt = False

    return {
        "is_realtime": is_rt,
        "date": date_str,
        "quote_time_et": et_dt.strftime("%Y-%m-%d %H:%M %Z"),
        "quote_time_bjt": bjt_dt.strftime("%Y-%m-%d %H:%M BJT"),
        "age_minutes": age_minutes,
        "freshness_tag": tag,
    }


def safe_call(name: str, func):
    """单源容错包装：某个官网接口超时时，不拖垮整份日报"""
    try:
        return func()
    except Exception as exc:
        print(f"[WARN] {name} 获取失败: {exc}", flush=True)
        return {"error": str(exc)}


# ================= 1. 冷却状态读写（防静默雷达重复刷屏） =================
def load_alert_state() -> dict:
    if not os.path.exists(STATE_JSON_PATH):
        return {"sent_alerts": {}}
    try:
        with open(STATE_JSON_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict) and isinstance(data.get("sent_alerts"), dict):
                return data
    except Exception as exc:
        print(f"[WARN] 读取 {STATE_JSON_PATH} 失败，重置状态: {exc}", flush=True)
    return {"sent_alerts": {}}


def filter_cooled_alerts(candidates: list, state: dict) -> list:
    """过滤掉 4 小时冷却期内已发过的同类警报"""
    now_utc = datetime.now(timezone.utc)
    sent_map = state.get("sent_alerts", {})
    fresh = []
    for item in candidates:
        key = item["key"]
        last_ts = sent_map.get(key)
        if last_ts:
            try:
                last_dt = datetime.fromisoformat(last_ts)
                if (now_utc - last_dt) < timedelta(hours=RADAR_COOLDOWN_HOURS):
                    print(f"[INFO] 警报 {key} 仍在 {RADAR_COOLDOWN_HOURS}h 冷却期内，跳过重复推送", flush=True)
                    continue
            except Exception:
                pass
        fresh.append(item)
    return fresh


def save_alert_state(triggered_keys: list, state: dict):
    """记录本次触发的警报时间，并自动清理 24 小时前的过期记录"""
    now_utc = datetime.now(timezone.utc)
    sent_map = state.get("sent_alerts", {})
    cleaned = {}
    for k, ts in sent_map.items():
        try:
            if (now_utc - datetime.fromisoformat(ts)) < timedelta(hours=24):
                cleaned[k] = ts
        except Exception:
            pass
    for k in triggered_keys:
        cleaned[k] = now_utc.isoformat()

    with open(STATE_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(
            {"updated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"), "sent_alerts": cleaned},
            f,
            ensure_ascii=False,
            indent=2,
        )
    print(f"[INFO] 已更新 {STATE_JSON_PATH}（写入冷却键: {triggered_keys}）", flush=True)


# ================= 2. 实时国债收益率（CNBC 24h 主源 + Yahoo 实时备用） =================
def _parse_iso_to_utc(ts_str: str):
    if not ts_str:
        return None
    s = str(ts_str).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    s = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", s)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _clean_float(val):
    if val in (None, "", "null", "--", "UNCH"):
        return None
    try:
        cleaned = str(val).replace("%", "").replace(",", "").replace("+", "").strip()
        return float(cleaned)
    except ValueError:
        return None


def fetch_cnbc_live_yields(us_now: datetime) -> dict:
    """CNBC 24 小时现金美债实时报价（覆盖亚欧夜盘，包含 US10Y 与 US2Y）"""
    url = "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol"
    params = {"symbols": "US10Y|US2Y", "output": "json", "requestMethod": "itv", "noform": "1"}
    resp = requests.get(url, headers=HEADERS, params=params, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    quotes_raw = data.get("FormattedQuoteResult", {}).get("FormattedQuote", [])
    if isinstance(quotes_raw, dict):
        quotes_raw = [quotes_raw]

    out = {}
    for q in quotes_raw:
        sym = (q.get("symbol") or "").upper()
        key = "us10y" if sym == "US10Y" else ("us2y" if sym == "US2Y" else None)
        if not key:
            continue
        last_v = _clean_float(q.get("last"))
        prev_v = _clean_float(q.get("previous_day_closing"))
        if last_v is None or not (0.1 <= last_v <= 15.0):
            continue
        quote_dt_utc = _parse_iso_to_utc(q.get("last_time")) or datetime.now(timezone.utc)
        fresh = format_market_freshness(quote_dt_utc, us_now, is_24h=True)
        chg_bps = round((last_v - prev_v) * 100, 1) if prev_v is not None else None
        out[key] = {
            "last": round(last_v, 3),
            "prev": round(prev_v, 3) if prev_v is not None else None,
            "chg_bps": chg_bps,
            "source": f"CNBC 24h实时现金债({sym})",
            **fresh,
        }
    return out


def fetch_yahoo_live_yield(sym: str, label: str, us_now: datetime):
    """Yahoo 实时收益率备用通道（^TNX 对应 10Y，2YY=F 对应 CME 2Y 收益率期货）"""
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(sym)}?range=14d&interval=1d"
    j = requests.get(url, headers=HEADERS, timeout=12).json()
    res = j["chart"]["result"][0]
    meta = res.get("meta") or {}
    timestamps = res.get("timestamp") or []
    raw_closes = res["indicators"]["quote"][0].get("close") or []

    def _norm(v):
        if v is None:
            return None
        return round(v / 10.0, 3) if v > 20 else round(v, 3)

    valid_bars = []
    for ts, c in zip(timestamps, raw_closes):
        nv = _norm(c)
        if ts is not None and nv is not None and (0.1 <= nv <= 15.0):
            dt_et = to_us_eastern(datetime.fromtimestamp(ts, tz=timezone.utc))
            valid_bars.append((dt_et.strftime("%Y-%m-%d"), nv))

    live_v = _norm(meta.get("regularMarketPrice"))
    live_ts = meta.get("regularMarketTime")
    quote_dt_utc = datetime.fromtimestamp(live_ts, tz=timezone.utc) if live_ts else None
    if live_v is None and valid_bars:
        live_v = valid_bars[-1][1]

    if live_v is None:
        return None, []

    prev_v = _norm(meta.get("regularMarketPreviousClose") or meta.get("previousClose"))
    if prev_v is None and len(valid_bars) >= 2:
        live_date = to_us_eastern(quote_dt_utc).strftime("%Y-%m-%d") if quote_dt_utc else valid_bars[-1][0]
        prev_v = valid_bars[-2][1] if valid_bars[-1][0] == live_date else valid_bars[-1][1]

    fresh = format_market_freshness(quote_dt_utc, us_now, is_24h=(sym.endswith("=F")))
    chg_bps = round((live_v - prev_v) * 100, 1) if prev_v is not None else None
    quote = {
        "last": live_v,
        "prev": prev_v,
        "chg_bps": chg_bps,
        "source": f"Yahoo实时({label}/{sym})",
        **fresh,
    }
    series = [{"date": d, "value": v} for d, v in valid_bars[-10:]]
    return quote, series


def fetch_live_treasury_bundle(us_now: datetime) -> dict:
    """并发拉取 CNBC 24h 实时美债 + Yahoo ^TNX / 2YY=F 实时备用，择优返回"""
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_cnbc = pool.submit(safe_call, "CNBC_Yields", lambda: fetch_cnbc_live_yields(us_now))
        f_tnx = pool.submit(safe_call, "Yahoo_TNX", lambda: fetch_yahoo_live_yield("^TNX", "10Y收益率指数", us_now))
        f_2yy = pool.submit(safe_call, "Yahoo_2YY", lambda: fetch_yahoo_live_yield("2YY=F", "2Y收益率期货", us_now))

        cnbc_res = f_cnbc.result()
        tnx_res = f_tnx.result()
        y2_res = f_2yy.result()

    cnbc_map = cnbc_res if isinstance(cnbc_res, dict) and "error" not in cnbc_res else {}
    tnx_quote, tnx_series = tnx_res if isinstance(tnx_res, tuple) else (None, [])
    y2_quote, y2_series = y2_res if isinstance(y2_res, tuple) else (None, [])

    def _pick_fresher(q1, q2):
        if q1 and not q2:
            return q1
        if q2 and not q1:
            return q2
        if not q1 and not q2:
            return None
        a1 = q1.get("age_minutes", 999999)
        a2 = q2.get("age_minutes", 999999)
        return q1 if a1 <= a2 else q2

    best_10y = _pick_fresher(cnbc_map.get("us10y"), tnx_quote)
    best_2y = _pick_fresher(cnbc_map.get("us2y"), y2_quote)

    return {
        "us10y_live": best_10y,
        "us2y_live": best_2y,
        "tnx_series": tnx_series,
        "y2_series": y2_series,
    }


def merge_live_point_into_series(base_series, live_quote):
    """把实时 10Y/2Y 最新值同步合并进历史序列末尾，确保图表与 KPI 数值 100% 一致"""
    series = list(base_series) if isinstance(base_series, list) else []
    if not isinstance(live_quote, dict) or live_quote.get("last") is None:
        return series
    live_date = live_quote.get("date")
    live_val = live_quote["last"]
    if not live_date:
        return series
    if series and series[-1].get("date") == live_date:
        series[-1] = {"date": live_date, "value": live_val}
    elif not series or live_date > series[-1].get("date", ""):
        series.append({"date": live_date, "value": live_val})
    return series[-10:]


# ================= 3. 四维官方与 23/5 连续期货市场抓取 =================
def fetch_fred_latest(series_id: str, n: int = 10):
    """优先使用官方 FRED JSON API（稳定免限流），未配置 Key 时自动回退公开 CSV"""
    if FRED_API_KEY:
        url = "https://api.stlouisfed.org/fred/series/observations"
        params = {
            "series_id": series_id,
            "api_key": FRED_API_KEY,
            "file_type": "json",
            "sort_order": "desc",
            "limit": n + 10,
        }
        resp = requests.get(url, headers=HEADERS, params=params, timeout=15)
        resp.raise_for_status()
        observations = resp.json().get("observations", [])
        valid = []
        for obs in observations:
            val = obs.get("value")
            if val not in (None, "", "."):
                valid.append({"date": obs["date"], "value": float(val)})
                if len(valid) >= n:
                    break
        return list(reversed(valid))

    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
    resp = requests.get(url, headers=HEADERS, timeout=12)
    resp.raise_for_status()
    rows = [
        r.split(",")
        for r in resp.text.strip().splitlines()[1:]
        if len(r.split(",")) == 2 and r.split(",")[1] != "."
    ]
    return [{"date": d, "value": float(v)} for d, v in rows[-n:]]


def fetch_tga_daily():
    url = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/operating_cash_balance"
    params = {
        "filter": "account_type:eq:Treasury General Account (TGA) Closing Balance",
        "sort": "-record_date",
        "page[size]": 12,
    }
    data = requests.get(url, headers=HEADERS, params=params, timeout=15).json().get("data", [])
    results = []
    for r in data:
        raw_val = r.get("open_today_bal")
        if raw_val in (None, "null", ""):
            raw_val = r.get("close_today_bal")
        if raw_val not in (None, "null", ""):
            results.append({
                "date": r.get("record_date"),
                "tga_billions": round(float(raw_val) / 1000.0, 2),
            })
    return results


def fetch_treasury_buybacks():
    url = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/buybacks_operations"
    params = {"sort": "-operation_date", "page[size]": 6}
    data = requests.get(url, headers=HEADERS, params=params, timeout=15).json().get("data", [])
    cleaned = []
    for r in data:
        item = {"operation_date": r.get("operation_date"), "operation_type": r.get("operation_type")}
        for k, v in r.items():
            if any(key in k for key in ("amt", "par", "offer", "accept", "submit", "bucket", "maturity")) and v not in (None, "null", ""):
                item[k] = v
        cleaned.append(item)
    return cleaned


def fetch_nyfed_plumbing():
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_sofr = pool.submit(requests.get, "https://markets.newyorkfed.org/api/rates/secured/sofr/last/10.json", headers=HEADERS, timeout=15)
        f_effr = pool.submit(requests.get, "https://markets.newyorkfed.org/api/rates/unsecured/effr/last/10.json", headers=HEADERS, timeout=15)
        f_rp = pool.submit(requests.get, "https://markets.newyorkfed.org/api/rp/all/all/results/lastTwoWeeks.json", headers=HEADERS, timeout=15)
        sofr_j = f_sofr.result().json()
        effr_j = f_effr.result().json()
        rp_j = f_rp.result().json()

    ops = rp_j.get("repo", {}).get("operations", [])
    srf_ops, rrp_ops = [], []
    for op in ops:
        op_type = (op.get("operationType") or "").lower()
        row = {
            "date": op.get("operationDate"),
            "type": op.get("operationType"),
            "term": op.get("term"),
            "submitted_b": round(float(op.get("totalAmtSubmitted") or 0) / 1e9, 3),
            "accepted_b": round(float(op.get("totalAmtAccepted") or 0) / 1e9, 3),
        }
        if "reverse" in op_type:
            rrp_ops.append(row)
        else:
            srf_ops.append(row)

    return {
        "sofr": [{"date": x["effectiveDate"], "rate": float(x["percentRate"])} for x in sofr_j.get("refRates", [])[:10]],
        "effr": [{"date": x["effectiveDate"], "rate": float(x["percentRate"])} for x in effr_j.get("refRates", [])[:10]],
        "srf_recent": srf_ops[:8],
        "on_rrp_recent": rrp_ops[:8],
    }


def _fetch_single_yahoo(name: str, sym: str, us_now: datetime):
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(sym)}?range=7d&interval=1d"
        j = requests.get(url, headers=HEADERS, timeout=12).json()
        res = j["chart"]["result"][0]
        meta = res.get("meta") or {}
        timestamps = res.get("timestamp") or []
        raw_closes = res["indicators"]["quote"][0].get("close") or []
        valid_bars = [(ts, c) for ts, c in zip(timestamps, raw_closes) if ts is not None and c is not None]

        live_price = meta.get("regularMarketPrice")
        live_ts = meta.get("regularMarketTime")
        if live_price is None and valid_bars:
            live_price = valid_bars[-1][1]
            live_ts = valid_bars[-1][0]
        if live_price is None:
            return name, {"error": "empty quote"}

        quote_dt_utc = datetime.fromtimestamp(live_ts, tz=timezone.utc) if live_ts else None
        prev_close = meta.get("regularMarketPreviousClose") or meta.get("previousClose")
        if prev_close is None and valid_bars:
            if len(valid_bars) >= 2:
                last_bar_date = to_us_eastern(datetime.fromtimestamp(valid_bars[-1][0], tz=timezone.utc)).strftime("%Y-%m-%d")
                live_date = to_us_eastern(quote_dt_utc).strftime("%Y-%m-%d") if quote_dt_utc else last_bar_date
                prev_close = valid_bars[-2][1] if last_bar_date == live_date else valid_bars[-1][1]
            else:
                prev_close = valid_bars[0][1]

        pct = round((live_price - prev_close) / prev_close * 100, 2) if (prev_close is not None and prev_close != 0) else None
        is_24h = sym in ("BTC-USD", "GC=F", "ES=F", "NQ=F", "DX-Y.NYB")
        fresh = format_market_freshness(quote_dt_utc, us_now, is_24h=is_24h)
        return name, {
            "last": round(float(live_price), 2),
            "prev": round(float(prev_close), 2) if prev_close is not None else None,
            "chg_pct": pct,
            "source": f"Yahoo实时({sym})",
            **fresh,
        }
    except Exception as exc:
        return name, {"error": str(exc)}


def fetch_yahoo_quotes(us_now: datetime = None):
    if us_now is None:
        us_now = get_us_eastern_now()
    symbols = {
        "gold_futures": "GC=F",
        "btc_usd": "BTC-USD",
        "sp500": "^GSPC",
        "nasdaq100": "^NDX",
        "es_futures": "ES=F",
        "nq_futures": "NQ=F",
        "dxy": "DX-Y.NYB",
        "vix": "^VIX",
    }
    out = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_fetch_single_yahoo, k, v, us_now) for k, v in symbols.items()]
        for f in futures:
            k, val = f.result()
            out[k] = val
    return out


# ================= 4. 免费新闻雷达 =================
def parse_rss_items(url: str, source_tag: str, limit: int = 6):
    resp = requests.get(url, headers=HEADERS, timeout=12)
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    items = []
    for item in root.findall(".//item")[:limit]:
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        pub_date = (item.findtext("pubDate") or "").strip()
        if title:
            items.append({"source": source_tag, "title": title, "link": link, "pubDate": pub_date})
    return items


def fetch_macro_news_bundle(run_mode: str, is_weekend: bool):
    gnews_queries = [
        ("Macro_Plumbing", '("Treasury buyback" OR SOFR OR "repo market" OR "Fed reserves" OR TGA) when:2d'),
        ("AI_Credit_Banks", '("AI debt" OR "data center" bond OR "credit spreads" OR "bank lending" Fed) when:2d'),
        ("Gold_BTC_Liquidity", '(gold OR bitcoin) (liquidity OR dollar OR Treasury OR Fed) when:2d'),
    ]
    if run_mode == "premarket_brief":
        gnews_queries.append(
            ("US_Premarket_Data", '(CPI OR payrolls OR PCE OR jobless OR "Nasdaq futures" OR "premarket") when:1d')
        )
    elif run_mode == "radar_scan":
        gnews_queries.append(
            ("Breaking_Shock", '(bitcoin OR gold OR "Nasdaq futures" OR Fed OR tariff OR emergency OR crash OR surge) when:1d')
        )
    elif is_weekend:
        gnews_queries.append(
            ("Weekend_Breaking", '(bitcoin OR crypto OR Fed OR tariff OR geopolitics OR "futures open") when:1d')
        )

    feeds = [
        ("Fed_Official", "https://www.federalreserve.gov/feeds/press_all.xml", 5),
        ("CNBC_Economy", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=20910258", 6),
        ("CNBC_Finance", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664", 6),
    ]
    for tag, q in gnews_queries:
        g_url = f"https://news.google.com/rss/search?q={quote_plus(q)}&hl=en-US&gl=US&ceid=US:en"
        feeds.append((tag, g_url, 6))

    def _pull(feed_tuple):
        tag, url, limit = feed_tuple
        try:
            return parse_rss_items(url, tag, limit)
        except Exception as exc:
            print(f"[WARN] RSS({tag}) 获取失败: {exc}", flush=True)
            return []

    all_news = []
    seen_titles = set()
    with ThreadPoolExecutor(max_workers=8) as pool:
        for batch in pool.map(_pull, feeds):
            for item in batch:
                key = item["title"].lower()
                if key not in seen_titles:
                    seen_titles.add(key)
                    all_news.append(item)

    return all_news[:34]


def check_upcoming_calendar(run_mode: str, is_weekend: bool):
    today = datetime.now(timezone.utc).date()
    tax_dates = [(4, 15), (6, 15), (9, 15), (12, 15)]
    notes = []
    if run_mode == "premarket_brief":
        notes.append("当前为美股常规盘前突击窗口（21:45 BJT / 08:45 ET）：刚落地 08:00 SOFR 与 08:30 宏观数据，距 09:30 开盘不到 1 小时。")
    elif is_weekend:
        notes.append("当前为美股/美债周末休市窗口：财政部与美联储沿用周五收盘数据，重点关注 24 小时比特币定价与周末突发消息。")
    for m, d in tax_dates:
        dt = datetime(today.year, m, d).date()
        delta = (dt - today).days
        if 0 <= delta <= 10:
            notes.append(f"距离美国季度企业缴税日({dt.isoformat()})仅剩 {delta} 天，注意 TGA 阶段性抽水。")
    if today.day >= 25 or today.day <= 3:
        notes.append("当前处于月末/月初美债结算与银行监管考核窗口，回购市场易出现短期摩擦。")
    if today.month in (3, 6, 9, 12) and today.day >= 20:
        notes.append("当前处于季末/年末银行资产负债表收缩敏感期（监管考核）。")
    return notes


# ================= 5. 数据时效清单生成（明确区分实时 T+0 与延迟 T+N） =================
def build_freshness_manifest(snapshot: dict, us_now: datetime) -> dict:
    """汇总所有核心指标的最新值、来源与精确日期/T+N，供 AI 与兜底报告严格遵守"""
    manifest = {}

    tga = snapshot["1_liquidity_pool"].get("tga_daily")
    if isinstance(tga, list) and tga:
        manifest["TGA"] = {
            "value": f"{tga[0]['tga_billions']}B",
            "source": "美国财政部DTS官方",
            "freshness": format_delayed_tag(tga[0]["date"], us_now),
        }

    res = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    if isinstance(res, list) and res:
        manifest["商业银行准备金"] = {
            "value": f"{round(res[-1]['value'] / 1e6, 3)}T",
            "source": "美联储H.4.1/FRED",
            "freshness": format_delayed_tag(res[-1]["date"], us_now, cadence="周频"),
        }

    fed_assets = snapshot["1_liquidity_pool"].get("fed_total_assets_millions")
    if isinstance(fed_assets, list) and fed_assets:
        manifest["美联储总资产"] = {
            "value": f"{round(fed_assets[-1]['value'] / 1e6, 3)}T",
            "source": "美联储H.4.1/FRED",
            "freshness": format_delayed_tag(fed_assets[-1]["date"], us_now, cadence="周频"),
        }

    nyfed = snapshot["2_funding_plumbing"].get("nyfed")
    if isinstance(nyfed, dict):
        if nyfed.get("sofr"):
            manifest["SOFR"] = {
                "value": f"{nyfed['sofr'][0]['rate']}%",
                "source": "纽约联储官方",
                "freshness": format_delayed_tag(nyfed["sofr"][0]["date"], us_now),
            }
        if nyfed.get("effr"):
            manifest["EFFR"] = {
                "value": f"{nyfed['effr'][0]['rate']}%",
                "source": "纽约联储官方",
                "freshness": format_delayed_tag(nyfed["effr"][0]["date"], us_now),
            }
        if nyfed.get("srf_recent"):
            manifest["SRF"] = {
                "value": f"{nyfed['srf_recent'][0]['accepted_b']}B",
                "source": "纽约联储官方",
                "freshness": format_delayed_tag(nyfed["srf_recent"][0]["date"], us_now),
            }
        if nyfed.get("on_rrp_recent"):
            manifest["ON_RRP"] = {
                "value": f"{nyfed['on_rrp_recent'][0]['accepted_b']}B",
                "source": "纽约联储官方",
                "freshness": format_delayed_tag(nyfed["on_rrp_recent"][0]["date"], us_now),
            }

    buybacks = snapshot["2_funding_plumbing"].get("treasury_buybacks")
    if isinstance(buybacks, list) and buybacks:
        op_dt = buybacks[0].get("operation_date")
        manifest["美债回购"] = {
            "value": buybacks[0].get("operation_type") or "最近一次回购",
            "source": "美国财政部官方",
            "freshness": format_delayed_tag(op_dt, us_now, cadence="操作日"),
        }

    credit = snapshot["3_credit_and_rates"]
    live_10y = credit.get("us10y_live")
    if isinstance(live_10y, dict) and live_10y.get("last") is not None:
        chg_txt = f" ({live_10y['chg_bps']:+} bps)" if live_10y.get("chg_bps") is not None else ""
        manifest["US10Y"] = {
            "value": f"{live_10y['last']}%{chg_txt}",
            "source": live_10y.get("source"),
            "freshness": live_10y.get("freshness_tag"),
        }
    elif isinstance(credit.get("us10y"), list) and credit["us10y"]:
        manifest["US10Y"] = {
            "value": f"{credit['us10y'][-1]['value']}%",
            "source": "FRED DGS10(降级备用)",
            "freshness": format_delayed_tag(credit["us10y"][-1]["date"], us_now),
        }

    live_2y = credit.get("us2y_live")
    if isinstance(live_2y, dict) and live_2y.get("last") is not None:
        chg_txt = f" ({live_2y['chg_bps']:+} bps)" if live_2y.get("chg_bps") is not None else ""
        manifest["US2Y"] = {
            "value": f"{live_2y['last']}%{chg_txt}",
            "source": live_2y.get("source"),
            "freshness": live_2y.get("freshness_tag"),
        }
    elif isinstance(credit.get("us2y"), list) and credit["us2y"]:
        manifest["US2Y"] = {
            "value": f"{credit['us2y'][-1]['value']}%",
            "source": "FRED DGS2(降级备用)",
            "freshness": format_delayed_tag(credit["us2y"][-1]["date"], us_now),
        }

    ig = credit.get("ig_oas_pct")
    if isinstance(ig, list) and ig:
        manifest["IG信用利差"] = {
            "value": f"{ig[-1]['value']}%",
            "source": "ICE BofA/FRED",
            "freshness": format_delayed_tag(ig[-1]["date"], us_now),
        }

    hy = credit.get("hy_oas_pct")
    if isinstance(hy, list) and hy:
        manifest["HY信用利差"] = {
            "value": f"{hy[-1]['value']}%",
            "source": "ICE BofA/FRED",
            "freshness": format_delayed_tag(hy[-1]["date"], us_now),
        }

    mkt = snapshot["4_market_check"].get("yahoo_quotes", {})
    label_map = {
        "gold_futures": "黄金期货",
        "btc_usd": "比特币",
        "nq_futures": "NQ期货",
        "es_futures": "ES期货",
        "sp500": "标普现指",
        "nasdaq100": "纳指100现指",
        "dxy": "美元指数DXY",
        "vix": "VIX恐慌指数",
    }
    for k, cname in label_map.items():
        info = mkt.get(k)
        if isinstance(info, dict) and "last" in info:
            chg = f" ({info['chg_pct']:+}%)" if isinstance(info.get("chg_pct"), (int, float)) else ""
            manifest[cname] = {
                "value": f"{info['last']}{chg}",
                "source": info.get("source", "Yahoo实时"),
                "freshness": info.get("freshness_tag", "未知"),
            }

    return manifest


# ================= 6. 极速静默雷达检测 =================
def evaluate_radar_candidates(quotes: dict, nyfed: dict, us_now: datetime) -> list:
    candidates = []
    futures_closed = is_cme_futures_closed(us_now)
    is_us_daytime_weekday = (us_now.weekday() < 5) and (8 <= us_now.hour <= 17)

    b_info = quotes.get("btc_usd") or {}
    g_info = quotes.get("gold_futures") or {}
    nq_info = quotes.get("nq_futures") or {}
    es_info = quotes.get("es_futures") or {}
    d_info = quotes.get("dxy") or {}

    b_chg = b_info.get("chg_pct")
    g_chg = g_info.get("chg_pct")
    nq_chg = nq_info.get("chg_pct")
    es_chg = es_info.get("chg_pct")
    d_chg = d_info.get("chg_pct")

    if isinstance(b_chg, (int, float)):
        if b_chg <= -4.0:
            candidates.append({
                "key": "btc_down",
                "msg": f"比特币急跌触发雷达：24h 下挫 {b_chg}%（现价 ${b_info.get('last')}）",
            })
        elif b_chg >= 5.0:
            candidates.append({
                "key": "btc_up",
                "msg": f"比特币暴涨触发雷达：24h 大涨 +{b_chg}%（现价 ${b_info.get('last')}）",
            })

    if not futures_closed:
        if isinstance(g_chg, (int, float)):
            if g_chg <= -1.5:
                candidates.append({
                    "key": "gold_down",
                    "msg": f"黄金杀跌触发雷达：跌 {g_chg}%（现价 {g_info.get('last')}）",
                })
            elif g_chg >= 2.0:
                candidates.append({
                    "key": "gold_up",
                    "msg": f"黄金暴涨触发雷达：涨 +{g_chg}%（现价 {g_info.get('last')}）",
                })

        if isinstance(nq_chg, (int, float)) or isinstance(es_chg, (int, float)):
            nq_v = nq_chg if isinstance(nq_chg, (int, float)) else 0.0
            es_v = es_chg if isinstance(es_chg, (int, float)) else 0.0
            cross_down = (
                (isinstance(b_chg, (int, float)) and b_chg <= -2.5)
                or (isinstance(g_chg, (int, float)) and g_chg <= -1.0)
                or (isinstance(d_chg, (int, float)) and d_chg >= 0.3)
            )
            if (nq_v <= -1.5 or es_v <= -1.2) and cross_down:
                candidates.append({
                    "key": "futures_cross_down",
                    "msg": f"23/5 期货跨资产共振杀跌：NQ({nq_v:+}%)、ES({es_v:+}%) 与 BTC({b_chg}%)/黄金({g_chg}%)/美元({d_chg}%) 联动恶化",
                })
            elif nq_v <= -2.5 or es_v <= -2.0:
                candidates.append({
                    "key": "futures_extreme_down",
                    "msg": f"美股期货极端下挫：NQ({nq_v:+}%)、ES({es_v:+}%)",
                })
            elif nq_v >= 2.5 or es_v >= 2.0:
                candidates.append({
                    "key": "futures_extreme_up",
                    "msg": f"美股期货极端拉升：NQ({nq_v:+}%)、ES({es_v:+}%)",
                })

    if is_us_daytime_weekday and isinstance(nyfed, dict):
        if nyfed.get("sofr") and nyfed.get("effr"):
            spread_bps = round((nyfed["sofr"][0]["rate"] - nyfed["effr"][0]["rate"]) * 100, 1)
            if spread_bps >= 15:
                candidates.append({
                    "key": "sofr_spike",
                    "msg": f"隔夜钱荒红警：SOFR 高于 EFFR 达 {spread_bps} bps（数据日 {nyfed['sofr'][0]['date']}）",
                })
        if nyfed.get("srf_recent"):
            latest_srf = nyfed["srf_recent"][0]["accepted_b"]
            if latest_srf >= 20:
                candidates.append({
                    "key": "srf_spike",
                    "msg": f"美联储 SRF 应急借钱飙升：最新用量 {latest_srf}B（操作日 {nyfed['srf_recent'][0]['date']}）",
                })

    return candidates


# ================= 7. 全维硬规则评级引擎 =================
def evaluate_hard_alerts(snapshot: dict, us_now: datetime, fresh_radar_alerts: list = None):
    red_alerts = []
    yellow_alerts = []
    is_weekend = snapshot.get("is_weekend", False)

    tga = snapshot["1_liquidity_pool"].get("tga_daily")
    if isinstance(tga, list) and len(tga) >= 2:
        diff = round(tga[0]["tga_billions"] - tga[1]["tga_billions"], 2)
        tga_tag = format_delayed_tag(tga[0]["date"], us_now)
        if abs(diff) >= 50:
            direction = "单日大幅抽水" if diff > 0 else "单日大幅放水"
            yellow_alerts.append(f"TGA {direction} {abs(diff)}B（余额 {tga[0]['tga_billions']}B，{tga_tag}）")

    res = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    if isinstance(res, list) and res:
        res_t = round(res[-1]["value"] / 1e6, 3)
        res_tag = format_delayed_tag(res[-1]["date"], us_now, cadence="周频")
        if res_t < 2.90:
            red_alerts.append(f"商业银行准备金跌破 2.90T 红线（{res_t}T，{res_tag}）")
        elif res_t < 3.00:
            yellow_alerts.append(f"商业银行准备金逼近警戒区（{res_t}T，{res_tag}）")

    plumbing = snapshot["2_funding_plumbing"].get("nyfed")
    if isinstance(plumbing, dict) and "sofr" in plumbing:
        if plumbing.get("sofr") and plumbing.get("effr"):
            spread_bps = round((plumbing["sofr"][0]["rate"] - plumbing["effr"][0]["rate"]) * 100, 1)
            sofr_tag = format_delayed_tag(plumbing["sofr"][0]["date"], us_now)
            if spread_bps >= 15:
                red_alerts.append(f"隔夜钱荒红警：SOFR 高于 EFFR 达 {spread_bps} bps（{sofr_tag}）")
            elif spread_bps >= 8:
                yellow_alerts.append(f"隔夜融资偏紧：SOFR 高于 EFFR {spread_bps} bps（{sofr_tag}）")

        if plumbing.get("srf_recent"):
            latest_srf = plumbing["srf_recent"][0]["accepted_b"]
            srf_tag = format_delayed_tag(plumbing["srf_recent"][0]["date"], us_now)
            if latest_srf >= 20:
                red_alerts.append(f"银行紧急向美联储借钱：最新 SRF 用量达 {latest_srf}B（{srf_tag}）")
            elif latest_srf >= 5:
                yellow_alerts.append(f"SRF 常备回购工具出现明显动用：{latest_srf}B（{srf_tag}）")

        if plumbing.get("on_rrp_recent"):
            latest_rrp = plumbing["on_rrp_recent"][0]["accepted_b"]
            rrp_tag = format_delayed_tag(plumbing["on_rrp_recent"][0]["date"], us_now)
            if latest_rrp < 20:
                yellow_alerts.append(f"ON RRP 流动性缓冲垫近乎耗尽（仅剩 {latest_rrp}B，{rrp_tag}）")

    ig = snapshot["3_credit_and_rates"].get("ig_oas_pct")
    if isinstance(ig, list) and len(ig) >= 5:
        latest_ig = ig[-1]["value"]
        week_chg_bps = round((ig[-1]["value"] - ig[-5]["value"]) * 100, 1)
        ig_tag = format_delayed_tag(ig[-1]["date"], us_now)
        if latest_ig >= 1.20 or week_chg_bps >= 12:
            red_alerts.append(f"投资级信用利差显著走阔：IG OAS {latest_ig}%（近5日 {week_chg_bps:+} bps，{ig_tag}）")
        elif latest_ig >= 1.05 or week_chg_bps >= 6:
            yellow_alerts.append(f"投资级信用利差承压：IG OAS {latest_ig}%（近5日 {week_chg_bps:+} bps，{ig_tag}）")

    mkt = snapshot["4_market_check"].get("yahoo_quotes", {})
    g_info = mkt.get("gold_futures") or {}
    b_info = mkt.get("btc_usd") or {}
    s_info = mkt.get("sp500") or {}
    es_info = mkt.get("es_futures") or {}
    nq_info = mkt.get("nq_futures") or {}
    d_info = mkt.get("dxy") or {}

    g_chg = g_info.get("chg_pct")
    b_chg = b_info.get("chg_pct")
    s_chg = s_info.get("chg_pct")
    es_chg = es_info.get("chg_pct")
    nq_chg = nq_info.get("chg_pct")
    d_chg = d_info.get("chg_pct")

    if isinstance(b_chg, (int, float)):
        if b_chg <= -4.0:
            red_alerts.append(f"比特币流动性急杀红警：单日大跌 {b_chg}%（现价 ${b_info.get('last')}）")
        elif b_chg >= 5.0:
            yellow_alerts.append(f"比特币强势异动：单日大涨 +{b_chg}%（现价 ${b_info.get('last')}）")
        elif b_chg <= -3.0:
            yellow_alerts.append(f"比特币承压回撤：单日下跌 {b_chg}%（现价 ${b_info.get('last')}）")

    if not is_weekend:
        if isinstance(g_chg, (int, float)):
            if g_chg <= -2.0:
                red_alerts.append(f"黄金流动性杀跌红警：单日大跌 {g_chg}%（现价 {g_info.get('last')}）")
            elif g_chg >= 2.5:
                red_alerts.append(f"黄金避险/宽松异动红警：单日暴涨 +{g_chg}%（现价 {g_info.get('last')}）")
            elif abs(g_chg) >= 1.5:
                yellow_alerts.append(f"黄金剧烈波动：单日变化 {g_chg:+}%（现价 {g_info.get('last')}）")

        if isinstance(nq_chg, (int, float)) or isinstance(es_chg, (int, float)):
            nq_v = nq_chg if isinstance(nq_chg, (int, float)) else 0.0
            es_v = es_chg if isinstance(es_chg, (int, float)) else 0.0
            cross_down = (
                (isinstance(b_chg, (int, float)) and b_chg <= -2.5)
                or (isinstance(g_chg, (int, float)) and g_chg <= -1.0)
                or (isinstance(d_chg, (int, float)) and d_chg >= 0.3)
            )
            if (nq_v <= -1.5 or es_v <= -1.2) and cross_down:
                red_alerts.append(f"23/5 期货跨资产共振杀跌：NQ({nq_v:+}%)、ES({es_v:+}%) 与跨资产同步走弱")
            elif nq_v <= -2.5 or es_v <= -2.0:
                red_alerts.append(f"美股期货极端下挫：NQ({nq_v:+}%)、ES({es_v:+}%)")
            elif abs(nq_v) >= 1.5 or abs(es_v) >= 1.2:
                yellow_alerts.append(f"美股期货显著波动（注意薄盘回补风险）：NQ({nq_v:+}%)、ES({es_v:+}%)")

        if all(isinstance(x, (int, float)) for x in (b_chg, g_chg, s_chg)):
            if b_chg <= -3.0 and g_chg <= -1.0 and s_chg <= -1.0:
                red_alerts.append(f"股金币三杀：BTC({b_chg}%)、黄金({g_chg}%)、标普({s_chg}%) 同步下挫")
        if all(isinstance(x, (int, float)) for x in (g_chg, s_chg, d_chg)):
            if g_chg <= -1.0 and s_chg <= -1.0 and d_chg >= 0.3:
                red_alerts.append(f"股金同杀 + 美元走强：黄金({g_chg}%)、标普({s_chg}%) 同跌，DXY +{d_chg}%")

    for item in (fresh_radar_alerts or []):
        if item["msg"] not in red_alerts:
            red_alerts.insert(0, item["msg"])

    level = "RED" if red_alerts else ("YELLOW" if yellow_alerts else "GREEN")
    return {
        "system_alert_level": level,
        "red_alerts": red_alerts,
        "yellow_alerts": yellow_alerts,
        "radar_triggers": [x["msg"] for x in (fresh_radar_alerts or [])],
    }


def collect_all_macro_data(run_mode: str, prefetched_quotes=None, prefetched_nyfed=None, fresh_radar_alerts=None):
    us_now = get_us_eastern_now()
    is_weekend = us_now.weekday() in (5, 6)
    fred_mode = "官方JSON API" if FRED_API_KEY else "公开CSV(无Key)"
    print(f"[INFO] 开始并发采集数据（美债主源=CNBC 24h/Yahoo实时，宏观账本FRED通道={fred_mode}）", flush=True)

    tasks = {
        "live_yields": lambda: fetch_live_treasury_bundle(us_now),
        "tga": fetch_tga_daily,
        "reserves": lambda: fetch_fred_latest("WRESBAL", 8),
        "fed_assets": lambda: fetch_fred_latest("WALCL", 6),
        "buybacks": fetch_treasury_buybacks,
        "us10y_fred": lambda: fetch_fred_latest("DGS10", 10),
        "us2y_fred": lambda: fetch_fred_latest("DGS2", 10),
        "ig_oas": lambda: fetch_fred_latest("BAMLC0A0CM", 10),
        "hy_oas": lambda: fetch_fred_latest("BAMLH0A0HYM2", 10),
        "news": lambda: fetch_macro_news_bundle(run_mode=run_mode, is_weekend=is_weekend),
    }
    if prefetched_quotes is None:
        tasks["yahoo"] = lambda: fetch_yahoo_quotes(us_now)
    if prefetched_nyfed is None:
        tasks["nyfed"] = fetch_nyfed_plumbing

    res = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        future_map = {k: pool.submit(safe_call, k, fn) for k, fn in tasks.items()}
        for k, fut in future_map.items():
            res[k] = fut.result()

    if prefetched_quotes is not None:
        res["yahoo"] = prefetched_quotes
    if prefetched_nyfed is not None:
        res["nyfed"] = prefetched_nyfed

    live_yields = res["live_yields"] if isinstance(res["live_yields"], dict) else {}
    us10y_live = live_yields.get("us10y_live")
    us2y_live = live_yields.get("us2y_live")

    base_10y = res["us10y_fred"] if isinstance(res["us10y_fred"], list) and res["us10y_fred"] else live_yields.get("tnx_series", [])
    base_2y = res["us2y_fred"] if isinstance(res["us2y_fred"], list) and res["us2y_fred"] else live_yields.get("y2_series", [])
    us10y_series = merge_live_point_into_series(base_10y, us10y_live)
    us2y_series = merge_live_point_into_series(base_2y, us2y_live)

    if us10y_live:
        print(f"[INFO] US10Y 已接入实时源：{us10y_live['last']}% | {us10y_live['source']} | {us10y_live['freshness_tag']}", flush=True)
    if us2y_live:
        print(f"[INFO] US2Y 已接入实时源：{us2y_live['last']}% | {us2y_live['source']} | {us2y_live['freshness_tag']}", flush=True)

    snapshot = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "generated_at_bjt": to_beijing(datetime.now(timezone.utc)).strftime("%Y-%m-%d %H:%M 北京时间"),
        "us_eastern_time": us_now.strftime("%Y-%m-%d %H:%M %Z"),
        "run_mode": run_mode,
        "is_weekend": is_weekend,
        "1_liquidity_pool": {
            "tga_daily": res["tga"],
            "bank_reserves_millions": res["reserves"],
            "fed_total_assets_millions": res["fed_assets"],
        },
        "2_funding_plumbing": {
            "nyfed": res["nyfed"],
            "treasury_buybacks": res["buybacks"],
        },
        "3_credit_and_rates": {
            "us10y_live": us10y_live,
            "us2y_live": us2y_live,
            "us10y": us10y_series,
            "us2y": us2y_series,
            "ig_oas_pct": res["ig_oas"],
            "hy_oas_pct": res["hy_oas"],
        },
        "4_market_check": {
            "yahoo_quotes": res["yahoo"],
        },
        "5_news_and_calendar": {
            "macro_news_headlines": res["news"],
            "calendar_reminders": check_upcoming_calendar(run_mode=run_mode, is_weekend=is_weekend),
        },
    }
    snapshot["0_data_freshness_manifest"] = build_freshness_manifest(snapshot, us_now)
    snapshot["0_hard_rule_alerts"] = evaluate_hard_alerts(snapshot, us_now, fresh_radar_alerts=fresh_radar_alerts)
    return snapshot


# ================= 8. AI 主力锁定分析引擎（方案 C 不降级 + 20 分钟重试 + 时效铁律） =================
FRESHNESS_PROMPT_RULE = """
【数据时效铁律（必须严格执行，不得违背）】：
1. 必须优先核对 JSON 中的 `0_data_freshness_manifest`（已精确标注每个指标的来源、实时状态、数据日期与 T+N）。
2. 对于标注为“实时 T+0 / 近实时 T+0”的行情与美债收益率（如 US10Y、US2Y、黄金、BTC、NQ/ES 期货、DXY、VIX），直接引用最新实时值。
3. 对于任何非实时/延迟数据（如 TGA、准备金、SOFR/EFFR、SRF、ON RRP、美债回购、IG/HY 信用利差，或休市时的美股现货指数、降级至 FRED 的收益率），**凡在正文中引用其数值，必须在数值后紧跟括号标注日期与滞后天数**，例如：`TGA 871.71B（2026-12-08, T+1）`、`准备金 2.905T（周频 2026-12-02, T+5）`、`IG OAS 0.94%（2026-12-08, T+1）`。
4. **严禁张冠李戴**：绝不可把 T+1 及以上的延迟数据描述成“当前盘中/刚刚/死守”；若处于亚欧盘时段，标普/纳指现货为前日收盘价，必须以 ES/NQ 连续期货代表当前盘中风险偏好。
"""


def build_prompt(macro_snapshot: dict) -> str:
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    run_mode = macro_snapshot.get("run_mode", "daily_brief")
    is_weekend = macro_snapshot.get("is_weekend", False)
    data_str = json.dumps(macro_snapshot, ensure_ascii=False, indent=2)

    if run_mode == "premarket_brief":
        return f"""
你是一名华尔街宏观流动性与跨资产策略总监。今天是 {today_str}（UTC），北京时间 {macro_snapshot.get("generated_at_bjt")}，当前正值美股常规盘前突击窗口（美东 {macro_snapshot.get("us_eastern_time")}，距 09:30 开盘不到 1 小时）。
以下是最新抓取的全维度数据与新闻（JSON）：
{data_str}
{FRESHNESS_PROMPT_RULE}
请用简洁、高密度的纯文本中文（不要 Markdown 表格，也不要在标题前加 # 或 * 符号），严格按以下 4 个标题输出《美股盘前突击简报》：

一、【盘前红绿灯与 08:00/08:30 数据核查】
给出 🟢绿灯 / 🟡黄灯 / 🔴红灯，并一句话概括今晚开盘最大矛盾；重点核对刚刚公布的 08:00 ET SOFR-EFFR 利差（标明其数据日期与 T+N），以及新闻中是否出现 08:30 ET 重磅经济数据（CPI/非农/PCE/失业金等）超预期冲击。

二、【亚欧盘与 23/5 夜盘跨资产速览】
精炼列出 ES/NQ 连续期货、黄金、比特币、美元指数与实时 10Y/2Y 美债收益率的最新位置与涨跌（延迟项必标日期与 T+N），并判断夜盘异动是“真流动性驱动”还是“薄盘插针假信号”。

三、【近 12 小时核心催化剂提炼】
从新闻流中挑出 2–3 条最可能主导今晚美股走势的突发消息或美联储/AI债动态。

四、【今晚 22:30 开盘攻防策略】
分别用 1–2 句话给出美股科技/AI、黄金、比特币今晚的开盘应对节奏（防回补/逢低承接/减杠杆防守）及紧盯的 1–2 个临界点。
"""

    if run_mode == "radar_scan":
        return f"""
你是一名华尔街 24 小时宏观风险监控总监。当前时间 {today_str}（UTC），北京时间 {macro_snapshot.get("generated_at_bjt")}，美东 {macro_snapshot.get("us_eastern_time")}。
静默雷达刚刚监测到市场触发以下即时异动警报：{json.dumps(macro_snapshot['0_hard_rule_alerts'].get('radar_triggers', []), ensure_ascii=False)}。
以下是同步拉取的全维度背景数据与突发新闻（JSON）：
{data_str}
{FRESHNESS_PROMPT_RULE}
请用极其精炼、直击要害的纯文本中文（不要 Markdown 表格，不要在标题前加 # 或 *），按以下 3 个标题输出《24h 异动雷达急报》：

一、【突发红警与真伪定性】
先一句话复述触发了什么红警，再立刻定性：这是“跨资产真去杠杆/宏观黑天鹅冲击”，还是“单一资产杠杆清算/薄盘假插针”？（明确区分实时 T+0 行情与尚未更新的 T+N 底层 TGA/SRF 管道）。

二、【导火索排查与跨资产联动】
结合新闻流与实时行情（BTC、黄金、ES/NQ 期货、美元、实时 10Y/2Y 美债），指出最可能的触发原因，并检查其他资产是否正在跟跌或背离（若引用滞后指标，必须标注日期与 T+N）。

三、【即时风控与操作应对】
给出未来 4–12 小时最核心的风控动作（严禁夜盘市价止损、是否等待常规盘确认、重点观察哪个反弹或破位信号）。
"""

    weekend_note = (
        "\n【周末值守指令】：当前为美东周末（财政部、美联储与传统期货休市，沿用周五收盘基线），请把分析重心放在 24h 比特币走势、周末突发宏观/地缘/AI 新闻以及下周一开盘跳空应对预案。\n"
        if is_weekend
        else ""
    )
    title_prefix = "周末值守 · " if is_weekend else ""
    return f"""
你是一名华尔街宏观流动性与跨资产策略总监。今天是 {today_str}（UTC），北京时间 {macro_snapshot.get("generated_at_bjt")}，美东时间 {macro_snapshot.get("us_eastern_time")}。
以下是程序刚从 CNBC/Yahoo 实时市场、美国财政部、纽约联储、FRED 以及全球宏观财经 RSS 抓取的全维度最新数据（JSON）：
{data_str}
{weekend_note}
{FRESHNESS_PROMPT_RULE}
【分析原则】：
- 绝不能只看单一指标（例如只看到 TGA 下降就盲目喊多）。
- 把新闻标题与前 4 维硬数据相互印证，重点排查：回购市场钱荒、美债回购异常抛售、AI 数据中心发债挤出效应、银行风控收紧、美联储官员表态，以及期货/美债/黄金/比特币是否已率先计价流动性变化。

【输出要求】：
请用简洁、高密度的纯文本中文（不要 Markdown 表格，不要在标题前加 # 或 *），严格按以下 7 个标题开头输出《{title_prefix}每日全维宏观流动性总结报告》：

一、【红绿灯总评级】
结合硬警报与新闻面，给出 🟢绿灯 / 🟡黄灯 / 🔴红灯，并用两句话点破当前最核心的宏观矛盾。

二、【四维数据与跨资产速览】
分 4 行精炼列出最关键的最新数值与变化（每项延迟数据必须带日期与 T+N，实时项体现最新价）：
• 总量水池（TGA / 准备金 / ON RRP）
• 资金管道（SOFR-EFFR 利差 / SRF 用量 / 美债回购）
• 信用与利率（实时 10Y / 实时 2Y / IG 与 HY 利差）
• 跨资产反馈（黄金 / 比特币 / ES与NQ期货 / 标普与纳指 / 美元 / VIX）

三、【近 48 小时关键新闻提炼】
筛选出真正影响美元流动性、美债/AI债供给或风险偏好的 2–4 条重点动态并一句话解读（若无重大突发，明确说明“消息面平稳”）。

四、【信号冲突检测（防单一视角与薄盘误判）】
强制核对“滞后的总量/管道账本（TGA/准备金/回购/信用利差）”与“实时 T+0 资产（10Y美债/NQ期货/黄金/比特币）”是否存在背离？说明哪一方在短期占主导。

五、【未来 7 天日历雷区】
结合 calendar_reminders 与新闻中提及的议程，列出未来一周需防范的关键事件或结算节点。

六、【多空双视角推演】
• 多头成立前提：
• 反方杀跌风险（证伪条件）：

七、【美股科技/AI、黄金与比特币交易映射】
分别用 1–2 句话给出未来 3–5 个交易日的防守/进攻节奏，以及最值得紧盯的 1–2 个观察临界点。
"""


def build_fallback_report(macro_snapshot: dict, err_reason: str, attempts: int = 5) -> str:
    """主力模型连续等待重试仍不可用时的保底输出：带完整日期与 T+N 标注的硬数据简报"""
    alerts = macro_snapshot.get("0_hard_rule_alerts", {})
    manifest = macro_snapshot.get("0_data_freshness_manifest", {})
    level = alerts.get("system_alert_level", "YELLOW")
    badge = {"RED": "🔴红灯", "YELLOW": "🟡黄灯", "GREEN": "🟢绿灯"}.get(level, "🟡黄灯")

    def _m(key, label=None):
        item = manifest.get(key)
        name = label or key
        if not item:
            return f"{name} 暂缺"
        return f"{name} {item['value']}（{item['freshness']}）"

    nyfed = macro_snapshot["2_funding_plumbing"].get("nyfed")
    spread_str = "暂缺"
    if isinstance(nyfed, dict) and nyfed.get("sofr") and nyfed.get("effr"):
        sp = round((nyfed["sofr"][0]["rate"] - nyfed["effr"][0]["rate"]) * 100, 1)
        sf = manifest.get("SOFR", {}).get("freshness", "")
        spread_str = f"{sp:+} bps（SOFR {nyfed['sofr'][0]['rate']}% / EFFR {nyfed['effr'][0]['rate']}%，{sf}）"

    alert_lines = [f"• [红警] {x}" for x in alerts.get("red_alerts", [])] + [
        f"• [黄警] {x}" for x in alerts.get("yellow_alerts", [])
    ]
    alert_block = "\n".join(alert_lines) if alert_lines else "• 无系统硬规则异动触发"

    news_list = macro_snapshot["5_news_and_calendar"].get("macro_news_headlines", [])
    news_lines = [f"• [{n.get('source')}] {n.get('title')}" for n in (news_list[:5] if isinstance(news_list, list) else [])]
    news_block = "\n".join(news_lines) if news_lines else "• 暂无最新抓到的宏观头条"

    cal_list = macro_snapshot["5_news_and_calendar"].get("calendar_reminders", [])
    cal_block = "\n".join(f"• {c}" for c in cal_list) if cal_list else "• 近期无固定缴税/季末硬日历节点"

    return (
        f"一、【红绿灯总评级（主力模型持续拥堵保底版）】\n"
        f"{badge}（注：已锁定 {GEMINI_MODEL} 不降级，连续等待重试 {attempts} 次后仍拥堵，系统已输出带时效标注的硬数据保底简报，原始错误：{err_reason[:120]}）\n"
        f"{alert_block}\n\n"
        f"二、【四维数据与跨资产速览】\n"
        f"• 总量水池：{_m('TGA')} ｜ {_m('商业银行准备金', '准备金')} ｜ {_m('ON_RRP', 'ON RRP')}\n"
        f"• 资金管道：SOFR-EFFR 利差 {spread_str} ｜ {_m('SRF')}\n"
        f"• 信用与利率：{_m('US10Y', '10Y美债')} ｜ {_m('US2Y', '2Y美债')} ｜ {_m('IG信用利差', 'IG利差')} ｜ {_m('HY信用利差', 'HY利差')}\n"
        f"• 跨资产反馈：{_m('黄金期货', '黄金')} ｜ {_m('比特币', 'BTC')} ｜ {_m('NQ期货')} ｜ {_m('ES期货')} ｜ {_m('美元指数DXY', '美元')} ｜ {_m('VIX恐慌指数', 'VIX')}\n\n"
        f"三、【近 48 小时原始新闻头条】\n"
        f"{news_block}\n\n"
        f"四、【日历雷区提醒】\n"
        f"{cal_block}"
    )


def analyze_with_gemini(macro_snapshot: dict):
    """锁定单一主力模型绝不降级；遇 503/429 拥堵按配置间隔耐心等待重试"""
    if not GEMINI_API_KEY:
        raise ValueError("缺少 GEMINI_API_KEY，请检查 GitHub Repository Secrets 配置。")

    prompt = build_prompt(macro_snapshot)
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    headers = {"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2},
    }
    if ENABLE_GOOGLE_SEARCH:
        payload["tools"] = [{"google_search": {}}]

    retry_delays = GEMINI_RETRY_WAIT_SECONDS
    max_attempts = len(retry_delays) + 1
    last_err = "unknown error"

    for attempt in range(1, max_attempts + 1):
        try:
            print(f"[INFO] 正在调用主力模型 {GEMINI_MODEL}（第 {attempt}/{max_attempts} 次尝试）...", flush=True)
            resp = requests.post(url, headers=headers, json=payload, timeout=90)

            if resp.status_code in (400, 403) and "tools" in payload:
                print(f"[WARN] {GEMINI_MODEL} 不支持联网搜索({resp.status_code})，去掉 tools 立即重试", flush=True)
                payload.pop("tools", None)
                resp = requests.post(url, headers=headers, json=payload, timeout=90)

            if resp.status_code == 200:
                result = resp.json()
                candidates = result.get("candidates") or []
                if candidates:
                    parts = candidates[0].get("content", {}).get("parts", [])
                    text = "".join(p.get("text", "") for p in parts).strip()
                    if text:
                        print(f"[INFO] 主力模型 {GEMINI_MODEL} 第 {attempt} 次调用成功", flush=True)
                        return text, GEMINI_MODEL
                last_err = f"{GEMINI_MODEL} 返回空内容"
            elif resp.status_code in (429, 500, 502, 503, 504):
                last_err = f"HTTP {resp.status_code}: {resp.text[:140]}"
            else:
                resp.raise_for_status()
        except requests.RequestException as exc:
            last_err = str(exc)

        if attempt < max_attempts:
            wait_s = retry_delays[attempt - 1]
            print(
                f"[WARN] {GEMINI_MODEL} 遇拥堵/失败（{last_err}），将在 {wait_s // 60} 分 {wait_s % 60} 秒后重试...",
                flush=True,
            )
            time.sleep(wait_s)

    print(f"[ERROR] 主力模型 {GEMINI_MODEL} 连续等待重试 {max_attempts} 次仍拥堵，输出硬数据保底简报：{last_err}", flush=True)
    return build_fallback_report(macro_snapshot, last_err, attempts=max_attempts), f"{GEMINI_MODEL}(fallback)"


# ================= 9. 构造网页数据 & 自动归档近 30 天历史 =================
def parse_report_sections(report_text: str):
    pattern = re.compile(r"(?m)^(?:#+\s*|\*\*)?([一二三四五六七]、[^\n*]+)\**")
    matches = list(pattern.finditer(report_text))
    if not matches:
        return [{"id": 1, "title": "宏观流动性实时简报", "content": report_text}]

    sections = []
    for idx, m in enumerate(matches):
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(report_text)
        sections.append({
            "id": idx + 1,
            "title": m.group(1).strip(),
            "content": report_text[start:end].strip(),
        })
    return sections


def extract_latest_buyback(buybacks):
    if not isinstance(buybacks, list) or not buybacks:
        return None
    latest = buybacks[0]

    def _to_float(keys):
        for k in keys:
            v = latest.get(k)
            if v not in (None, "", "null"):
                try:
                    return float(v)
                except ValueError:
                    pass
        return None

    def _to_billions(v):
        if v is None:
            return None
        if v > 1e7:
            return round(v / 1e9, 2)
        if v > 1000:
            return round(v / 1e3, 2)
        return round(v, 2)

    sub_b = _to_billions(_to_float(["total_par_amt_submitted", "par_amt_submitted", "total_offers_amt"]))
    acc_b = _to_billions(_to_float(["total_par_amt_accepted", "par_amt_accepted", "total_accepted_amt"]))
    ratio = round(sub_b / acc_b, 2) if (sub_b is not None and acc_b and acc_b > 0) else None
    return {
        "operation_date": latest.get("operation_date"),
        "operation_type": latest.get("operation_type"),
        "submitted_b": sub_b,
        "accepted_b": acc_b,
        "offer_to_cover": ratio,
    }


def build_web_payload(snapshot: dict, report_text: str, used_model: str = None):
    now_utc = datetime.now(timezone.utc)
    now_bjt = now_utc + timedelta(hours=8)
    run_mode = snapshot.get("run_mode", "daily_brief")
    is_weekend = snapshot.get("is_weekend", False)

    tga_list = snapshot["1_liquidity_pool"].get("tga_daily")
    res_list = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    nyfed = snapshot["2_funding_plumbing"].get("nyfed")
    buybacks = snapshot["2_funding_plumbing"].get("treasury_buybacks")
    credit = snapshot["3_credit_and_rates"]
    quotes = snapshot["4_market_check"].get("yahoo_quotes", {})

    tga_latest = tga_list[0]["tga_billions"] if isinstance(tga_list, list) and tga_list else None
    tga_chg = round(tga_list[0]["tga_billions"] - tga_list[1]["tga_billions"], 2) if isinstance(tga_list, list) and len(tga_list) >= 2 else None
    res_latest_t = round(res_list[-1]["value"] / 1e6, 3) if isinstance(res_list, list) and res_list else None

    sofr_latest = nyfed["sofr"][0]["rate"] if isinstance(nyfed, dict) and nyfed.get("sofr") else None
    effr_latest = nyfed["effr"][0]["rate"] if isinstance(nyfed, dict) and nyfed.get("effr") else None
    spread_bps = round((sofr_latest - effr_latest) * 100, 1) if (sofr_latest is not None and effr_latest is not None) else None
    srf_latest = nyfed["srf_recent"][0]["accepted_b"] if isinstance(nyfed, dict) and nyfed.get("srf_recent") else None
    rrp_latest = nyfed["on_rrp_recent"][0]["accepted_b"] if isinstance(nyfed, dict) and nyfed.get("on_rrp_recent") else None

    us10y_live = credit.get("us10y_live")
    us2y_live = credit.get("us2y_live")
    us10y_list = credit.get("us10y")
    us2y_list = credit.get("us2y")
    ig_list = credit.get("ig_oas_pct")
    hy_list = credit.get("hy_oas_pct")

    us10y_val = us10y_live["last"] if isinstance(us10y_live, dict) and us10y_live.get("last") is not None else (
        us10y_list[-1]["value"] if isinstance(us10y_list, list) and us10y_list else None
    )
    us2y_val = us2y_live["last"] if isinstance(us2y_live, dict) and us2y_live.get("last") is not None else (
        us2y_list[-1]["value"] if isinstance(us2y_list, list) and us2y_list else None
    )

    sections = parse_report_sections(report_text)
    headline = sections[0]["content"].splitlines()[0] if sections and sections[0].get("content") else "宏观流动性实时监控更新"
    tag_map = {
        "premarket_brief": "【盘前突击】",
        "radar_scan": "【24h雷达急报】",
    }
    prefix_tag = tag_map.get(run_mode, "【周末值守】" if is_weekend else "")
    if prefix_tag and prefix_tag not in headline:
        headline = f"{prefix_tag}{headline}"

    resolved_mode = run_mode if run_mode != "daily_brief" else ("weekend_watch" if is_weekend else "daily_brief")

    return {
        "schema_version": "2.0",
        "generated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "generated_at_bjt": now_bjt.strftime("%Y-%m-%d %H:%M 北京时间"),
        "date_bjt": now_bjt.strftime("%Y-%m-%d"),
        "mode": resolved_mode,
        "is_weekend": is_weekend,
        "model": used_model or GEMINI_MODEL,
        "level": snapshot["0_hard_rule_alerts"]["system_alert_level"],
        "headline": headline,
        "freshness": snapshot.get("0_data_freshness_manifest", {}),
        "alerts": snapshot["0_hard_rule_alerts"],
        "kpis": {
            "tga_billions": tga_latest,
            "tga_daily_chg_b": tga_chg,
            "bank_reserves_trillions": res_latest_t,
            "on_rrp_billions": rrp_latest,
            "sofr_pct": sofr_latest,
            "effr_pct": effr_latest,
            "sofr_effr_spread_bps": spread_bps,
            "srf_billions": srf_latest,
            "buyback_latest": extract_latest_buyback(buybacks),
            "us10y_pct": us10y_val,
            "us2y_pct": us2y_val,
            "ig_oas_pct": ig_list[-1]["value"] if isinstance(ig_list, list) and ig_list else None,
            "hy_oas_pct": hy_list[-1]["value"] if isinstance(hy_list, list) and hy_list else None,
            "markets": quotes,
        },
        "charts": {
            "tga_series": list(reversed(tga_list)) if isinstance(tga_list, list) else [],
            "reserves_series": [
                {"date": x["date"], "value_t": round(x["value"] / 1e6, 3)}
                for x in (res_list if isinstance(res_list, list) else [])
            ],
            "us10y_series": us10y_list if isinstance(us10y_list, list) else [],
            "ig_oas_series": ig_list if isinstance(ig_list, list) else [],
            "sofr_series": list(reversed(nyfed["sofr"])) if isinstance(nyfed, dict) and nyfed.get("sofr") else [],
            "srf_series": list(reversed(nyfed["srf_recent"])) if isinstance(nyfed, dict) and nyfed.get("srf_recent") else [],
        },
        "news": snapshot["5_news_and_calendar"].get("macro_news_headlines", []),
        "calendar": snapshot["5_news_and_calendar"].get("calendar_reminders", []),
        "ai_sections": sections,
        "report_text": report_text,
        "raw_snapshot": snapshot,
    }


def save_latest_and_archive(payload: dict):
    """写入 latest_report.json，同时按北京时间归档至 history/ 并自动清理 30 天前旧档"""
    with open(OUTPUT_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[INFO] 已更新 {OUTPUT_JSON_PATH}", flush=True)

    os.makedirs(HISTORY_DIR, exist_ok=True)
    now_utc = datetime.now(timezone.utc)
    now_bjt = now_utc + timedelta(hours=8)
    date_str = now_bjt.strftime("%Y-%m-%d")
    hhmm_str = now_bjt.strftime("%H%M")
    mode = payload.get("mode", "daily_brief")

    archive_id = f"{date_str}_{hhmm_str}_{mode}"
    filename = f"{archive_id}.json"
    rel_file_path = f"{HISTORY_DIR}/{filename}"

    with open(rel_file_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[INFO] 已归档历史快照：{rel_file_path}", flush=True)

    existing_items = []
    if os.path.exists(HISTORY_INDEX_PATH):
        try:
            with open(HISTORY_INDEX_PATH, "r", encoding="utf-8") as f:
                raw_idx = json.load(f)
                if isinstance(raw_idx, list):
                    existing_items = raw_idx
                elif isinstance(raw_idx, dict) and isinstance(raw_idx.get("items"), list):
                    existing_items = raw_idx["items"]
        except Exception as exc:
            print(f"[WARN] 读取 {HISTORY_INDEX_PATH} 失败，将重建索引: {exc}", flush=True)

    new_entry = {
        "id": archive_id,
        "date": date_str,
        "generated_at_bjt": payload.get("generated_at_bjt"),
        "generated_at_utc": payload.get("generated_at_utc"),
        "mode": mode,
        "level": payload.get("level", "GREEN"),
        "headline": (payload.get("headline") or "")[:90],
        "file": rel_file_path,
    }

    merged = [new_entry] + [x for x in existing_items if isinstance(x, dict) and x.get("id") != archive_id]

    cutoff_date = (now_bjt - timedelta(days=HISTORY_RETENTION_DAYS)).date()
    retained = []
    kept_filenames = {"index.json"}

    for item in merged:
        item_date_str = (item.get("date") or "")[:10]
        try:
            item_dt = datetime.strptime(item_date_str, "%Y-%m-%d").date()
            if item_dt < cutoff_date:
                continue
        except ValueError:
            pass

        item_file = item.get("file") or ""
        base_name = os.path.basename(item_file)
        if base_name and os.path.exists(os.path.join(HISTORY_DIR, base_name)):
            retained.append(item)
            kept_filenames.add(base_name)

    removed_count = 0
    for fname in os.listdir(HISTORY_DIR):
        if fname.endswith(".json") and fname not in kept_filenames:
            try:
                os.remove(os.path.join(HISTORY_DIR, fname))
                removed_count += 1
            except OSError as exc:
                print(f"[WARN] 清理旧归档 {fname} 失败: {exc}", flush=True)

    index_payload = {
        "updated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "updated_at_bjt": now_bjt.strftime("%Y-%m-%d %H:%M 北京时间"),
        "retention_days": HISTORY_RETENTION_DAYS,
        "count": len(retained),
        "items": retained,
    }
    with open(HISTORY_INDEX_PATH, "w", encoding="utf-8") as f:
        json.dump(index_payload, f, ensure_ascii=False, indent=2)

    print(
        f"[INFO] 已更新 {HISTORY_INDEX_PATH}（当前保留 {len(retained)} 条近 {HISTORY_RETENTION_DAYS} 天记录，清理过期文件 {removed_count} 个）",
        flush=True,
    )


# ================= 10. Telegram 推送（强制 IPv4 + 4 次重试 + 按行切片） =================
def _split_lines_safe(text: str, max_len: int = 3800) -> list:
    chunks = []
    cur = []
    cur_len = 0
    for line in text.splitlines():
        add_len = len(line) + 1
        if cur and cur_len + add_len > max_len:
            chunks.append("\n".join(cur))
            cur = [line]
            cur_len = add_len
        else:
            cur.append(line)
            cur_len += add_len
    if cur:
        chunks.append("\n".join(cur))
    return chunks


def send_telegram(text: str):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("[WARN] 未配置 Telegram 密钥，跳过推送。", flush=True)
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    for chunk in _split_lines_safe(text, max_len=3800):
        last_err = None
        for attempt in range(1, 5):
            try:
                resp = requests.post(
                    url,
                    json={"chat_id": TG_CHAT_ID, "text": chunk, "disable_web_page_preview": True},
                    timeout=20,
                )
                resp.raise_for_status()
                last_err = None
                break
            except requests.RequestException as exc:
                last_err = exc
                print(f"[WARN] Telegram 推送第 {attempt}/4 次失败（{exc}），5 秒后重试...", flush=True)
                time.sleep(5)
        if last_err is not None:
            raise last_err


def main():
    us_now = get_us_eastern_now()
    print(f"[INFO] 启动监控，模式={RUN_MODE}，定时触发={IS_SCHEDULED}，美东时间={us_now.strftime('%Y-%m-%d %H:%M %Z')}", flush=True)

    # 模式 A：24h 极速静默雷达（先扫盘，无新警报直接退出，0 AI 消耗）
    if RUN_MODE == "radar_scan":
        is_us_daytime_weekday = (us_now.weekday() < 5) and (8 <= us_now.hour <= 17)
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_q = pool.submit(safe_call, "YahooQuotes", lambda: fetch_yahoo_quotes(us_now))
            f_ny = pool.submit(safe_call, "NYFed", fetch_nyfed_plumbing) if is_us_daytime_weekday else None
            quotes = f_q.result()
            nyfed = f_ny.result() if f_ny else None

        if not isinstance(quotes, dict):
            quotes = {}

        candidates = evaluate_radar_candidates(quotes, nyfed, us_now)
        if not candidates:
            print("[INFO] 24h 雷达巡检平静，未触及任何异动阈值，静默结束。", flush=True)
            return

        state = load_alert_state()
        fresh_alerts = filter_cooled_alerts(candidates, state)
        if not fresh_alerts:
            print("[INFO] 触发项均在 4 小时冷却期内，防刷屏静默结束。", flush=True)
            return

        print(f"[ALERT] 触发新异动警报 {len(fresh_alerts)} 条，唤醒主力模型深度分析...", flush=True)
        snapshot = collect_all_macro_data(
            run_mode="radar_scan",
            prefetched_quotes=quotes,
            prefetched_nyfed=nyfed,
            fresh_radar_alerts=fresh_alerts,
        )
        report, used_model = analyze_with_gemini(snapshot)
        save_latest_and_archive(build_web_payload(snapshot, report, used_model=used_model))
        save_alert_state([x["key"] for x in fresh_alerts], state)

        final_msg = "⚡【24h 异动雷达急报】⚡\n\n" + report
        print(final_msg, flush=True)
        send_telegram(final_msg)
        return

    # 模式 B & C：早间全量复盘（daily_brief）或 晚间盘前突击（premarket_brief）
    effective_mode = RUN_MODE
    if IS_SCHEDULED and RUN_MODE == "premarket_brief" and (us_now.hour >= 16 or us_now.hour < 4):
        print(f"[WARN] premarket_brief 被定时队列延迟至美东 {us_now.strftime('%H:%M')}，自动转为 daily_brief", flush=True)
        effective_mode = "daily_brief"

    snapshot = collect_all_macro_data(run_mode=effective_mode)
    level = snapshot["0_hard_rule_alerts"]["system_alert_level"]
    is_weekend = snapshot.get("is_weekend", False)
    print(f"[INFO] 采集完成，模式={effective_mode}，周末={is_weekend}，硬规则评级={level}", flush=True)

    report, used_model = analyze_with_gemini(snapshot)
    save_latest_and_archive(build_web_payload(snapshot, report, used_model=used_model))

    if effective_mode == "premarket_brief":
        prefix = "🎯【晚间美股盘前突击简报】\n\n"
    elif is_weekend:
        prefix = "🌙【周末全维值守简报】\n\n"
    else:
        prefix = ""

    final_msg = prefix + report
    print(final_msg, flush=True)
    send_telegram(final_msg)


if __name__ == "__main__":
    main()
