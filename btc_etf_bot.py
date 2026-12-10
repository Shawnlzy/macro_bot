import os
import re
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from html.parser import HTMLParser
from zoneinfo import ZoneInfo
import requests

# ================= 配置区（由 GitHub Secrets 自动注入） =================
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()
SOSO_API_KEY = os.getenv("SOSO_API_KEY", "").strip()

# 方案 C：锁定主力模型绝不降级；遇 503/429 拥堵每 5 分钟重试一次，共试 5 次（等待 20 分钟）
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen").strip()
_raw_retry = os.getenv("GEMINI_RETRY_WAIT_SECONDS", "300,300,300,300")
GEMINI_RETRY_WAIT_SECONDS = [
    int(x.strip()) for x in _raw_retry.split(",") if x.strip().isdigit()
] or [300, 300, 300, 300]

FORCE_PUSH = os.getenv("FORCE_PUSH", "false").lower() == "true"

STATE_PATH = "btc_etf_state.json"
LATEST_SNAPSHOT_PATH = "latest_btc_etf.json"

US_BTC_ETF_TICKERS = [
    "IBIT", "FBTC", "BITB", "ARKB", "BTCO",
    "EZBC", "BRRR", "HODL", "BTCW", "GBTC", "BTC",
]
CORE_ISSUERS = ("IBIT", "FBTC", "GBTC")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json,text/html,*/*",
}


def get_us_eastern_now() -> datetime:
    try:
        return datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        return datetime.now(timezone(timedelta(hours=-5)))


def to_beijing(dt_obj: datetime) -> datetime:
    return dt_obj.astimezone(timezone(timedelta(hours=8)))


def calc_trading_day_lag(date_str: str, us_now: datetime) -> int:
    """计算 ETF 交易日距离当前美东基准交易日相差几个交易日（T+N）"""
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


def normalize_date_str(val) -> str:
    """兼容 YYYY-MM-DD、'10 Dec 2026'、秒/毫秒时间戳，统一输出 YYYY-MM-DD"""
    if val is None or val == "":
        return ""
    if isinstance(val, (int, float)):
        ts = val / 1000.0 if val > 1e11 else float(val)
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
    s = str(val).strip()
    if s.isdigit():
        num = int(s)
        ts = num / 1000.0 if num > 1e11 else float(num)
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return s[:10]
    for fmt in ("%d %b %Y", "%d %B %Y", "%b %d, %Y", "%Y/%m/%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return ""


def safe_float(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace(",", "").replace("$", "").replace("%", "")
    if s in ("", "-", "--", "null", "None", "TBA", "N/A"):
        return None
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    try:
        return float(s)
    except ValueError:
        return None


def _pick_field(d: dict, keys: tuple):
    for k in keys:
        if k in d and d[k] not in (None, "", "null"):
            return d[k]
    return None


# ================= 1. 推送状态去重读写 =================
def load_state() -> dict:
    if not os.path.exists(STATE_PATH):
        return {"last_pushed_etf_date": ""}
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                return data
    except Exception as exc:
        print(f"[WARN] 读取 {STATE_PATH} 失败，将重置状态: {exc}", flush=True)
    return {"last_pushed_etf_date": ""}


def save_state(etf_date: str, source: str, total_flow_m: float):
    now_utc = datetime.now(timezone.utc)
    payload = {
        "last_pushed_etf_date": etf_date,
        "last_source": source,
        "last_total_net_flow_m": total_flow_m,
        "updated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "updated_at_bjt": to_beijing(now_utc).strftime("%Y-%m-%d %H:%M 北京时间"),
    }
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[INFO] 已更新去重状态 {STATE_PATH}（last_pushed_etf_date={etf_date}）", flush=True)


# ================= 2. 比特币现货 ETF 双源融合抓取（SoSoValue + Farside 补齐） =================
def _unwrap_soso_data(resp_json: dict):
    if not isinstance(resp_json, dict):
        return None
    if resp_json.get("code") not in (0, "0", None):
        raise RuntimeError(f"SoSoValue API error {resp_json.get('code')}: {resp_json.get('message')}")
    data = resp_json.get("data")
    if isinstance(data, dict):
        for k in ("list", "items", "records", "rows"):
            if isinstance(data.get(k), list):
                return data[k]
    return data


def _parse_soso_issuer_row(ticker: str, row: dict):
    if not isinstance(row, dict):
        return None
    dt = normalize_date_str(_pick_field(row, ("date", "dataDate", "tradeDate", "updateDate", "timestamp")))
    raw_inflow = safe_float(_pick_field(row, ("net_inflow", "dailyNetInflow", "netInflow", "daily_net_inflow")))
    raw_cum = safe_float(_pick_field(row, ("cum_inflow", "cumNetInflow", "cum_net_inflow")))
    raw_assets = safe_float(_pick_field(row, ("net_assets", "totalNetAssets", "netAssets")))
    raw_traded = safe_float(_pick_field(row, ("value_traded", "dailyValueTraded", "valueTraded")))
    raw_prem = safe_float(_pick_field(row, ("prem_dsc", "premDsc", "discountPremiumRate")))

    if raw_inflow is None:
        return None

    return {
        "ticker": ticker,
        "date": dt,
        "net_flow_m": round(raw_inflow / 1e6, 2) if abs(raw_inflow) > 1e4 else round(raw_inflow, 2),
        "cum_inflow_m": round(raw_cum / 1e6, 2) if raw_cum is not None else None,
        "net_assets_b": round(raw_assets / 1e9, 2) if raw_assets is not None else None,
        "value_traded_m": round(raw_traded / 1e6, 2) if raw_traded is not None else None,
        "prem_dsc_pct": round(raw_prem * 100, 3) if raw_prem is not None else None,
    }


def _fetch_soso_single_issuer(ticker: str, target_date: str, headers: dict, verbose: bool = False):
    """按 target_date 精确拉取单只 ETF 明细（优先 history，再试 market-snapshot）"""
    endpoints = [
        (f"https://openapi.sosovalue.com/openapi/v1/etfs/{ticker}/history", {"limit": 5}),
        (f"https://openapi.sosovalue.com/openapi/v1/etfs/{ticker}/market-snapshot", None),
    ]
    last_diag = ""
    for url, params in endpoints:
        try:
            resp = requests.get(url, headers=headers, params=params, timeout=12)
            if resp.status_code != 200:
                last_diag = f"{url.split('/')[-1]} HTTP {resp.status_code}: {resp.text[:100]}"
                continue
            data = _unwrap_soso_data(resp.json())
            rows = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
            parsed_rows = [r for r in (_parse_soso_issuer_row(ticker, x) for x in rows) if r]
            if not parsed_rows:
                last_diag = f"{url.split('/')[-1]} 返回无有效字段"
                continue
            for item in parsed_rows:
                if item["date"] == target_date:
                    return ticker, item, ""
            last_diag = f"{url.split('/')[-1]} 最新日期为 {parsed_rows[0]['date']}（与汇总 {target_date} 不一致）"
        except Exception as exc:
            last_diag = f"{url.split('/')[-1]} 异常: {exc}"

    if verbose and last_diag:
        print(f"[WARN] SoSoValue 单基金探针({ticker}) 未命中：{last_diag}", flush=True)
    return ticker, None, last_diag


def fetch_etf_from_sosovalue(bjt_now: datetime) -> dict:
    """SoSoValue 官方开放 API：汇总历史 + 探针式拉取单只 ETF 明细"""
    soso_headers = {**HEADERS, "x-soso-api-key": SOSO_API_KEY}
    url = "https://openapi.sosovalue.com/openapi/v1/etfs/summary-history"
    params = {"symbol": "BTC", "country_code": "US", "limit": 15}
    resp = requests.get(url, headers=soso_headers, params=params, timeout=15)
    resp.raise_for_status()
    rows = _unwrap_soso_data(resp.json())
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("SoSoValue summary-history 返回为空")

    history = []
    for r in rows:
        dt = normalize_date_str(_pick_field(r, ("date", "dataDate", "tradeDate")))
        flow_usd = safe_float(_pick_field(r, ("total_net_inflow", "totalNetInflow")))
        if dt and flow_usd is not None:
            traded = safe_float(_pick_field(r, ("total_value_traded", "totalValueTraded")))
            assets = safe_float(_pick_field(r, ("total_net_assets", "totalNetAssets")))
            cum = safe_float(_pick_field(r, ("cum_net_inflow", "cumNetInflow")))
            history.append({
                "date": dt,
                "total_net_flow_m": round(flow_usd / 1e6, 2),
                "total_value_traded_b": round(traded / 1e9, 2) if traded is not None else None,
                "total_net_assets_b": round(assets / 1e9, 2) if assets is not None else None,
                "cum_net_inflow_b": round(cum / 1e9, 2) if cum is not None else None,
            })

    if not history:
        raise RuntimeError("SoSoValue 尚无已结算的 ETF 汇总记录")

    history.sort(key=lambda x: x["date"], reverse=True)
    latest_summary = history[0]
    latest_date = latest_summary["date"]

    # 先探针试跑 IBIT，若接口支持再低并发拉剩余 10 只，避免无意义触发 429 限流
    matched_issuers = {}
    _, ibit_info, _ = _fetch_soso_single_issuer("IBIT", latest_date, soso_headers, verbose=True)
    if ibit_info:
        matched_issuers["IBIT"] = ibit_info
        others = [tk for tk in US_BTC_ETF_TICKERS if tk != "IBIT"]
        with ThreadPoolExecutor(max_workers=3) as pool:
            futs = [pool.submit(_fetch_soso_single_issuer, tk, latest_date, soso_headers, False) for tk in others]
            for f in futs:
                tk, info, _ = f.result()
                if info:
                    matched_issuers[tk] = info

    missing_issuers = [tk for tk in US_BTC_ETF_TICKERS if tk not in matched_issuers]
    core_ready = all(k in matched_issuers for k in CORE_ISSUERS)
    min_needed = 7 if bjt_now.hour >= 14 else 9
    is_complete = core_ready and (len(matched_issuers) >= min_needed)

    return {
        "source": "SoSoValue官方API",
        "latest_date": latest_date,
        "is_complete": is_complete,
        "reported_count": len(matched_issuers),
        "total_tracked": len(US_BTC_ETF_TICKERS),
        "missing_issuers": missing_issuers,
        "latest_summary": latest_summary,
        "issuers": matched_issuers,
        "recent_history": history[:10],
    }


class _FarsideTableParser(HTMLParser):
    """零第三方依赖解析 Farside HTML 表格"""
    def __init__(self):
        super().__init__()
        self.tables = []
        self._in_table = False
        self._in_row = False
        self._in_cell = False
        self._cur_table = []
        self._cur_row = []
        self._cur_text = []

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t == "table":
            self._in_table = True
            self._cur_table = []
        elif t == "tr" and self._in_table:
            self._in_row = True
            self._cur_row = []
        elif t in ("td", "th") and self._in_row:
            self._in_cell = True
            self._cur_text = []

    def handle_endtag(self, tag):
        t = tag.lower()
        if t in ("td", "th") and self._in_cell:
            self._in_cell = False
            self._cur_row.append("".join(self._cur_text).strip())
        elif t == "tr" and self._in_row:
            self._in_row = False
            if self._cur_row:
                self._cur_table.append(self._cur_row)
        elif t == "table" and self._in_table:
            self._in_table = False
            if self._cur_table:
                self.tables.append(self._cur_table)

    def handle_data(self, data):
        if self._in_cell:
            self._cur_text.append(data)


def fetch_etf_from_farside(bjt_now: datetime) -> dict:
    """抓取 Farside Investors 官方 BTC ETF 表格，保留最近 10 个交易日明细供融合补齐"""
    url = "https://farside.co.uk/btc/"
    html_text = ""

    try:
        from curl_cffi import requests as cffi_requests
        resp = cffi_requests.get(url, impersonate="chrome", timeout=20)
        resp.raise_for_status()
        html_text = resp.text
    except Exception as exc:
        print(f"[WARN] curl_cffi 请求 Farside 失败({exc})，尝试普通 requests...", flush=True)
        resp = requests.get(url, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        html_text = resp.text

    parser = _FarsideTableParser()
    parser.feed(html_text)

    target_table = None
    header_idx = -1
    for tbl in parser.tables:
        for i, row in enumerate(tbl[:5]):
            joined = " ".join(row).upper()
            if "IBIT" in joined and "FBTC" in joined and "TOTAL" in joined:
                target_table = tbl
                header_idx = i
                break
        if target_table:
            break

    if not target_table:
        raise RuntimeError("Farside 页面未找到 BTC ETF 表格（可能触发 Cloudflare 校验）")

    col_names = [c.strip().upper() for c in target_table[header_idx]]
    parsed_days = []

    for row in target_table[header_idx + 1:]:
        if len(row) < 5:
            continue
        dt = normalize_date_str(row[0])
        if not dt:
            continue
        row_map = {}
        pending_tickers = []
        for idx in range(1, min(len(col_names), len(row))):
            col = col_names[idx]
            raw = row[idx].strip()
            if raw in ("", "TBA", "N/A"):
                if col in US_BTC_ETF_TICKERS:
                    pending_tickers.append(col)
                row_map[col] = None
            elif raw in ("-", "--"):
                row_map[col] = 0.0
            else:
                row_map[col] = safe_float(raw)

        total_val = row_map.get("TOTAL")
        if total_val is not None:
            issuers = {}
            missing_issuers = []
            for tk in US_BTC_ETF_TICKERS:
                v = row_map.get(tk)
                if v is not None:
                    issuers[tk] = {"ticker": tk, "date": dt, "net_flow_m": round(v, 2)}
                else:
                    missing_issuers.append(tk)

            core_ready = all(k in issuers for k in CORE_ISSUERS)
            min_needed = 7 if bjt_now.hour >= 14 else 9
            is_day_complete = core_ready and (len(issuers) >= min_needed) and (len(pending_tickers) == 0)

            parsed_days.append({
                "date": dt,
                "total_net_flow_m": round(total_val, 2),
                "issuers": issuers,
                "missing_issuers": missing_issuers,
                "reported_count": len(issuers),
                "is_complete": is_day_complete,
            })

    if not parsed_days:
        raise RuntimeError("Farside 表格未解析出有效日期行")

    parsed_days.sort(key=lambda x: x["date"], reverse=True)
    latest = parsed_days[0]
    history = [{"date": d["date"], "total_net_flow_m": d["total_net_flow_m"]} for d in parsed_days[:10]]
    by_date = {d["date"]: d for d in parsed_days[:10]}

    return {
        "source": "Farside Investors官网",
        "latest_date": latest["date"],
        "is_complete": latest["is_complete"],
        "reported_count": latest["reported_count"],
        "total_tracked": len(US_BTC_ETF_TICKERS),
        "missing_issuers": latest["missing_issuers"],
        "latest_summary": history[0],
        "issuers": latest["issuers"],
        "recent_history": history,
        "_by_date": by_date,
    }


def fetch_btc_etf_data(bjt_now: datetime) -> dict:
    """双源融合：SoSoValue 主汇总 + Farside 自动补齐 11 只发行商明细，杜绝 0/11 卡死"""
    soso_data = None
    farside_data = None

    if SOSO_API_KEY:
        try:
            soso_data = fetch_etf_from_sosovalue(bjt_now)
            print(
                f"[INFO] SoSoValue 汇总成功：最新日期={soso_data['latest_date']}，"
                f"单基金已出={soso_data['reported_count']}/{soso_data['total_tracked']}",
                flush=True,
            )
        except Exception as exc:
            print(f"[WARN] SoSoValue 官方 API 失败({exc})，切换 Farside...", flush=True)
    else:
        print("[INFO] 未配置 SOSO_API_KEY，直接使用 Farside 官网解析", flush=True)

    # 若未配置 SoSoValue、SoSoValue 失败、或单基金明细不完整，自动拉 Farside 补齐并比对更新日期
    need_farside = (soso_data is None) or (soso_data["reported_count"] < 9)
    if need_farside:
        try:
            farside_data = fetch_etf_from_farside(bjt_now)
            print(
                f"[INFO] Farside 解析成功：最新日期={farside_data['latest_date']}，"
                f"已出={farside_data['reported_count']}/{farside_data['total_tracked']}，完备={farside_data['is_complete']}",
                flush=True,
            )
        except Exception as exc:
            print(f"[WARN] Farside 补齐失败({exc})", flush=True)

    if soso_data is None and farside_data is None:
        raise RuntimeError("SoSoValue 与 Farside 双源均获取失败，请检查网络或 API Key")

    if soso_data is None:
        farside_data.pop("_by_date", None)
        return farside_data

    # 融合策略：
    if farside_data is not None:
        by_date = farside_data.pop("_by_date", {})
        # 1) 如果 Farside 率先出齐了比 SoSoValue 更新的交易日，直接用 Farside 的新交易日
        if farside_data["latest_date"] > soso_data["latest_date"] and farside_data["is_complete"]:
            print(
                f"[INFO] Farside 已率先完整披露新交易日 {farside_data['latest_date']}，优先采用 Farside 数据",
                flush=True,
            )
            return farside_data

        # 2) 同一交易日：用 Farside 补齐 SoSoValue 缺失的 11 只单基金明细
        same_day = by_date.get(soso_data["latest_date"])
        if same_day and same_day["reported_count"] > soso_data["reported_count"]:
            merged_issuers = dict(same_day["issuers"])
            merged_issuers.update(soso_data["issuers"])
            soso_data["issuers"] = merged_issuers
            soso_data["reported_count"] = len(merged_issuers)
            soso_data["missing_issuers"] = [tk for tk in US_BTC_ETF_TICKERS if tk not in merged_issuers]
            soso_data["is_complete"] = same_day["is_complete"] or (
                all(k in merged_issuers for k in CORE_ISSUERS) and len(merged_issuers) >= 9
            )
            soso_data["source"] = "SoSoValue官方汇总 + Farside发行商明细"
            print(
                f"[INFO] 双源融合成功：{soso_data['latest_date']} 已补齐至 {soso_data['reported_count']}/11 只，完备={soso_data['is_complete']}",
                flush=True,
            )
            return soso_data

    # 3) 防卡死保底：若美股盘后披露窗口已过（北京时间 >= 13:00）且 SoSoValue 汇总已结算，即使缺单基金明细也放行推送
    if not soso_data["is_complete"] and bjt_now.hour >= 13 and soso_data["latest_summary"].get("total_net_flow_m") is not None:
        soso_data["is_complete"] = True
        soso_data["breakdown_note"] = "单基金明细接口暂未返回，本次基于 SoSoValue 已结算总净流推送"
        print(
            f"[WARN] 已过北京时间 13:00 且 SoSoValue 总净流已结算，启用防卡死放行（{soso_data['latest_date']}）",
            flush=True,
        )

    return soso_data


def compute_etf_trend_stats(recent_history: list) -> dict:
    """计算近 5 日/10 日累计净流与连续流入/流出天数"""
    if not recent_history:
        return {}
    flows = [x["total_net_flow_m"] for x in recent_history if x.get("total_net_flow_m") is not None]
    if not flows:
        return {}

    streak_dir = "净流入" if flows[0] >= 0 else "净流出"
    streak_days = 0
    for f in flows:
        if (flows[0] >= 0 and f >= 0) or (flows[0] < 0 and f < 0):
            streak_days += 1
        else:
            break

    return {
        "latest_net_flow_m": flows[0],
        "sum_5d_m": round(sum(flows[:5]), 2),
        "sum_10d_m": round(sum(flows[:10]), 2),
        "streak_direction": streak_dir,
        "streak_days": streak_days,
    }


# ================= 3. 比特币 Coinbase 溢价实时计算（T+0，规避美国 IP 451） =================
def fetch_coinbase_btc_and_usdt():
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_ticker = pool.submit(requests.get, "https://api.exchange.coinbase.com/products/BTC-USD/ticker", headers=HEADERS, timeout=12)
        f_candles = pool.submit(requests.get, "https://api.exchange.coinbase.com/products/BTC-USD/candles", headers=HEADERS, params={"granularity": 3600}, timeout=12)
        f_usdt = pool.submit(requests.get, "https://api.exchange.coinbase.com/products/USDT-USD/ticker", headers=HEADERS, timeout=12)

        t_j = f_ticker.result().json()
        c_j = f_candles.result().json()
        try:
            u_j = f_usdt.result().json()
            usdt_usd = safe_float(u_j.get("price"))
        except Exception:
            usdt_usd = None

    cb_price = safe_float(t_j.get("price"))
    if cb_price is None:
        raise RuntimeError(f"Coinbase BTC-USD ticker 异常: {str(t_j)[:120]}")

    hourly = {}
    if isinstance(c_j, list):
        for row in c_j[:30]:
            if isinstance(row, list) and len(row) >= 5:
                ts_hour = (int(row[0]) // 3600) * 3600
                hourly[ts_hour] = float(row[4])

    return {
        "price": cb_price,
        "time": t_j.get("time"),
        "usdt_usd": usdt_usd,
        "hourly": hourly,
    }


def fetch_offshore_btc_usdt():
    """优先使用 Binance 公开行情镜像 data-api.binance.vision（美国机房免 451），失败切 OKX"""
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_p = pool.submit(
                requests.get,
                "https://data-api.binance.vision/api/v3/ticker/price",
                headers=HEADERS,
                params={"symbol": "BTCUSDT"},
                timeout=12,
            )
            f_k = pool.submit(
                requests.get,
                "https://data-api.binance.vision/api/v3/klines",
                headers=HEADERS,
                params={"symbol": "BTCUSDT", "interval": "1h", "limit": 26},
                timeout=12,
            )
            p_resp = f_p.result()
            p_resp.raise_for_status()
            k_resp = f_k.result()
            k_resp.raise_for_status()

        bn_price = safe_float(p_resp.json().get("price"))
        hourly = {}
        for k in k_resp.json():
            if isinstance(k, list) and len(k) >= 5:
                ts_hour = (int(k[0]) // 1000 // 3600) * 3600
                hourly[ts_hour] = float(k[4])

        if bn_price is not None:
            return {"venue": "Binance(data-api.binance.vision)", "price": bn_price, "hourly": hourly}
    except Exception as exc:
        print(f"[WARN] Binance Vision 获取失败({exc})，自动切换 OKX BTC-USDT...", flush=True)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_p = pool.submit(
            requests.get,
            "https://www.okx.com/api/v5/market/ticker",
            headers=HEADERS,
            params={"instId": "BTC-USDT"},
            timeout=12,
        )
        f_k = pool.submit(
            requests.get,
            "https://www.okx.com/api/v5/market/candles",
            headers=HEADERS,
            params={"instId": "BTC-USDT", "bar": "1H", "limit": 26},
            timeout=12,
        )
        p_j = f_p.result().json()
        k_j = f_k.result().json()

    okx_price = safe_float((p_j.get("data") or [{}])[0].get("last"))
    if okx_price is None:
        raise RuntimeError("OKX BTC-USDT 备用行情获取失败")

    hourly = {}
    for row in k_j.get("data") or []:
        if isinstance(row, list) and len(row) >= 5:
            ts_hour = (int(row[0]) // 1000 // 3600) * 3600
            hourly[ts_hour] = float(row[4])

    return {"venue": "OKX(备用离岸基准)", "price": okx_price, "hourly": hourly}


def fetch_coinbase_premium_snapshot() -> dict:
    """并发计算实时 T+0 Coinbase 溢价（原始溢价 + USDT 汇率校正真实美元溢价 + 24h 曲线）"""
    now_utc = datetime.now(timezone.utc)
    now_bjt = to_beijing(now_utc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_cb = pool.submit(fetch_coinbase_btc_and_usdt)
        f_off = pool.submit(fetch_offshore_btc_usdt)
        cb = f_cb.result()
        off = f_off.result()

    cb_p = cb["price"]
    off_p = off["price"]
    usdt_usd = cb.get("usdt_usd") or 1.0

    gap_usd = round(cb_p - off_p, 2)
    prem_pct = round((cb_p - off_p) / off_p * 100.0, 4)

    off_in_usd = off_p * usdt_usd
    adj_gap_usd = round(cb_p - off_in_usd, 2)
    adj_prem_pct = round((cb_p - off_in_usd) / off_in_usd * 100.0, 4)

    common_hours = sorted(set(cb["hourly"].keys()) & set(off["hourly"].keys()))[-24:]
    series_24h = []
    for ts in common_hours:
        c_val = cb["hourly"][ts]
        o_val = off["hourly"][ts]
        if o_val > 0:
            p_pct = round((c_val - o_val) / o_val * 100.0, 4)
            series_24h.append({
                "time_bjt": to_beijing(datetime.fromtimestamp(ts, tz=timezone.utc)).strftime("%m-%d %H:00"),
                "premium_pct": p_pct,
                "gap_usd": round(c_val - o_val, 2),
            })

    stats_24h = {}
    if series_24h:
        pcts = [x["premium_pct"] for x in series_24h]
        pos_cnt = sum(1 for x in pcts if x > 0)
        recent_6h = pcts[-6:]
        earlier = pcts[:-6] if len(pcts) > 6 else pcts
        avg_6h = round(sum(recent_6h) / len(recent_6h), 4)
        avg_earlier = round(sum(earlier) / len(earlier), 4)
        delta_6h = round(avg_6h - avg_earlier, 4)
        momentum = "显著走强" if delta_6h >= 0.015 else ("显著走弱" if delta_6h <= -0.015 else "基本平稳")
        stats_24h = {
            "hours_count": len(pcts),
            "avg_24h_pct": round(sum(pcts) / len(pcts), 4),
            "max_24h_pct": max(pcts),
            "min_24h_pct": min(pcts),
            "positive_hours": pos_cnt,
            "recent_6h_avg_pct": avg_6h,
            "earlier_avg_pct": avg_earlier,
            "momentum_6h": momentum,
        }

    return {
        "freshness_tag": f"实时 T+0 ({now_bjt.strftime('%Y-%m-%d %H:%M')} BJT)",
        "coinbase_btc_usd": round(cb_p, 2),
        "offshore_venue": off["venue"],
        "offshore_btc_usdt": round(off_p, 2),
        "usdt_usd_rate": round(usdt_usd, 5),
        "raw_premium_usd": gap_usd,
        "raw_premium_pct": prem_pct,
        "usd_adjusted_premium_usd": adj_gap_usd,
        "usd_adjusted_premium_pct": adj_prem_pct,
        "stats_24h": stats_24h,
        "series_24h_recent6": series_24h[-6:],
    }


# ================= 4. AI 深度解读（方案 C：锁定主力模型 + 20 分钟耐心重试） =================
def build_prompt(payload: dict) -> str:
    data_str = json.dumps(payload, ensure_ascii=False, indent=2)
    return f"""
你是一名华尔街加密机构资金流与微结构策略总监。当前北京时间 {payload['generated_at_bjt']}（美东 {payload['us_eastern_time']}）。
以下是最新结算的美国现货比特币 ETF 每日资金流数据，以及实时抓取的比特币 Coinbase 溢价数据（JSON）：
{data_str}

【数据时效铁律（必须严格执行）】：
1. 美国现货比特币 ETF 资金流为美股收盘后结算数据，引用时必须明确标明交易日日期与滞后标签（例如：`{payload['etf']['latest_date']} 交易日, {payload['etf']['freshness_tag']}`），绝不可误写成“今日盘中实时流入”。
2. Coinbase 溢价（含实时价差、USDT 校正后真实美元溢价与 24h 小时结构）为 `{payload['coinbase_premium']['freshness_tag']}`，代表此时此刻美国本土机构/现货资金的真实强弱。

【输出要求】：
请用简洁、高密度的纯文本中文（不要 Markdown 表格，不要在标题前加 # 或 * 符号），严格按以下 4 个标题输出《每日比特币 ETF 资金流 & Coinbase 溢价专报》：

一、【资金面总评级与共振信号】
给出 🟢美资强买盘 / 🟡多空分歧 / 🔴机构派发承压，并用两句话核心定性：最新结算的 ETF 资金流与当下实时 Coinbase 溢价是否同向共振，还是出现了“ETF滞后流入但实时溢价转负（或相反）”的背离预警？

二、【美国现货 BTC ETF 资金流拆解】
标明数据来源、交易日与 T+N，精炼列出：
• 单日总净流、近 5 日/10 日累计趋势与连续流入/流出天数（若有成交额或总资产 AUM 一并带出）
• 头部发行商明细：重点列出贝莱德 IBIT、富达 FBTC、ARKB、BITB、灰度 GBTC 与迷你信托 BTC 的净流入/流出（单位用 $M，清晰标出 + / - 号；若 JSON 中 `issuers` 为空则如实说明“本次仅汇总到位、单基金明细暂缺”，严禁编造数字）

三、【Coinbase 溢价实时透视（T+0）】
列出 Coinbase BTC/USD 与离岸 BTC/USDT 的实时报价、原始溢价（美元与百分比）、USDT/USD 汇率及剔除 USDT 波动后的真实美元净溢价；结合近 24 小时均值、极值、正溢价小时占比和近 6 小时动量，判断当前美国买盘是在加速吸筹还是逢高派发。

四、【未来 24 小时交易映射与临界点】
结合 ETF 申购/赎回结算滞后特性与实时 Coinbase 溢价动量，用 2–3 句话给出清晰的操作节奏（顺势承接 / 警惕假突破 / 防守观望）及最需紧盯的 1–2 个验证信号（如溢价能否重回 +0.03% 上方或守住零轴）。
"""


def build_fallback_report(payload: dict, err_reason: str, attempts: int) -> str:
    """主力模型连续等待 20 分钟重试仍拥堵时的纯数据保底输出"""
    etf = payload["etf"]
    trend = etf.get("trend", {})
    cb = payload["coinbase_premium"]
    s24 = cb.get("stats_24h", {})

    total_m = etf["latest_summary"].get("total_net_flow_m")
    total_str = f"{total_m:+.2f}M" if isinstance(total_m, (int, float)) else "暂缺"

    issuer_items = sorted(
        etf.get("issuers", {}).values(),
        key=lambda x: abs(x.get("net_flow_m") or 0),
        reverse=True,
    )
    issuer_lines = []
    for item in issuer_items[:8]:
        v = item.get("net_flow_m")
        if v is not None:
            issuer_lines.append(f"{item['ticker']} {v:+.2f}M")
    issuer_str = " ｜ ".join(issuer_lines) if issuer_lines else "明细暂缺（仅汇总到位）"

    prem_pct = cb.get("raw_premium_pct")
    adj_pct = cb.get("usd_adjusted_premium_pct")
    signal = "🟢美资买盘占优" if (isinstance(total_m, (int, float)) and total_m > 0 and isinstance(adj_pct, (int, float)) and adj_pct > 0) else (
        "🔴资金面承压" if (isinstance(total_m, (int, float)) and total_m < 0 and isinstance(adj_pct, (int, float)) and adj_pct < 0) else "🟡多空分歧"
    )

    return (
        f"一、【资金面总评级（主力模型等待 20 分钟仍拥堵保底版）】\n"
        f"{signal}（已锁定 {GEMINI_MODEL} 不降级，每 5 分钟重试共 {attempts} 次仍拥堵，原始错误：{err_reason[:100]}）\n\n"
        f"二、【美国现货 BTC ETF 资金流拆解（{etf['latest_date']}, {etf['freshness_tag']}）】\n"
        f"• 数据源：{etf['source']}（已披露 {etf['reported_count']}/{etf['total_tracked']} 只）\n"
        f"• 单日总净流：{total_str} ｜ 连续 {trend.get('streak_days', '?')} 日{trend.get('streak_direction', '')}\n"
        f"• 近 5 日累计：{trend.get('sum_5d_m', 0):+.2f}M ｜ 近 10 日累计：{trend.get('sum_10d_m', 0):+.2f}M\n"
        f"• 头部发行商：{issuer_str}\n\n"
        f"三、【Coinbase 溢价实时透视（{cb['freshness_tag']}）】\n"
        f"• Coinbase BTC/USD：${cb['coinbase_btc_usd']} ｜ {cb['offshore_venue']}：${cb['offshore_btc_usdt']}\n"
        f"• 原始溢价：{cb['raw_premium_usd']:+.2f} USD（{prem_pct:+.4f}%）\n"
        f"• USDT/USD 汇率：{cb['usdt_usd_rate']} ｜ 真实美元净溢价：{cb['usd_adjusted_premium_usd']:+.2f} USD（{adj_pct:+.4f}%）\n"
        f"• 近 24h 结构：均值 {s24.get('avg_24h_pct', 0):+.4f}% ｜ 区间 [{s24.get('min_24h_pct', 0):+.4f}%, {s24.get('max_24h_pct', 0):+.4f}%] ｜ 正溢价 {s24.get('positive_hours', 0)}/{s24.get('hours_count', 0)} 小时 ｜ 近 6h 动量：{s24.get('momentum_6h', '未知')}"
    )


def analyze_with_gemini(payload: dict):
    if not GEMINI_API_KEY:
        raise ValueError("缺少 GEMINI_API_KEY，请检查 GitHub Repository Secrets 配置。")

    prompt = build_prompt(payload)
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    headers = {"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}
    req_body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2},
    }

    retry_delays = GEMINI_RETRY_WAIT_SECONDS
    max_attempts = len(retry_delays) + 1
    last_err = "unknown error"

    for attempt in range(1, max_attempts + 1):
        try:
            print(f"[INFO] 正在调用主力模型 {GEMINI_MODEL}（第 {attempt}/{max_attempts} 次）...", flush=True)
            resp = requests.post(url, headers=headers, json=req_body, timeout=90)
            if resp.status_code == 200:
                candidates = resp.json().get("candidates") or []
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
            print(f"[WARN] {GEMINI_MODEL} 遇拥堵（{last_err}），将在 {wait_s // 60} 分 {wait_s % 60} 秒后重试...", flush=True)
            time.sleep(wait_s)

    print(f"[ERROR] 主力模型连续等待重试 {max_attempts} 次仍拥堵，启用纯数据保底报告：{last_err}", flush=True)
    return build_fallback_report(payload, last_err, attempts=max_attempts), f"{GEMINI_MODEL}(fallback)"


# ================= 5. Telegram 推送 =================
def send_telegram(text: str):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("[WARN] 未配置 Telegram 密钥，跳过推送。", flush=True)
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    for i in range(0, len(text), 3900):
        resp = requests.post(
            url,
            json={"chat_id": TG_CHAT_ID, "text": text[i : i + 3900], "disable_web_page_preview": True},
            timeout=20,
        )
        resp.raise_for_status()


def main():
    now_utc = datetime.now(timezone.utc)
    now_bjt = to_beijing(now_utc)
    us_now = get_us_eastern_now()
    print(
        f"[INFO] 启动比特币 ETF & Coinbase 溢价监控 | 北京时间={now_bjt.strftime('%Y-%m-%d %H:%M')} | FORCE_PUSH={FORCE_PUSH}",
        flush=True,
    )

    state = load_state()
    last_pushed_date = state.get("last_pushed_etf_date", "")

    etf_data = fetch_btc_etf_data(now_bjt)
    latest_date = etf_data["latest_date"]

    if not FORCE_PUSH and last_pushed_date and latest_date <= last_pushed_date:
        print(
            f"[INFO] 最新交易日 {latest_date} 已经推送过（上次推送={last_pushed_date}），静默退出。",
            flush=True,
        )
        return

    if not FORCE_PUSH and not etf_data["is_complete"]:
        print(
            f"[INFO] {latest_date} 的 ETF 数据尚未全部出齐（已出 {etf_data['reported_count']}/{etf_data['total_tracked']}，"
            f"缺失：{etf_data['missing_issuers']}），静默等待下次巡检。",
            flush=True,
        )
        return

    lag_days = calc_trading_day_lag(latest_date, us_now)
    etf_data["freshness_tag"] = f"T+{lag_days}" if lag_days >= 0 else "日期未知"
    etf_data["trend"] = compute_etf_trend_stats(etf_data.get("recent_history", []))

    cb_premium = fetch_coinbase_premium_snapshot()
    print(
        f"[INFO] 实时 Coinbase 溢价获取成功：CB=${cb_premium['coinbase_btc_usd']} vs "
        f"{cb_premium['offshore_venue']}=${cb_premium['offshore_btc_usdt']} | "
        f"原始={cb_premium['raw_premium_pct']:+.4f}% | 真实USD={cb_premium['usd_adjusted_premium_pct']:+.4f}%",
        flush=True,
    )

    payload = {
        "generated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "generated_at_bjt": now_bjt.strftime("%Y-%m-%d %H:%M 北京时间"),
        "us_eastern_time": us_now.strftime("%Y-%m-%d %H:%M %Z"),
        "etf": etf_data,
        "coinbase_premium": cb_premium,
    }

    report, used_model = analyze_with_gemini(payload)
    payload["model"] = used_model
    payload["report_text"] = report

    with open(LATEST_SNAPSHOT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    if etf_data["is_complete"]:
        save_state(
            etf_date=latest_date,
            source=etf_data["source"],
            total_flow_m=etf_data["latest_summary"].get("total_net_flow_m"),
        )

    header = f"₿【每日比特币 ETF 资金流 & Coinbase 溢价专报】({latest_date} 交易日)\n\n"
    final_msg = header + report
    print(final_msg, flush=True)
    send_telegram(final_msg)


if __name__ == "__main__":
    main()
