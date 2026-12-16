import os
import re
import html
import json
import time
import socket
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from html.parser import HTMLParser
from zoneinfo import ZoneInfo
import requests
import urllib3.util.connection as urllib3_cn

# GitHub Actions 机房无公网 IPv6 出口，强制走 IPv4 彻底避免连 Telegram 报 Errno 101
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET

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

# 全美 12 只现货比特币 ETF 及发行商中文简称
ISSUER_CN_MAP = {
    "IBIT": "贝莱德",
    "FBTC": "富达",
    "GBTC": "灰度",
    "BTC": "灰度迷你信托",
    "BITB": "Bitwise",
    "ARKB": "ARK",
    "MSBT": "摩根士丹利",
    "BTCO": "景顺",
    "EZBC": "富兰克林",
    "BRRR": "Valkyrie",
    "HODL": "VanEck",
    "BTCW": "智慧树",
}
US_BTC_ETF_TICKERS = list(ISSUER_CN_MAP.keys())
CORE_ISSUERS = ("IBIT", "FBTC", "GBTC")

WEEKDAY_CN = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]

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


def format_et_date_cn(date_str: str) -> str:
    """将 2026-12-08 格式化为 12月8日（周二）"""
    try:
        d = datetime.strptime(date_str[:10], "%Y-%m-%d").date()
        return f"{d.month}月{d.day}日（{WEEKDAY_CN[d.weekday()]}）"
    except Exception:
        return date_str


def format_usd_cn(amount_m: float, signed: bool = True) -> str:
    """将百万美元转为机构研报口径：+$2.9819 亿 / -$1,097 万 / $0"""
    if amount_m is None:
        return "暂缺"
    if abs(amount_m) < 0.005:
        return "$0"
    sign = ("+" if amount_m > 0 else "-") if signed else ("-" if amount_m < 0 else "")
    abs_m = abs(amount_m)
    if abs_m >= 100.0:
        yi = abs_m / 100.0
        txt = f"{yi:.4f}".rstrip("0").rstrip(".")
        if "." in txt and len(txt.split(".")[1]) < 2:
            txt = f"{yi:.2f}"
        return f"{sign}${txt} 亿"
    wan = abs_m * 100.0
    if wan >= 100:
        return f"{sign}${wan:,.0f} 万"
    return f"{sign}${wan:.1f} 万"


def format_billions_cn(amount_b: float, signed: bool = False) -> str:
    """将十亿美元转为亿口径：50.033B -> $500.33 亿"""
    if amount_b is None:
        return "暂缺"
    yi = amount_b * 10.0
    sign = ("+" if yi > 0 else "-") if signed else ("-" if yi < 0 else "")
    return f"{sign}${abs(yi):.2f} 亿"


def calc_trading_day_lag(date_str: str, us_now: datetime) -> int:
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


def get_expected_latest_etf_date(us_now: datetime) -> str:
    """计算当前时刻理论上应该出炉的最新美股 ETF 交易日"""
    d = us_now.date()
    if d.weekday() < 5 and us_now.hour < 17:
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def normalize_date_str(val) -> str:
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


# ================= 2. 现货 ETF 双源融合抓取（SoSoValue + Farside + 跨品种 ETF） =================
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
        "issuer_cn": ISSUER_CN_MAP.get(ticker, ticker),
        "date": dt,
        "net_flow_m": round(raw_inflow / 1e6, 4) if abs(raw_inflow) > 1e4 else round(raw_inflow, 4),
        "cum_inflow_b": round(raw_cum / 1e9, 4) if raw_cum is not None else None,
        "net_assets_b": round(raw_assets / 1e9, 4) if raw_assets is not None else None,
        "value_traded_m": round(raw_traded / 1e6, 2) if raw_traded is not None else None,
        "prem_dsc_pct": round(raw_prem * 100, 3) if raw_prem is not None else None,
    }


def _fetch_soso_single_issuer(ticker: str, target_date: str, headers: dict, verbose: bool = False):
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
            parsed_rows.sort(key=lambda x: x["date"], reverse=True)
            for idx, item in enumerate(parsed_rows):
                if item["date"] == target_date:
                    if idx + 1 < len(parsed_rows) and parsed_rows[idx + 1].get("net_flow_m") is not None:
                        item["prev_day_flow_m"] = parsed_rows[idx + 1]["net_flow_m"]
                        item["sum_2d_m"] = round(item["net_flow_m"] + item["prev_day_flow_m"], 4)
                    return ticker, item, ""
            last_diag = f"{url.split('/')[-1]} 最新日期为 {parsed_rows[0]['date']}（与汇总 {target_date} 不一致）"
        except Exception as exc:
            last_diag = f"{url.split('/')[-1]} 异常: {exc}"

    if verbose and last_diag:
        print(f"[WARN] SoSoValue 单基金探针({ticker}) 未命中：{last_diag}", flush=True)
    return ticker, None, last_diag


def fetch_etf_from_sosovalue(bjt_now: datetime) -> dict:
    """SoSoValue 官方开放 API：近 60 日汇总历史 + 探针式单基金明细"""
    soso_headers = {**HEADERS, "x-soso-api-key": SOSO_API_KEY}
    url = "https://openapi.sosovalue.com/openapi/v1/etfs/summary-history"
    params = {"symbol": "BTC", "country_code": "US", "limit": 60}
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
            mkt_ratio = safe_float(_pick_field(r, ("total_net_assets_percentage", "netAssetsPercentage", "btc_ratio")))
            history.append({
                "date": dt,
                "total_net_flow_m": round(flow_usd / 1e6, 4),
                "total_value_traded_b": round(traded / 1e9, 4) if traded is not None else None,
                "total_net_assets_b": round(assets / 1e9, 4) if assets is not None else None,
                "cum_net_inflow_b": round(cum / 1e9, 4) if cum is not None else None,
                "aum_btc_mcap_pct": round(mkt_ratio * 100 if mkt_ratio and mkt_ratio < 1 else mkt_ratio, 2) if mkt_ratio is not None else None,
            })

    if not history:
        raise RuntimeError("SoSoValue 尚无已结算的 ETF 汇总记录")

    history.sort(key=lambda x: x["date"], reverse=True)
    latest_summary = history[0]
    latest_date = latest_summary["date"]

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
        "source": "SoSoValue 口径",
        "latest_date": latest_date,
        "is_complete": is_complete,
        "reported_count": len(matched_issuers),
        "total_tracked": len(US_BTC_ETF_TICKERS),
        "missing_issuers": missing_issuers,
        "pending_issuers": [],
        "latest_summary": latest_summary,
        "issuers": matched_issuers,
        "recent_history": history[:60],
    }


def fetch_cross_crypto_etfs(target_date: str) -> dict:
    """并发核查同日美国 ETH / SOL / XRP 现货 ETF 净流，识别机构是否仅抱团 BTC"""
    if not SOSO_API_KEY:
        return {}
    soso_headers = {**HEADERS, "x-soso-api-key": SOSO_API_KEY}
    url = "https://openapi.sosovalue.com/openapi/v1/etfs/summary-history"

    def _pull(sym: str):
        try:
            resp = requests.get(
                url,
                headers=soso_headers,
                params={"symbol": sym, "country_code": "US", "limit": 5},
                timeout=10,
            )
            if resp.status_code != 200:
                return sym, None
            rows = _unwrap_soso_data(resp.json())
            if not isinstance(rows, list):
                return sym, None
            for r in rows:
                dt = normalize_date_str(_pick_field(r, ("date", "dataDate", "tradeDate")))
                flow_usd = safe_float(_pick_field(r, ("total_net_inflow", "totalNetInflow")))
                if dt == target_date and flow_usd is not None:
                    flow_m = round(flow_usd / 1e6, 2)
                    return sym, {
                        "date": dt,
                        "net_flow_m": flow_m,
                        "net_flow_cn": format_usd_cn(flow_m),
                    }
            return sym, None
        except Exception:
            return sym, None

    out = {}
    with ThreadPoolExecutor(max_workers=3) as pool:
        futs = [pool.submit(_pull, s) for s in ("ETH", "SOL", "XRP")]
        for f in futs:
            sym, info = f.result()
            if info:
                out[sym] = info
    return out


class _FarsideTableParser(HTMLParser):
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
    """抓取 Farside Investors 官方 BTC ETF 表格（精准区分 '-' 待披露与 '0.0' 零申赎，18 点核心巨头到位即放行）"""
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
    tracked_cols = [c for c in col_names if c in US_BTC_ETF_TICKERS]
    parsed_days = []
    cum_row_map = {}

    for row in target_table[header_idx + 1:]:
        if len(row) < 5:
            continue
        first_cell = row[0].strip().upper()
        if first_cell == "TOTAL":
            for idx in range(1, min(len(col_names), len(row))):
                col = col_names[idx]
                v = safe_float(row[idx])
                if v is not None:
                    cum_row_map[col] = round(v / 1000.0, 4)  # Farside 总计行单位为 $M -> 转 $B
            continue

        dt = normalize_date_str(row[0])
        if not dt:
            continue

        row_map = {}
        pending_tickers = []
        for idx in range(1, min(len(col_names), len(row))):
            col = col_names[idx]
            raw = row[idx].strip()
            # 修正：Farside 表格里 '-' / '--' 表示尚未披露，仅明确为 0 / 0.0 才算零申赎
            if raw in ("", "-", "--", "TBA", "N/A"):
                if col in tracked_cols:
                    pending_tickers.append(col)
                row_map[col] = None
            else:
                row_map[col] = safe_float(raw)

        issuers = {}
        for tk in tracked_cols:
            v = row_map.get(tk)
            if v is not None:
                issuers[tk] = {
                    "ticker": tk,
                    "issuer_cn": ISSUER_CN_MAP.get(tk, tk),
                    "date": dt,
                    "net_flow_m": round(v, 4),
                }

        total_val = row_map.get("TOTAL")
        if total_val is None and issuers:
            total_val = round(sum(x["net_flow_m"] for x in issuers.values()), 4)

        if total_val is not None and issuers:
            core_ready = all(k in issuers for k in CORE_ISSUERS)
            min_needed = min(len(tracked_cols), 9)
            # 18:00 前要求零待定；18:00 后只要 IBIT/FBTC/GBTC 均已出且披露 >= 9 只即兜底放行，并标注未披露基金
            is_day_complete = core_ready and (len(issuers) >= min_needed) and (
                len(pending_tickers) == 0 or bjt_now.hour >= 18
            )
            partial_note = ""
            if is_day_complete and pending_tickers:
                partial_note = (
                    f"截至北京时间 {bjt_now.strftime('%H:%M')}，"
                    f"{' / '.join(pending_tickers)} 尚未披露，本次基于已披露的 {len(issuers)}/{len(tracked_cols)} 只先行统计"
                )

            parsed_days.append({
                "date": dt,
                "total_net_flow_m": round(total_val, 4),
                "issuers": issuers,
                "missing_issuers": list(pending_tickers),
                "pending_issuers": list(pending_tickers),
                "reported_count": len(issuers),
                "total_cols": len(tracked_cols),
                "is_complete": is_day_complete,
                "partial_release_note": partial_note,
            })

    if not parsed_days:
        raise RuntimeError("Farside 表格未解析出有效日期行")

    parsed_days.sort(key=lambda x: x["date"], reverse=True)

    for i, day in enumerate(parsed_days[:3]):
        prev_issuers = parsed_days[i + 1]["issuers"] if i + 1 < len(parsed_days) else {}
        for tk, info in day["issuers"].items():
            if tk in prev_issuers and prev_issuers[tk].get("net_flow_m") is not None:
                info["prev_day_flow_m"] = prev_issuers[tk]["net_flow_m"]
                info["sum_2d_m"] = round(info["net_flow_m"] + info["prev_day_flow_m"], 4)
            if i == 0 and tk in cum_row_map:
                info["cum_inflow_b"] = cum_row_map[tk]

    latest = parsed_days[0]
    history = [
        {
            "date": d["date"],
            "total_net_flow_m": d["total_net_flow_m"],
            "cum_net_inflow_b": cum_row_map.get("TOTAL") if idx == 0 else None,
        }
        for idx, d in enumerate(parsed_days[:60])
    ]
    by_date = {d["date"]: d for d in parsed_days[:15]}

    result = {
        "source": "Farside Investors 口径",
        "latest_date": latest["date"],
        "is_complete": latest["is_complete"],
        "reported_count": latest["reported_count"],
        "total_tracked": latest["total_cols"],
        "missing_issuers": latest["missing_issuers"],
        "pending_issuers": latest["pending_issuers"],
        "latest_summary": history[0],
        "issuers": latest["issuers"],
        "recent_history": history,
        "_by_date": by_date,
    }
    if latest.get("partial_release_note"):
        result["partial_release_note"] = latest["partial_release_note"]
    return result


def fetch_btc_etf_data(bjt_now: datetime, us_now: datetime) -> dict:
    """双源融合：SoSoValue 60 日汇总与 AUM + Farside 新日期检测与明细补齐"""
    expected_date = get_expected_latest_etf_date(us_now)
    soso_data = None
    farside_data = None

    if SOSO_API_KEY:
        try:
            soso_data = fetch_etf_from_sosovalue(bjt_now)
            print(
                f"[INFO] SoSoValue 汇总成功：最新日期={soso_data['latest_date']}（预期最新={expected_date}），"
                f"单基金已出={soso_data['reported_count']}/{soso_data['total_tracked']}",
                flush=True,
            )
        except Exception as exc:
            print(f"[WARN] SoSoValue 官方 API 失败({exc})，切换 Farside...", flush=True)
    else:
        print("[INFO] 未配置 SOSO_API_KEY，直接使用 Farside 官网解析", flush=True)

    # 修复：只要 SoSoValue 落后于预期最新交易日，也必须强制拉取 Farside 核对
    need_farside = (
        (soso_data is None)
        or (soso_data["reported_count"] < 9)
        or (soso_data["latest_date"] < expected_date)
    )
    if need_farside:
        try:
            farside_data = fetch_etf_from_farside(bjt_now)
            print(
                f"[INFO] Farside 解析成功：最新日期={farside_data['latest_date']}，"
                f"已出={farside_data['reported_count']}/{farside_data['total_tracked']}，"
                f"待定={farside_data.get('pending_issuers', [])}，完备={farside_data['is_complete']}",
                flush=True,
            )
        except Exception as exc:
            print(f"[WARN] Farside 补齐失败({exc})", flush=True)

    if soso_data is None and farside_data is None:
        raise RuntimeError("SoSoValue 与 Farside 双源均获取失败，请检查网络或 API Key")

    if soso_data is None:
        farside_data.pop("_by_date", None)
        return farside_data

    if farside_data is not None:
        by_date = farside_data.pop("_by_date", {})
        # 1) Farside 已更新到比 SoSoValue 更新的交易日
        if farside_data["latest_date"] > soso_data["latest_date"]:
            if farside_data["is_complete"]:
                print(
                    f"[INFO] Farside 已率先达到推送条件的新交易日 {farside_data['latest_date']}，优先采用 Farside 数据",
                    flush=True,
                )
                return farside_data
            print(
                f"[INFO] Farside 已出现新交易日 {farside_data['latest_date']} 但尚未出齐"
                f"（已出 {farside_data['reported_count']}/{farside_data['total_tracked']}，"
                f"待定={farside_data.get('pending_issuers', [])}），继续等待出齐或 18:00 兜底放行",
                flush=True,
            )
            # 若非强制推送，直接返回未完备的新交易日以便 main() 精准打印等待日志并静默退出
            if not FORCE_PUSH:
                return farside_data

        # 2) 同一交易日：用 Farside 补齐 SoSoValue 缺失的单基金明细
        same_day = by_date.get(soso_data["latest_date"])
        if same_day and same_day["reported_count"] > soso_data["reported_count"]:
            merged_issuers = dict(same_day["issuers"])
            merged_issuers.update(soso_data["issuers"])
            soso_data["issuers"] = merged_issuers
            soso_data["reported_count"] = len(merged_issuers)
            soso_data["total_tracked"] = max(same_day["total_cols"], len(merged_issuers))
            soso_data["pending_issuers"] = [tk for tk in same_day.get("pending_issuers", []) if tk not in merged_issuers]
            soso_data["missing_issuers"] = list(soso_data["pending_issuers"])
            soso_data["is_complete"] = same_day["is_complete"] or (
                all(k in merged_issuers for k in CORE_ISSUERS)
                and len(merged_issuers) >= 9
                and (len(soso_data["pending_issuers"]) == 0 or bjt_now.hour >= 18)
            )
            soso_data["source"] = "SoSoValue 汇总 + Farside 明细"
            if same_day.get("partial_release_note") and soso_data["pending_issuers"]:
                soso_data["partial_release_note"] = same_day["partial_release_note"]
            print(
                f"[INFO] 双源融合成功：{soso_data['latest_date']} 已补齐至 {soso_data['reported_count']}/{soso_data['total_tracked']} 只，完备={soso_data['is_complete']}",
                flush=True,
            )
            return soso_data

    # 3) 防卡死保底：北京时间 >= 13:00 且 SoSoValue 汇总已结算，即使单基金接口暂未返回也放行
    if not soso_data["is_complete"] and bjt_now.hour >= 13 and soso_data["latest_summary"].get("total_net_flow_m") is not None:
        soso_data["is_complete"] = True
        soso_data["breakdown_note"] = "单基金明细暂未返回，本次基于 SoSoValue 已结算总净流推送"
        print(
            f"[WARN] 已过北京时间 13:00 且 SoSoValue 总净流已结算，启用防卡死放行（{soso_data['latest_date']}）",
            flush=True,
        )

    return soso_data


def enrich_etf_metrics(etf_data: dict, btc_price: float) -> dict:
    """预计算所有研报级统计值：折合 BTC 枚数、连流天数、两日/五日/MTD 累计、创 X 月 X 日以来极值"""
    history = etf_data.get("recent_history", [])
    latest_date = etf_data["latest_date"]
    latest_summary = etf_data["latest_summary"]
    flows = [(x["date"], x["total_net_flow_m"]) for x in history if x.get("total_net_flow_m") is not None]

    trend = {}
    if flows:
        latest_flow = flows[0][1]
        is_inflow = latest_flow >= 0
        streak_dir = "净流入" if is_inflow else "净流出"
        streak_days = 0
        for _, f in flows:
            if (is_inflow and f >= 0) or ((not is_inflow) and f < 0):
                streak_days += 1
            else:
                break

        record_note = None
        if len(flows) >= 5:
            prev_bigger_date = None
            days_beaten = 0
            for dt, f in flows[1:]:
                if (is_inflow and f >= latest_flow) or ((not is_inflow) and f <= latest_flow):
                    prev_bigger_date = dt
                    break
                days_beaten += 1
            if days_beaten >= 5:
                if prev_bigger_date:
                    d_obj = datetime.strptime(prev_bigger_date, "%Y-%m-%d")
                    record_note = f"创 {d_obj.month} 月 {d_obj.day} 日以来最大单日{streak_dir}纪录"
                else:
                    record_note = f"创近 {len(flows)} 个交易日最大单日{streak_dir}纪录"

        ym_prefix = latest_date[:7]
        mtd_flows = [f for dt, f in flows if dt.startswith(ym_prefix)]
        mtd_sum_m = round(sum(mtd_flows), 4) if mtd_flows else None
        sum_2d_m = round(sum(f for _, f in flows[:2]), 4) if len(flows) >= 2 else latest_flow
        sum_5d_m = round(sum(f for _, f in flows[:5]), 4)
        sum_10d_m = round(sum(f for _, f in flows[:10]), 4)

        trend = {
            "latest_net_flow_m": latest_flow,
            "latest_net_flow_cn": format_usd_cn(latest_flow),
            "latest_btc_equiv": round((latest_flow * 1e6) / btc_price) if btc_price else None,
            "streak_direction": streak_dir,
            "streak_days": streak_days,
            "record_note": record_note,
            "sum_2d_m": sum_2d_m,
            "sum_2d_cn": format_usd_cn(sum_2d_m),
            "sum_5d_m": sum_5d_m,
            "sum_5d_cn": format_usd_cn(sum_5d_m),
            "sum_10d_m": sum_10d_m,
            "sum_10d_cn": format_usd_cn(sum_10d_m),
            "month_label": f"{int(latest_date[5:7])}月初至今",
            "mtd_sum_m": mtd_sum_m,
            "mtd_sum_cn": format_usd_cn(mtd_sum_m) if mtd_sum_m is not None else None,
            "cum_net_inflow_cn": format_billions_cn(latest_summary.get("cum_net_inflow_b")) if latest_summary.get("cum_net_inflow_b") is not None else None,
            "total_net_assets_cn": format_billions_cn(latest_summary.get("total_net_assets_b")) if latest_summary.get("total_net_assets_b") is not None else None,
            "aum_btc_mcap_pct": latest_summary.get("aum_btc_mcap_pct"),
            "total_value_traded_cn": format_billions_cn(latest_summary.get("total_value_traded_b")) if latest_summary.get("total_value_traded_b") is not None else None,
        }

    active_issuers = []
    zero_issuers = []
    for tk, info in etf_data.get("issuers", {}).items():
        flow_m = info.get("net_flow_m")
        if flow_m is None:
            continue
        item = dict(info)
        item["issuer_cn"] = ISSUER_CN_MAP.get(tk, tk)
        item["net_flow_cn"] = format_usd_cn(flow_m)
        if btc_price and abs(flow_m) >= 0.05:
            btc_est = round((flow_m * 1e6) / btc_price)
            item["btc_equiv"] = btc_est
            item["btc_equiv_cn"] = f"约 {'+' if btc_est > 0 else ''}{btc_est:,} 枚 BTC"
        if item.get("cum_inflow_b") is not None:
            item["cum_inflow_cn"] = format_billions_cn(item["cum_inflow_b"], signed=(item["cum_inflow_b"] < 0))
        if item.get("sum_2d_m") is not None:
            item["sum_2d_cn"] = format_usd_cn(item["sum_2d_m"])

        if abs(flow_m) < 0.005:
            zero_issuers.append(item)
        else:
            active_issuers.append(item)

    pos_list = sorted([x for x in active_issuers if x["net_flow_m"] > 0], key=lambda x: x["net_flow_m"], reverse=True)
    neg_list = sorted([x for x in active_issuers if x["net_flow_m"] < 0], key=lambda x: x["net_flow_m"])
    ordered_active = pos_list + neg_list

    etf_data["et_date_cn"] = format_et_date_cn(latest_date)
    etf_data["trend"] = trend
    etf_data["ordered_active_issuers"] = ordered_active
    etf_data["zero_flow_tickers"] = [x["ticker"] for x in zero_issuers]
    return etf_data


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

    return {"price": cb_price, "time": t_j.get("time"), "usdt_usd": usdt_usd, "hourly": hourly}


def fetch_offshore_btc_usdt():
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
            return {"venue": "Binance", "price": bn_price, "hourly": hourly}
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

    return {"venue": "OKX", "price": okx_price, "hourly": hourly}


def fetch_coinbase_premium_snapshot() -> dict:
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
        "freshness_tag": f"实时 T+0, {now_bjt.strftime('%m-%d %H:%M')} BJT",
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


# ================= 4. 机构研报级结构化输出（AI 深度版 + 保底数据版） =================
def build_issuer_lines_text(etf: dict) -> str:
    """生成清晰紧凑、适配手机 Telegram 的机构级明细行"""
    active = etf.get("ordered_active_issuers", [])
    zeros = etf.get("zero_flow_tickers", [])
    pending = etf.get("pending_issuers", [])
    trend = etf.get("trend", {})
    reported_cnt = etf.get("reported_count", len(active) + len(zeros))
    total_tracked = etf.get("total_tracked", len(US_BTC_ETF_TICKERS))

    lines = []
    for item in active:
        notes = []
        if item.get("btc_equiv_cn"):
            notes.append(item["btc_equiv_cn"])
        if item.get("sum_2d_cn") and abs(item["net_flow_m"]) >= 10:
            notes.append(f"两日合计 {item['sum_2d_cn']}")
        if item.get("cum_inflow_cn"):
            notes.append(f"历史累计 {item['cum_inflow_cn']}")
        note_str = f"（{'；'.join(notes)}）" if notes else ""
        lines.append(f"• **{item['ticker']}（{item['issuer_cn']}）：{item['net_flow_cn']}**{note_str}")

    if zeros:
        sample = " / ".join(zeros[:2])
        lines.append(f"• **{sample} 等其余 {len(zeros)} 只：$0**（无显著净申赎）")

    if pending:
        pending_names = " / ".join(f"{tk}（{ISSUER_CN_MAP.get(tk, tk)}）" for tk in pending)
        lines.append(f"• **暂未披露（待定）：{pending_names}**（截至发送时官网尚未公布，未计入下方已披露合计）")

    if not lines:
        lines.append("• 单基金明细暂未返回，本次仅结算总计到位")

    summary_notes = []
    if trend.get("record_note"):
        summary_notes.append(trend["record_note"])
    if trend.get("sum_2d_cn"):
        summary_notes.append(f"两日合计 {trend['sum_2d_cn']}")
    if trend.get("latest_btc_equiv"):
        b = trend["latest_btc_equiv"]
        summary_notes.append(f"折合约 {'+' if b > 0 else ''}{b:,} 枚 BTC")
    sum_note_str = f"（{'，'.join(summary_notes)}）" if summary_notes else ""
    total_label = f"已披露 {reported_cnt} 只总计" if pending else f"{total_tracked} 只总计"
    lines.append(f"• **{total_label}：{trend.get('latest_net_flow_cn', '暂缺')}**{sum_note_str}")
    return "\n".join(lines)


def build_prompt(payload: dict) -> str:
    etf = payload["etf"]
    cb = payload["coinbase_premium"]
    issuer_block = build_issuer_lines_text(etf)
    data_str = json.dumps(
        {
            "generated_at_bjt": payload["generated_at_bjt"],
            "us_eastern_time": payload["us_eastern_time"],
            "etf_date": etf["latest_date"],
            "etf_date_cn": etf["et_date_cn"],
            "etf_freshness": etf["freshness_tag"],
            "etf_source": etf["source"],
            "etf_pending_issuers": etf.get("pending_issuers", []),
            "etf_partial_release_note": etf.get("partial_release_note", ""),
            "etf_trend": etf.get("trend", {}),
            "etf_active_issuers": etf.get("ordered_active_issuers", []),
            "etf_zero_flow_tickers": etf.get("zero_flow_tickers", []),
            "cross_crypto_etfs": payload.get("cross_crypto_etfs", {}),
            "coinbase_premium": cb,
        },
        ensure_ascii=False,
        indent=2,
    )

    status_word = "主力结算数据已出炉（含待披露项）" if etf.get("pending_issuers") else "完整结算数据已出炉"

    return f"""
你是一名华尔街顶级加密宏观与 ETF 资金流分析师。请严格模仿下面指定的“机构研报简报”文风与结构，基于真实 JSON 数据输出一份高密度、可直接推送到 Telegram 的中文专报。

【真实数据（严禁编造任何未给出的数字）】：
{data_str}

【已为你核对好的准确明细行（第一部分直接采用，不要算错或漏项）】：
{issuer_block}

【严格格式与内容要求】：
1. 适配 Telegram 阅读：**禁止使用 Markdown 表格（不要出现 `|---|`）和 `#` 标题符号**；允许用 `**...**` 精准加粗核心数字、基金代码和结论词（程序会自动转为 Telegram 原生粗体）。
2. 严守数据时效：ETF 数据必须标明美东交易日与 `{etf['freshness_tag']}`；Coinbase 溢价必须标明 `{cb['freshness_tag']}`；若 `etf_pending_issuers` 非空，必须如实说明未披露基金，切勿将其当成 `$0`。
3. 严格按以下 4 段式结构输出（直接出正文，不要寒暄）：

【顶部两段核心定调（不加序号标题）】
- 第一段（1–2 句）：**美东时间 {etf['et_date_cn']}（{etf['freshness_tag']}）美国比特币现货 ETF {status_word}**：点出单日净流入/流出（用中文 `$亿` / `$万` 口径）、连续第几日净流入/流出，以及若 `record_note` 非空则点出阶段纪录。
- 第二段（1–2 句）：点破最关键的机构结构转折（重点剖析 **贝莱德 IBIT**、**富达 FBTC** 与 **灰度 GBTC** 谁在主导吸筹或拖后腿，是否形成双巨头合力或单核硬扛）。

一、美东 {etf['et_date_cn']} 明细（{etf['source']}）
直接完整呈现上述【准确明细行】（可在重要基金括号内用 6–10 字点睛其转折意义，如“连续两日领买”“终结连日赎回并翻正”“当日最大流出方”，切勿篡改任何数字）。

二、关键水位变化与交叉核实提醒
用 `• ` 开头写 3–4 条精炼高价值要点（每条先用 `**小标题：**` 引领）：
• **历史累计水位与月度账本：** 汇报最新历史累计净流入、总资产净值 AUM（及占比，如有）、近 2 日/5 日累计与 `{etf.get('trend', {}).get('month_label', '月初至今')}` 累计净流，看清单日反弹/回调在月度格局中的真实分量。
• **核心主力结构验证：** 点评 `IBIT` 与 `FBTC` 等主力买盘质量，并结合当前日期客观提示结构性噪音（例如季末/年末税务亏损收割换仓、套利资金或单日脉冲持续性验证；若有待披露基金一并提醒后续微调可能）。
• **Coinbase 溢价实时交叉核实（{cb['freshness_tag']}）：** 精确列出 Coinbase BTC/USD（`${cb['coinbase_btc_usd']}`）与 {cb['offshore_venue']} BTC/USDT（`${cb['offshore_btc_usdt']}`）的实时价差：原始溢价 `{cb['raw_premium_usd']:+.2f}` 美元（`{cb['raw_premium_pct']:+.4f}%`）、USDT/USD `{cb['usdt_usd_rate']}` 校正后真实美元净溢价 `{cb['usd_adjusted_premium_usd']:+.2f}` 美元（`{cb['usd_adjusted_premium_pct']:+.4f}%`），结合近 24h 均值/区间/正溢价小时占比与近 6h 动量，直接定性：**当下实时美资现货买盘是与昨夜 ETF 结算同向共振，还是出现背离预警？**
• **跨品种资金动向（仅当 `cross_crypto_etfs` 有数据时输出）：** 列出同日美国 ETH / SOL / XRP 现货 ETF 流向，判断机构资金是集中抱团 BTC 还是外溢至山寨板块。

【结尾收束段（1 段，不加标题）】
用 2 句话说明当前美东时间（`{payload['us_eastern_time']}`）所处的交易窗口、下一交易日结算预计出炉时间，以及接下来 24 小时最值得紧盯的 1–2 个验证信号（如双巨头买盘连续性、Coinbase 溢价能否站稳零轴上方）。
"""


def build_fallback_report(payload: dict, err_reason: str, attempts: int) -> str:
    """主力模型连续等待 20 分钟仍拥堵时的同风格高密度保底简报"""
    etf = payload["etf"]
    trend = etf.get("trend", {})
    cb = payload["coinbase_premium"]
    s24 = cb.get("stats_24h", {})
    cross = payload.get("cross_crypto_etfs", {})

    record_part = f"，并{trend['record_note']}" if trend.get("record_note") else ""
    partial_part = f"\n（注：{etf['partial_release_note']}）" if etf.get("partial_release_note") else ""
    issuer_block = build_issuer_lines_text(etf)

    aum_parts = []
    if trend.get("cum_net_inflow_cn"):
        aum_parts.append(f"历史累计净流入 **{trend['cum_net_inflow_cn']}**")
    if trend.get("total_net_assets_cn"):
        ratio_s = f"（占比 {trend['aum_btc_mcap_pct']}%）" if trend.get("aum_btc_mcap_pct") else ""
        aum_parts.append(f"总资产净值 AUM **{trend['total_net_assets_cn']}**{ratio_s}")
    if trend.get("mtd_sum_cn"):
        aum_parts.append(f"{trend.get('month_label', '本月')}累计 **{trend['mtd_sum_cn']}**")
    if trend.get("sum_5d_cn"):
        aum_parts.append(f"近 5 日累计 **{trend['sum_5d_cn']}**")
    level_line = "；".join(aum_parts) if aum_parts else "累计水位暂缺"

    cross_line = ""
    if cross:
        items = [f"{k} {v['net_flow_cn']}" for k, v in cross.items()]
        cross_line = f"\n• **跨品种 ETF 同日流向：** {' ｜ '.join(items)}"

    status_word = "主力结算数据已出炉" if etf.get("pending_issuers") else "完整结算数据已出炉"

    return (
        f"**美东时间 {etf['et_date_cn']}（{etf['freshness_tag']}）美国比特币现货 ETF {status_word}**："
        f"单日{trend.get('streak_direction', '净流')} **{trend.get('latest_net_flow_cn', '暂缺')}**，"
        f"录得连续第 {trend.get('streak_days', 1)} 个交易日{trend.get('streak_direction', '')}{record_part}。{partial_part}\n"
        f"（注：已锁定 {GEMINI_MODEL} 不降级，连续等待重试 {attempts} 次仍拥堵，当前为同口径数据直出版：{err_reason[:80]}）\n\n"
        f"**一、美东 {etf['et_date_cn']} 明细（{etf['source']}）**\n"
        f"{issuer_block}\n\n"
        f"**二、关键水位变化与交叉核实提醒**\n"
        f"• **历史水位与月度累计：** {level_line}。\n"
        f"• **Coinbase 溢价实时交叉核实（{cb['freshness_tag']}）：** "
        f"Coinbase **${cb['coinbase_btc_usd']}** vs {cb['offshore_venue']} **${cb['offshore_btc_usdt']}**；"
        f"原始溢价 **{cb['raw_premium_usd']:+.2f} 美元（{cb['raw_premium_pct']:+.4f}%）**，"
        f"经 USDT/USD（{cb['usdt_usd_rate']}）校正后真实美元净溢价 **{cb['usd_adjusted_premium_usd']:+.2f} 美元（{cb['usd_adjusted_premium_pct']:+.4f}%）**；"
        f"近 24h 均值 {s24.get('avg_24h_pct', 0):+.4f}%（正溢价 {s24.get('positive_hours', 0)}/{s24.get('hours_count', 0)} 小时），近 6h 动量：**{s24.get('momentum_6h', '未知')}**。"
        f"{cross_line}"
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

    print(f"[ERROR] 主力模型连续等待重试 {max_attempts} 次仍拥堵，启用机构数据直出版：{last_err}", flush=True)
    return build_fallback_report(payload, last_err, attempts=max_attempts), f"{GEMINI_MODEL}(fallback)"


# ================= 5. Telegram HTML 原生加粗推送（4 次重试 + 纯文本容错） =================
def _split_lines_safe(text: str, max_len: int = 3600) -> list:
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


def _md_bold_to_tg_html(text: str) -> str:
    escaped = html.escape(text, quote=False)
    return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", escaped)


def send_telegram(text: str):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("[WARN] 未配置 Telegram 密钥，跳过推送。", flush=True)
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    for chunk in _split_lines_safe(text, max_len=3600):
        html_chunk = _md_bold_to_tg_html(chunk)
        last_err = None
        for attempt in range(1, 5):
            try:
                resp = requests.post(
                    url,
                    json={
                        "chat_id": TG_CHAT_ID,
                        "text": html_chunk,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                    },
                    timeout=20,
                )
                if resp.status_code == 400:
                    plain_chunk = chunk.replace("**", "")
                    resp = requests.post(
                        url,
                        json={
                            "chat_id": TG_CHAT_ID,
                            "text": plain_chunk,
                            "disable_web_page_preview": True,
                        },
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
    now_utc = datetime.now(timezone.utc)
    now_bjt = to_beijing(now_utc)
    us_now = get_us_eastern_now()
    print(
        f"[INFO] 启动比特币 ETF & Coinbase 溢价专报 | 北京时间={now_bjt.strftime('%Y-%m-%d %H:%M')} | FORCE_PUSH={FORCE_PUSH}",
        flush=True,
    )

    state = load_state()
    last_pushed_date = state.get("last_pushed_etf_date", "")

    etf_data = fetch_btc_etf_data(now_bjt, us_now)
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
            f"待定：{etf_data.get('pending_issuers') or etf_data.get('missing_issuers')}），静默等待下次巡检。",
            flush=True,
        )
        return

    lag_days = calc_trading_day_lag(latest_date, us_now)
    etf_data["freshness_tag"] = f"T+{lag_days}" if lag_days >= 0 else "日期未知"

    # 并发拉取实时 T+0 Coinbase 溢价 + 同日 ETH/SOL/XRP 现货 ETF 跨品种数据
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_cb = pool.submit(fetch_coinbase_premium_snapshot)
        f_cross = pool.submit(fetch_cross_crypto_etfs, latest_date)
        cb_premium = f_cb.result()
        cross_etfs = f_cross.result()

    etf_data = enrich_etf_metrics(etf_data, btc_price=cb_premium["coinbase_btc_usd"])

    print(
        f"[INFO] 实时 Coinbase 溢价：CB=${cb_premium['coinbase_btc_usd']} vs {cb_premium['offshore_venue']}=${cb_premium['offshore_btc_usdt']} | "
        f"原始={cb_premium['raw_premium_pct']:+.4f}% | 真实USD={cb_premium['usd_adjusted_premium_pct']:+.4f}% | "
        f"跨品种ETF={list(cross_etfs.keys())}",
        flush=True,
    )

    payload = {
        "generated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "generated_at_bjt": now_bjt.strftime("%Y-%m-%d %H:%M 北京时间"),
        "us_eastern_time": us_now.strftime("%Y-%m-%d %H:%M %Z"),
        "etf": etf_data,
        "cross_crypto_etfs": cross_etfs,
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

    print(report, flush=True)
    send_telegram(report)


if __name__ == "__main__":
    main()
