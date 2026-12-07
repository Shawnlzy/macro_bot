import os
import re
import json
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo
import requests

# ================= 配置区（由 GitHub Secrets 自动注入） =================
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()
# 可选：免费申请的 FRED API Key（填了以后银行准备金、2Y美债、IG/HY利差不再超时）
FRED_API_KEY = os.getenv("FRED_API_KEY", "").strip()

# 默认使用免费层 gemini-4-hydrogen；如需绑卡升级满血版可改为 gemini-4-neon
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen").strip()
ENABLE_GOOGLE_SEARCH = os.getenv("ENABLE_GOOGLE_SEARCH", "false").lower() == "true"

# 运行模式：daily_brief（早间全量） / premarket_brief（晚间盘前） / radar_scan（24h静默雷达）
RUN_MODE = os.getenv("RUN_MODE", "daily_brief").strip().lower() or "daily_brief"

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


def get_us_eastern_now():
    """获取当前美东时间，用于准确区分周末、期货休市与美东白天窗口"""
    try:
        return datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        return datetime.now(timezone(timedelta(hours=-5)))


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


def safe_call(name: str, func):
    """单源容错包装：某个官网接口超时时，不拖垮整份日报"""
    try:
        return func()
    except Exception as exc:
        print(f"[WARN] {name} 获取失败: {exc}")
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
        print(f"[WARN] 读取 {STATE_JSON_PATH} 失败，重置状态: {exc}")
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
                    print(f"[INFO] 警报 {key} 仍在 {RADAR_COOLDOWN_HOURS}h 冷却期内，跳过重复推送")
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
    print(f"[INFO] 已更新 {STATE_JSON_PATH}（写入冷却键: {triggered_keys}）")


# ================= 2. 四维官方与 23/5 连续期货市场抓取 =================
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
        # 翻转为时间正序（最旧在前，最新在 [-1]），与下游图表和警报逻辑保持一致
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


def fetch_us10y_yahoo_backup():
    url = "https://query1.finance.yahoo.com/v8/finance/chart/%5ETNX?range=14d&interval=1d"
    j = requests.get(url, headers=HEADERS, timeout=12).json()
    res = j["chart"]["result"][0]
    timestamps = res.get("timestamp") or []
    closes = res["indicators"]["quote"][0].get("close") or []
    series = []
    for ts, val in zip(timestamps, closes):
        if val is not None:
            dt_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            yield_pct = round(val / 10.0, 3) if val > 20 else round(val, 3)
            series.append({"date": dt_str, "value": yield_pct})
    return series[-10:]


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


def _fetch_single_yahoo(name: str, sym: str):
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=7d&interval=1d"
        j = requests.get(url, headers=HEADERS, timeout=12).json()
        closes = [c for c in j["chart"]["result"][0]["indicators"]["quote"][0]["close"] if c is not None]
        if len(closes) >= 2 and closes[-2] != 0:
            pct = round((closes[-1] - closes[-2]) / closes[-2] * 100, 2)
            return name, {"last": round(closes[-1], 2), "prev": round(closes[-2], 2), "chg_pct": pct}
        if closes:
            return name, {"last": round(closes[-1], 2), "chg_pct": None}
        return name, {"error": "empty closes"}
    except Exception as exc:
        return name, {"error": str(exc)}


def fetch_yahoo_quotes():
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
        futures = [pool.submit(_fetch_single_yahoo, k, v) for k, v in symbols.items()]
        for f in futures:
            k, val = f.result()
            out[k] = val
    return out


# ================= 3. 免费新闻雷达 =================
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
            print(f"[WARN] RSS({tag}) 获取失败: {exc}")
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
        notes.append("当前为美股常规盘前突击窗口（21:43 BJT / 08:43 ET）：刚落地 08:00 SOFR 与 08:30 宏观数据，距 09:30 开盘不到 1 小时。")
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


# ================= 4. 极速静默雷达检测 =================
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
                    "msg": f"隔夜钱荒红警：SOFR 高于 EFFR 达 {spread_bps} bps",
                })
        if nyfed.get("srf_recent"):
            latest_srf = nyfed["srf_recent"][0]["accepted_b"]
            if latest_srf >= 20:
                candidates.append({
                    "key": "srf_spike",
                    "msg": f"美联储 SRF 应急借钱飙升：最新用量 {latest_srf}B",
                })

    return candidates


# ================= 5. 全维硬规则评级引擎 =================
def evaluate_hard_alerts(snapshot: dict, fresh_radar_alerts: list = None):
    red_alerts = []
    yellow_alerts = []
    is_weekend = snapshot.get("is_weekend", False)

    tga = snapshot["1_liquidity_pool"].get("tga_daily")
    if isinstance(tga, list) and len(tga) >= 2:
        diff = round(tga[0]["tga_billions"] - tga[1]["tga_billions"], 2)
        if abs(diff) >= 50:
            direction = "单日大幅抽水" if diff > 0 else "单日大幅放水"
            yellow_alerts.append(f"TGA {direction} {abs(diff)}B（最新余额 {tga[0]['tga_billions']}B）")

    res = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    if isinstance(res, list) and res:
        res_t = round(res[-1]["value"] / 1e6, 3)
        if res_t < 2.90:
            red_alerts.append(f"商业银行准备金跌破 2.90T 红线（最新 {res_t}T）")
        elif res_t < 3.00:
            yellow_alerts.append(f"商业银行准备金逼近警戒区（最新 {res_t}T）")

    plumbing = snapshot["2_funding_plumbing"].get("nyfed")
    if isinstance(plumbing, dict) and "sofr" in plumbing:
        if plumbing.get("sofr") and plumbing.get("effr"):
            spread_bps = round((plumbing["sofr"][0]["rate"] - plumbing["effr"][0]["rate"]) * 100, 1)
            if spread_bps >= 15:
                red_alerts.append(f"隔夜钱荒红警：SOFR 高于 EFFR 达 {spread_bps} bps")
            elif spread_bps >= 8:
                yellow_alerts.append(f"隔夜融资偏紧：SOFR 高于 EFFR {spread_bps} bps")

        if plumbing.get("srf_recent"):
            latest_srf = plumbing["srf_recent"][0]["accepted_b"]
            if latest_srf >= 20:
                red_alerts.append(f"银行紧急向美联储借钱：最新 SRF 用量达 {latest_srf}B")
            elif latest_srf >= 5:
                yellow_alerts.append(f"SRF 常备回购工具出现明显动用：{latest_srf}B")

        if plumbing.get("on_rrp_recent"):
            latest_rrp = plumbing["on_rrp_recent"][0]["accepted_b"]
            if latest_rrp < 20:
                yellow_alerts.append(f"ON RRP 流动性缓冲垫近乎耗尽（仅剩 {latest_rrp}B）")

    ig = snapshot["3_credit_and_rates"].get("ig_oas_pct")
    if isinstance(ig, list) and len(ig) >= 5:
        latest_ig = ig[-1]["value"]
        week_chg_bps = round((ig[-1]["value"] - ig[-5]["value"]) * 100, 1)
        if latest_ig >= 1.20 or week_chg_bps >= 12:
            red_alerts.append(f"投资级信用利差显著走阔：IG OAS {latest_ig}%（近5日变化 {week_chg_bps:+} bps）")
        elif latest_ig >= 1.05 or week_chg_bps >= 6:
            yellow_alerts.append(f"投资级信用利差承压：IG OAS {latest_ig}%（近5日变化 {week_chg_bps:+} bps）")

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
                red_alerts.append(f"23/5 期货跨资产共振杀跌：NQ({nq
