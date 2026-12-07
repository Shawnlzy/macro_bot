import os
import re
import json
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

# 默认使用免费层 gemini-4-hydrogen；如需绑卡升级满血版可改为 gemini-4-neon
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen").strip()
ENABLE_GOOGLE_SEARCH = os.getenv("ENABLE_GOOGLE_SEARCH", "false").lower() == "true"
ALERT_ONLY = os.getenv("ALERT_ONLY", "false").lower() == "true"
OUTPUT_JSON_PATH = "latest_report.json"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json,text/csv,application/xml,*/*",
}


def get_us_eastern_now():
    """获取当前美东时间，用于准确判断美股/美债是否处于周末休市"""
    try:
        return datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        return datetime.now(timezone(timedelta(hours=-5)))


def safe_call(name: str, func):
    """单源容错包装：某个官网接口超时时，不拖垮整份日报"""
    try:
        return func()
    except Exception as exc:
        print(f"[WARN] {name} 获取失败: {exc}")
        return {"error": str(exc)}


# ================= 1. 四维官方与市场数据抓取 =================
def fetch_fred_latest(series_id: str, n: int = 10):
    """FRED 公开 CSV 接口（压缩超时至 12 秒，避免拖垮整体耗时）"""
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
    """FRED 超时时的 10Y 美债收益率备用数据源（Yahoo Finance ^TNX）"""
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
    """美国财政部 DTS：每日 TGA 收盘余额（单位：十亿美元，最新日期在前）"""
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
    """美国财政部：最新美债回购操作记录"""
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
    """纽约联储官方 API：SOFR、EFFR、SRF、ON RRP"""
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
        if len(closes) >= 2:
            pct = round((closes[-1] - closes[-2]) / closes[-2] * 100, 2)
            return name, {"last": round(closes[-1], 2), "prev": round(closes[-2], 2), "chg_pct": pct}
        if closes:
            return name, {"last": round(closes[-1], 2), "chg_pct": None}
        return name, {"error": "empty closes"}
    except Exception as exc:
        return name, {"error": str(exc)}


def fetch_yahoo_quotes():
    """并发获取黄金、比特币、标普500、纳指100、美元指数、VIX 最新收盘与涨跌幅"""
    symbols = {
        "gold_futures": "GC=F",
        "btc_usd": "BTC-USD",
        "sp500": "^GSPC",
        "nasdaq100": "^NDX",
        "dxy": "DX-Y.NYB",
        "vix": "^VIX",
    }
    out = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(_fetch_single_yahoo, k, v) for k, v in symbols.items()]
        for f in futures:
            k, val = f.result()
            out[k] = val
    return out


# ================= 2. 免费公共新闻雷达（含周末加密/突发事件加权） =================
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


def fetch_macro_news_bundle(is_weekend: bool = False):
    """并发聚合美联储公告、CNBC 宏观/金融及定向流动性、AI 信用与比特币新闻流"""
    gnews_queries = [
        ("Macro_Plumbing", '("Treasury buyback" OR SOFR OR "repo market" OR "Fed reserves" OR TGA) when:2d'),
        ("AI_Credit_Banks", '("AI debt" OR "data center" bond OR "credit spreads" OR "bank lending" Fed) when:2d'),
        ("Gold_BTC_Liquidity", '(gold OR bitcoin) (liquidity OR dollar OR Treasury OR Fed) when:2d'),
    ]
    if is_weekend:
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
    with ThreadPoolExecutor(max_workers=7) as pool:
        for batch in pool.map(_pull, feeds):
            for item in batch:
                key = item["title"].lower()
                if key not in seen_titles:
                    seen_titles.add(key)
                    all_news.append(item)

    return all_news[:34]


def check_upcoming_calendar(is_weekend: bool = False):
    """固定季度缴税日、月末/季末及周末休市窗口提醒"""
    today = datetime.now(timezone.utc).date()
    tax_dates = [(4, 15), (6, 15), (9, 15), (12, 15)]
    notes = []
    if is_weekend:
        notes.append("当前为美股/美债周末休市窗口：财政部与美联储沿用周五收盘数据，重点关注 24 小时比特币流动性定价与周末突发消息对周一开盘的跳空影响。")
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


# ================= 3. 硬规则阈值预警引擎（含黄金与比特币红灯） =================
def evaluate_hard_alerts(snapshot: dict):
    red_alerts = []
    yellow_alerts = []
    is_weekend = snapshot.get("is_weekend", False)

    # 1) TGA 单日剧烈波动
    tga = snapshot["1_liquidity_pool"].get("tga_daily")
    if isinstance(tga, list) and len(tga) >= 2:
        diff = round(tga[0]["tga_billions"] - tga[1]["tga_billions"], 2)
        if abs(diff) >= 50:
            direction = "单日大幅抽水" if diff > 0 else "单日大幅放水"
            yellow_alerts.append(f"TGA {direction} {abs(diff)}B（最新余额 {tga[0]['tga_billions']}B）")

    # 2) 商业银行准备金红线
    res = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    if isinstance(res, list) and res:
        res_t = round(res[-1]["value"] / 1e6, 3)
        if res_t < 2.90:
            red_alerts.append(f"商业银行准备金跌破 2.90T 红线（最新 {res_t}T）")
        elif res_t < 3.00:
            yellow_alerts.append(f"商业银行准备金逼近警戒区（最新 {res_t}T）")

    # 3) 资金管道（SOFR-EFFR 利差、SRF 应急借钱、ON RRP 蓄水池）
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

    # 4) 投资级企业债利差
    ig = snapshot["3_credit_and_rates"].get("ig_oas_pct")
    if isinstance(ig, list) and len(ig) >= 5:
        latest_ig = ig[-1]["value"]
        week_chg_bps = round((ig[-1]["value"] - ig[-5]["value"]) * 100, 1)
        if latest_ig >= 1.20 or week_chg_bps >= 12:
            red_alerts.append(f"投资级信用利差显著走阔：IG OAS {latest_ig}%（近5日变化 {week_chg_bps:+} bps）")
        elif latest_ig >= 1.05 or week_chg_bps >= 6:
            yellow_alerts.append(f"投资级信用利差承压：IG OAS {latest_ig}%（近5日变化 {week_chg_bps:+} bps）")

    # 5) 黄金、比特币与跨资产流动性挤兑规则
    mkt = snapshot["4_market_check"].get("yahoo_quotes", {})
    g_info = mkt.get("gold_futures") or {}
    b_info = mkt.get("btc_usd") or {}
    s_info = mkt.get("sp500") or {}
    d_info = mkt.get("dxy") or {}

    g_chg = g_info.get("chg_pct")
    b_chg = b_info.get("chg_pct")
    s_chg = s_info.get("chg_pct")
    d_chg = d_info.get("chg_pct")

    # 比特币 24/7 全天候判定（周末也会实时触发）
    if isinstance(b_chg, (int, float)):
        if b_chg <= -5.0:
            red_alerts.append(f"比特币流动性急杀红警：单日大跌 {b_chg}%（现价 ${b_info.get('last')}）")
        elif b_chg >= 6.0 and is_weekend:
            yellow_alerts.append(f"比特币周末强势拉升：单日大涨 +{b_chg}%（现价 ${b_info.get('last')}）")
        elif b_chg <= -3.0:
            yellow_alerts.append(f"比特币承压回撤：单日下跌 {b_chg}%（现价 ${b_info.get('last')}）")
        elif b_chg >= 5.0:
            yellow_alerts.append(f"比特币强势异动：单日大涨 +{b_chg}%（现价 ${b_info.get('last')}）")

    # 黄金与股金联动（工作日全量判定；周末传统市场休市，避免重复播报周五旧红警）
    if not is_weekend:
        if isinstance(g_chg, (int, float)):
            if g_chg <= -2.5:
                red_alerts.append(f"黄金流动性杀跌红警：单日大跌 {g_chg}%（现价 {g_info.get('last')}）")
            elif g_chg >= 3.0:
                red_alerts.append(f"黄金避险/宽松异动红警：单日暴涨 +{g_chg}%（现价 {g_info.get('last')}）")
            elif abs(g_chg) >= 1.5:
                yellow_alerts.append(f"黄金剧烈波动：单日变化 {g_chg:+}%（现价 {g_info.get('last')}）")

        if all(isinstance(x, (int, float)) for x in (b_chg, g_chg, s_chg)):
            if b_chg <= -3.0 and g_chg <= -1.0 and s_chg <= -1.0:
                red_alerts.append(
                    f"股金币三杀（典型美元荒补保证金信号）：BTC({b_chg}%)、黄金({g_chg}%)、标普({s_chg}%) 同步下挫"
                )
        if all(isinstance(x, (int, float)) for x in (g_chg, s_chg, d_chg)):
            if g_chg <= -1.0 and s_chg <= -1.0 and d_chg >= 0.3:
                red_alerts.append(
                    f"股金同杀 + 美元走强：黄金({g_chg}%)、标普({s_chg}%) 同跌，DXY 上涨 +{d_chg}%"
                )

    if red_alerts:
        level = "RED"
    elif yellow_alerts:
        level = "YELLOW"
    else:
        level = "GREEN"

    return {
        "system_alert_level": level,
        "red_alerts": red_alerts,
        "yellow_alerts": yellow_alerts,
    }


def collect_all_macro_data():
    us_now = get_us_eastern_now()
    is_weekend = us_now.weekday() in (5, 6)  # 5=周六, 6=周日（美东时间）

    tasks = {
        "tga": fetch_tga_daily,
        "reserves": lambda: fetch_fred_latest("WRESBAL", 8),
        "fed_assets": lambda: fetch_fred_latest("WALCL", 6),
        "nyfed": fetch_nyfed_plumbing,
        "buybacks": fetch_treasury_buybacks,
        "us10y": lambda: fetch_fred_latest("DGS10", 10),
        "us10y_backup": fetch_us10y_yahoo_backup,
        "us2y": lambda: fetch_fred_latest("DGS2", 10),
        "ig_oas": lambda: fetch_fred_latest("BAMLC0A0CM", 10),
        "hy_oas": lambda: fetch_fred_latest("BAMLH0A0HYM2", 10),
        "yahoo": fetch_yahoo_quotes,
        "broad_usd": lambda: fetch_fred_latest("DTWEXBGS", 6),
        "fred_vix": lambda: fetch_fred_latest("VIXCLS", 6),
        "news": lambda: fetch_macro_news_bundle(is_weekend=is_weekend),
    }

    res = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        future_map = {k: pool.submit(safe_call, k, fn) for k, fn in tasks.items()}
        for k, fut in future_map.items():
            res[k] = fut.result()

    # 若 FRED 10Y 美债超时失败，自动启用 Yahoo ^TNX 备用数据
    us10y_data = res["us10y"]
    if not isinstance(us10y_data, list) or not us10y_data:
        if isinstance(res["us10y_backup"], list) and res["us10y_backup"]:
            print("[INFO] FRED DGS10 不可用，已自动切换为 Yahoo ^TNX 备用 10Y 收益率数据")
            us10y_data = res["us10y_backup"]

    snapshot = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "us_eastern_time": us_now.strftime("%Y-%m-%d %H:%M %Z"),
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
            "us10y": us10y_data,
            "us2y": res["us2y"],
            "ig_oas_pct": res["ig_oas"],
            "hy_oas_pct": res["hy_oas"],
        },
        "4_market_check": {
            "yahoo_quotes": res["yahoo"],
            "fred_broad_usd": res["broad_usd"],
            "fred_vix": res["fred_vix"],
        },
        "5_news_and_calendar": {
            "macro_news_headlines": res["news"],
            "calendar_reminders": check_upcoming_calendar(is_weekend=is_weekend),
        },
    }
    snapshot["0_hard_rule_alerts"] = evaluate_hard_alerts(snapshot)
    return snapshot


# ================= 4. AI 全部信息综合分析引擎 =================
def analyze_with_gemini(macro_snapshot: dict) -> str:
    if not GEMINI_API_KEY:
        raise ValueError("缺少 GEMINI_API_KEY，请检查 GitHub Repository Secrets 配置。")

    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    is_weekend = macro_snapshot.get("is_weekend", False)

    weekend_instruction = (
        """
【周末值守特别指令】：
当前为美东周末（传统美债、财政部与美联储休市，前 3 维宏观数据沿用周五最新收盘值）。
请不要把周五的旧涨跌误报为“今日盘中异动”；请把分析重点放在：
1) 24 小时连续交易的比特币最新走势是否释放了流动性领先信号；
2) 周末突发地缘、政策、美联储表态、AI 或加密行业新闻；
3) 综合周五遗留的流动性矛盾与周末新消息，给出周一美股/黄金开盘的跳空与仓位应对预案。
"""
        if is_weekend
        else ""
    )

    prompt = f"""
你是一名华尔街宏观流动性与跨资产策略总监。今天是 {today_str}（UTC），美东时间 {macro_snapshot.get("us_eastern_time")}。
以下是程序刚从美国财政部、纽约联储、FRED、跨资产行情以及全球宏观财经 RSS 抓取的全维度最新数据（JSON）：
{json.dumps(macro_snapshot, ensure_ascii=False, indent=2)}
{weekend_instruction}
【分析原则】：
- 绝不能只看单一指标（例如只看到 TGA 下降就盲目喊多）。
- 把 5_news_and_calendar 中的财经新闻标题与前 4 维硬数据相互印证，重点排查：回购市场钱荒、美债回购异常抛售、AI 数据中心发债挤出效应、银行风控收紧、美联储官员表态，以及黄金/比特币是否已率先计价流动性收紧。

【输出要求】：
请用简洁、高密度的纯文本中文（不要使用 Markdown 表格，方便手机阅读），严格按以下 7 个标题开头输出《{"周末值守 · " if is_weekend else ""}每日全维宏观流动性总结报告》：

一、【红绿灯总评级】
结合 0_hard_rule_alerts 硬警报与新闻面，给出 🟢绿灯 / 🟡黄灯 / 🔴红灯，并用两句话点破当前最核心的宏观矛盾。

二、【四维数据与跨资产速览】
分 4 行精炼列出最关键的最新数值与变化（如为周末，注明传统市场为周五收盘基线，突出 BTC 实时变动）：
• 总量水池（TGA / 准备金 / ON RRP）
• 资金管道（SOFR-EFFR 利差 / SRF 用量 / 美债回购）
• 信用与利率（10Y / 2Y / IG 与 HY 利差）
• 跨资产反馈（黄金 / 比特币 / 标普 / 纳指 / 美元 / VIX）

三、【近 48 小时关键新闻提炼】
从抓取的官方公告与财经 RSS 中筛选出真正影响美元流动性、美债/AI债供给或风险偏好的 2–4 条重点动态，并用一句话解读其市场含义（若无重大突发，明确说明“消息面平稳”）。

四、【信号冲突检测（防单一视角误判）】
强制核对“总量数据（TGA/准备金）”与“管道压力（回购/信用利差）”及“高弹性资产（黄金/比特币）”是否存在背离？若出现冲突，说明哪一方在短期内占主导。

五、【未来 7 天日历雷区】
结合 calendar_reminders 与新闻中提及的议程，列出未来一周需防范的关键事件或结算节点。

六、【多空双视角推演】
• 多头成立前提：
• 反方杀跌风险（证伪条件）：

七、【美股科技/AI、黄金与比特币交易映射】
分别用 1–2 句话给出{"下周开盘及" if is_weekend else ""}未来 3–5 个交易日的防守/进攻节奏，以及最值得紧盯的 1–2 个观察临界点。
"""

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    headers = {"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2},
    }
    if ENABLE_GOOGLE_SEARCH:
        payload["tools"] = [{"google_search": {}}]

    resp = requests.post(url, headers=headers, json=payload, timeout=90)
    if resp.status_code != 200 and ENABLE_GOOGLE_SEARCH:
        print(f"[WARN] 联网搜索模式返回 {resp.status_code}，自动降级为 RSS+官方数据模式")
        payload.pop("tools", None)
        resp = requests.post(url, headers=headers, json=payload, timeout=90)

    resp.raise_for_status()
    result = resp.json()
    parts = result["candidates"][0].get("content", {}).get("parts", [])
    return "".join(p.get("text", "") for p in parts).strip()


# ================= 5. 生成供 GitHub Pages 网页读取的 latest_report.json =================
def parse_report_sections(report_text: str):
    """将 7 段式 AI 文本拆分为结构化数组，供网页折叠手风琴渲染"""
    pattern = re.compile(r"(?m)^([一二三四五六七]、[^\n]+)")
    matches = list(pattern.finditer(report_text))
    if not matches:
        return [{"id": 1, "title": "每日全维宏观流动性总结报告", "content": report_text}]

    sections = []
    for idx, m in enumerate(matches):
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(report_text)
        title = m.group(1).strip()
        body = report_text[start:end].strip()
        sections.append({"id": idx + 1, "title": title, "content": body})
    return sections


def build_web_payload(snapshot: dict, report_text: str):
    now_utc = datetime.now(timezone.utc)
    now_bjt = now_utc + timedelta(hours=8)
    is_weekend = snapshot.get("is_weekend", False)

    tga_list = snapshot["1_liquidity_pool"].get("tga_daily")
    res_list = snapshot["1_liquidity_pool"].get("bank_reserves_millions")
    nyfed = snapshot["2_funding_plumbing"].get("nyfed")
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

    us10y_list = credit.get("us10y")
    us2y_list = credit.get("us2y")
    ig_list = credit.get("ig_oas_pct")
    hy_list = credit.get("hy_oas_pct")

    sections = parse_report_sections(report_text)
    headline = sections[0]["content"].splitlines()[0] if sections and sections[0].get("content") else "宏观流动性每日监控更新"
    if is_weekend and "周末" not in headline:
        headline = f"【周末值守】{headline}"

    return {
        "schema_version": "2.0",
        "generated_at_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "generated_at_bjt": now_bjt.strftime("%Y-%m-%d %H:%M 北京时间"),
        "mode": "intraday_alert" if ALERT_ONLY else ("weekend_watch" if is_weekend else "daily_brief"),
        "is_weekend": is_weekend,
        "model": GEMINI_MODEL,
        "level": snapshot["0_hard_rule_alerts"]["system_alert_level"],
        "headline": headline,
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
            "us10y_pct": us10y_list[-1]["value"] if isinstance(us10y_list, list) and us10y_list else None,
            "us2y_pct": us2y_list[-1]["value"] if isinstance(us2y_list, list) and us2y_list else None,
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


def save_latest_report_json(payload: dict):
    with open(OUTPUT_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[INFO] 已成功生成 {OUTPUT_JSON_PATH}")


# ================= 6. Telegram 推送模块 =================
def send_telegram(text: str):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("[WARN] 未配置 Telegram 密钥，跳过推送。")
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
    snapshot = collect_all_macro_data()
    alerts = snapshot["0_hard_rule_alerts"]
    level = alerts["system_alert_level"]
    is_weekend = snapshot.get("is_weekend", False)
    news_cnt = len(snapshot["5_news_and_calendar"].get("macro_news_headlines", []))
    print(f"[INFO] 采集完成，周末模式={is_weekend}，模型={GEMINI_MODEL}，硬规则评级={level}，新闻条数={news_cnt}")

    if ALERT_ONLY and level != "RED":
        print("[INFO] 当前为红灯巡检模式，未触发红灯警报，静默结束。")
        return

    report = analyze_with_gemini(snapshot)
    web_payload = build_web_payload(snapshot, report)
    save_latest_report_json(web_payload)

    if ALERT_ONLY:
        prefix = "🚨【周末红灯急报】🚨\n\n" if is_weekend else "🚨【盘中红灯急报】🚨\n\n"
    else:
        prefix = "🌙【周末全维值守简报】\n\n" if is_weekend else ""

    final_msg = prefix + report
    print(final_msg)
    send_telegram(final_msg)


if __name__ == "__main__":
    main()
