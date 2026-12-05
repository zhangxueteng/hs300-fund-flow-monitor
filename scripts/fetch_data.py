import json
import logging
import math
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import akshare as ak
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
LATEST_FILE = DATA_DIR / "latest.json"
HISTORY_FILE = DATA_DIR / "history.json"
TZ = ZoneInfo("Asia/Shanghai")
EASTMONEY_HOSTS = ["https://push2delay.eastmoney.com", "https://push2.eastmoney.com", "https://82.push2.eastmoney.com", "https://7.push2.eastmoney.com", "https://1.push2.eastmoney.com"]
EASTMONEY_PATH = "/api/qt/clist/get"
PAGE_SIZE = 100
MARKET_FILTERS = [
    "m:0+t:6+f:!2",
    "m:0+t:13+f:!2",
    "m:0+t:80+f:!2",
    "m:1+t:2+f:!2",
    "m:1+t:23+f:!2",
    "m:0+t:7+f:!2",
    "m:1+t:3+f:!2",
]
MAX_HISTORY_DAYS = 90

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

FIELDS = "f12,f14,f2,f3,f62,f184"
FIELDS1 = "f1,f2,f3,f4,f5,f6,f7,f8"
MARKET_FILTER = (
    "m:0+t:6+f:!2,m:0+t:13+f:!2,m:0+t:80+f:!2,"
    "m:1+t:2+f:!2,m:1+t:23+f:!2,m:0+t:7+f:!2,m:1+t:3+f:!2"
)


def atomic_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    temp.replace(path)


def get_constituents():
    frame = ak.index_stock_cons_csindex(symbol="000300")
    code_col = next(
        (c for c in ("成分券代码", "成分股代码", "证券代码") if c in frame.columns),
        None,
    )
    name_col = next(
        (c for c in ("成分券名称", "成分股名称", "证券简称") if c in frame.columns),
        None,
    )
    if frame.empty or not code_col or not name_col:
        raise RuntimeError(f"沪深300成分股接口字段异常：{list(frame.columns)}")

    stocks = {}
    for _, row in frame.iterrows():
        code = str(row[code_col]).strip().split(".")[0].zfill(6)
        if code.isdigit() and len(code) == 6:
            stocks[code] = str(row[name_col]).strip()

    if len(stocks) < 250:
        raise RuntimeError(f"沪深300成分股数量异常：{len(stocks)}")
    return stocks


def request_page(session, page, market_filter):
    params = {
        "fid": "f62",
        "po": "1",
        "pz": str(PAGE_SIZE),
        "pn": str(page),
        "np": "1",
        "fltt": "2",
        "invt": "2",
        "ut": "b2884a393a59ad64002292a3e90d46a5",
        "fs": market_filter,
        "fields": FIELDS,
        "fields1": FIELDS1,
    }
    response = None
    last_error = None
    # Rotate Eastmoney edge hosts on transient errors; use bounded backoff.
    for attempt in range(10):
        host = EASTMONEY_HOSTS[attempt % len(EASTMONEY_HOSTS)]
        try:
            response = session.get(
                host + EASTMONEY_PATH,
                params=params,
                timeout=(8, 25),
            )
            if response.status_code == 429:
                raise RuntimeError("东方财富接口返回 HTTP 429，已停止请求以避免延长限流")
            if response.status_code in (500, 502, 503, 504):
                last_error = f"HTTP {response.status_code} from {host}"
                wait = min(3 ** (attempt // len(EASTMONEY_HOSTS) + 1), 30)
                logging.warning(
                    "第%s页请求%s失败（%s），%s秒后切换节点重试",
                    page,
                    host,
                    last_error,
                    wait,
                )
                time.sleep(wait)
                continue
            response.raise_for_status()
            break
        except requests.RequestException as exc:
            last_error = str(exc)
            if attempt == 9:
                break
            wait = min(2 ** (attempt // len(EASTMONEY_HOSTS) + 1), 12)
            logging.warning(
                "第%s页请求异常（%s），%s秒后切换节点重试",
                page,
                last_error,
                wait,
            )
            time.sleep(wait)
    else:
        raise requests.HTTPError(f"东方财富所有节点均请求失败：{last_error}")
    if response.status_code >= 500:
        raise requests.HTTPError(f"东方财富服务器错误：HTTP {response.status_code}")
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data")
    if not data or data.get("diff") is None:
        raise RuntimeError(f"东方财富返回数据结构异常：{str(payload)[:300]}")
    return data


def fetch_market_flows():
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 Chrome/124.0 Safari/537.36"
            ),
            "Referer": "https://data.eastmoney.com/",
            "Accept": "application/json,text/plain,*/*",
            "Connection": "close",
        }
    )

    # Eastmoney currently caps the response page at about 100 rows even when
    # a larger pz is requested. Split the market universe into exchange/board
    # filters, then paginate each segment using the observed 100-row limit.
    merged = {}
    for filter_index, market_filter in enumerate(MARKET_FILTERS, start=1):
        first = request_page(session, 1, market_filter)
        total = int(first.get("total") or 0)
        if total <= 0:
            logging.warning(
                "市场分组%s没有返回有效数据，过滤条件=%s",
                filter_index,
                market_filter,
            )
            continue

        pages = math.ceil(total / PAGE_SIZE)
        for page in range(1, pages + 1):
            if page == 1:
                data = first
            else:
                time.sleep(1.5)
                data = request_page(session, page, market_filter)

            diff = data.get("diff") or []
            if isinstance(diff, dict):
                diff = list(diff.values())
            for item in diff:
                code = str(item.get("f12", "")).strip().zfill(6)
                if code:
                    merged[code] = item

        logging.info(
            "市场分组%s/%s完成：过滤条件=%s，接口总数=%s，累计去重=%s",
            filter_index,
            len(MARKET_FILTERS),
            market_filter,
            total,
            len(merged),
        )

    if not merged:
        raise RuntimeError("东方财富各市场分组均未返回资金流数据")
    return list(merged.values())


def number(value):
    try:
        if value is None or value == "-":
            return None
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def load_history():
    if not HISTORY_FILE.exists():
        return {}
    try:
        content = json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
        return content.get("snapshots", {}) if isinstance(content, dict) else {}
    except Exception as exc:
        logging.warning("历史缓存无法读取，将新建缓存：%s", exc)
        return {}


def build_stock(code, name, daily, history_dates):
    series = [
        snapshots_cache[day]["stocks"][code]
        for day in history_dates
        if code in snapshots_cache[day].get("stocks", {})
    ]
    series = series[-60:]

    flow = {}
    for key, count in (("1", 1), ("5", 5), ("20", 20), ("60", 60)):
        window = series[-count:]
        if len(window) == count:
            flow[key] = {
                "net": round(sum(x["net"] for x in window), 2),
                "strength": round(
                    sum(x["strength"] for x in window if x["strength"] is not None)
                    / max(1, sum(x["strength"] is not None for x in window)),
                    4,
                )
                if any(x["strength"] is not None for x in window)
                else None,
                "days": count,
            }
        else:
            flow[key] = {"net": None, "strength": None, "days": len(window)}

    streak = 0
    for item in reversed(series):
        if item["net"] > 0:
            streak += 1
        else:
            break

    latest_ratio = daily["strength"]
    five_ratio = flow["5"]["strength"]
    twenty_ratio = flow["20"]["strength"]
    strengthening = (
        latest_ratio is not None
        and five_ratio is not None
        and twenty_ratio is not None
        and latest_ratio > five_ratio > twenty_ratio
        and daily["net"] > 0
    )

    signals = []
    if streak >= 5:
        signals.append("连续5日流入")
    elif streak >= 3:
        signals.append("连续3日流入")
    if strengthening:
        signals.append("资金强度增强")
    if (
        flow["20"]["net"] is not None
        and flow["60"]["net"] is not None
        and flow["20"]["net"] > 0
        and flow["60"]["net"] > 0
    ):
        signals.append("中长期持续流入")

    return {
        "code": code,
        "name": name,
        "close": daily["close"],
        "change": daily["change"],
        "flow": flow,
        "signals": signals,
        "positive_streak": streak,
        "latest_trade_date": daily["date"],
    }


def snapshot_stocks(snapshot):
    return snapshot.get("stocks", {})


def main():
    now = datetime.now(TZ)
    snapshot_date = now.strftime("%Y-%m-%d")
    logging.info("开始采集沪深300资金流，采集日期：%s", snapshot_date)

    constituents = get_constituents()
    logging.info("沪深300成分股数量：%s", len(constituents))

    raw_records = fetch_market_flows()
    constituent_codes = set(constituents)
    daily_stocks = {}

    for item in raw_records:
        code = str(item.get("f12", "")).zfill(6)
        if code not in constituent_codes:
            continue
        net = number(item.get("f62"))
        if net is None:
            continue
        daily_stocks[code] = {
            "net": net,
            "strength": number(item.get("f184")),
            "close": number(item.get("f2")),
            "change": number(item.get("f3")),
            "date": snapshot_date,
        }

    valid = len(daily_stocks)
    logging.info("沪深300有效数据：%s/%s", valid, len(constituents))
    if valid < 240:
        raise RuntimeError(f"有效成分股仅{valid}只，低于240只；不会覆盖上次正式数据")

    snapshots = load_history()
    # 同一交易日重复运行时覆盖当天快照，不重复累加。
    snapshots[snapshot_date] = {"stocks": daily_stocks}
    dates = sorted(snapshots.keys())[-MAX_HISTORY_DAYS:]
    snapshots = {day: snapshots[day] for day in dates}
    global snapshots_cache
    snapshots_cache = snapshots

    stocks = []
    for code, name in constituents.items():
        daily = daily_stocks.get(code)
        if daily is None:
            continue
        stocks.append(build_stock(code, name, daily, dates))

    stocks.sort(key=lambda item: item["code"])
    total_flow = sum(x["flow"]["1"]["net"] or 0 for x in stocks)
    positive_count = sum(1 for x in stocks if (x["flow"]["1"]["net"] or 0) > 0)

    history_payload = {
        "updated_at": now.isoformat(),
        "description": "每日收盘后东方财富沪深300成分股主力资金快照；同日重复运行覆盖，不重复累计",
        "snapshots": snapshots,
    }
    latest_payload = {
        "status": "ok" if valid >= 285 else "partial",
        "updated_at": now.isoformat(),
        "trade_date": snapshot_date,
        "date_label": "采集日期（非交易日可能对应最近一次有效行情）",
        "source": "Eastmoney push2 via paginated market ranking API",
        "index": "沪深300",
        "constituent_count": len(constituents),
        "valid_count": valid,
        "failed_count": len(constituents) - valid,
        "history_sessions": len(dates),
        "total_daily_net_flow": round(total_flow, 2),
        "positive_count": positive_count,
        "stocks": stocks,
    }

    atomic_json(HISTORY_FILE, history_payload)
    atomic_json(LATEST_FILE, latest_payload)
    logging.info(
        "采集完成：有效%s/%s，历史快照%s天；5/20/60日指标将在积累足够交易日后自动补齐",
        valid,
        len(constituents),
        len(dates),
    )


if __name__ == "__main__":
    snapshots_cache = {}
    main()
