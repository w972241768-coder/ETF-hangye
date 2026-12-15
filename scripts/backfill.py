#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回补 2020-01-01 至今的沪市行业 ETF 份额与前复权价格。

先从新浪获取 sh000001 日线确定真实交易日列表（避免对节假日发起无效请求），
再并发抓取上交所日频份额，最后抓取全篮子 ETF 日线并落盘到 data/shares.json 与 data/nav.json。
支持断点续传（已存在日期跳过）。
"""
import os
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
CFG_PATH = os.path.join(ROOT, "config", "sectors.json")

SSE_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_HEAD = {"Referer": "https://www.sse.com.cn/", "User-Agent": "Mozilla/5.0"}
SSE_SQLID = "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L"
SINA_KLINE = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
SINA_HEAD = {"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"}


def load_codes():
    cfg = json.load(open(CFG_PATH, encoding="utf-8"))
    codes = set()
    for sec in cfg["sectors"]:
        for e in sec["etfs"]:
            codes.add(e["code"])
    return sorted(codes)


def http_json(url, params=None, headers=None, timeout=25, retries=3):
    for k in range(retries + 1):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if k == retries:
                return {"__error__": f"{type(e).__name__}: {str(e)[:80]}"}
            time.sleep(0.8 + k * 0.8)
    return {"__error__": "unknown"}


def get_trading_days(start_date="20200101"):
    u = f"{SINA_KLINE}?symbol=sh000001&scale=240&ma=no&datalen=2000"
    j = http_json(u, headers=SINA_HEAD)
    if not isinstance(j, list):
        raise RuntimeError(f"Failed to fetch sh000001: {j}")
    days = sorted(x["day"].replace("-", "") for x in j if x["day"].replace("-", "") >= start_date)
    return days


def sse_one_day(dt, code_set):
    day = f"{dt[:4]}-{dt[4:6]}-{dt[6:]}"
    p = {
        "isPagination": "true", "pageHelp.pageSize": "10000",
        "pageHelp.pageNo": "1", "pageHelp.beginPage": "1",
        "pageHelp.cacheSize": "1", "pageHelp.endPage": "1",
        "sqlId": SSE_SQLID, "STAT_DATE": day,
    }
    j = http_json(SSE_URL, params=p, headers=SSE_HEAD, timeout=25, retries=2)
    if "__error__" in j:
        return dt, None
    res = j.get("result", [])
    if not res:
        return dt, {"_holiday": True}
    row = {}
    for x in res:
        c = x.get("SEC_CODE")
        if c in code_set:
            try:
                row[c] = float(x.get("TOT_VOL")) * 10000.0
            except (TypeError, ValueError):
                pass
    return dt, (row if row else {"_holiday": True})


def sina_one_etf(code, datalen=2000):
    u = f"{SINA_KLINE}?symbol=sh{code}&scale=240&ma=no&datalen={datalen}"
    j = http_json(u, headers=SINA_HEAD, timeout=25, retries=2)
    if not isinstance(j, list):
        return code, {}
    out = {}
    for x in j:
        try:
            d = x["day"].replace("-", "")
            if d >= "20200101":
                out[d] = float(x["close"])
        except (KeyError, TypeError, ValueError):
            pass
    return code, out


def main():
    os.makedirs(DATA, exist_ok=True)
    codes = load_codes()
    code_set = set(codes)
    print(f"篮子 ETF 数量: {len(codes)}")

    days = get_trading_days("20200101")
    print(f"2020-01-01 至今交易日数: {len(days)} ({days[0]} ~ {days[-1]})")

    sh_path = os.path.join(DATA, "shares.json")
    shares = json.load(open(sh_path, encoding="utf-8")) if os.path.exists(sh_path) else {}

    todo = [d for d in days if d not in shares]
    print(f"待抓取份额天数: {len(todo)}")

    if todo:
        done = 0
        failed = []
        with ThreadPoolExecutor(max_workers=10) as ex:
            futs = {ex.submit(sse_one_day, d, code_set): d for d in todo}
            for fu in as_completed(futs):
                dt, row = fu.result()
                done += 1
                if row is None:
                    failed.append(dt)
                else:
                    shares[dt] = row
                if done % 200 == 0 or done == len(todo):
                    print(f"  份额进度: {done}/{len(todo)} (失败 {len(failed)})", flush=True)
                    with open(sh_path, "w", encoding="utf-8") as f:
                        json.dump(shares, f, ensure_ascii=False, separators=(",", ":"))
        if failed:
            print(f"警告: {len(failed)} 天抓取失败: {sorted(failed)[:10]}")

    nav_path = os.path.join(DATA, "nav.json")
    nav = json.load(open(nav_path, encoding="utf-8")) if os.path.exists(nav_path) else {}
    print(f"开始抓取 {len(codes)} 只 ETF 历史前复权价格...")
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(sina_one_etf, c): c for c in codes}
        for fu in as_completed(futs):
            c, ser = fu.result()
            if ser:
                nav[c] = ser
            else:
                print(f"  [WARN] {c} 价格为空")
    with open(nav_path, "w", encoding="utf-8") as f:
        json.dump(nav, f, ensure_ascii=False, separators=(",", ":"))
    print(f"完成！shares={len(shares)} 天, nav={len(nav)} 只")


if __name__ == "__main__":
    main()
