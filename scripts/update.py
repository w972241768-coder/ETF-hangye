#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""申万一级行业 ETF 资金看板 · 数据更新与国家队联动分析管线

数据链：
  1. 上交所 ETF 份额日频接口（T 日份额于 T+1 公布） → data/shares.json
  2. 新浪财经日线（前复权）                         → data/nav.json + 上证指数
  3. 国家队宽基信号（拉取 national-team 基线，本地兜底）→ 计算宽基放量簇起点
  4. 按 27 个申万一级行业聚合净流入、规模占比、250日分位、国家队进场后资金跟随与历史事件研究
  → docs/data.json + docs/state.json
"""
import os
import sys
import json
import time
import bisect
import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
DOCS = os.path.join(ROOT, "docs")
CFG_PATH = os.path.join(ROOT, "config", "sectors.json")

SSE_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_HEAD = {"Referer": "https://www.sse.com.cn/", "User-Agent": "Mozilla/5.0"}
SSE_SQLID = "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L"
SINA_KLINE = ("https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
              "CN_MarketData.getKLineData")
SINA_HEAD = {"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"}

EM_STOCK_URL = "https://push2.eastmoney.com/api/qt/stock/get"
EM_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
EM_HEAD = {"Referer": "https://quote.eastmoney.com/", "User-Agent": "Mozilla/5.0"}

NT_RAW_BASE = "https://raw.githubusercontent.com/w972241768-coder/national-team/main/data"
NT_BASKET_300 = {"510300", "510310", "510330", "515330", "515390", "510360", "510380", "510320"}
NT_BASKET_ALL = NT_BASKET_300 | {
    "510050", "510210", "510500", "512100", "512050", "563360", "588000", "588080"
}

WARNINGS = []


def warn(msg):
    WARNINGS.append(msg)
    print("  [WARN] " + msg, flush=True)


def load_json(path, default):
    if not os.path.exists(path):
        return default
    try:
        return json.load(open(path, encoding="utf-8"))
    except Exception as e:
        warn(f"读取 {os.path.basename(path)} 失败：{e}")
        return default


def http_json(url, params=None, headers=None, timeout=25, retries=2):
    for k in range(retries + 1):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if k == retries:
                return {"__error__": f"{type(e).__name__}: {str(e)[:100]}"}
            time.sleep(1.0 + k)
    return {"__error__": "unknown"}


def load_sectors():
    cfg = load_json(CFG_PATH, {})
    sectors = cfg.get("sectors", [])
    code_to_sec = {}
    all_codes = []
    for s in sectors:
        for e in s["etfs"]:
            c = e["code"]
            code_to_sec[c] = (s["id"], s["name"], e["name"])
            all_codes.append(c)
    return sectors, code_to_sec, sorted(set(all_codes))


def recent_workdays(n=12):
    bj = datetime.datetime.utcnow() + datetime.timedelta(hours=8)
    out = []
    d = bj
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.strftime("%Y%m%d"))
        d -= datetime.timedelta(days=1)
    return out


def sse_one_day(dt, code_set):
    day = f"{dt[:4]}-{dt[4:6]}-{dt[6:]}" if len(dt) == 8 and "-" not in dt else dt
    p = {
        "isPagination": "true", "pageHelp.pageSize": "10000",
        "pageHelp.pageNo": "1", "pageHelp.beginPage": "1",
        "pageHelp.cacheSize": "1", "pageHelp.endPage": "1",
        "sqlId": SSE_SQLID, "STAT_DATE": day,
    }
    j = http_json(SSE_URL, params=p, headers=SSE_HEAD, timeout=30, retries=1)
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


def update_shares(base, code_set):
    days = recent_workdays(12)
    todo = [d for d in days if d not in base or (isinstance(base[d], dict) and base[d].get("_holiday"))]
    if not todo:
        print("  份额：最近 12 个工作日已全部缓存")
        return base, 0
    print(f"  份额：待补 {len(todo)} 天（{min(todo)} ~ {max(todo)}）", flush=True)
    ok, failed = 0, []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(sse_one_day, d, code_set): d for d in todo}
        for fu in as_completed(futs):
            dt, row = fu.result()
            if row is None:
                failed.append(dt)
                continue
            if row.get("_holiday"):
                try:
                    _bj = (datetime.datetime.utcnow() + datetime.timedelta(hours=8)).date()
                    _gap = (_bj - datetime.datetime.strptime(dt, "%Y%m%d").date()).days
                    if _gap <= 2:
                        continue
                except (TypeError, ValueError):
                    pass
            base[dt] = row
            if not row.get("_holiday"):
                ok += 1
    if failed:
        warn(f"上交所 {len(failed)}/{len(todo)} 天请求失败，保持基线：{','.join(sorted(failed))}")
    return base, ok


def sina_kline(symbol, datalen):
    u = f"{SINA_KLINE}?symbol={symbol}&scale=240&ma=no&datalen={datalen}"
    j = http_json(u, headers=SINA_HEAD, timeout=25, retries=2)
    if "__error__" in j or not isinstance(j, list):
        return symbol, {}, []
    out = {}
    for x in j:
        try:
            out[x["day"].replace("-", "")] = float(x["close"])
        except (KeyError, TypeError, ValueError):
            continue
    return symbol, out, j


def update_nav(base, all_codes):
    print(f"  价格：抓 {len(all_codes)} 只行业 ETF 最近 30 根日线（增量）", flush=True)
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(sina_kline, "sh" + c, 30): c for c in all_codes}
        for fu in as_completed(futs):
            c = futs[fu]
            _, ser, _ = fu.result()
            if ser:
                base.setdefault(c, {}).update(ser)
            else:
                warn(f"新浪 {c} 价格抓取失败，沿用基线")
    return base


def fetch_index():
    print("  指数：抓上证综指近 2000 日日线", flush=True)
    _, ser, _ = sina_kline("sh000001", 2000)
    if not ser:
        warn("新浪上证指数抓取失败")
    return ser


def fetch_amount_bench(all_codes, sectors, last_d):
    """近 20 个交易日各行业及全篮子日均成交额（亿元，估算值）。"""
    sec_daily = {s["id"]: {} for s in sectors}
    total_daily = {}
    code_sec = {e["code"]: s["id"] for s in sectors for e in s["etfs"]}

    def _one(c):
        return c, sina_kline("sh" + c, 25)[2]

    with ThreadPoolExecutor(max_workers=8) as ex:
        for c, raw in ex.map(_one, all_codes):
            sid = code_sec[c]
            for x in raw:
                try:
                    d = x["day"].replace("-", "")
                    v = float(x["volume"]) * float(x["close"]) / 1e8
                    sec_daily[sid][d] = sec_daily[sid].get(d, 0.0) + v
                    total_daily[d] = total_daily.get(d, 0.0) + v
                except (KeyError, TypeError, ValueError):
                    pass

    valid_days = [d for d in sorted(total_daily) if d <= last_d][-20:]
    if len(valid_days) < 10:
        return None
    by_sec = {}
    for s in sectors:
        sid = s["id"]
        vals = [sec_daily[sid].get(d, 0.0) for d in valid_days]
        by_sec[sid] = round(sum(vals) / len(vals), 2)
    tot_vals = [total_daily[d] for d in valid_days]
    return {
        "avg20_total": round(sum(tot_vals) / len(tot_vals), 1),
        "by_sec": by_sec,
        "days": len(valid_days),
        "last_day": valid_days[-1],
    }


def probe_sse(dt):
    day = f"{dt[:4]}-{dt[4:6]}-{dt[6:]}"
    p = {
        "isPagination": "true", "pageHelp.pageSize": "10000",
        "pageHelp.pageNo": "1", "pageHelp.beginPage": "1",
        "pageHelp.cacheSize": "1", "pageHelp.endPage": "1",
        "sqlId": SSE_SQLID, "STAT_DATE": day,
    }
    j = http_json(SSE_URL, params=p, headers=SSE_HEAD, timeout=30, retries=0)
    if "__error__" in j:
        return {"ok": False, "date": day, "error": j["__error__"][:140]}
    res = j.get("result", [])
    return {"ok": True, "date": day, "rows": len(res)}


def fetch_sector_fmv(sectors):
    """抓取 27 个申万行业最新流通市值（亿元）及近 260 日板块指数收盘价，用于计算每日穿透率。"""
    cache_path = os.path.join(DATA, "sector_fmv.json")
    cache = load_json(cache_path, {"fmv": {}, "klines": {}})

    def _one_sec(s):
        bk = s.get("bk")
        if not bk:
            return s["id"], None, {}
        p_fmv = {"secid": f"90.{bk}", "fields": "f57,f58,f117",
                 "ut": "fa5fd1943c7b386f172d6893dbfba10b"}
        j_fmv = http_json(EM_STOCK_URL, params=p_fmv, headers=EM_HEAD, timeout=15, retries=1)
        f117 = (j_fmv.get("data") or {}).get("f117") if "__error__" not in j_fmv else None
        fmv_val = round(float(f117) / 1e8, 2) if f117 else None

        p_kl = {"secid": f"90.{bk}", "fields1": "f1,f2,f3", "fields2": "f51,f53",
                "klt": "101", "fqt": "1", "end": "20500101", "lmt": "260",
                "ut": "fa5fd1943c7b386f172d6893dbfba10b"}
        j_kl = http_json(EM_KLINE_URL, params=p_kl, headers=EM_HEAD, timeout=20, retries=1)
        kl = (j_kl.get("data") or {}).get("klines") if "__error__" not in j_kl else None
        out = {}
        if isinstance(kl, list):
            for row in kl:
                parts = row.split(",")
                if len(parts) >= 2:
                    try:
                        out[parts[0].replace("-", "")] = float(parts[1])
                    except ValueError:
                        pass
        return s["id"], fmv_val, out

    ok_fmv = 0
    with ThreadPoolExecutor(max_workers=6) as ex:
        for sid, fmv_val, ser in ex.map(_one_sec, sectors):
            if fmv_val:
                cache["fmv"][sid] = fmv_val
                ok_fmv += 1
            if ser:
                cache["klines"].setdefault(sid, {}).update(ser)

    if ok_fmv < 20:
        warn(f"东财行业流通市值仅抓到 {ok_fmv}/27 个，部分沿用缓存")

    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(cache, f, ensure_ascii=False, separators=(",", ":"))
    return cache


def load_nt_signals(idx):
    """获取国家队宽基每日净流入，识别进场簇起点（300篮子>100亿 或 全篮子>150亿，20日簇化）。"""
    nt_cache = os.path.join(DATA, "nt_signals.json")
    nt_sh = nt_nav = None

    # 优先从 national-team 公开仓库拉取最新基线，失败则尝试本地兄弟目录
    r_sh = http_json(f"{NT_RAW_BASE}/shares.json", timeout=25, retries=1)
    r_nav = http_json(f"{NT_RAW_BASE}/nav.json", timeout=25, retries=1)
    if "__error__" not in r_sh and "__error__" not in r_nav and isinstance(r_sh, dict) and isinstance(r_nav, dict):
        nt_sh, nt_nav = r_sh, r_nav
    else:
        local_sh = os.path.join(os.path.dirname(ROOT), "national-team", "data", "shares.json")
        local_nav = os.path.join(os.path.dirname(ROOT), "national-team", "data", "nav.json")
        if os.path.exists(local_sh) and os.path.exists(local_nav):
            nt_sh = load_json(local_sh, {})
            nt_nav = load_json(local_nav, {})

    if not nt_sh or not nt_nav:
        warn("未能获取 national-team 基线，沿用本地缓存 nt_signals.json")
        return load_json(nt_cache, {"daily": {}, "clusters": []})

    clean = {k: v for k, v in nt_sh.items() if isinstance(v, dict) and "_err" not in v and "_holiday" not in v and v}
    days = sorted(d for d in clean if d in idx and d >= "20191201")
    daily = {}
    prev = None
    for d in days:
        cur = clean[d]
        if prev is not None:
            nf = nf300 = 0.0
            for c in NT_BASKET_ALL:
                s1, s0, p = cur.get(c), prev.get(c), nt_nav.get(c, {}).get(d)
                if s1 is None or s0 is None or not p:
                    continue
                v = (s1 - s0) * p / 1e8
                nf += v
                if c in NT_BASKET_300:
                    nf300 += v
            if d >= "20200101":
                daily[d] = {"nf": round(nf, 1), "nf300": round(nf300, 1)}
        prev = cur

    # 识别信号日：nf300 > 100 或 nf > 150，按 20 交易日间隔簇化
    d_list = sorted(daily)
    sig_idx = [i for i, d in enumerate(d_list) if daily[d]["nf300"] > 100 or daily[d]["nf"] > 150]
    clusters = []
    for i in sig_idx:
        if not clusters or i - clusters[-1][-1] >= 20:
            clusters.append([i])
        else:
            clusters[-1].append(i)
    cluster_starts = [
        {"d": d_list[c[0]], "nf": daily[d_list[c[0]]]["nf"], "nf300": daily[d_list[c[0]]]["nf300"],
         "len": len(c)}
        for c in clusters
    ]
    out = {"daily": daily, "clusters": cluster_starts}
    with open(nt_cache, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    return out


def pct_rank(arr, val):
    if not arr:
        return None
    return round(bisect.bisect_left(sorted(arr), val) / len(arr) * 100, 1)


def build_analytics(sectors, shares, nav, idx, nt_sig, sec_fmv):
    clean = {k: v for k, v in shares.items() if isinstance(v, dict) and "_err" not in v and "_holiday" not in v and v}
    days = sorted(d for d in clean if d in idx)
    if len(days) < 30:
        raise RuntimeError(f"有效交易日不足: {len(days)}")

    sec_ids = [s["id"] for s in sectors]
    # 识别未复权 ETF 折算/缩股事件及前一日份额跳变、单日异常毛刺，避免污染净流入与收益率
    day_pos = {d: i for i, d in enumerate(days)}
    split_nav_day = set()   # (d_nav, code)
    split_sh_day = {}       # (d_sh, code) -> adj_factor for AUM when d_sh < d_nav
    glitch_sh_day = set()   # (d, code)
    last_px = {}
    split_events = []
    for d in days:
        for s in sectors:
            for e in s["etfs"]:
                c = e["code"]
                p1 = nav.get(c, {}).get(d)
                p0 = last_px.get(c)
                if p1 and p0 and p0 > 0:
                    pr = p1 / p0
                    if abs(pr - 1.0) > 0.22:
                        split_nav_day.add((d, c))
                        split_events.append((d, c, pr))
                if p1:
                    last_px[c] = p1

    for d_nav, c, pr in split_events:
        pos_p = day_pos[d_nav]
        inv_pr = 1.0 / pr
        for k in range(max(1, pos_p - 3), min(len(days), pos_p + 4)):
            dk, dk0 = days[k], days[k - 1]
            s1, s0 = clean[dk].get(c), clean[dk0].get(c)
            if s1 and s0 and s0 > 0:
                sr = s1 / s0
                if 0.70 * inv_pr <= sr <= 1.30 * inv_pr and (sr > 1.3 or sr < 0.75):
                    split_sh_day[(dk, c)] = pr if k < pos_p else 1.0

    for s in sectors:
        for e in s["etfs"]:
            c = e["code"]
            for k in range(1, len(days) - 1):
                s0 = clean[days[k - 1]].get(c)
                s1 = clean[days[k]].get(c)
                s2 = clean[days[k + 1]].get(c)
                if s0 and s1 and s2 and s0 > 0 and s1 > 0:
                    if (s1 / s0 > 2.5 and s2 / s1 < 0.45) or (s1 / s0 < 0.4 and s2 / s1 > 2.2):
                        glitch_sh_day.add((days[k], c))
                        glitch_sh_day.add((days[k + 1], c))

    # 逐日计算各行业 nf, aum, pct_aum, ret（已剔除拆分/缩股脏跳变）
    # ret 采用行业内有前后收盘价 ETF 的等权日涨跌幅
    daily_sec = []
    prev_sh = None
    prev_p = {}
    for d in days:
        cur = clean[d]
        rec = {"d": d, "idx": idx[d], "sec": {}}
        if prev_sh is not None:
            for s in sectors:
                sid = s["id"]
                nf = aum = prev_aum = 0.0
                rets = []
                for e in s["etfs"]:
                    c = e["code"]
                    s1, s0 = cur.get(c), prev_sh.get(c)
                    p1 = nav.get(c, {}).get(d)
                    p0 = prev_p.get(c)
                    if s1 is not None and p1:
                        adj1 = split_sh_day.get((d, c), 1.0)
                        aum += s1 * p1 * adj1 / 1e8
                    if s0 is not None and p0:
                        adj0 = split_sh_day.get((days[day_pos[d] - 1], c), 1.0)
                        prev_aum += s0 * p0 * adj0 / 1e8
                    if s1 is not None and s0 is not None and p1:
                        if (d, c) not in split_nav_day and (d, c) not in split_sh_day and (d, c) not in glitch_sh_day:
                            nf += (s1 - s0) * p1 / 1e8
                    if p1 and p0 and (d, c) not in split_nav_day:
                        rets.append((p1 / p0 - 1.0) * 100.0)
                pct_aum = (nf / prev_aum * 100.0) if prev_aum > 0.1 else 0.0
                avg_ret = (sum(rets) / len(rets)) if rets else 0.0
                rec["sec"][sid] = {
                    "nf": nf, "aum": aum, "prev_aum": prev_aum,
                    "pct": pct_aum, "ret": avg_ret,
                }
            daily_sec.append(rec)
        # 更新 prev_p
        for s in sectors:
            for e in s["etfs"]:
                c = e["code"]
                p1 = nav.get(c, {}).get(d)
                if p1:
                    prev_p[c] = p1
        prev_sh = cur

    n_days = len(daily_sec)
    last_d = daily_sec[-1]["d"]
    day_to_pos = {r["d"]: i for i, r in enumerate(daily_sec)}

    # 定位最近一次国家队进场日
    nt_clusters = nt_sig.get("clusters", [])
    valid_nt = [c for c in nt_clusters if c["d"] in day_to_pos]
    nt_latest = valid_nt[-1] if valid_nt else None
    nt_pos = day_to_pos[nt_latest["d"]] if nt_latest else max(0, n_days - 20)
    days_since_nt = n_days - 1 - nt_pos

    # 各行业汇总指标
    sectors_summary = []
    for s in sectors:
        sid = s["id"]
        series_nf = [r["sec"][sid]["nf"] for r in daily_sec]
        series_pct = [r["sec"][sid]["pct"] for r in daily_sec]
        latest = daily_sec[-1]["sec"][sid]

        def _win_sum(k):
            sub = daily_sec[-k:]
            nf_s = sum(r["sec"][sid]["nf"] for r in sub)
            base_aum = sub[0]["sec"][sid]["prev_aum"] or latest["aum"]
            pct_s = (nf_s / base_aum * 100.0) if base_aum > 0.1 else 0.0
            return round(nf_s, 2), round(pct_s, 2)

        d5_nf, d5_pct = _win_sum(5)
        d20_nf, d20_pct = _win_sum(20)

        # 近 20 日相对上证超额收益 & 近 20 日年化波动率（用于象限与生效边界判别）
        sub20 = daily_sec[-20:]
        sec_r20 = 1.0
        for r in sub20:
            sec_r20 *= (1.0 + r["sec"][sid]["ret"] / 100.0)
        idx_base = daily_sec[max(0, n_days - 21)]["idx"]
        idx_r20 = (daily_sec[-1]["idx"] / idx_base - 1.0) * 100.0 if idx_base > 0 else 0.0
        d20_ex = round((sec_r20 - 1.0) * 100.0 - idx_r20, 2)
        rets20 = [r["sec"][sid]["ret"] for r in sub20]
        mean_r20 = sum(rets20) / len(rets20)
        vol20 = round((sum((x - mean_r20) ** 2 for x in rets20) / max(1, len(rets20) - 1)) ** 0.5 * (252 ** 0.5), 1)
        if d20_ex > 0 and d20_pct <= 0:
            quad = "Q3"
        elif d20_ex > 0 and d20_pct > 0:
            quad = "Q1"
        elif d20_ex <= 0 and d20_pct > 0:
            quad = "Q2"
        else:
            quad = "Q4"

        # 自国家队最近进场日次日（T+1 ~ 最新）的累计净流入与涨跌幅
        # 若 nt_pos 就是最后一天，则统计 T+0 当日
        since_slice = daily_sec[nt_pos + 1:] if nt_pos + 1 < n_days else daily_sec[nt_pos:]
        s_nf = sum(r["sec"][sid]["nf"] for r in since_slice)
        s_base = since_slice[0]["sec"][sid]["prev_aum"] or latest["aum"]
        s_pct = (s_nf / s_base * 100.0) if s_base > 0.1 else 0.0
        s_ret = 1.0
        for r in since_slice:
            s_ret *= (1.0 + r["sec"][sid]["ret"] / 100.0)
        s_ret = (s_ret - 1.0) * 100.0

        w250_nf = [x for x in series_nf[max(0, n_days - 251):-1]]
        w250_pct = [x for x in series_pct[max(0, n_days - 251):-1]]

        # 穿透率计算：最新流通市值 + 板块指数近 250 日回推序列
        fmv_now = (sec_fmv.get("fmv") or {}).get(sid)
        kl = (sec_fmv.get("klines") or {}).get(sid, {})
        kl_days = sorted(d for d in kl if d <= last_d)
        c_now = kl[kl_days[-1]] if kl_days else None

        def _pen_at(d_str, aum_val):
            if not fmv_now or not c_now or not aum_val:
                return None
            c_d = kl.get(d_str)
            if not c_d:
                return None
            fmv_d = fmv_now * (c_d / c_now)
            return (aum_val / fmv_d * 100.0) if fmv_d > 1 else None

        pen_now = round(latest["aum"] / fmv_now * 100.0, 3) if (fmv_now and fmv_now > 1) else None
        pen_series_250 = []
        for r in daily_sec[max(0, n_days - 250):]:
            pv = _pen_at(r["d"], r["sec"][sid]["aum"])
            if pv is not None:
                pen_series_250.append((r["d"], pv))
        pen_d20_base = next((p for d0, p in pen_series_250 if d0 >= daily_sec[max(0, n_days - 21)]["d"]), None)
        pen_nt_base = next((p for d0, p in pen_series_250 if d0 >= daily_sec[nt_pos]["d"]), None)
        pen_d20_pp = round(pen_now - pen_d20_base, 3) if (pen_now is not None and pen_d20_base is not None) else None
        pen_nt_pp = round(pen_now - pen_nt_base, 3) if (pen_now is not None and pen_nt_base is not None) else None
        pen_pct250 = pct_rank([p for _, p in pen_series_250[:-1]], pen_now) if (pen_now is not None and len(pen_series_250) > 10) else None

        sectors_summary.append({
            "id": sid,
            "name": s["name"],
            "category": s["category"],
            "sz_note": s["sz_note"],
            "etf_count": len(s["etfs"]),
            "aum": round(latest["aum"], 1),
            "fmv": round(fmv_now, 1) if fmv_now else None,
            "pen": pen_now,
            "pen_d20_pp": pen_d20_pp,
            "pen_since_nt_pp": pen_nt_pp,
            "pen_pct250": pen_pct250,
            "d1_nf": round(latest["nf"], 2),
            "d1_pct": round(latest["pct"], 2),
            "d5_nf": d5_nf,
            "d5_pct": d5_pct,
            "d20_nf": d20_nf,
            "d20_pct": d20_pct,
            "d20_ex": d20_ex,
            "vol20": vol20,
            "quad": quad,
            "since_nt_nf": round(s_nf, 2),
            "since_nt_pct": round(s_pct, 2),
            "since_nt_ret": round(s_ret, 2),
            "pct250_nf": pct_rank(w250_nf, latest["nf"]),
            "pct250_pct": pct_rank(w250_pct, latest["pct"]),
        })

    # 标记经过4轮审计验证的生效边界（动态大AUM + 高波动/TMT/中游制造）
    med_aum = sorted(x["aum"] for x in sectors_summary)[len(sectors_summary) // 2]
    med_vol = sorted(x["vol20"] for x in sectors_summary)[len(sectors_summary) // 2]
    for x in sectors_summary:
        x["in_boundary"] = (x["aum"] >= med_aum) and (
            x["vol20"] >= med_vol or x["category"] in ("TMT科技", "中游制造")
        )

    # 近 20 日热力图
    heatmap_20d = []
    for r in daily_sec[-20:]:
        heatmap_20d.append({
            "d": r["d"],
            "by": {sid: {"nf": round(r["sec"][sid]["nf"], 2), "pct": round(r["sec"][sid]["pct"], 2)}
                   for sid in sec_ids}
        })

    # 历史事件研究：国家队每次进场簇起点后 T+5、T+20 各行业平均净流入、平均规模占比、相对上证超额收益
    ev_clusters = [c for c in valid_nt if day_to_pos[c["d"]] + 20 < n_days]
    event_study = []
    for s in sectors:
        sid = s["id"]
        t5_nf, t5_pct, t5_ex = [], [], []
        t20_nf, t20_pct, t20_ex = [], [], []
        for c in ev_clusters:
            p0 = day_to_pos[c["d"]]
            # T+1 ~ T+k
            for k, l_nf, l_pct, l_ex in ((5, t5_nf, t5_pct, t5_ex), (20, t20_nf, t20_pct, t20_ex)):
                sl = daily_sec[p0 + 1: p0 + 1 + k]
                base_aum = sl[0]["sec"][sid]["prev_aum"]
                if base_aum < 0.5:  # 当时该行业 ETF 尚未上市或规模极小
                    continue
                nf_sum = sum(r["sec"][sid]["nf"] for r in sl)
                pct_sum = nf_sum / base_aum * 100.0
                sec_ret = 1.0
                for r in sl:
                    sec_ret *= (1.0 + r["sec"][sid]["ret"] / 100.0)
                idx_ret = (daily_sec[p0 + k]["idx"] / daily_sec[p0]["idx"] - 1.0) * 100.0
                ex_ret = (sec_ret - 1.0) * 100.0 - idx_ret
                l_nf.append(nf_sum)
                l_pct.append(pct_sum)
                l_ex.append(ex_ret)

        def _avg(a):
            return round(sum(a) / len(a), 2) if a else None

        def _win(a):
            return round(sum(1 for x in a if x > 0) / len(a) * 100, 1) if a else None

        event_study.append({
            "id": sid,
            "name": s["name"],
            "category": s["category"],
            "n_t5": len(t5_nf),
            "avg_nf_t5": _avg(t5_nf),
            "avg_pct_t5": _avg(t5_pct),
            "avg_ex_t5": _avg(t5_ex),
            "inflow_win_t5": _win(t5_nf),
            "n_t20": len(t20_nf),
            "avg_nf_t20": _avg(t20_nf),
            "avg_pct_t20": _avg(t20_pct),
            "avg_ex_t20": _avg(t20_ex),
            "inflow_win_t20": _win(t20_nf),
            "ex_win_t20": _win(t20_ex),
        })

    # 历史国家队簇明细（展示每次进场后 T+20 吸金前 3 行业）
    cluster_rows = []
    for c in reversed(valid_nt[-12:]):
        p0 = day_to_pos[c["d"]]
        end_p = min(n_days - 1, p0 + 20)
        sl = daily_sec[p0 + 1: end_p + 1] if p0 + 1 <= end_p else [daily_sec[p0]]
        ranked = []
        for s in sectors:
            sid = s["id"]
            base_aum = sl[0]["sec"][sid]["prev_aum"]
            if base_aum < 0.5:
                continue
            nf_sum = sum(r["sec"][sid]["nf"] for r in sl)
            ranked.append((nf_sum / base_aum * 100.0, nf_sum, s["name"]))
        ranked.sort(reverse=True)
        top3 = [{"name": n, "pct": round(p, 2), "nf": round(nf, 1)} for p, nf, n in ranked[:3]]
        cluster_rows.append({
            "d": c["d"], "nf": c["nf"], "nf300": c["nf300"],
            "idx": daily_sec[p0]["idx"],
            "fwd_days": end_p - p0,
            "top3_by_pct": top3,
        })

    # 单只 ETF 明细
    etf_rows = []
    for s in sectors:
        for e in s["etfs"]:
            c = e["code"]
            s_last = clean[last_d].get(c)
            p_last = nav.get(c, {}).get(last_d)
            aum_e = (s_last * p_last / 1e8) if (s_last and p_last) else 0.0

            def _etf_flow(k):
                tot = 0.0
                sub_days = days[max(0, len(days) - k - 1):]
                for i in range(1, len(sub_days)):
                    d0, d1 = sub_days[i - 1], sub_days[i]
                    s0, s1 = clean[d0].get(c), clean[d1].get(c)
                    p1 = nav.get(c, {}).get(d1)
                    if s0 is not None and s1 is not None and p1:
                        if (d1, c) not in split_nav_day and (d1, c) not in split_sh_day and (d1, c) not in glitch_sh_day:
                            tot += (s1 - s0) * p1 / 1e8
                return round(tot, 2)

            etf_rows.append({
                "code": c, "name": e["name"],
                "sector_id": s["id"], "sector_name": s["name"],
                "aum": round(aum_e, 1),
                "d1": _etf_flow(1), "d5": _etf_flow(5), "d20": _etf_flow(20),
            })

    # 近 250 日曲线数据（穿透率 + 累计净流入 + 国家队进场日标注）
    win_250 = daily_sec[max(0, n_days - 250):]
    curve_days = [r["d"] for r in win_250]
    nt_marks = [{"d": c["d"], "nf": c["nf"], "nf300": c["nf300"]}
                for c in valid_nt if c["d"] >= curve_days[0]]
    curves_by_sec = {}
    for s in sectors:
        sid = s["id"]
        fmv_now = (sec_fmv.get("fmv") or {}).get(sid)
        kl = (sec_fmv.get("klines") or {}).get(sid, {})
        kl_days = sorted(d for d in kl if d <= last_d)
        c_now = kl[kl_days[-1]] if kl_days else None
        cum_nf = 0.0
        pts = []
        for r in win_250:
            cum_nf += r["sec"][sid]["nf"]
            aum_v = r["sec"][sid]["aum"]
            c_d = kl.get(r["d"])
            pen_v = None
            if fmv_now and c_now and c_d and aum_v:
                fmv_d = fmv_now * (c_d / c_now)
                if fmv_d > 1:
                    pen_v = round(aum_v / fmv_d * 100.0, 3)
            pts.append([pen_v, round(aum_v, 1), round(cum_nf, 2), round(c_d, 2) if c_d else None])
        curves_by_sec[sid] = pts

    return {
        "asof": last_d,
        "sample_days": n_days,
        "date_from": daily_sec[0]["d"],
        "nt_latest": {
            "d": nt_latest["d"] if nt_latest else None,
            "nf": nt_latest["nf"] if nt_latest else None,
            "nf300": nt_latest["nf300"] if nt_latest else None,
            "days_since": days_since_nt,
            "cluster_count": len(ev_clusters),
        },
        "sectors": sectors_summary,
        "curves": {"days": curve_days, "nt_marks": nt_marks, "by_sec": curves_by_sec},
        "heatmap_20d": heatmap_20d,
        "event_study": event_study,
        "clusters": cluster_rows,
        "etfs": etf_rows,
    }


def main():
    os.makedirs(DATA, exist_ok=True)
    os.makedirs(DOCS, exist_ok=True)
    print("申万行业 ETF · 数据更新开始", flush=True)

    sectors, _c2s, all_codes = load_sectors()
    code_set = set(all_codes)

    shares = load_json(os.path.join(DATA, "shares.json"), {})
    nav = load_json(os.path.join(DATA, "nav.json"), {})
    print(f"  基线：份额 {len(shares)} 天 / 价格 {len(nav)} 只 / {len(sectors)} 个行业 ({len(all_codes)} 只 ETF)")
    if len(shares) < 100 or len(nav) < 20:
        print("[FATAL] 基线数据不足，请先运行 scripts/backfill.py", flush=True)
        sys.exit(1)

    shares, new_sh = update_shares(shares, code_set)
    nav = update_nav(nav, all_codes)
    idx = fetch_index()
    if not idx:
        print("[FATAL] 上证指数抓取失败", flush=True)
        sys.exit(1)

    nt_sig = load_nt_signals(idx)
    sec_fmv = fetch_sector_fmv(sectors)
    data = build_analytics(sectors, shares, nav, idx, nt_sig, sec_fmv)
    data["amount_bench"] = fetch_amount_bench(all_codes, sectors, data["asof"])
    data["sse_probe"] = probe_sse(data["asof"])

    with open(os.path.join(DATA, "shares.json"), "w", encoding="utf-8") as f:
        json.dump(shares, f, ensure_ascii=False, separators=(",", ":"))
    with open(os.path.join(DATA, "nav.json"), "w", encoding="utf-8") as f:
        json.dump(nav, f, ensure_ascii=False, separators=(",", ":"))
    with open(os.path.join(DOCS, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))

    state = {
        "gen": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "asof": data["asof"],
        "days": data["sample_days"],
        "sectors": len(sectors),
        "etfs": len(all_codes),
        "new_shares": new_sh,
        "nt_latest": data["nt_latest"],
        "sse_probe": data["sse_probe"],
        "warnings": WARNINGS,
    }
    with open(os.path.join(DOCS, "state.json"), "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

    print(f"完成！asof={data['asof']} | days={data['sample_days']} | warnings={len(WARNINGS)}")


if __name__ == "__main__":
    main()
