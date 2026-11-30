"""
NIFTY PDH/PDL breakout backtest (same rules as nifty-algo.html)

Rules:
  - Level: previous trading day High (PDH) / Low (PDL)
  - 15-min candle CLOSES above PDH -> BUY at that close, SL = that candle's Low
  - 15-min candle CLOSES below PDL -> SHORT at that close, SL = that candle's High
  - Target 40 points, auto exit at 3:15 PM, only 1 trade per day, NIFTY index points only
  - Trade managed on 5-min candles; if SL and Target both touch in one 5-min candle -> SL (safe side)

Data: Upstox v3 historical candles (5-minute + daily), token from env UPSTOX_TOKEN.
Output: NIFTY_Backtest_<from>_to_<to>.xlsx  (+ month-wise table in the GitHub run summary)
"""
import os, sys, json, time, math, urllib.request, urllib.parse, urllib.error
from datetime import date, datetime, timedelta, timezone

TARGET = 40                 # points
OPEN_MIN = 9 * 60 + 15      # 9:15
EXIT_MIN = 15 * 60 + 15     # 3:15 PM
LOT = 65                    # NIFTY lot size, only for the ₹ column
KEY = "NSE_INDEX|Nifty 50"
HIST = "https://api.upstox.com/v3/historical-candle/"
IST = timezone(timedelta(hours=5, minutes=30))


def r2(v):                  # same rounding as JavaScript Math.round(v*100)/100
    return math.floor(v * 100 + 0.5) / 100


# ---------------------------------------------------------------- Upstox data
def api(path):
    token = os.environ.get("UPSTOX_TOKEN", "").strip()
    if not token:
        sys.exit("UPSTOX_TOKEN nahi mila (GitHub secret).")
    url = HIST + urllib.parse.quote(KEY, safe="") + path
    req = urllib.request.Request(url, headers={"Accept": "application/json", "Authorization": "Bearer " + token})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r).get("data", {}).get("candles", [])
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(10 * (attempt + 1)); continue
            if e.code in (401, 403):
                sys.exit("Upstox ne token reject kiya (HTTP %s). UPSTOX_TOKEN fresh hai? (token roz expire hota hai)" % e.code)
            body = e.read().decode("utf-8", "ignore")[:300]
            sys.exit("Upstox error HTTP %s: %s" % (e.code, body))
        except urllib.error.URLError:
            time.sleep(3)
    sys.exit("Upstox se data nahi mila (network).")


def parse(c):
    ts = c[0]  # "2026-01-02T09:15:00+05:30"
    return ts[:10], int(ts[11:13]) * 60 + int(ts[14:16]), float(c[1]), float(c[2]), float(c[3]), float(c[4])


def month_chunks(d0, d1):
    cur = d0
    while cur <= d1:
        nxt = (cur.replace(day=28) + timedelta(days=4)).replace(day=1)
        yield cur, min(nxt - timedelta(days=1), d1)
        cur = nxt


def load_upstox(d0, d1):
    c5, daily = {}, {}
    warm = d0 - timedelta(days=10)                       # previous trading day for the first date
    for a, b in month_chunks(warm, d1):                  # 5-min candles: max ~1 month per request
        for c in api("/minutes/5/%s/%s" % (b.isoformat(), a.isoformat())):
            d, m, o, h, l, cl = parse(c)
            if OPEN_MIN <= m < 15 * 60 + 30:
                c5.setdefault(d, []).append({"min": m, "o": o, "h": h, "l": l, "c": cl})
        time.sleep(0.4)
    try:
        for c in api("/days/1/%s/%s" % (d1.isoformat(), warm.isoformat())):
            d, _, o, h, l, cl = parse(c)
            daily[d] = {"h": h, "l": l}
    except SystemExit:
        raise
    except Exception:
        pass
    for d in c5:
        c5[d].sort(key=lambda x: x["min"])
    return c5, daily


# ---------------------------------------------------------------- strategy (port of runDay in nifty-algo.html)
def run_day(d, pdh, pdl, candles):
    res = {"date": d, "pdh": r2(pdh), "pdl": r2(pdl), "side": None}
    last = candles[-1]["min"] if candles else 0
    k = 0
    while True:
        start = OPEN_MIN + 15 * k; close = start + 15; k += 1
        if close > EXIT_MIN - 15:
            break
        b = [c for c in candles if start <= c["min"] < close]
        if not b:
            if start > last:
                break
            continue
        H = max(c["h"] for c in b); L = min(c["l"] for c in b); C = b[-1]["c"]
        if C > pdh:
            res.update(side="BUY", entryMin=close, entry=r2(C), sl=r2(L), tgt=r2(C + TARGET)); break
        if C < pdl:
            res.update(side="SELL", entryMin=close, entry=r2(C), sl=r2(H), tgt=r2(C - TARGET)); break
    if not res["side"]:
        return res
    B = res["side"] == "BUY"
    for c in candles:
        if c["min"] < res["entryMin"]:
            continue
        if c["min"] >= EXIT_MIN:
            res.update(exitMin=c["min"], exit=r2(c["o"]), reason="3:15 PM exit"); return res
        sl_hit = c["l"] <= res["sl"] if B else c["h"] >= res["sl"]
        tg_hit = c["h"] >= res["tgt"] if B else c["l"] <= res["tgt"]
        if sl_hit:
            res.update(exitMin=c["min"], exit=res["sl"], reason="Stop-loss hit"); return res
        if tg_hit:
            res.update(exitMin=c["min"], exit=res["tgt"], reason="Target hit"); return res
    lastc = candles[-1]
    res.update(exitMin=lastc["min"] + 5, exit=r2(lastc["c"]), reason="Market close")
    return res


def points(t):
    return r2(t["exit"] - t["entry"]) if t["side"] == "BUY" else r2(t["entry"] - t["exit"])


def backtest(c5, daily, d0, d1):
    dates = sorted(c5)
    out = []
    for i in range(1, len(dates)):
        d = dates[i]
        if not (d0.isoformat() <= d <= d1.isoformat()):
            continue
        p = dates[i - 1]
        hl = daily.get(p) or {"h": max(c["h"] for c in c5[p]), "l": min(c["l"] for c in c5[p])}
        t = run_day(d, hl["h"], hl["l"], c5[d])
        if t["side"]:
            t["points"] = points(t)
        out.append(t)
    return out


# ---------------------------------------------------------------- report
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
hm = lambda m: "%02d:%02d" % (m // 60, m % 60)


def month_rows(days):
    rows, cum = [], 0.0
    for ym in sorted({d["date"][:7] for d in days}):
        ds = [d for d in days if d["date"][:7] == ym]
        tr = [d for d in ds if d["side"]]
        win = [t["points"] for t in tr if t["points"] > 0]
        loss = [t["points"] for t in tr if t["points"] <= 0]
        net = r2(sum(t["points"] for t in tr)); cum = r2(cum + net)
        rows.append({"month": "%s %s" % (MONTHS[int(ym[5:]) - 1], ym[:4]), "days": len(ds), "trades": len(tr),
                     "wins": len(win), "losses": len(loss),
                     "tg": sum(1 for t in tr if t["reason"] == "Target hit"),
                     "sl": sum(1 for t in tr if t["reason"] == "Stop-loss hit"),
                     "tm": sum(1 for t in tr if t["reason"] not in ("Target hit", "Stop-loss hit")),
                     "profit": r2(sum(win)), "loss": r2(sum(loss)), "net": net,
                     "wr": r2(len(win) / len(tr) * 100) if tr else 0, "cum": cum})
    return rows


def write_excel(days, mrows, fname, d0, d1):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    wb = Workbook(); bold = Font(bold=True)
    green, red = Font(color="15803D"), Font(color="DC2626")
    head = PatternFill("solid", fgColor="DDE7F7")

    ws = wb.active; ws.title = "Month-wise"
    hdr = ["Month", "Trading days", "Trades", "Profit trades", "Loss trades", "Target hit", "SL hit", "3:15 exit",
           "Profit points", "Loss points", "Net points", "Win rate %", "Running total (pts)", "Net ₹ (1 lot = %d)" % LOT]
    ws.append(hdr)
    for m in mrows:
        ws.append([m["month"], m["days"], m["trades"], m["wins"], m["losses"], m["tg"], m["sl"], m["tm"],
                   m["profit"], m["loss"], m["net"], m["wr"], m["cum"], r2(m["net"] * LOT)])
    tr = [d for d in days if d["side"]]
    tot_w = [t["points"] for t in tr if t["points"] > 0]; tot_l = [t["points"] for t in tr if t["points"] <= 0]
    net = r2(sum(t["points"] for t in tr))
    ws.append([])
    ws.append(["TOTAL", len(days), len(tr), len(tot_w), len(tot_l),
               sum(m["tg"] for m in mrows), sum(m["sl"] for m in mrows), sum(m["tm"] for m in mrows),
               r2(sum(tot_w)), r2(sum(tot_l)), net, r2(len(tot_w) / len(tr) * 100) if tr else 0, net, r2(net * LOT)])
    for c in ws[1]:
        c.font = bold; c.fill = head
    for c in ws[ws.max_row]:
        c.font = bold
    for row in ws.iter_rows(min_row=2):
        for idx in (10, 12, 13):               # net, running, ₹ columns (0-based)
            v = row[idx].value
            if isinstance(v, (int, float)):
                row[idx].font = Font(bold=row[0].value == "TOTAL", color="15803D" if v > 0 else "DC2626" if v < 0 else "000000")
    for i, w in enumerate([12, 13, 8, 13, 11, 10, 8, 9, 13, 12, 11, 11, 18, 18]):
        ws.column_dimensions[chr(65 + i)].width = w

    ws2 = wb.create_sheet("Daily trades")
    ws2.append(["Date", "PDH", "PDL", "Side", "Entry time", "Entry", "Stop loss", "Target", "Exit time", "Exit", "Reason", "Points", "₹ (1 lot)"])
    for d in days:
        if not d["side"]:
            ws2.append([d["date"], d["pdh"], d["pdl"], "NO TRADE", "", "", "", "", "", "", "No breakout", 0, 0])
        else:
            ws2.append([d["date"], d["pdh"], d["pdl"], "BUY" if d["side"] == "BUY" else "SHORT", hm(d["entryMin"]), d["entry"], d["sl"], d["tgt"],
                        hm(d["exitMin"]), d["exit"], d["reason"], d["points"], r2(d["points"] * LOT)])
            ws2.cell(ws2.max_row, 12).font = green if d["points"] > 0 else red
    for c in ws2[1]:
        c.font = bold; c.fill = head
    for i, w in enumerate([12, 11, 11, 10, 10, 11, 11, 11, 10, 11, 15, 9, 11]):
        ws2.column_dimensions[chr(65 + i)].width = w

    ws3 = wb.create_sheet("Rules")
    for line in ["NIFTY PDH/PDL Breakout — backtest", "Period: %s to %s" % (d0, d1), "",
                 "15-min candle close above previous day High = BUY (SL = that candle Low)",
                 "15-min candle close below previous day Low = SHORT (SL = that candle High)",
                 "Target 40 points | 3:15 PM auto exit | 1 trade per day | NIFTY index points",
                 "Trade checked on 5-min candles; SL and Target in the same 5-min candle = SL (safe side)",
                 "No brokerage / slippage included. Data: Upstox historical candles."]:
        ws3.append([line])
    ws3.column_dimensions["A"].width = 95
    wb.save(fname)


def write_summary(mrows, days, d0, d1, fname):
    tr = [d for d in days if d["side"]]
    net = r2(sum(t["points"] for t in tr)); wins = sum(1 for t in tr if t["points"] > 0)
    lines = ["## NIFTY PDH/PDL breakout backtest (%s to %s)" % (d0, d1), "",
             "| Month | Trades | Profit | Loss | Profit pts | Loss pts | Net pts | Win % |", "|---|---|---|---|---|---|---|---|"]
    for m in mrows:
        lines.append("| %s | %d | %d | %d | %+.2f | %.2f | **%+.2f** | %.0f%% |" % (m["month"], m["trades"], m["wins"], m["losses"], m["profit"], m["loss"], m["net"], m["wr"]))
    lines += ["| **TOTAL** | **%d** | **%d** | **%d** | | | **%+.2f** | **%.0f%%** |" % (len(tr), wins, len(tr) - wins, net, wins / len(tr) * 100 if tr else 0),
              "", "Net ₹ for 1 lot (%d qty): **₹%s**" % (LOT, format(r2(net * LOT), ",.2f")),
              "", "Excel file: run page par neeche **Artifacts → nifty-backtest-result** se download karo (`%s`)." % fname]
    text = "\n".join(lines)
    print(text)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")


def main():
    today = datetime.now(IST).date()
    d0 = date.fromisoformat((os.environ.get("BT_FROM") or "2026-01-01").strip())
    d1s = (os.environ.get("BT_TO") or "").strip()
    d1 = date.fromisoformat(d1s) if d1s else today - timedelta(days=1)
    if d1 >= today:
        d1 = today - timedelta(days=1)          # only finished days
    print("Upstox se data la raha hoon: %s to %s ..." % (d0, d1))
    c5, daily = load_upstox(d0, d1)
    if not c5:
        sys.exit("Koi candle data nahi mila.")
    days = backtest(c5, daily, d0, d1)
    if not days:
        sys.exit("Is date range me koi trading day nahi mila.")
    mrows = month_rows(days)
    fname = "NIFTY_Backtest_%s_to_%s.xlsx" % (d0, d1)
    write_excel(days, mrows, fname, d0, d1)
    write_summary(mrows, days, d0, d1, fname)


if __name__ == "__main__":
    main()
