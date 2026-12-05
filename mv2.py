#!/usr/bin/env python3
"""MV2 paper trader v2. Receives 🚀 alerts from MV1 over HTTP and simulates trades at REAL live Binance prices.
PAPER ONLY: no exchange keys, no real orders, no real money. The point is to measure the strategy for 2-3 weeks.

v2 changes (all thresholds chosen from backtests on 165 real MV1 alerts, Dec 2026, fees included):
- Exits: trailing stop instead of a fixed +6% target. Hard stop -4%; once the position peaks +3% or more,
  the stop trails at 75% of the peak gain, so winners can run. Time stop 180 min.
- Market-regime layer: reads BTC trend, market breadth, alt-vs-BTC strength, market volume trend and
  USDT/BTC dominance, then decides trade / reduced size / no-trade. Regime is logged on every entry, skip
  and daily summary so the live paper run can validate it.
Env: TELEGRAM_BOT_TOKEN (same bot as MV1; MV2 only SENDS messages, never polls), TELEGRAM_CHAT_ID,
     MV2_SECRET (shared secret in the webhook path), PORT (Railway), PAPER_EQUITY (default 1000).
"""
import os, json, time, threading, statistics
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
import requests

BASE = "https://data-api.binance.vision"
COINGECKO = "https://api.coingecko.com/api/v3/global"
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
SECRET = os.environ.get("MV2_SECRET", "")
PORT = int(os.environ.get("PORT", "8080"))
STATE_FILE = os.environ.get("STATE_FILE", "mv2_state.json")
TZ = ZoneInfo("Africa/Khartoum")
REPORT_HOUR = int(os.environ.get("REPORT_HOUR", "21"))   # daily summary, Khartoum time

CFG = dict(min_strength=5, rsi_max=80.0,
           # exits (backtested on 165 real alerts): hard stop, then trail once the trade proves itself
           sl=-0.04,            # hard stop: the trade idea is wrong, get out. Never widened, never averaged down.
           trail_act=3.0,       # trailing activates once the position peaks at +3%
           trail_give=0.25,     # give back at most 25% of the peak gain (stop = 75% of peak)
           time_stop_min=180,   # dead trade after 3h: free the slot
           risk_frac=0.01, max_pos=3, daily_loss=-0.03, max_spread=0.0015,
           consec_sl_pause=3, pause_hours=12, fee=0.001,
           # chart-style quality gate:
           gate_chg2h=10.0,     # reject if the coin already ran more than this % in the last 2h (late entry)
           gate_room=3.0,       # reject if less than this % below the 24h high, UNLESS breaking out above it
           gate_active=45,      # reject if fewer 1m candles with volume in the last 60 (dead coin)
           # market regime (trade / reduced / no-trade):
           reg_btc24=-3.0,      # +1 risk point if BTC 24h change below this; +1 more below double
           reg_breadth=0.30,    # +1 if fewer than 30% of all USDT pairs are green on 24h
           reg_altrel=-1.5,     # +1 if the median alt is this many pts behind BTC on 24h
           reg_usdt_dom=0.3,    # +1 if USDT dominance rose this many pts in 24h (needs ~1 day of built history)
           reg_reduced=2,       # score >= this: half size
           reg_no_trade=4,      # score >= this: no new entries (EXTREME only: deep BTC crash + dead breadth
                                #   + weak alts + USDT dominance rising). Live evidence Dec 5: blocking at
                                #   score 3 refused MEMEUSDT, which then ran +30%. Backtest agreed: the
                                #   deepest-red days produced the BEST bounce trades (+1.77%/trade, n=12).
           reg_reduced_risk=0.5,# size multiplier in reduced mode
           reg_exc_strength=8,  # exceptional signals (strength >= this) still enter at reduced size
                                #   even on no_trade days: a truly exceptional setup is never skipped
           # intra-day recovery: the market can turn mid-day, so the gate must unlock too.
           # each recovery signal REMOVES one risk point (re-evaluated every 5 min and on every signal):
           rec_btc_bounce=1.5,  # BTC bounced this % off its 24h low
           rec_breadth1h=0.45,  # this share of all USDT pairs green on the 1-hour change
           rec_btc1h=0.0)       # BTC 1-hour change >= this = stabilizing
FEES = 2 * CFG["fee"]

START_EQUITY = float(os.environ.get("PAPER_EQUITY", "100"))   # the $100 paper experiment
S = {"equity": START_EQUITY, "positions": [], "closed": [], "skips": [],
     "day": "", "day_start_equity": 0.0, "consec_sl": 0, "pause_until": 0.0, "last_report": "",
     "vol_days": {}, "dom_hist": [], "start_ts": 0.0, "start_equity": START_EQUITY, "legacy": None}
health = {"started": time.time(), "alerts_in": 0, "entries": 0, "last_error": ""}
REGIME = {"score": 0, "state": "trade", "detail": {}, "ts": 0.0, "note": "لم يُقرأ بعد"}

def get(path, **params):
    r = requests.get(BASE + path, params=params, timeout=10); r.raise_for_status(); return r.json()

def save():
    try:
        json.dump(S, open(STATE_FILE, "w"))
    except Exception as e: health["last_error"] = repr(e)
def load():
    global S
    try:
        d = json.load(open(STATE_FILE)); S.update({k: v for k, v in d.items() if k in S})
    except Exception: pass

def ensure_experiment():
    """First v2 boot: start the $100 experiment cleanly. Any pre-existing v1 paper state is archived, not deleted."""
    if S.get("start_ts"): return
    old_closed = len(S.get("closed", []))
    old_pnl = sum(c.get("pnl", 0) for c in S.get("closed", []))
    if old_closed or S.get("positions") or S.get("skips"):
        S["legacy"] = {"closed": old_closed, "pnl": round(old_pnl, 2),
                       "note": "سجل التجربة الورقية الأولى قبل تجربة الـ$100"}
    S["equity"] = START_EQUITY; S["positions"] = []; S["closed"] = []; S["skips"] = []
    S["start_ts"] = time.time(); S["start_equity"] = START_EQUITY
    S["consec_sl"] = 0; S["pause_until"] = 0.0; S["day"] = ""; S["day_start_equity"] = 0.0
    save()

def send(text):
    """MV2 only sends; it never polls getUpdates, so it can share MV1's bot token safely."""
    if not TOKEN or not CHAT_ID: print("[MV2]", text); return
    try:
        requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                      json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True}, timeout=15)
    except Exception as e: health["last_error"] = repr(e)

def fmt_price(p): return f"{p:.8g}"
def today(): return datetime.now(TZ).strftime("%Y-%m-%d")

def roll_day():
    t = today()
    if S["day"] != t:
        S["day"] = t; S["day_start_equity"] = S["equity"]; save()

# ---------- market regime ----------
def read_market():
    """One Binance 24h-ticker snapshot + CoinGecko global -> regime features. Raises on failure."""
    tick = get("/api/v3/ticker/24hr")
    usdt = [t for t in tick if t["symbol"].endswith("USDT")]
    chg = {t["symbol"]: float(t["priceChangePercent"]) for t in usdt}
    btc24 = chg.get("BTCUSDT", 0.0)
    alts = [v for s, v in chg.items() if s != "BTCUSDT"]
    breadth = sum(1 for v in chg.values() if v > 0) / max(1, len(chg))
    med = statistics.median(alts) if alts else 0.0
    altrel = med - btc24
    total_vol = sum(float(t["quoteVolume"]) for t in usdt)
    btc_low24 = btc_last = None
    for t in usdt:
        if t["symbol"] == "BTCUSDT": btc_low24, btc_last = float(t["lowPrice"]), float(t["lastPrice"])
    btc1h = breadth1h = None
    try:
        t1 = get("/api/v3/ticker", windowSize="1h")
        ch1 = {x["symbol"]: float(x["priceChangePercent"]) for x in t1 if x["symbol"].endswith("USDT")}
        btc1h = ch1.get("BTCUSDT")
        breadth1h = sum(1 for v in ch1.values() if v > 0) / max(1, len(ch1))
    except Exception: pass
    day = time.strftime("%Y-%m-%d", time.gmtime())
    S["vol_days"][day] = total_vol
    S["vol_days"] = dict(sorted(S["vol_days"].items())[-8:])
    prev = [v for d, v in sorted(S["vol_days"].items()) if d < day][-3:]
    volr = total_vol / (sum(prev) / len(prev)) if len(prev) >= 2 else None  # needs ~2 days of built history
    usdt_dom = btc_dom = None; dom_rising = None
    try:
        g = requests.get(COINGECKO, timeout=10).json()
        pct = g["data"]["market_cap_percentage"]
        usdt_dom, btc_dom = pct.get("usdt"), pct.get("btc")
        S["dom_hist"].append([time.time(), usdt_dom, btc_dom]); S["dom_hist"] = S["dom_hist"][-3000:]
        old = next((h for h in reversed(S["dom_hist"]) if h[0] <= time.time() - 24 * 3600), None)
        if old is not None and usdt_dom is not None: dom_rising = usdt_dom - old[1]
    except Exception:
        pass  # dominance is a bonus signal; never let it break the regime read
    save()
    btc_bounce = (btc_last / btc_low24 - 1) * 100 if btc_low24 else None
    return dict(btc24=btc24, breadth=breadth, med=med, altrel=altrel, volr=volr,
                usdt_dom=usdt_dom, btc_dom=btc_dom, dom_rising=dom_rising,
                btc1h=btc1h, breadth1h=breadth1h, btc_bounce=btc_bounce)

def score_regime(f):
    score, why = 0, []
    if f["btc24"] < CFG["reg_btc24"] * 2: score += 2; why.append(f"BTC {f['btc24']:+.1f}% خلال 24 ساعة")
    elif f["btc24"] < CFG["reg_btc24"]: score += 1; why.append(f"BTC {f['btc24']:+.1f}% خلال 24 ساعة")
    if f["breadth"] < CFG["reg_breadth"]: score += 1; why.append(f"{f['breadth']*100:.0f}% بس من العملات خضرا")
    if f["altrel"] < CFG["reg_altrel"]: score += 1; why.append("العملات أضعف من البيتكوين")
    if f.get("dom_rising") is not None and f["dom_rising"] > CFG["reg_usdt_dom"]:
        score += 1; why.append("السيولة بتتحول لـUSDT")
    rec = []
    if f.get("btc_bounce") is not None and f["btc_bounce"] >= CFG["rec_btc_bounce"]:
        score -= 1; rec.append(f"BTC ارتد {f['btc_bounce']:+.1f}% من قاع اليوم")
    if f.get("breadth1h") is not None and f["breadth1h"] >= CFG["rec_breadth1h"]:
        score -= 1; rec.append(f"{f['breadth1h']*100:.0f}% من العملات خضرا في آخر ساعة")
    if f.get("btc1h") is not None and f["btc1h"] >= CFG["rec_btc1h"]:
        score -= 1; rec.append("BTC استقر في آخر ساعة")
    score = max(0, score)
    state = "no_trade" if score >= CFG["reg_no_trade"] else ("reduced" if score >= CFG["reg_reduced"] else "trade")
    if rec: why = why + ["تحسن: " + "، ".join(rec)]
    return score, state, why

RANK = {"trade": 0, "reduced": 1, "no_trade": 2}
def apply_regime(score, raw, why, detail):
    """Hysteresis: improvements apply IMMEDIATELY (never miss the turn); deteriorations need two
    consecutive readings (~10 min) so a single noisy snapshot can't flip the gate back and forth."""
    cur = REGIME.get("state", "trade")
    if RANK[raw] <= RANK[cur]:
        state, pending = raw, None
    else:
        if REGIME.get("pending") == raw:
            state, pending = raw, None
        else:
            state, pending = cur, raw
            why = why + [f"تدهور قيد التأكيد ({REG_AR[raw]})"]
    REGIME.update(score=score, state=state, pending=pending, detail=detail, ts=time.time(),
                  note="، ".join(why) if why else "سوق طبيعي")

def refresh_regime():
    try:
        f = read_market()
        score, raw, why = score_regime(f)
        apply_regime(score, raw, why, f)
    except Exception as e:
        health["last_error"] = repr(e)  # fail-open: keep the last reading (default: trade)
def regime_loop():
    while True:
        refresh_regime(); time.sleep(300)
def regime_blocked():
    return REGIME["state"] == "no_trade"
def regime_size_mult():
    return CFG["reg_reduced_risk"] if REGIME["state"] == "reduced" else 1.0
REG_AR = {"trade": "تداول عادي", "reduced": "حجم مخفّض", "no_trade": "بدون تداول"}

# ---------- entry filters ----------
def spread_ok(sym):
    try:
        b = get("/api/v3/ticker/bookTicker", symbol=sym)
        bid, ask = float(b["bidPrice"]), float(b["askPrice"])
        return bid > 0 and (ask / bid - 1) <= CFG["max_spread"]
    except Exception: return False

def live_price(sym):
    return float(get("/api/v3/ticker/price", symbol=sym)["price"])

def skip(sym, reason):
    S["skips"].append({"ts": time.time(), "sym": sym, "reason": reason, "regime": REGIME["state"]})
    S["skips"] = S["skips"][-200:]; save()
    return False, reason

def chart_gate(sym, price):
    """Look at the chart like a trader: is this a proper opportunity or a late/dead coin? Returns None if OK, else the rejection reason."""
    try:
        k1 = get("/api/v3/klines", symbol=sym, interval="1m", limit=150)
        k5 = get("/api/v3/klines", symbol=sym, interval="5m", limit=290)
    except Exception: return "تعذر جلب الشارت"
    if len(k1) < 130 or len(k5) < 285: return "بيانات الشارت غير كافية"
    closes = [float(x[4]) for x in k1]
    chg2h = (closes[-1] / closes[-121] - 1) * 100
    if chg2h > CFG["gate_chg2h"]: return f"متأخرة: ارتفعت {chg2h:+.1f}% خلال ساعتين قبل التنبيه"
    hi24 = max(float(x[2]) for x in k5[-288:])
    room = (hi24 / price - 1) * 100
    if room < CFG["gate_room"] and price < hi24 * 0.995: return f"تحت مقاومة قمة 24 ساعة مباشرة (مساحة {room:.1f}% بس)"
    active = sum(1 for x in k1[-60:] if float(x[7]) > 0)
    if active < CFG["gate_active"]: return f"عملة ميتة: {active}/60 دقيقة فيها تداول"
    return None

def try_enter(a):
    """a = alert payload from MV1. Returns (entered: bool, reason: str)."""
    roll_day()
    if a.get("type") != "pump_first" or a.get("dir") != "up": return False, "ليست إشارة دخول"
    sym = a.get("sym", "")
    if (a.get("strength") or 0) < CFG["min_strength"]: return skip(sym, f"القوة {a.get('strength')}/10 أقل من {CFG['min_strength']}")
    r = a.get("rsi")
    if r is not None and r >= CFG["rsi_max"]: return skip(sym, f"RSI {r:.0f} مرتفع")
    if time.time() < S["pause_until"]: return skip(sym, "إيقاف مؤقت بعد وقفات خسارة متتالية")
    if S["day_start_equity"] and S["equity"] / S["day_start_equity"] - 1 <= CFG["daily_loss"]: return skip(sym, "حد الخسارة اليومية")
    if len(S["positions"]) >= CFG["max_pos"]: return skip(sym, "أقصى عدد صفقات مفتوحة")
    if any(p["sym"] == sym for p in S["positions"]): return skip(sym, "العملة عندها صفقة مفتوحة")
    if time.time() - REGIME.get("ts", 0) > 120: refresh_regime()   # fresh read on every signal
    exceptional = (a.get("strength") or 0) >= CFG["reg_exc_strength"]
    if regime_blocked() and not exceptional:
        return skip(sym, f"قراءة السوق: {REG_AR['no_trade']} ({REGIME['note']})")
    if not spread_ok(sym): return skip(sym, "السبريد واسع")
    entry = live_price(sym)          # honest paper fill: the live price when MV2 reacts, not the alert price
    why_not = chart_gate(sym, entry)
    if why_not: return skip(sym, why_not)
    mult = regime_size_mult()
    if regime_blocked() and exceptional: mult = CFG["reg_reduced_risk"]  # exceptional signal on a no_trade day
    notional = S["equity"] * CFG["risk_frac"] * mult / abs(CFG["sl"])
    pos = {"sym": sym, "entry": entry, "notional": notional, "ts": time.time(), "peak": entry,
           "sl": entry * (1 + CFG["sl"]), "strength": a.get("strength"), "regime": REGIME["state"]}
    S["positions"].append(pos); health["entries"] += 1; save()
    if regime_blocked(): mode = f" | ⭐ إشارة استثنائية، دخلت بحجم مخفّض رغم سوق بدون تداول ({REGIME['note']})"
    else: mode = "" if mult == 1.0 else f" | ⚠️ سوق ضعيف: حجم مخفّض ({REGIME['note']})"
    send(f"📥 صفقة تجريبية: {sym[:-4]}/USDT عند {fmt_price(entry)}\n"
         f"⭐ قوة {a.get('strength')}/10 | وقف {fmt_price(pos['sl'])} (-4%)، وبعد +3% وقف متحرك بيسيب الربح يكبر | حجم ${notional:.0f} (مخاطرة {mult*1:.1f}%){mode}")
    return True, "دخلت"

# ---------- exits ----------
def close(pos, price, why):
    pnl_frac = price / pos["entry"] - 1 - FEES
    pnl = pos["notional"] * pnl_frac
    S["equity"] += pnl
    S["consec_sl"] = S["consec_sl"] + 1 if why == "sl" else 0
    if S["consec_sl"] >= CFG["consec_sl_pause"]:
        S["pause_until"] = time.time() + CFG["pause_hours"] * 3600; S["consec_sl"] = 0
    rec = dict(pos); rec.update(exit=price, pnl=round(pnl, 2), pnl_pct=round(pnl_frac * 100, 2), why=why, ts_exit=time.time())
    S["closed"].append(rec); S["positions"] = [p for p in S["positions"] if p is not pos]; save()
    ar = {"sl": "🔴 وقف خسارة", "trail": "🟢 وقف متحرك (الربح اتحمى)", "time": "⏱ خروج بانتهاء الوقت"}[why]
    send(f"{ar}: {pos['sym'][:-4]}/USDT خرجت عند {fmt_price(price)} | {pnl:+.2f}$ ({pnl_frac*100:+.1f}%)\nرأس المال الورقي: ${S['equity']:.2f}")
    return rec

def check_exits():
    """One pass over open positions: hard stop, trailing stop, time stop."""
    for pos in list(S["positions"]):
        try: price = live_price(pos["sym"])
        except Exception: continue
        pos["peak"] = max(pos.get("peak") or pos["entry"], price)
        if price <= pos["sl"]:
            close(pos, price, "sl"); continue
        pk = (pos["peak"] / pos["entry"] - 1) * 100
        if pk >= CFG["trail_act"]:
            stop = pos["entry"] * (1 + (pk - CFG["trail_give"] * pk) / 100)
            if price <= stop: close(pos, price, "trail"); continue
        if time.time() - pos["ts"] >= CFG["time_stop_min"] * 60:
            close(pos, price, "time")

def manage():
    while True:
        try: check_exits()
        except Exception as e: health["last_error"] = repr(e)
        time.sleep(10)

# ---------- reporting ----------
def summary():
    roll_day()
    todays = [c for c in S["closed"] if datetime.fromtimestamp(c["ts_exit"], TZ).strftime("%Y-%m-%d") == S["day"]]
    wins = sum(1 for c in todays if c["pnl"] > 0)
    pnl = sum(c["pnl"] for c in todays)
    allw = sum(1 for c in S["closed"] if c["pnl"] > 0)
    started = datetime.fromtimestamp(S["start_ts"], TZ).strftime("%Y-%m-%d %H:%M") if S.get("start_ts") else "؟"
    chg = S["equity"] - S.get("start_equity", START_EQUITY)
    pct = 100 * chg / max(1e-9, S.get("start_equity", START_EQUITY))
    lines = [f"📊 ملخص MV2 اليومي (ورقي، بدون فلوس حقيقية)",
             f"💰 تجربة الـ${S.get('start_equity', START_EQUITY):.0f}: بدأت {started} | الميزان الآن ${S['equity']:.2f} ({chg:+.2f}$، {pct:+.1f}% بعد الرسوم)",
             f"قراءة السوق: {REG_AR[REGIME['state']]} ({REGIME['note']})",
             f"صفقات اليوم: {len(todays)} | رابحة: {wins} | نتيجة اليوم: {pnl:+.2f}$",
             f"من بداية التجربة: {len(S['closed'])} صفقة | رابحة: {allw} ({100*allw/max(1,len(S['closed'])):.0f}%)" ]
    if S["positions"]:
        lines.append("مفتوحة الآن: " + "، ".join(f"{p['sym'][:-4]} من {fmt_price(p['entry'])}" for p in S["positions"]))
    todays_skips = [s for s in S["skips"] if datetime.fromtimestamp(s["ts"], TZ).strftime("%Y-%m-%d") == S["day"]]
    if todays_skips:
        lines.append(f"تنبيهات اتخطّت اليوم: {len(todays_skips)}")
        for s in todays_skips[-3:]:
            lines.append(f"  · {s['sym'][:-4]}: {s['reason']}")
    return "\n".join(lines)

def reporter():
    while True:
        try:
            now = datetime.now(TZ)
            if now.hour == REPORT_HOUR and S["last_report"] != today():
                S["last_report"] = today(); save(); send(summary())
        except Exception as e: health["last_error"] = repr(e)
        time.sleep(60)

# ---------- HTTP ----------
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _json(self, code, obj):
        b = json.dumps(obj).encode(); self.send_response(code)
        self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(b))); self.end_headers()
        self.wfile.write(b)
    def do_GET(self):
        if self.path == "/healthz":
            self._json(200, {"ok": True, "equity": S["equity"], "open": len(S["positions"]), "closed": len(S["closed"]),
                             "entries": health["entries"], "skips": len(S["skips"]),
                             "regime": {"state": REGIME["state"], "score": REGIME["score"], "note": REGIME["note"], "ts": REGIME["ts"]}})
        elif self.path == "/summary":
            self._json(200, {"text": summary()})
        else:
            self._json(200, {"ok": True, "name": "MV2 paper trader v2", "docs": "POST /alert/<secret>"})
    def do_POST(self):
        if self.path != f"/alert/{SECRET}" or not SECRET:
            self._json(404, {"ok": False}); return
        try:
            n = int(self.headers.get("Content-Length", "0")); a = json.loads(self.rfile.read(n) or b"{}")
            health["alerts_in"] += 1
            entered, reason = try_enter(a)
            self._json(200, {"ok": True, "entered": entered, "reason": reason})
        except Exception as e:
            health["last_error"] = repr(e); self._json(400, {"ok": False, "err": repr(e)})

def main():
    load(); ensure_experiment(); roll_day(); refresh_regime()
    threading.Thread(target=manage, daemon=True).start()
    threading.Thread(target=reporter, daemon=True).start()
    threading.Thread(target=regime_loop, daemon=True).start()
    print(f"MV2 paper trader v2 on :{PORT}, equity ${S['equity']:.2f}, regime {REGIME['state']}")
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()

if __name__ == "__main__": main()
