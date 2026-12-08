#!/usr/bin/env python3
"""MV2 paper trader v2.6.0. Receives 🚀 alerts from MV1 over HTTP and simulates trades at REAL live Binance prices.
PAPER ONLY: no exchange keys, no real orders, no real money. The point is to measure the strategy for 2-3 weeks.

v2.6.0 (Dec 8, user instruction: no trailing stop; structure stop + estimated target):
- Exits replaced: FIXED per-trade stop at entry - 2.5xATR(14,1m), bounded [2%,15%], plus a profit
  TARGET and the 180-min time stop. No trailing. Target = 60th percentile of the MFE of the last 60
  closed trades once >=30 exist (default 4.5% before that), clamped [2.5%,12%].
- Backtest honesty (507 alerts, Nov 25 - Dec 7, fees+slippage, train/test): atr2.5/p60 target:
  ALL $110.4 / TRN $106.9 / TST $103.3, PF ~1.6 in all three, win 56%, DD 4.6% (trail version was
  $106.4 / $102.3 / $103.9, win 61%, DD 2.6%). Swing-low stops FAILED train (PF 0.95); wide fixed
  stops flatten the bot (15% -> $102.0, 30% -> $100.5); pullback entries lose (PF 0.76 vs 1.10).
- Shadow radar kept on the OLD exit rules (own constants) so its measurement series stays continuous.

v2.5.2 (Dec 7):
- Crash guard now lifts early on a REAL recovery: BTC >= +2.5% off its 24h low AND a >= +1% hour.
  Measured on the full window: the plain 24h guard held 29h and 22.6h+ through rebounds; a weak lift
  rule (+1.5% bounce + flat hour) re-enters into dead-cat bounces (PF 0.23, n=29) while the strong
  rule releases into winners (86% win, PF 7.3, n=7). Same rule ships in MV1 v7.6 so the bots agree.
- Shadow radar widened: scans every USDT pair above $300k 24h volume (was $2M, top-80). First legs
  start in dead coins (GUSDT: $0.1M pre-pump volume, invisible to the $2M floor until +34% up).
  Measurement only; nothing else changed.

v2.5.1 (Dec 7, portfolio replay of all 294 entry candidates Nov 25 - Dec 5, v2.5 exit mechanics):
- Cluster guard REMOVED. With the crash guard active it blocked ZERO candidates in 10 days (crash-day
  clusters are already stopped by the crash guard: 94 blocks). A time window does not pick coins.
- max_pos 2 -> 3 with risk per trade 1.2% (base) / 1.6% (strength >= 8), was 1.5%/2%. What actually
  limited the bot to 2 concurrent trades was the 90% deployed-notional cap at 1.5% risk ($37.5 per trade
  on $100): two trades already used 75-88% of capital. 1.2% risk = $30 notional, so 3 slots genuinely
  fit. Replay: only 3 moments in 10 days ever had a 3rd quality candidate; the extra trades are roughly
  breakeven ($109.6 vs $113.8, PF 1.54 vs 1.65, within noise on n~41). Neutral-to-slightly-negative in
  the backtest, shipped because the user wants opportunity-based selection and it costs nothing certain.
- Shadow radar: logging-only scanner for fresh +3% first legs market-wide. Simulates each with the same
  exits (paper shadow ledger, NO alerts, NO real entries), shown in /summary and the daily report. Its
  job: settle the "enter on the first pump leg?" question with live forward data, after backtests kept
  failing out-of-sample (survivorship bias).

v2.5 (Dec 7, full 11.5-day replay: 298 MV1 alerts, 146 gate-passing trades, Nov 25 - Dec 5):
- Crash guard: BTC 24h change <= guard_btc24 (-3%) blocks ALL new entries, no exceptions. Evidence:
  101 crash-day trades won only 32% and averaged -2.09% (PF 0.27) across three independent crash days;
  guarding turns $63 into $108 with max drawdown -5% instead of -45%. Timing verified on live data:
  locks Dec 4 15:00 UTC, releases Dec 6 00:00 UTC, BEFORE the Dec 6 winners were entered. This REPLACES
  v2.4's weak-market selection filter, which failed out-of-sample on real crash days (PF 0.19).
- Cluster guard: max 2 new entries per rolling 30 min. Evidence: entries made when 3+ alerts fire
  within 30 min average -2.95% (PF 0.13, n=75, a dead-cat-bounce pattern); isolated entries PF 1.46.
- Sizing: risk 1.5% of equity per trade (was 1%), 2% on strength >= 8. On the guarded set: 1.5% -> $111,
  2% -> $115 (max DD -5.7% / -7.5%). Deployed notional capped at 90% of equity, max_pos 2.
- Daily loss entry-block raised to -5% (user decision Dec 7).
- Rejected with data (kept out): wider stops (PF 1.07-1.47 vs 1.60 at -4%), volatility-adaptive stops
  (1.40), pullback entries (1.26 vs 1.60), skipping huge-candle alerts (n=1), partial holds, wide targets.
- Regime scoring kept for DISPLAY only (summary//market); it no longer changes size or blocks entries.
- Tiered exits kept: alerts with move >= big_move (5%) trail after +6% instead of +3%; stop stays -4%
  for BOTH tiers.

v2.1 (Dec 5, live evidence): the HTTP server is threaded, and a real burst of 27 MV1 alerts produced 8
concurrent entries although max_pos=3 (8 threads passed the position-count check together). Entries are
now serialized with a lock. /summary also shows live price and unrealized % for each open position.

v2 changes (all thresholds chosen from backtests on 165 real MV1 alerts, Dec 2026, fees included):
- Exits: trailing stop instead of a fixed +6% target. Hard stop -4%; once the position peaks +3% or more,
  the stop trails at 75% of the peak gain, so winners can run. Time stop 180 min.
- Market-regime layer: reads BTC trend, market breadth, alt-vs-BTC strength, market volume trend and
  USDT/BTC dominance, then decides trade / reduced size / no-trade. Regime is logged on every entry, skip
  and daily summary so the live paper run can validate it.
Env: TELEGRAM_BOT_TOKEN (MV2's OWN bot token, a separate bot from MV1), TELEGRAM_CHAT_ID,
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
           # exits v2.6: fixed structure stop (volatility-based) + estimated target, no trailing
           stop_atr_mult=2.5,   # stop = entry - this many ATR(14,1m) ...
           stop_min=0.02, stop_max=0.15,  # ... bounded: tighter than 2% is noise, wider than 15% flattens the bot (measured)
           target_default=0.045,# profit target before enough own history: 4.5% (= measured p60 MFE, Nov25-Dec7)
           target_lo=0.025, target_hi=0.12, target_window=60, target_min_n=30,
           time_stop_min=180,   # dead trade after 3h: free the slot
           risk_frac=0.012,     # 1.2% of equity risked per trade (notional = risk / stop distance)
           risk_frac_hi=0.016,  # 1.6% on strength >= hi_strength (conviction trades)
           hi_strength=8,
           max_pos=3, daily_loss=-0.05, max_spread=0.0015,
           max_deploy=0.90,     # total open notional may not exceed 90% of equity
           guard_btc24=-3.0,    # crash guard: BTC 24h change <= this -> no new entries ...
           guard_rec_bounce=2.5,#   ... UNLESS a real recovery: bounced this % off the 24h low ...
           guard_rec_1h=1.0,    #   ... AND the last hour is at least this strong
           consec_sl_pause=3, pause_hours=12, fee=0.001,
           # shadow radar (v2.5.1): measurement only, never trades, never alerts
           radar_move=3.0,      # fresh leg = +this % over the last 30 min (5m bars) ...
           radar_top=250,       #   ... scanned over the top-this-many USDT pairs by 24h quote volume
           radar_min_qvol=3e5,  # liquidity floor (v2.5.2: widened from $2M - first legs start in dead coins)
           radar_max_open=25,   # cap on concurrent shadow positions
           radar_keep=500,      # max closed shadow records kept in state
           radar_every=300,     # scan interval seconds
           # chart-style quality gate:
           gate_chg2h=10.0,     # reject if the coin already ran more than this % in the last 2h (late entry)
           gate_room=3.0,       # reject if less than this % below the 24h high, UNLESS breaking out above it
           gate_active=45,      # reject if fewer 1m candles with volume in the last 60 (dead coin)
           # market regime (trade / reduced / no-trade):
           reg_btc24=-3.0,      # +1 risk point if BTC 24h change below this; +1 more below double
           reg_breadth=0.30,    # +1 if fewer than 30% of all USDT pairs are green on 24h
           reg_altrel=-1.5,     # +1 if the median alt is this many pts behind BTC on 24h
           reg_usdt_dom=0.3,    # +1 if USDT dominance rose this many pts in 24h (needs ~1 day of built history)
           reg_reduced=2,       # score >= this: state shows "reduced" (display only since v2.5)
           reg_no_trade=4,      # score >= this: state shows "no_trade" (display only since v2.5).
                                #   The actual entry gate is the crash guard (guard_btc24): v2.5 replay
                                #   showed score-based blocking was both too late and too leaky.
           # intra-day recovery: the market can turn mid-day, so the gate must unlock too.
           # each recovery signal REMOVES one risk point (re-evaluated every 5 min and on every signal):
           rec_btc_bounce=1.5,  # BTC bounced this % off its 24h low
           rec_breadth1h=0.45,  # this share of all USDT pairs green on the 1-hour change
           rec_btc1h=0.0)       # BTC 1-hour change >= this = stabilizing
FEES = 2 * CFG["fee"]

START_EQUITY = float(os.environ.get("PAPER_EQUITY", "100"))   # the $100 paper experiment
S = {"equity": START_EQUITY, "positions": [], "closed": [], "skips": [],
     "day": "", "day_start_equity": 0.0, "consec_sl": 0, "pause_until": 0.0, "last_report": "",
     "vol_days": {}, "dom_hist": [], "start_ts": 0.0, "start_equity": START_EQUITY, "legacy": None,
     "tg_offset": 0, "paused": False, "mfe_hist": [],
     "radar": {"open": [], "closed": []}}   # shadow first-leg ledger (v2.5.1): measurement only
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

def send(text, menu=False):
    """Sends from MV2's own bot. menu=True attaches the persistent reply keyboard."""
    if not TOKEN or not CHAT_ID: print("[MV2]", text); return
    p = {"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True}
    if menu: p["reply_markup"] = MENU
    try:
        requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                      json=p, timeout=15)
    except Exception as e: health["last_error"] = repr(e)

def fmt_price(p): return f"{p:.8g}"

# ---------- own-bot commands (MV2's own token, own polling) ----------
MENU = {"keyboard": [["💰 الرصيد", "📊 الحالة"], ["📈 الصفقات", "📉 السوق", "💵 الأرباح"], ["⏸ إيقاف", "▶️ تشغيل", "❓ الأوامر"]],
        "resize_keyboard": True, "is_persistent": True}
BTN = {"💰 الرصيد": "/balance", "📊 الحالة": "/status", "📈 الصفقات": "/positions", "📉 السوق": "/market",
       "💵 الأرباح": "/pnl", "⏸ إيقاف": "/pause", "▶️ تشغيل": "/resume", "❓ الأوامر": "/help"}
HELP = ("أنا MV2: تداول ورقي تجريبي من تنبيهات MV1، بدون فلوس حقيقية. الأوامر:\n"
        "/balance الرصيد والصفقات المفتوحة باختصار\n/status الحالة الكاملة (ملخص + تشغيل)\n"
        "/positions الصفقات المفتوحة بأسعارها الحالية\n/history آخر الصفقات المقفولة\n"
        "/pnl أرباح اليوم ومن بداية التجربة\n/market قراءة السوق الحالية وشنو بتسمح بيه\n"
        "/stats إحصائيات: نسبة الربح، متوسط الصفقة، أحسن وأسوأ صفقة\n/settings الإعدادات الحالية (الحدود والأحجام)\n"
        "/pause إيقاف الدخول في صفقات جديدة (المفتوحة بتكمل عادي)\n/resume رجوع الدخول\n"
        "/reset بداية تجربة جديدة من $100 (بيطلب تأكيد)")

def tg(method, **params):
    r = requests.post(f"https://api.telegram.org/bot{TOKEN}/{method}", json=params, timeout=40)
    return r.json(), r.status_code

def positions_text():
    if not S["positions"]: return "📈 ما في صفقات مفتوحة دلوقتي."
    return "📈 الصفقات المفتوحة (ورقية):\n" + "\n".join(positions_lines())

def history_text():
    if not S["closed"]: return "لسه ما قفلت أي صفقة من بداية التجربة."
    ar = {"sl": "🔴 وقف خسارة", "tp": "🎯 هدف الربح", "trail": "🟢 وقف متحرك", "time": "⏱ انتهاء الوقت"}
    lines = [f"📜 آخر {min(10, len(S['closed']))} صفقات مقفولة (من {len(S['closed'])}):"]
    for c in S["closed"][-10:]:
        lines.append(f"  · {c['sym'][:-4]}: {fmt_price(c['entry'])} → {fmt_price(c['exit'])} | {c['pnl']:+.2f}$ ({c['pnl_pct']:+.1f}%) | {ar.get(c['why'], c['why'])}")
    return "\n".join(lines)

def pnl_text():
    roll_day()
    todays = [c for c in S["closed"] if datetime.fromtimestamp(c["ts_exit"], TZ).strftime("%Y-%m-%d") == S["day"]]
    today_pnl = sum(c["pnl"] for c in todays)
    start_eq = S.get("start_equity", START_EQUITY)
    total = S["equity"] - start_eq; pct = 100 * total / max(1e-9, start_eq)
    lines = [f"💵 نتيجة اليوم: {today_pnl:+.2f}$ ({len(todays)} صفقة مقفولة)",
             f"من بداية التجربة: {total:+.2f}$ ({pct:+.1f}% بعد الرسوم)"]
    if S["positions"]:
        up = 0.0; ok = False
        for p in S["positions"]:
            try:
                lp = live_price(p["sym"]); up += p["notional"] * (lp / p["entry"] - 1 - FEES); ok = True
            except Exception: pass
        if ok: lines.append(f"المفتوحة الآن (تقريبي بعد الرسوم): {up:+.2f}$")
    return "\n".join(lines)

def market_text():
    age = int(time.time() - REGIME.get("ts", 0)) if REGIME.get("ts") else -1
    btc24 = REGIME.get("detail", {}).get("btc24")
    if btc24 is not None and btc24 <= CFG["guard_btc24"]:
        how = f"الدخول مقفول تماماً: البيتكوين نازل {btc24:+.1f}% خلال 24 ساعة (حارس الانهيار)"
    else:
        how = f"الدخول مفتوح عادي، وبيتقفل تماماً بس لو البيتكوين نزل {abs(CFG['guard_btc24']):.0f}% أو أكتر خلال 24 ساعة"
    seen = f"آخر قراءة من {age} ثانية" if age >= 0 else "لم تُقرأ بعد"
    return (f"📉 قراءة السوق: {REG_AR[REGIME['state']]} (درجة {REGIME['score']})\n{REGIME['note']}\n"
            f"الوضع ده يعني: {how}.\n{seen}، وبتتجدد كل 5 دقايق ومع كل إشارة جديدة.")

def stats_text():
    cl = S["closed"]
    if not cl: return "📊 لسه ما قفلت صفقات، الإحصائيات بتبدأ مع أول قفلة."
    wins = [c for c in cl if c["pnl"] > 0]; losses = [c for c in cl if c["pnl"] <= 0]
    lines = [f"📊 إحصائيات التجربة ({len(cl)} صفقة مقفولة):",
             f"رابحة: {len(wins)} ({100*len(wins)/len(cl):.0f}%) | خاسرة: {len(losses)}"]
    if wins: lines.append(f"متوسط الرابحة: {sum(c['pnl'] for c in wins)/len(wins):+.2f}$")
    if losses: lines.append(f"متوسط الخاسرة: {sum(c['pnl'] for c in losses)/len(losses):+.2f}$")
    ar = {"sl": "وقف خسارة", "tp": "هدف ربح", "trail": "وقف متحرك", "time": "انتهاء وقت"}
    by = {}
    for c in cl: by.setdefault(c["why"], [0, 0.0]); by[c["why"]][0] += 1; by[c["why"]][1] += c["pnl"]
    lines.append("حسب سبب القفل: " + " | ".join(f"{ar.get(k, k)}: {v[0]} ({v[1]:+.2f}$)" for k, v in by.items()))
    best = max(cl, key=lambda c: c["pnl"]); worst = min(cl, key=lambda c: c["pnl"])
    lines.append(f"أحسن صفقة: {best['sym'][:-4]} {best['pnl']:+.2f}$ | أسوأ صفقة: {worst['sym'][:-4]} {worst['pnl']:+.2f}$")
    return "\n".join(lines)

def settings_text():
    c = CFG
    return ("\n".join([
        "⚙️ إعدادات MV2 الحالية:",
        f"أقل قوة إشارة: {c['min_strength']}/10 | أقصى RSI: {c['rsi_max']:.0f}",
        f"وقف الخسارة: ثابت من أول لحظة عند الدخول - {c['stop_atr_mult']}×ATR (بين {c['stop_min']*100:.0f}% و{c['stop_max']*100:.0f}%) | هدف الربح: بيتحسب من أداء آخر صفقات (دلوقتي {dynamic_target()*100:.1f}%)",
        f"أقصى مدة للصفقة: {c['time_stop_min']} دقيقة | مخاطرة الصفقة: {c['risk_frac']*100:.1f}% من الرصيد ({c['risk_frac_hi']*100:.1f}% للإشارات {c['hi_strength']}+/10)",
        f"أقصى صفقات مفتوحة: {c['max_pos']} | حد الخسارة اليومية: {c['daily_loss']*100:.0f}%",
        f"حارس الانهيار: لو البيتكوين نازل {abs(c['guard_btc24']):.0f}%+ خلال 24 ساعة، بدون دخول - بيرفع لو BTC ارتد +{c['guard_rec_bounce']:.1f}% من القاع بساعة قوية +{c['guard_rec_1h']:.0f}%",
        "مافي وقف متحرك: الوقف والهدف ثابتين من أول لحظة.",
        "ورقي فقط، بدون فلوس حقيقية."]))

RESET_REQ = {"ts": 0.0}

def do_reset():
    """Fresh $100 experiment. The old record is archived into S['legacy'], never deleted."""
    old_closed = len(S.get("closed", []))
    old_pnl = sum(c.get("pnl", 0) for c in S.get("closed", []))
    if old_closed or S.get("positions") or S.get("skips"):
        S["legacy"] = {"closed": old_closed, "pnl": round(old_pnl, 2),
                       "note": "سجل التجربة السابقة قبل إعادة البداية اليدوية"}
    S["equity"] = START_EQUITY; S["positions"] = []; S["closed"] = []; S["skips"] = []
    S["start_ts"] = time.time(); S["start_equity"] = START_EQUITY
    S["consec_sl"] = 0; S["pause_until"] = 0.0; S["paused"] = False; S["day"] = ""; S["day_start_equity"] = 0.0
    S["radar"] = {"open": [], "closed": []}
    save()

def balance_text():
    roll_day()
    start_eq = S.get("start_equity", START_EQUITY)
    chg = S["equity"] - start_eq; pct = 100 * chg / max(1e-9, start_eq)
    started = datetime.fromtimestamp(S["start_ts"], TZ).strftime("%Y-%m-%d %H:%M") if S.get("start_ts") else "؟"
    lines = [f"💰 رصيد MV2: ${S['equity']:.2f} ({chg:+.2f}$، {pct:+.1f}% بعد الرسوم) | التجربة بدأت {started}",
             f"قراءة السوق: {REG_AR[REGIME['state']]} ({REGIME['note']})"]
    if S["positions"]:
        lines.append("مفتوحة الآن:"); lines += positions_lines()
    else:
        lines.append("مفتوحة الآن: لا شيء")
    return "\n".join(lines)

def status_text():
    up = int((time.time() - health["started"]) / 60)
    t = summary() + (f"\n⚙️ تشغيل: {up} دقيقة | تنبيهات وصلت: {health['alerts_in']} | دخلت: {health['entries']} | اتخطّت: {len(S['skips'])}"
                     + (f"\nآخر خطأ: {health['last_error']}" if health["last_error"] else ""))
    return t

def handle_tg_message(msg):
    """One incoming message to MV2's own bot -> (reply text, attach menu) or None to stay silent."""
    txt = (msg.get("text") or "").strip()
    if not txt or str(msg.get("chat", {}).get("id")) != str(CHAT_ID): return None
    txt = BTN.get(txt, txt)
    parts = txt.split(); cmd = parts[0].split("@")[0].lower()
    if cmd in ("/start", "/help"): return HELP, True
    if cmd in ("/balance", "/mv2"): return balance_text(), True
    if cmd == "/status": return status_text(), True
    if cmd in ("/positions", "/pos"): return positions_text(), True
    if cmd == "/history": return history_text(), True
    if cmd == "/pnl": return pnl_text(), True
    if cmd == "/market": return market_text(), True
    if cmd == "/stats": return stats_text(), True
    if cmd == "/settings": return settings_text(), True
    if cmd == "/pause":
        S["paused"] = True; save()
        return "⏸ اتوقف الدخول في صفقات جديدة. الصفقات المفتوحة بتتدبر نفسها عادي (وقف/تتبع/وقت).", True
    if cmd == "/resume":
        S["paused"] = False; save()
        return "▶️ رجع يدخل صفقات جديدة.", True
    if cmd == "/reset":
        if len(parts) > 1 and parts[1] == "تأكيد":
            if time.time() - RESET_REQ["ts"] < 120:
                RESET_REQ["ts"] = 0.0; do_reset()
                return f"🔄 بدأت تجربة جديدة من ${START_EQUITY:.0f}. السجل القديم محفوظ في الأرشيف.", True
            return "انتهت مهلة التأكيد. لو لسه عايزة إعادة البداية، ابعت /reset من جديد.", True
        RESET_REQ["ts"] = time.time()
        return (f"⚠️ إعادة البداية بتمسح التجربة الحالية (الصفقات المفتوحة والمقفولة) وتبدأ من ${START_EQUITY:.0f} جداد. "
                "السجل القديم بينحفظ كأرشيف.\nلو متأكدة، ابعت خلال دقيقتين:\n/reset تأكيد"), True
    return HELP, True

def tg_poll():
    """Polls MV2's OWN bot token only. 409 = another instance is polling (old container during a redeploy):
    back off and retry, never crash. The trade loops keep running either way."""
    if not TOKEN or not CHAT_ID: return
    offset = S.get("tg_offset", 0)
    if not offset:   # fresh state: skip the backlog so old messages don't get answered twice
        try:
            r, _ = tg("getUpdates", offset=-1, timeout=0)
            if r.get("result"): offset = r["result"][-1]["update_id"]
        except Exception: pass
    while True:
        try:
            r, code = tg("getUpdates", offset=offset + 1, timeout=30)
            if code == 409:
                time.sleep(10); continue
            for u in r.get("result", []):
                offset = u["update_id"]
                if "message" in u:
                    out = handle_tg_message(u["message"])
                    if out: send(out[0], menu=out[1])
            S["tg_offset"] = offset; save()
        except Exception as e:
            health["last_error"] = f"tg poll: {e!r}"; time.sleep(5)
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
    """v2.5.2: crash guard with a real-recovery lift: blocked while BTC 24h change <= guard_btc24,
    UNLESS BTC bounced >= guard_rec_bounce off the 24h low AND printed a >= guard_rec_1h hour
    (the lift rule that won in the replay, PF 7.3; weaker lift rules re-entered into PF 0.23)."""
    d = REGIME.get("detail") or {}
    btc24 = d.get("btc24")
    if btc24 is None or btc24 > CFG["guard_btc24"]: return False
    bounce = d.get("btc_bounce") or 0
    h1 = d.get("btc1h") if d.get("btc1h") is not None else -99
    if bounce >= CFG["guard_rec_bounce"] and h1 >= CFG["guard_rec_1h"]: return False
    return True
REG_AR = {"trade": "تداول عادي", "reduced": "سوق ضعيف", "no_trade": "سوق منهار"}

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

ENTRY_LOCK = threading.Lock()

def atr14_1m(sym):
    """ATR(14) on 1m closes right now; None if data unavailable."""
    try:
        k = get("/api/v3/klines", symbol=sym, interval="1m", limit=20)
        if len(k) < 16: return None
        h = [float(x[2]) for x in k[:-1]]; l = [float(x[3]) for x in k[:-1]]; c = [float(x[4]) for x in k[:-1]]
        trs = [max(h[i] - l[i], abs(h[i] - c[i-1]), abs(l[i] - c[i-1])) for i in range(-14, 0)]
        return sum(trs) / len(trs)
    except Exception: return None

def dynamic_target():
    """Profit target = 60th percentile of the MFE (peak gain while open) of the last target_window
    closed trades, once we have target_min_n of them; the measured default before that."""
    hist = S.get("mfe_hist") or []
    if len(hist) >= CFG["target_min_n"]:
        w = sorted(hist[-CFG["target_window"]:])
        p = w[int(0.6 * (len(w) - 1))]
        return min(max(p, CFG["target_lo"]), CFG["target_hi"])
    return CFG["target_default"]

def try_enter(a):
    """a = alert payload from MV1. Returns (entered: bool, reason: str).
    Serialized: the HTTP server handles alerts on threads, and a burst of simultaneous alerts
    must not pass the max-positions check together (happened live on Dec 5: 8 entries, max 3)."""
    with ENTRY_LOCK:
        return _try_enter(a)

def _try_enter(a):
    roll_day()
    if a.get("type") != "pump_first" or a.get("dir") != "up": return False, "ليست إشارة دخول"
    sym = a.get("sym", "")
    if (a.get("strength") or 0) < CFG["min_strength"]: return skip(sym, f"القوة {a.get('strength')}/10 أقل من {CFG['min_strength']}")
    r = a.get("rsi")
    if r is not None and r >= CFG["rsi_max"]: return skip(sym, f"RSI {r:.0f} مرتفع")
    if time.time() < S["pause_until"]: return skip(sym, "إيقاف مؤقت بعد وقفات خسارة متتالية")
    if S.get("paused"): return skip(sym, "موقوف يدوي (/pause)")
    if S["day_start_equity"] and S["equity"] / S["day_start_equity"] - 1 <= CFG["daily_loss"]: return skip(sym, "حد الخسارة اليومية")
    if len(S["positions"]) >= CFG["max_pos"]: return skip(sym, "أقصى عدد صفقات مفتوحة")
    if any(p["sym"] == sym for p in S["positions"]): return skip(sym, "العملة عندها صفقة مفتوحة")
    if time.time() - REGIME.get("ts", 0) > 120: refresh_regime()   # fresh read on every signal
    if regime_blocked():
        return skip(sym, f"حارس الانهيار: BTC {REGIME['detail']['btc24']:+.1f}% خلال 24 ساعة، بدون دخول نهائياً")
    if not spread_ok(sym): return skip(sym, "السبريد واسع")
    entry = live_price(sym)          # honest paper fill: the live price when MV2 reacts, not the alert price
    why_not = chart_gate(sym, entry)
    if why_not: return skip(sym, why_not)
    # v2.6 structure stop: fixed from the start at entry - stop_atr_mult x ATR(14,1m), bounded.
    atr = atr14_1m(sym)
    if not atr or atr <= 0: return skip(sym, "تعذر حساب ATR للوقف")
    dist = CFG["stop_atr_mult"] * atr / entry
    if dist < CFG["stop_min"]: dist = CFG["stop_min"]
    if dist > CFG["stop_max"]: dist = CFG["stop_max"]
    sl = entry * (1 - dist)
    tp_pct = dynamic_target()
    rf = CFG["risk_frac_hi"] if (a.get("strength") or 0) >= CFG["hi_strength"] else CFG["risk_frac"]
    notional = S["equity"] * rf / dist
    deployed = sum(p["notional"] for p in S["positions"])
    if deployed + notional > S["equity"] * CFG["max_deploy"]:
        return skip(sym, "رأس المال الورقي مشغول بالكامل")
    pos = {"sym": sym, "entry": entry, "notional": notional, "ts": time.time(), "peak": entry,
           "sl": sl, "target": entry * (1 + tp_pct), "sl_pct": -dist, "tp_pct": tp_pct,
           "strength": a.get("strength"), "regime": REGIME["state"], "move": a.get("move")}
    S["positions"].append(pos); health["entries"] += 1; save()
    send(f"📥 صفقة تجريبية: {sym[:-4]}/USDT عند {fmt_price(entry)}\n"
         f"⭐ قوة {a.get('strength')}/10 | وقف ثابت {fmt_price(sl)} ({-dist*100:.1f}%) | هدف {fmt_price(pos['target'])} (+{tp_pct*100:.1f}%) | حجم ${notional:.0f} (مخاطرة {rf*100:.1f}%)")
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
    S["closed"].append(rec); S["positions"] = [p for p in S["positions"] if p is not pos]
    mfe = (pos.get("peak") or pos["entry"]) / pos["entry"] - 1
    S.setdefault("mfe_hist", []).append(round(mfe, 5)); S["mfe_hist"] = S["mfe_hist"][-200:]
    save()
    ar = {"sl": "🔴 وقف خسارة", "tp": "🎯 هدف الربح (اتحقق)", "trail": "🟢 وقف متحرك", "time": "⏱ خروج بانتهاء الوقت"}[why]
    send(f"{ar}: {pos['sym'][:-4]}/USDT خرجت عند {fmt_price(price)} | {pnl:+.2f}$ ({pnl_frac*100:+.1f}%)\nرأس المال الورقي: ${S['equity']:.2f}")
    return rec

def check_exits():
    """One pass over open positions: fixed stop, fixed target, time stop. No trailing (v2.6)."""
    for pos in list(S["positions"]):
        try: price = live_price(pos["sym"])
        except Exception: continue
        pos["peak"] = max(pos.get("peak") or pos["entry"], price)
        if price <= pos["sl"]:
            close(pos, price, "sl"); continue
        if pos.get("target") and price >= pos["target"]:
            close(pos, price, "tp"); continue
        if time.time() - pos["ts"] >= CFG["time_stop_min"] * 60:
            close(pos, price, "time")

def manage():
    while True:
        try: check_exits()
        except Exception as e: health["last_error"] = repr(e)
        time.sleep(10)

# ---------- shadow radar (v2.5.1): logs what first legs do, never trades, never alerts ----------
RADAR_STABLES = ("USDC", "FDUSD", "TUSD", "DAI", "USDP", "EUR", "GBP", "AEUR", "USD1", "BFUSD")
# Radar stays on the v2.5 exit rules (hard -4%, trail after +3%/+6% giving 25%, 180min) so its
# measurement series stays continuous across the v2.6 exit redesign. Measurement only, never trades.
RADAR_SL = -0.04; RADAR_ACT = 3.0; RADAR_ACT_BIG = 6.0; RADAR_BIG_MOVE = 5.0; RADAR_GIVE = 0.25

def rsi14(closes):
    if len(closes) < 15: return 50.0
    gains, losses = [], []
    for a, b in zip(closes[-15:-1], closes[-14:]):
        d = b - a; gains.append(max(d, 0.0)); losses.append(max(-d, 0.0))
    ag, al = sum(gains) / 14, sum(losses) / 14
    if al == 0: return 100.0
    return 100 - 100 / (1 + ag / al)

def radar_scan(tickers):
    """One scan pass. tickers = full /api/v3/ticker/24hr list. Detects FRESH +radar_move% 30-min legs
    in the top-volume USDT pairs and opens a shadow paper position on each. Returns new detections."""
    if S.get("paused"): return 0
    rad = S.setdefault("radar", {"open": [], "closed": []})
    btc24 = next((float(t["priceChangePercent"]) for t in tickers if t["symbol"] == "BTCUSDT"), None)
    cands = [t for t in tickers if t["symbol"].endswith("USDT")
             and not t["symbol"].startswith(RADAR_STABLES)
             and float(t.get("quoteVolume", 0)) >= CFG["radar_min_qvol"]]
    cands.sort(key=lambda t: -float(t["quoteVolume"]))
    found = 0
    now = time.time()
    for t in cands[:CFG["radar_top"]]:
        sym = t["symbol"]
        if sym == "BTCUSDT" or any(p["sym"] == sym for p in rad["open"]): continue
        if len(rad["open"]) >= CFG["radar_max_open"]: break
        try: k = get("/api/v3/klines", symbol=sym, interval="5m", limit=10)
        except Exception: continue
        if len(k) < 10: continue
        if now - int(k[-1][6]) / 1000.0 > 600: continue   # stale data, skip
        c = [float(x[4]) for x in k]
        move_now = (c[-1] / c[-7] - 1) * 100
        move_prev = (c[-2] / c[-8] - 1) * 100
        if move_now < CFG["radar_move"] or move_prev >= CFG["radar_move"]: continue   # not fresh
        entry = c[-1]
        rad["open"].append({"sym": sym, "entry": entry, "ts": now, "peak": entry,
                            "sl": entry * (1 + RADAR_SL), "move": round(move_now, 2),
                            "chg24": round(float(t["priceChangePercent"]), 2), "btc24": btc24,
                            "rsi": round(rsi14(c), 1), "big": move_now >= RADAR_BIG_MOVE})
        found += 1
    if found: save()
    return found

def radar_exits(px_map):
    """Mirror of check_exits for shadow positions, priced from the ticker map. px_map: sym -> last price."""
    rad = S.setdefault("radar", {"open": [], "closed": []})
    now = time.time()
    for pos in list(rad["open"]):
        price = px_map.get(pos["sym"])
        if not price: continue
        pos["peak"] = max(pos.get("peak") or pos["entry"], price)
        why = None
        if price <= pos["sl"]: why = "sl"
        else:
            pk = (pos["peak"] / pos["entry"] - 1) * 100
            act = RADAR_ACT_BIG if pos.get("big") else RADAR_ACT
            if pk >= act and price <= pos["entry"] * (1 + (pk - RADAR_GIVE * pk) / 100): why = "trail"
            elif now - pos["ts"] >= CFG["time_stop_min"] * 60: why = "time"
        if why:
            rec = dict(pos); rec.update(exit=price, pnl_pct=round((price / pos["entry"] - 1 - FEES) * 100, 2),
                                        why=why, ts_exit=now)
            rad["closed"].append(rec); rad["open"] = [p for p in rad["open"] if p is not pos]
    rad["closed"] = rad["closed"][-CFG["radar_keep"]:]

def radar_loop():
    while True:
        try:
            tickers = get("/api/v3/ticker/24hr")
            if isinstance(tickers, list):
                radar_scan(tickers)
                radar_exits({t["symbol"]: float(t["lastPrice"]) for t in tickers if "lastPrice" in t})
                save()
        except Exception as e: health["last_error"] = repr(e)
        time.sleep(CFG["radar_every"])

def radar_lines():
    rad = S.get("radar", {"open": [], "closed": []})
    todays = [c for c in rad["closed"] if datetime.fromtimestamp(c["ts_exit"], TZ).strftime("%Y-%m-%d") == S["day"]]
    wins = sum(1 for c in todays if c["pnl_pct"] > 0)
    allc = rad["closed"]; allw = sum(1 for c in allc if c["pnl_pct"] > 0)
    avg = sum(c["pnl_pct"] for c in allc) / max(1, len(allc))
    return [f"📡 الرادار الصامت (قياس بس، مش صفقات): اليوم {len(todays)} رجل أولى، رابحة {wins} | مفتوحة {len(rad['open'])}",
            f"   من البداية: {len(allc)} | رابحة {allw} ({100*allw/max(1,len(allc)):.0f}%) | متوسط {avg:+.2f}% للصفقة"]

def positions_lines():
    lines = []
    for p in S["positions"]:
        line = f"  · {p['sym'][:-4]} من {fmt_price(p['entry'])}"
        try:
            lp = live_price(p["sym"]); line += f" → الآن {fmt_price(lp)} ({100*(lp/p['entry']-1):+.1f}%)"
        except Exception: pass
        lines.append(line)
    return lines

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
        lines.append("مفتوحة الآن:"); lines += positions_lines()
    todays_skips = [s for s in S["skips"] if datetime.fromtimestamp(s["ts"], TZ).strftime("%Y-%m-%d") == S["day"]]
    if todays_skips:
        lines.append(f"تنبيهات اتخطّت اليوم: {len(todays_skips)}")
        for s in todays_skips[-3:]:
            lines.append(f"  · {s['sym'][:-4]}: {s['reason']}")
    lines += radar_lines()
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
                             "regime": {"state": REGIME["state"], "score": REGIME["score"], "note": REGIME["note"], "ts": REGIME["ts"]},
                             "radar": {"open": len(S.get("radar", {}).get("open", [])),
                                       "closed": len(S.get("radar", {}).get("closed", []))}})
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
    threading.Thread(target=radar_loop, daemon=True).start()
    threading.Thread(target=tg_poll, daemon=True).start()   # MV2's OWN bot token only; 409-safe
    print(f"MV2 paper trader v2.5.1 on :{PORT}, equity ${S['equity']:.2f}, regime {REGIME['state']}")
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()

if __name__ == "__main__": main()
