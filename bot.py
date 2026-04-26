"""
NEURAL TRADER PRO — ULTRA FILTER
Data: Alpha Vantage + Twelve Data + CoinGecko (FREE APIs)
Signal: Telegram Bot
Trade: XM MT4 manually
"""

import os
import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional
import aiohttp
from telegram import Bot, Update
from telegram.ext import Application, CommandHandler, ContextTypes
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(
    format='%(asctime)s %(levelname)s %(message)s',
    level=logging.INFO,
    handlers=[logging.FileHandler('bot.log'), logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════

TELEGRAM_TOKEN    = os.getenv("TELEGRAM_TOKEN")
CHAT_ID           = os.getenv("TELEGRAM_CHAT_ID")
AV_KEY            = os.getenv("ALPHA_VANTAGE_KEY")
TD_KEY            = os.getenv("TWELVE_DATA_KEY")

SCAN_INTERVAL      = 300   # 5 min
MAX_TRADES_PER_DAY = 3
MIN_CONFLUENCE     = 10
MIN_CONFIDENCE     = 82
MIN_RR             = 2.5
REQUIRE_KILL_ZONE  = True

# XM MT4 pair names → API symbols
INSTRUMENTS = {
    "EURUSD": {"pip": 0.0001, "digits": 5, "sl_pips": 20, "name": "EUR/USD",       "av": "EUR", "td": "EUR/USD",  "type": "forex"},
    "GBPUSD": {"pip": 0.0001, "digits": 5, "sl_pips": 22, "name": "GBP/USD",       "av": "GBP", "td": "GBP/USD",  "type": "forex"},
    "USDJPY": {"pip": 0.01,   "digits": 3, "sl_pips": 25, "name": "USD/JPY",       "av": "JPY", "td": "USD/JPY",  "type": "forex"},
    "USDCHF": {"pip": 0.0001, "digits": 5, "sl_pips": 20, "name": "USD/CHF",       "av": "CHF", "td": "USD/CHF",  "type": "forex"},
    "AUDUSD": {"pip": 0.0001, "digits": 5, "sl_pips": 20, "name": "AUD/USD",       "av": "AUD", "td": "AUD/USD",  "type": "forex"},
    "XAUUSD": {"pip": 0.01,   "digits": 2, "sl_pips": 15, "name": "XAU/USD (Gold)","av": "XAU", "td": "XAU/USD",  "type": "commodity"},
    "BTCUSD": {"pip": 1.0,    "digits": 1, "sl_pips": 500,"name": "BTC/USD",       "av": "BTC", "td": "BTC/USD",  "type": "crypto"},
}

# ═══════════════════════════════════════════════════════════════
# DAILY TRACKER
# ═══════════════════════════════════════════════════════════════

class DailyTracker:
    def __init__(self):
        self.reset()

    def reset(self):
        self.date       = datetime.now(timezone.utc).date()
        self.count      = 0
        self.trades     = []
        self.pairs_used = set()

    def check_date(self):
        if datetime.now(timezone.utc).date() != self.date:
            self.reset()

    def can_trade(self, sym):
        self.check_date()
        if self.count >= MAX_TRADES_PER_DAY:
            return False, f"Aaj {MAX_TRADES_PER_DAY} trades ho gaye"
        if sym in self.pairs_used:
            return False, f"{sym} aaj already trade hua"
        return True, "OK"

    def record(self, sym, signal, conf, rr):
        self.check_date()
        self.count += 1
        self.pairs_used.add(sym)
        self.trades.append({
            "sym": sym, "signal": signal, "conf": conf, "rr": rr,
            "time": datetime.now(timezone.utc).strftime("%H:%M UTC")
        })

    def summary(self):
        self.check_date()
        rem = MAX_TRADES_PER_DAY - self.count
        if not self.trades:
            return f"Aaj koi signal nahi aaya.\nRemaining: {rem} slots"
        lines = [f"Aaj ke signals ({self.count}/{MAX_TRADES_PER_DAY}):"]
        for t in self.trades:
            e = "📈" if t["signal"] == "BUY" else "📉"
            lines.append(f"  {e} {t['sym']} {t['signal']} | {t['conf']}% conf | 1:{t['rr']} RR | {t['time']}")
        lines.append(f"\nAaj remaining: {rem} slots")
        return "\n".join(lines)

tracker = DailyTracker()

# ═══════════════════════════════════════════════════════════════
# DATA FETCHER — Alpha Vantage + Twelve Data + CoinGecko
# ═══════════════════════════════════════════════════════════════

class DataFetcher:

    async def get_candles_twelvedata(
        self, symbol: str, interval: str, count: int, session: aiohttp.ClientSession
    ) -> Optional[list]:
        """
        Twelve Data — forex, gold, crypto
        interval: 1min, 5min, 15min, 1h, 4h, 1day
        """
        td_interval = {
            "M5": "5min", "M15": "15min",
            "H1": "1h",   "H4": "4h", "D1": "1day"
        }.get(interval, "5min")

        url = "https://api.twelvedata.com/time_series"
        params = {
            "symbol":     symbol,
            "interval":   td_interval,
            "outputsize": count,
            "apikey":     TD_KEY,
            "format":     "JSON",
        }
        try:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    logger.error(f"TwelveData {symbol} {interval}: HTTP {r.status}")
                    return None
                data = await r.json()
                if data.get("status") == "error" or "values" not in data:
                    logger.error(f"TwelveData {symbol}: {data.get('message','unknown error')}")
                    return None
                candles = []
                for c in reversed(data["values"]):
                    candles.append({
                        "time":   c["datetime"],
                        "open":   float(c["open"]),
                        "high":   float(c["high"]),
                        "low":    float(c["low"]),
                        "close":  float(c["close"]),
                        "volume": float(c.get("volume", 0)),
                    })
                return candles
        except Exception as e:
            logger.error(f"TwelveData exception {symbol} {interval}: {e}")
            return None

    async def get_candles_alphavantage_forex(
        self, from_sym: str, to_sym: str, interval: str, session: aiohttp.ClientSession
    ) -> Optional[list]:
        """Alpha Vantage — forex intraday"""
        av_interval = {
            "M5": "5min", "M15": "15min", "H1": "60min"
        }.get(interval, "5min")

        url = "https://www.alphavantage.co/query"
        params = {
            "function":    "FX_INTRADAY",
            "from_symbol": from_sym,
            "to_symbol":   to_sym,
            "interval":    av_interval,
            "outputsize":  "compact",
            "apikey":      AV_KEY,
        }
        try:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
                key = f"Time Series FX ({av_interval})"
                ts  = data.get(key, {})
                if not ts:
                    logger.error(f"AV forex {from_sym}{to_sym}: {data.get('Note','No data')[:100]}")
                    return None
                candles = []
                for dt in sorted(ts.keys()):
                    c = ts[dt]
                    candles.append({
                        "time":   dt,
                        "open":   float(c["1. open"]),
                        "high":   float(c["2. high"]),
                        "low":    float(c["3. low"]),
                        "close":  float(c["4. close"]),
                        "volume": 0,
                    })
                return candles[-150:]
        except Exception as e:
            logger.error(f"AV forex exception: {e}")
            return None

    async def get_btc_candles(
        self, interval: str, count: int, session: aiohttp.ClientSession
    ) -> Optional[list]:
        """CoinGecko — BTC/USD OHLC"""
        days = {"M5": 1, "M15": 1, "H1": 7, "H4": 14, "D1": 90}.get(interval, 1)
        url = f"https://api.coingecko.com/api/v3/coins/bitcoin/ohlc"
        params = {"vs_currency": "usd", "days": days}
        try:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
                candles = []
                for c in data:
                    candles.append({
                        "time":   datetime.fromtimestamp(c[0]/1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                        "open":   float(c[1]),
                        "high":   float(c[2]),
                        "low":    float(c[3]),
                        "close":  float(c[4]),
                        "volume": 0,
                    })
                return candles[-count:]
        except Exception as e:
            logger.error(f"CoinGecko BTC: {e}")
            return None

    async def fetch_all_timeframes(
        self, sym: str, cfg: dict, session: aiohttp.ClientSession
    ) -> dict:
        """Fetch M5, M15, H1, H4 for a symbol"""
        td_sym = cfg["td"]

        if cfg["type"] == "crypto":
            m5, m15, h1, h4 = await asyncio.gather(
                self.get_btc_candles("M5",  80,  session),
                self.get_btc_candles("M15", 80,  session),
                self.get_btc_candles("H1",  80,  session),
                self.get_btc_candles("H4",  60,  session),
            )
        else:
            # Try Twelve Data first — more reliable
            m5, m15, h1, h4 = await asyncio.gather(
                self.get_candles_twelvedata(td_sym, "M5",  100, session),
                self.get_candles_twelvedata(td_sym, "M15", 100, session),
                self.get_candles_twelvedata(td_sym, "H1",  100, session),
                self.get_candles_twelvedata(td_sym, "H4",  80,  session),
            )
            # Fallback to Alpha Vantage for forex if TD fails
            if not m5 and cfg["type"] == "forex":
                from_s = cfg["av"]
                to_s   = "USD" if not sym.startswith("USD") else cfg["av"]
                if sym.startswith("USD"):
                    from_s, to_s = "USD", cfg["av"]
                else:
                    from_s, to_s = cfg["av"], "USD"
                m5 = await self.get_candles_alphavantage_forex(from_s, to_s, "M5", session)

        return {"m5": m5, "m15": m15, "h1": h1, "h4": h4}

fetcher = DataFetcher()

# ═══════════════════════════════════════════════════════════════
# INDICATORS
# ═══════════════════════════════════════════════════════════════

def ema(prices, period):
    if len(prices) < period: return []
    k = 2 / (period + 1)
    r = [sum(prices[:period]) / period]
    for p in prices[period:]:
        r.append(p * k + r[-1] * (1 - k))
    return r

def rsi(prices, period=14):
    if len(prices) < period + 1: return 50.0
    g = l = 0.0
    for i in range(len(prices)-period, len(prices)):
        d = prices[i] - prices[i-1]
        if d > 0: g += d
        else:     l -= d
    ag, al = g/period, l/period
    if al == 0: return 100.0
    return round(100 - 100/(1 + ag/al), 2)

def macd(prices, fast=12, slow=26, sig=9):
    if len(prices) < slow+sig: return 0.0, 0.0, 0.0
    ef = ema(prices, fast)
    es = ema(prices, slow)
    n  = min(len(ef), len(es))
    ml = [ef[-n+i] - es[-n+i] for i in range(n)]
    if len(ml) < sig: return 0.0, 0.0, 0.0
    sl = ema(ml, sig)
    return round(ml[-1],8), round(sl[-1],8), round(ml[-1]-sl[-1],8)

def atr(candles, period=14):
    if len(candles) < period+1: return 0.0
    trs = []
    for i in range(1, len(candles)):
        h,l,pc = candles[i]["high"], candles[i]["low"], candles[i-1]["close"]
        trs.append(max(h-l, abs(h-pc), abs(l-pc)))
    return sum(trs[-period:]) / period

def bollinger(prices, period=20, sd=2.0):
    if len(prices) < period: return None, None, None
    sl  = prices[-period:]
    mid = sum(sl) / period
    std = (sum((p-mid)**2 for p in sl)/period)**0.5
    return round(mid+sd*std,8), round(mid,8), round(mid-sd*std,8)

def stoch(candles, k=14):
    if len(candles) < k: return 50.0
    sl = candles[-k:]
    hi = max(c["high"] for c in sl)
    lo = min(c["low"] for c in sl)
    cu = candles[-1]["close"]
    return round((cu-lo)/(hi-lo)*100, 2) if hi != lo else 50.0

def swings(candles, lb=5):
    highs, lows = [], []
    for i in range(lb, len(candles)-lb):
        if all(candles[i]["high"] >= candles[j]["high"]
               for j in range(i-lb, i+lb+1) if j != i):
            highs.append({"price": candles[i]["high"], "idx": i})
        if all(candles[i]["low"] <= candles[j]["low"]
               for j in range(i-lb, i+lb+1) if j != i):
            lows.append({"price": candles[i]["low"], "idx": i})
    return highs[-5:], lows[-5:]

def order_block(candles, direction):
    for i in range(len(candles)-4, max(0,len(candles)-20), -1):
        c  = candles[i]
        pb = abs(candles[i-1]["close"]-candles[i-1]["open"]) if i > 0 else 1
        body = abs(c["close"]-c["open"])
        if body < pb*0.4:
            if direction == "BUY" and c["close"] < c["open"]:
                if all(candles[j]["close"] > c["high"]
                       for j in range(i+1, min(i+4,len(candles)))):
                    return {"top": c["high"], "bottom": c["low"]}
            elif direction == "SELL" and c["close"] > c["open"]:
                if all(candles[j]["close"] < c["low"]
                       for j in range(i+1, min(i+4,len(candles)))):
                    return {"top": c["high"], "bottom": c["low"]}
    return None

def fvg(candles):
    for i in range(len(candles)-1, 1, -1):
        c1, c3 = candles[i-2], candles[i]
        if c3["low"] > c1["high"]:
            return {"type": "bull", "top": c3["low"], "bottom": c1["high"]}
        if c3["high"] < c1["low"]:
            return {"type": "bear", "top": c1["low"],  "bottom": c3["high"]}
    return None

def bos_choch(candles, sh, sl):
    if not sh or not sl or len(candles) < 2:
        return None, None
    cur, prev = candles[-1]["close"], candles[-2]["close"]
    bos = choch = None
    if sh and cur > sh[-1]["price"] and prev <= sh[-1]["price"]: bos = "bullish"
    if sl and cur < sl[-1]["price"] and prev >= sl[-1]["price"]: bos = "bearish"
    if len(sh)>=2 and sh[-1]["price"]<sh[-2]["price"] and cur>sh[-1]["price"]: choch="bullish"
    if len(sl)>=2 and sl[-1]["price"]>sl[-2]["price"] and cur<sl[-1]["price"]: choch="bearish"
    return bos, choch

def liq_sweep(candles, sh, sl):
    if not candles or not sh or not sl:
        return {"swept_high": False, "swept_low": False}
    c = candles[-1]
    return {
        "swept_high": bool(sh and c["high"]>sh[-1]["price"] and c["close"]<sh[-1]["price"]),
        "swept_low":  bool(sl and c["low"]<sl[-1]["price"]  and c["close"]>sl[-1]["price"]),
    }

def volume_analysis(candles):
    if len(candles) < 20:
        return {"ratio": 1.0, "signal": "Normal", "climax": False}
    vols   = [c["volume"] for c in candles]
    avg    = sum(vols[-20:-1])/19 if sum(vols) > 0 else 1
    cur    = vols[-1]
    ratio  = cur/avg if avg > 0 else 1.0
    spread = candles[-1]["high"]-candles[-1]["low"]
    avg_sp = sum(c["high"]-c["low"] for c in candles[-20:-1])/19
    climax = ratio>2.0 and spread>avg_sp*1.5
    sig    = "Climax" if climax else "High" if ratio>1.4 else "Normal" if ratio>0.7 else "Low"
    return {"ratio": round(ratio,2), "signal": sig, "climax": climax}

def wyckoff(candles, rsi_v, vol_ratio):
    if len(candles)<30: return "Unknown"
    p   = [c["close"] for c in candles[-30:]]
    trn = (p[-1]-p[0])/p[0]*100
    if trn<-3 and rsi_v<38 and vol_ratio>1.2: return "Accumulation C (Spring) 🎯"
    if trn<-1 and rsi_v<45:                    return "Accumulation B"
    if trn>3  and rsi_v>55:                    return "Markup 📈"
    if trn>2  and rsi_v>65 and vol_ratio<0.8:  return "Distribution B"
    if trn>1  and rsi_v>70:                    return "Distribution UTAD ⚠️"
    if trn<-2 and rsi_v>50:                    return "Markdown 📉"
    return "Re-accumulation"

def rsi_div(candles):
    if len(candles)<30: return "NONE"
    p    = [c["close"] for c in candles[-30:]]
    rsis = [rsi(p[:i+1]) for i in range(14, len(p))]
    if len(rsis)<10: return "NONE"
    if p[-1]<p[-10] and rsis[-1]>rsis[-10]: return "BULLISH"
    if p[-1]>p[-10] and rsis[-1]<rsis[-10]: return "BEARISH"
    return "NONE"

def htf_bias(candles, fast=21, slow=50):
    if not candles or len(candles)<slow: return "NEUTRAL"
    cl = [c["close"] for c in candles]
    ef = ema(cl, fast)
    es = ema(cl, slow)
    if not ef or not es: return "NEUTRAL"
    cur = cl[-1]
    if cur>ef[-1]>es[-1]: return "BULLISH"
    if cur<ef[-1]<es[-1]: return "BEARISH"
    return "NEUTRAL"

def kill_zone():
    now = datetime.now(timezone.utc)
    m   = now.hour*60 + now.minute
    zones = [
        {"name": "London/NY Overlap (BEST)", "start": 12*60,   "end": 14*60,   "s": 4},
        {"name": "London Open",              "start": 7*60+30, "end": 9*60+30, "s": 3},
        {"name": "NY Open",                  "start": 12*60+30,"end": 14*60+30,"s": 3},
        {"name": "Asian KZ",                 "start": 2*60,    "end": 4*60,    "s": 2},
    ]
    for z in zones:
        if z["start"] <= m <= z["end"]:
            return {"active": True, "name": z["name"], "strength": z["s"]}
    return {"active": False, "name": "Off-hours", "strength": 0}

# ═══════════════════════════════════════════════════════════════
# 12-GATE CONFLUENCE ENGINE
# ═══════════════════════════════════════════════════════════════

async def analyze(sym, cfg, session):
    data = await fetcher.fetch_all_timeframes(sym, cfg, session)
    m5   = data["m5"]
    m15  = data["m15"]
    h1   = data["h1"]
    h4   = data["h4"]

    if not m5 or len(m5) < 50:
        return {"signal": "NO_DATA", "name": cfg["name"]}

    cl_m5  = [c["close"] for c in m5]
    cl_m15 = [c["close"] for c in m15] if m15 and len(m15)>20 else cl_m5
    cl_h1  = [c["close"] for c in h1]  if h1  and len(h1) >20 else cl_m5
    cl_h4  = [c["close"] for c in h4]  if h4  and len(h4) >20 else cl_m5

    cur = cl_m5[-1]

    # Indicators
    ema8   = ema(cl_m5, 8)
    ema21  = ema(cl_m5, 21)
    ema50  = ema(cl_m5, 50)

    rsi_m5  = rsi(cl_m5)
    rsi_m15 = rsi(cl_m15)
    rsi_h1  = rsi(cl_h1)
    rsi_h4  = rsi(cl_h4)

    _, _, macd_h_m5 = macd(cl_m5)
    _, _, macd_h_h1 = macd(cl_h1)

    bb_up, _, bb_lo = bollinger(cl_m5)
    stoch_v = stoch(m5)
    atr_v   = atr(m5)

    sh, sl   = swings(m5)
    bos, chch = bos_choch(m5, sh, sl)
    ob_b     = order_block(m5, "BUY")
    ob_s     = order_block(m5, "SELL")
    fvg_v    = fvg(m5)
    liq_v    = liq_sweep(m5, sh, sl)
    vol_v    = volume_analysis(m5)
    kz       = kill_zone()
    div_v    = rsi_div(m5)

    bias_h4  = htf_bias(h4  or m5)
    bias_h1  = htf_bias(h1  or m5)
    bias_m15 = htf_bias(m15 or m5, 8, 21)

    wyck_v = wyckoff(m5, rsi_m5, vol_v["ratio"])

    # ── 12 GATES ─────────────────────────────────────────────
    G = {}

    G["1_HTF_Trend"] = (
        "BULL" if bias_h4=="BULLISH" and bias_h1=="BULLISH" else
        "BEAR" if bias_h4=="BEARISH" and bias_h1=="BEARISH" else "NEUTRAL"
    )

    G["2_M15_Confirm"] = (
        "BULL" if bias_m15=="BULLISH" and bias_h1=="BULLISH" else
        "BEAR" if bias_m15=="BEARISH" and bias_h1=="BEARISH" else "NEUTRAL"
    )

    eb = ema8 and ema21 and ema50 and ema8[-1]>ema21[-1]>ema50[-1] and cur>ema8[-1]
    es_ = ema8 and ema21 and ema50 and ema8[-1]<ema21[-1]<ema50[-1] and cur<ema8[-1]
    G["3_EMA_Stack"] = "BULL" if eb else "BEAR" if es_ else "NEUTRAL"

    G["4_RSI_MultiTF"] = (
        "BULL" if (rsi_m5<48 and rsi_h1<52 and rsi_h4<55) or rsi_m5<35 else
        "BEAR" if (rsi_m5>52 and rsi_h1>48 and rsi_h4>45) or rsi_m5>65 else "NEUTRAL"
    )

    G["5_RSI_Divergence"] = (
        "BULL" if div_v=="BULLISH" else
        "BEAR" if div_v=="BEARISH" else "NEUTRAL"
    )

    G["6_MACD_DualTF"] = (
        "BULL" if macd_h_m5>0 and macd_h_h1>0 else
        "BEAR" if macd_h_m5<0 and macd_h_h1<0 else "NEUTRAL"
    )

    G["7_Market_Structure"] = (
        "BULL" if bos=="bullish" or chch=="bullish" else
        "BEAR" if bos=="bearish" or chch=="bearish" else "NEUTRAL"
    )

    in_ob_b = ob_b and ob_b["bottom"]<=cur<=ob_b["top"]*1.003
    in_ob_s = ob_s and ob_s["bottom"]*0.997<=cur<=ob_s["top"]
    fvg_b   = fvg_v and fvg_v["type"]=="bull"
    fvg_s   = fvg_v and fvg_v["type"]=="bear"
    G["8_OB_FVG"] = (
        "BULL" if (in_ob_b or fvg_b) else
        "BEAR" if (in_ob_s or fvg_s) else "NEUTRAL"
    )

    G["9_Liquidity_Sweep"] = (
        "BULL" if liq_v["swept_low"] else
        "BEAR" if liq_v["swept_high"] else "NEUTRAL"
    )

    vb = vol_v["ratio"]>1.3 and not vol_v["climax"] and m5[-1]["close"]>m5[-1]["open"]
    vs = vol_v["ratio"]>1.3 and not vol_v["climax"] and m5[-1]["close"]<m5[-1]["open"]
    G["10_Volume_VSA"] = "BULL" if vb else "BEAR" if vs else "NEUTRAL"

    G["11_KillZone"] = "BULL" if kz["active"] and kz["strength"]>=3 else "NEUTRAL"

    wb = "Accumulation" in wyck_v or "Re-accumulation" in wyck_v or "Markup" in wyck_v
    ws = "Distribution" in wyck_v or "Markdown" in wyck_v
    G["12_Wyckoff"] = "BULL" if wb else "BEAR" if ws else "NEUTRAL"

    bull_c = sum(1 for v in G.values() if v=="BULL")
    bear_c = sum(1 for v in G.values() if v=="BEAR")

    direction  = "BUY" if bull_c>bear_c else "SELL" if bear_c>bull_c else None
    confluence = bull_c if direction=="BUY" else bear_c if direction=="SELL" else 0
    confidence = round(confluence/12*100)

    # ── ULTRA FILTERS ─────────────────────────────────────────
    F = {}
    F["confluence"]  = confluence >= MIN_CONFLUENCE
    F["confidence"]  = confidence >= MIN_CONFIDENCE
    F["kill_zone"]   = not REQUIRE_KILL_ZONE or (kz["active"] and kz["strength"]>=3)
    if direction == "BUY":
        F["htf_agree"]   = bias_h4 != "BEARISH" and bias_h1 != "BEARISH"
        F["stoch_ok"]    = stoch_v < 75
        F["rsi_confirm"] = div_v=="BULLISH" or rsi_m5<42
    elif direction == "SELL":
        F["htf_agree"]   = bias_h4 != "BULLISH" and bias_h1 != "BULLISH"
        F["stoch_ok"]    = stoch_v > 25
        F["rsi_confirm"] = div_v=="BEARISH" or rsi_m5>58
    else:
        F["htf_agree"] = F["stoch_ok"] = F["rsi_confirm"] = False
    F["no_climax"] = not vol_v["climax"]

    all_pass = all(F.values()) and direction is not None

    if not all_pass:
        return {
            "signal": "NO_SIGNAL", "confluence": confluence,
            "confidence": confidence, "direction": direction,
            "gates": G, "filters": F, "price": cur,
            "kz": kz, "wyckoff": wyck_v, "name": cfg["name"]
        }

    # ── ENTRY / SL / TP ──────────────────────────────────────
    pip  = cfg["pip"]
    sl_p = cfg["sl_pips"]
    if atr_v > 0:
        atr_pips = round(atr_v/pip)
        sl_p = max(sl_p, round(atr_pips*1.2))

    tp_p  = round(sl_p * 2.5)
    tp2_p = round(sl_p * 3.5)
    tp3_p = round(sl_p * 5.0)

    if direction == "BUY":
        sl_  = round(cur - sl_p *pip, cfg["digits"])
        tp1_ = round(cur + tp_p *pip, cfg["digits"])
        tp2_ = round(cur + tp2_p*pip, cfg["digits"])
        tp3_ = round(cur + tp3_p*pip, cfg["digits"])
    else:
        sl_  = round(cur + sl_p *pip, cfg["digits"])
        tp1_ = round(cur - tp_p *pip, cfg["digits"])
        tp2_ = round(cur - tp2_p*pip, cfg["digits"])
        tp3_ = round(cur - tp3_p*pip, cfg["digits"])

    rr = round(tp_p/sl_p, 1)

    return {
        "signal": direction, "confluence": confluence, "confidence": confidence,
        "entry": round(cur, cfg["digits"]),
        "sl": sl_, "tp1": tp1_, "tp2": tp2_, "tp3": tp3_,
        "sl_pips": sl_p, "tp_pips": tp_p, "rr": rr,
        "atr": round(atr_v, cfg["digits"]),
        "rsi_m5": rsi_m5, "rsi_h1": rsi_h1, "rsi_h4": rsi_h4,
        "macd_m5": round(macd_h_m5,6), "stoch": stoch_v,
        "vol": vol_v, "kz": kz, "wyckoff": wyck_v,
        "bias_h4": bias_h4, "bias_h1": bias_h1, "bias_m15": bias_m15,
        "bos": bos, "choch": chch,
        "fvg": fvg_v["type"] if fvg_v else None,
        "ob": "bull_ob" if ob_b else "bear_ob" if ob_s else None,
        "liq": liq_v, "div": div_v,
        "gates": G, "filters": F,
        "instrument": sym, "price": cur, "name": cfg["name"],
    }

# ═══════════════════════════════════════════════════════════════
# MESSAGE FORMATTER
# ═══════════════════════════════════════════════════════════════

def fmt(res):
    sig = res["signal"]
    em  = "🟢" if sig=="BUY" else "🔴"
    arr = "📈 LONG (BUY)" if sig=="BUY" else "📉 SHORT (SELL)"
    bar = "█"*res["confluence"] + "░"*(12-res["confluence"])
    ico = {"BULL":"✅","BEAR":"❌","NEUTRAL":"⬜"}

    gates_txt = "\n".join(
        f"  {ico.get(v,'⬜')} {k.split('_',1)[1].replace('_',' ')}"
        for k,v in res["gates"].items()
    )

    liq = res.get("liq",{})
    liq_txt = (
        "✅ Low Swept — Smart Money Long" if liq.get("swept_low") else
        "✅ High Swept — Smart Money Short" if liq.get("swept_high") else
        "❌ No sweep detected"
    )

    kz    = res.get("kz",{})
    kz_tx = f"✅ {kz['name']}" if kz.get("active") else "❌ Off-hours"
    F     = res.get("filters",{})
    f_txt = " | ".join(f"{'✅' if v else '❌'}{k.replace('_',' ')}" for k,v in F.items())
    rem   = MAX_TRADES_PER_DAY - tracker.count

    # XM MT4 instructions
    mt4_action = "BUY button dabao 🟢" if sig=="BUY" else "SELL button dabao 🔴"

    return f"""{em} *{res['name']} — {arr}*
`━━━━━━━━━━━━━━━━━━━━━`

💰 *Entry Price:* `{res['entry']}`
🛑 *Stop Loss:* `{res['sl']}` _({res['sl_pips']} pips)_
🎯 *TP1 (1:{res['rr']}):* `{res['tp1']}`
🎯 *TP2 (1:{round(res['sl_pips']*3.5/res['sl_pips'],1)}):* `{res['tp2']}`
🎯 *TP3 (1:5):* `{res['tp3']}`

`━━━━━━━━━━━━━━━━━━━━━`
📊 *Confluence: {res['confluence']}/12*
`[{bar}]`
🧠 *Confidence: {res['confidence']}%*

`━━━━━━━━━━━━━━━━━━━━━`
*✅ All Ultra Filters Passed:*
_{f_txt}_

`━━━━━━━━━━━━━━━━━━━━━`
*📋 12-Gate Analysis:*
{gates_txt}

`━━━━━━━━━━━━━━━━━━━━━`
*📈 Market Context:*
• H4:{res.get('bias_h4')} H1:{res.get('bias_h1')} M15:{res.get('bias_m15')}
• RSI → M5:{res.get('rsi_m5')} H1:{res.get('rsi_h1')} H4:{res.get('rsi_h4')}
• RSI Divergence: {res.get('div','NONE')}
• MACD: {res.get('macd_m5')} | Stoch: {res.get('stoch')}
• Volume: {res.get('vol',{}).get('signal')} ({res.get('vol',{}).get('ratio')}x)
• Wyckoff: {res.get('wyckoff')}
• BOS:{res.get('bos','None')} CHoCH:{res.get('choch','None')}
• FVG:{res.get('fvg','None')} OB:{res.get('ob','None')}
• Liquidity: {liq_txt}
• Kill Zone: {kz_tx}

`━━━━━━━━━━━━━━━━━━━━━`
📱 *XM MT4 Pe Karo:*
1. MT4 app kholo
2. *{res['name']}* dhundo
3. *{mt4_action}*
4. Volume: 0.01 lot (safe start)
5. Stop Loss: `{res['sl']}`
6. Take Profit: `{res['tp1']}`
7. Confirm ✅

⚠️ *Risk Rules:*
• Account ka max *1-2%* risk karo
• TP1 hit → SL breakeven pe lao
• TP1 pe 50% close karo
• Baaki TP2/TP3 ke liye rakho

📅 *Aaj: {tracker.count+1}/{MAX_TRADES_PER_DAY} | Remaining: {rem-1} slots*
🕐 _{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}_"""

# ═══════════════════════════════════════════════════════════════
# BOT COMMANDS
# ═══════════════════════════════════════════════════════════════

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 *NEURAL TRADER PRO*\n"
        "_Ultra Filter Mode — XM MT4_\n\n"
        f"• Confluence: *{MIN_CONFLUENCE}/12 gates*\n"
        f"• Confidence: *{MIN_CONFIDENCE}%+*\n"
        f"• R:R: *1:{MIN_RR}+*\n"
        f"• Max trades/day: *{MAX_TRADES_PER_DAY}*\n"
        "• Kill Zone only: *Yes*\n"
        "• Data: *Alpha Vantage + Twelve Data*\n\n"
        "*Commands:*\n"
        "/scan — Abhi scan karo\n"
        "/signal XAUUSD — Ek pair analyze karo\n"
        "/today — Aaj ke signals\n"
        "/status — Bot ki info\n"
        "/pairs — Available pairs\n\n"
        "_Har 5 min auto-scan. Signal aane par notification milegi._",
        parse_mode="Markdown"
    )

async def cmd_pairs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    txt = "📊 *Available Pairs:*\n\n"
    for sym, cfg in INSTRUMENTS.items():
        txt += f"• {cfg['name']} → `/signal {sym}`\n"
    txt += "\n_XM MT4 mein yahi symbols use karo._"
    await update.message.reply_text(txt, parse_mode="Markdown")

async def cmd_scan(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    kz = kill_zone()
    msg = await update.message.reply_text(
        f"🔍 Scanning {len(INSTRUMENTS)} pairs on 4 timeframes...\n"
        f"KZ: {'✅ '+kz['name'] if kz['active'] else '❌ Off-hours'}\n"
        "Please wait ~45 seconds..."
    )

    async with aiohttp.ClientSession() as session:
        tasks   = {sym: analyze(sym, cfg, session) for sym, cfg in INSTRUMENTS.items()}
        done    = await asyncio.gather(*tasks.values(), return_exceptions=True)
        results = dict(zip(tasks.keys(), done))

    lines = ["🔍 *Scan Results:*\n"]
    signals_found = []

    for sym, res in results.items():
        if isinstance(res, Exception):
            lines.append(f"⚠️ {INSTRUMENTS[sym]['name']} — Error")
            continue
        sig  = res.get("signal","ERROR")
        conf = res.get("confluence", 0)
        pct  = res.get("confidence", 0)
        name = INSTRUMENTS[sym]["name"]

        if sig in ("BUY","SELL"):
            ok, reason = tracker.can_trade(sym)
            e = "🟢" if sig=="BUY" else "🔴"
            if ok:
                lines.append(f"{e} *{name}* — {sig} | {conf}/12 | {pct}%")
                signals_found.append((sym, res))
            else:
                lines.append(f"⏭ *{name}* — {sig} | Skip: {reason}")
        else:
            lines.append(f"⬜ {name} — {conf}/12 ({pct}%)")

    lines.append(f"\n📅 Aaj: {tracker.count}/{MAX_TRADES_PER_DAY} trades")
    lines.append(f"⏰ KZ: {'✅ '+kz['name'] if kz['active'] else '❌ Off-hours'}")
    lines.append(f"🕐 _{datetime.now(timezone.utc).strftime('%H:%M UTC')}_")

    await msg.edit_text("\n".join(lines), parse_mode="Markdown")

    for sym, res in signals_found:
        ok, _ = tracker.can_trade(sym)
        if ok:
            try:
                await update.message.reply_text(fmt(res), parse_mode="Markdown")
            except Exception as e:
                logger.error(f"Send signal {sym}: {e}")

async def cmd_signal(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    args = ctx.args
    if not args:
        txt = "Usage: /signal XAUUSD\n\nPairs:\n"
        txt += "\n".join(f"• /signal {k}" for k in INSTRUMENTS)
        await update.message.reply_text(txt)
        return

    sym = args[0].upper().replace("/","").replace("-","").replace("_","")
    # Handle both XAUUSD and XAU_USD format
    sym_key = None
    for k in INSTRUMENTS:
        if k.replace("_","") == sym:
            sym_key = k
            break

    if not sym_key:
        await update.message.reply_text(
            f"❌ Unknown: {sym}\n\n"
            "Available:\n" + "\n".join(f"• /signal {k}" for k in INSTRUMENTS)
        )
        return

    cfg = INSTRUMENTS[sym_key]
    msg = await update.message.reply_text(
        f"📊 Analyzing *{cfg['name']}* on M5+M15+H1+H4...\nWait ~20 sec",
        parse_mode="Markdown"
    )

    async with aiohttp.ClientSession() as session:
        res = await analyze(sym_key, cfg, session)

    if res.get("signal") in ("BUY","SELL"):
        await msg.edit_text(fmt(res), parse_mode="Markdown")
    else:
        F      = res.get("filters",{})
        failed = [k.replace("_"," ") for k,v in F.items() if not v]
        conf   = res.get("confluence",0)
        pct    = res.get("confidence",0)
        txt = (
            f"⬜ *{cfg['name']} — NO SIGNAL*\n\n"
            f"Confluence: {conf}/12 (need {MIN_CONFLUENCE})\n"
            f"Confidence: {pct}% (need {MIN_CONFIDENCE}%)\n"
            f"Price: {res.get('price','N/A')}\n"
            f"Wyckoff: {res.get('wyckoff','N/A')}\n"
        )
        if failed:
            txt += "\nFailed filters:\n" + "\n".join(f"  ❌ {f}" for f in failed)
        txt += "\n\n_Setup ready nahi — wait karo._"
        await msg.edit_text(txt, parse_mode="Markdown")

async def cmd_today(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"📅 *Aaj Ke Signals*\n\n{tracker.summary()}",
        parse_mode="Markdown"
    )

async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    kz = kill_zone()
    await update.message.reply_text(
        f"✅ *Bot Status: RUNNING*\n\n"
        f"Mode: Ultra Filter\n"
        f"Confluence: {MIN_CONFLUENCE}/12\n"
        f"Confidence: {MIN_CONFIDENCE}%\n"
        f"R:R: 1:{MIN_RR}\n"
        f"Max/day: {MAX_TRADES_PER_DAY}\n"
        f"Data: Alpha Vantage + Twelve Data\n\n"
        f"Aaj: {tracker.count}/{MAX_TRADES_PER_DAY} signals sent\n"
        f"KZ: {'✅ '+kz['name'] if kz['active'] else '❌ Off-hours'}\n"
        f"Time: {datetime.now(timezone.utc).strftime('%H:%M UTC')}\n\n"
        f"_IST mein Kill Zones:_\n"
        f"• London Open: 1:00 PM - 3:00 PM\n"
        f"• London/NY: 5:30 PM - 7:30 PM\n"
        f"• NY Open: 6:00 PM - 8:00 PM",
        parse_mode="Markdown"
    )

# ═══════════════════════════════════════════════════════════════
# AUTO SCAN
# ═══════════════════════════════════════════════════════════════

last_signals = {}

async def auto_scan(ctx: ContextTypes.DEFAULT_TYPE):
    global last_signals
    bot: Bot = ctx.bot
    tracker.check_date()

    if tracker.count >= MAX_TRADES_PER_DAY:
        logger.info("Daily limit reached.")
        return

    kz = kill_zone()
    if REQUIRE_KILL_ZONE and not (kz["active"] and kz["strength"]>=3):
        logger.info(f"Not in KZ ({kz['name']}). Skip.")
        return

    logger.info(f"Auto scan — {kz['name']}")

    try:
        async with aiohttp.ClientSession() as session:
            tasks   = {sym: analyze(sym, cfg, session) for sym, cfg in INSTRUMENTS.items()}
            done    = await asyncio.gather(*tasks.values(), return_exceptions=True)
            results = dict(zip(tasks.keys(), done))

        for sym, res in results.items():
            if isinstance(res, Exception): continue
            if res.get("signal") not in ("BUY","SELL"): continue

            ok, reason = tracker.can_trade(sym)
            if not ok:
                logger.info(f"Skip {sym}: {reason}")
                continue

            conf = res.get("confluence",0)
            pct  = res.get("confidence",0)
            rr   = res.get("rr",0)

            if conf<MIN_CONFLUENCE or pct<MIN_CONFIDENCE or rr<MIN_RR:
                continue

            today = datetime.now(timezone.utc).date()
            prev  = last_signals.get(sym,{})
            if prev.get("signal")==res["signal"] and prev.get("date")==today:
                logger.info(f"Duplicate skip {sym}")
                continue

            last_signals[sym] = {"signal": res["signal"], "date": today}

            try:
                await bot.send_message(
                    chat_id=CHAT_ID,
                    text=fmt(res),
                    parse_mode="Markdown"
                )
                tracker.record(sym, res["signal"], pct, rr)
                logger.info(f"✅ Signal: {sym} {res['signal']} {conf}/12 {pct}%")
            except Exception as e:
                logger.error(f"Send {sym}: {e}")

    except Exception as e:
        logger.error(f"Auto scan error: {e}")

# ═══════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════

def main():
    missing = [v for v in ("TELEGRAM_TOKEN","ALPHA_VANTAGE_KEY","TWELVE_DATA_KEY","TELEGRAM_CHAT_ID") if not os.getenv(v)]
    if missing:
        raise ValueError(f"Missing .env vars: {', '.join(missing)}")

    app = Application.builder().token(TELEGRAM_TOKEN).build()
    app.add_handler(CommandHandler("start",  cmd_start))
    app.add_handler(CommandHandler("scan",   cmd_scan))
    app.add_handler(CommandHandler("signal", cmd_signal))
    app.add_handler(CommandHandler("today",  cmd_today))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("pairs",  cmd_pairs))

    app.job_queue.run_repeating(auto_scan, interval=SCAN_INTERVAL, first=30)

    logger.info(f"Bot started: {MIN_CONFLUENCE}/12 | {MIN_CONFIDENCE}% | 1:{MIN_RR} | {MAX_TRADES_PER_DAY}/day")
    app.run_polling(allowed_updates=["message"])

if __name__ == "__main__":
    main()
