#!/usr/bin/env python3
"""BTC 5min prediction research bot with core, precision, and OB ledgers."""

import asyncio, json, time, hashlib, hmac, math, os, sys, msvcrt, re, uuid, threading
from urllib.parse import urlencode
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from pathlib import Path
from collections import deque
import websockets, requests as sync_requests
from btc_exchange_clock import exchange_time
from btc_paths import CREDENTIALS_FILE, DATA_DIR, REPORTS_DIR

KEY_FILE = CREDENTIALS_FILE
def load_keys():
    if not KEY_FILE.exists(): print("[FATAL] Key file not found"); sys.exit(1)
    values={}
    for raw in KEY_FILE.read_text("utf-8-sig").splitlines():
        line=raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key,value=line.split("=",1); values[key.strip()]=value.strip()
    return values.get("BINANCE_API_KEY"), values.get("BINANCE_SECRET_KEY")

API_KEY, SECRET_KEY = load_keys()
if not API_KEY or not SECRET_KEY or API_KEY.startswith("PASTE_") or SECRET_KEY.startswith("PASTE_"):
    print(f"[FATAL] Fill {KEY_FILE} with fresh API credentials first")
    sys.exit(1)
BASE="https://api.binance.com"
PROXY=os.environ.get("BTC_BINANCE_PROXY", "")
WS="wss://stream.binance.com:443/stream?streams=btcusdt@depth20@100ms/btcusdt@aggTrade/btcusdt@kline_1m"
def configured_http_session():
    session=sync_requests.Session()
    session.trust_env=False
    session.headers.update({"X-MBX-APIKEY":API_KEY})
    if PROXY:
        session.proxies.update({"http":PROXY,"https":PROXY})
    session.mount("https://",sync_requests.adapters.HTTPAdapter(
        pool_connections=2,pool_maxsize=4,max_retries=0,pool_block=True
    ))
    return session

POLL_HTTP=configured_http_session()
POLL_HTTP_LOCK=threading.Lock()
SETTLEMENT_HTTP=configured_http_session()
SETTLEMENT_HTTP_LOCK=threading.Lock()
EDGE=0.05; MAX=1; BET=1.0
PAPER_STAKE_USDT=2.0
PAPER_PROVIDER_FEE_BASE=0.018
PAPER_ACCOUNTING_VERSION="live_aligned_v58_s5_5mup_s7base_s3_obup120ob90_8u"
PAPER_EXECUTION_MODEL="full_fill_at_signal_price_no_slippage"
PAPER_LIVE_STAKE_CONFIG={
    ("ob","DOWN",120):(
        (0.40,0.54,8.0,frozenset({"UNCERTAIN"}),"ob_down_120_040_054_uncertain_5mup_primary_8u"),
    ),
    ("strict_down","DOWN",60):(
        (0.55,0.69,8.0,frozenset({"UNCERTAIN"}),"strict_down_down_60_signal055_069_quote060_069_uncertain_primary_8u"),
    ),
    ("strict_down","DOWN",120):(
        (0.55,0.69,8.0,frozenset({"CHOP"}),"strict_down_down_120_055_069_chop_primary_8u"),
    ),
    ("ob","UP",120):(
        (0.40,0.54,8.0,frozenset({"CHOP","UNCERTAIN"}),"ob_up_120_040_054_chop_uncertain_ob90_primary_8u"),
    ),
}
PAPER_CONFIRMATION_ONLY_POLICY_IDS=frozenset()
MAX_SAME_DIR=1
ENTRY_PHASES=(120,)
RESEARCH_PHASES=(30,60,120)
ENTRY_PRICE_MIN=0.55
ENTRY_PRICE_MAX=0.70
RESEARCH_PRICE_MIN=0.20
RESEARCH_PRICE_MAX=0.80
RESEARCH_ONLY=True
# v7.4 and legacy v7.5 are exact, reconstructable subsets of the v7.3
# observations. Keep their append-only history, but do not create new rows.
ENABLE_V74=False
ENABLE_V75=False
PHASE_GRACE=25
SIGNAL_EVALUATION_INTERVAL_SECONDS=0.10
FEATURE_SAMPLE_INTERVAL_SECONDS=5.0
MARKET_POLL_NORMAL_SECONDS=10.0
MARKET_POLL_FAST_SECONDS=1.0
MARKET_POLL_PHASE_LEAD_SECONDS=5.0
MARKET_POLL_PHASE_TAIL_SECONDS=2.0
EXCHANGE_CLOCK_CACHE_SECONDS=0.25
MIN_BTC_MOVE_PCT=0.02
OB_CONFIRM_SAMPLES=3
LOG=DATA_DIR / "paper_trades.jsonl"
SIG_LOG=DATA_DIR / "signal_log.jsonl"
SHADOW_LOG=DATA_DIR / "shadow_v71_trades.jsonl"
RESEARCH_LOG=DATA_DIR / "rule_research_trades.jsonl"
V74_LOG=DATA_DIR / "v74_precision_trades.jsonl"
V75_LOG=DATA_DIR / "v75_candidate_trades.jsonl"
LOCK_FILE=DATA_DIR / "btc_prediction_bot.lock"
print("[KEY] loaded | PAPER: v58 S5+5mUP/S7 unchanged/S3/ob-UP120+OB90 live=8U; cap=48U")

LOCK_HANDLE=None
_exchange_clock_checked_monotonic=-1.0
_exchange_clock_offset_seconds=None


def reset_cached_exchange_clock():
    """Clear the short local cache used by the 100ms phase scheduler."""
    global _exchange_clock_checked_monotonic, _exchange_clock_offset_seconds
    _exchange_clock_checked_monotonic=-1.0
    _exchange_clock_offset_seconds=None


def cached_exchange_time(now=None, monotonic_now=None):
    """Return Binance-adjusted time without reading status ten times a second.

    The dedicated proxy refreshes its signed-off clock sample independently.
    This cache only avoids repeated local JSON reads; it never falls back to the
    host clock when the Binance calibration is unavailable.
    """
    global _exchange_clock_checked_monotonic, _exchange_clock_offset_seconds
    local_now=time.time() if now is None else float(now)
    local_monotonic=time.monotonic() if monotonic_now is None else float(monotonic_now)
    if (local_monotonic-_exchange_clock_checked_monotonic
            >= EXCHANGE_CLOCK_CACHE_SECONDS):
        adjusted=exchange_time(local_now,require_sync=True)
        _exchange_clock_checked_monotonic=local_monotonic
        _exchange_clock_offset_seconds=(
            None if adjusted is None else float(adjusted)-local_now
        )
    if _exchange_clock_offset_seconds is None:
        return None
    return local_now+_exchange_clock_offset_seconds


def synchronized_phase_selection(start_ts, entry_attempts, research_attempts):
    """Select R30/R60/R120 from Binance time, never the unsynced host clock."""
    phase_now=cached_exchange_time()
    if phase_now is None:
        return None,None,None
    elapsed=phase_now-start_ts
    return (
        elapsed,
        entry_phase(elapsed,entry_attempts),
        entry_phase(elapsed,research_attempts,RESEARCH_PHASES),
    )


def acquire_lock():
    global LOCK_HANDLE
    LOCK_HANDLE = open(LOCK_FILE, "a+b")
    LOCK_HANDLE.seek(0)
    try:
        msvcrt.locking(LOCK_HANDLE.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError:
        print("[FATAL] Another btc_prediction_bot.py instance is already running")
        sys.exit(1)

class S:
    def __init__(s):
        s.bids={};s.asks={};s.events=deque();s.closes=deque(maxlen=5)
        s.prices=deque(maxlen=15);s.mkt=None;s.lock_title="";s.pos=[];s.shadow_pos=[];s.recovery_pos=[];s.stl=[];s.wid=None;s.running=True
        s.prev_dir=''  # Previous settled direction, used for continuation signal.
        s._mkt_updated=0
        s._last_report=0
        s._ws_last=0      # last websocket message time; stale feed => no entries
        s._depth_last=0   # last valid depth snapshot; trades alone are insufficient
        s._depth_sequence=None
        s._trade_last=0
        s._trade_sequence=None
        s._trade_price=None
        s._ws_connected_at=0
        s._force_ws_reconnect=False
        s._stale_warned=0
        s._clock_warned=0
        s.phase_attempts=set(); s.research_attempts=set()
        s.ob_samples=deque(maxlen=OB_CONFIRM_SAMPLES)

st=S()

MAX_DEPTH_AGE_SEC=10
MAX_TRADE_AGE_SEC=20
MAX_MID_TRADE_DIVERGENCE_BPS=10

def price_feed_health(now=None):
    """Require independently fresh depth/trade data with consistent prices."""
    now=time.time() if now is None else now
    if not st.bids or not st.asks:
        return False,"missing_depth"
    if not st._depth_last or now-st._depth_last>MAX_DEPTH_AGE_SEC:
        return False,"stale_depth"
    if not st._trade_last or now-st._trade_last>MAX_TRADE_AGE_SEC:
        return False,"stale_trade"
    best_bid=max(float(p) for p in st.bids)
    best_ask=min(float(p) for p in st.asks)
    mid=(best_bid+best_ask)/2
    if st._trade_price and abs(mid-st._trade_price)/st._trade_price*10000>MAX_MID_TRADE_DIVERGENCE_BPS:
        return False,"depth_trade_divergence"
    return True,"ok"

def stream_sequence_advanced(previous,current):
    """Accept only a new exchange event; price movement is not feed freshness."""
    if current is None or previous is None:
        return True
    try:
        return int(current)>int(previous)
    except (TypeError,ValueError):
        return current!=previous

def sign(p):
    return hmac.new(SECRET_KEY.encode(),urlencode(p).encode(),hashlib.sha256).hexdigest()

async def get(ep,p=None):
    # Polling itself is the retry loop. Keep each read bounded so one proxy
    # hiccup cannot hold the current market for 20-50 seconds.
    q=dict(p or{});q["timestamp"]=int(time.time()*1000);q["recvWindow"]=5000
    q=dict(sorted(q.items()));q["signature"]=sign(q)
    def request():
        with POLL_HTTP_LOCK:
            return POLL_HTTP.get(f"{BASE}{ep}",params=q,timeout=5)
    r=await asyncio.to_thread(request)
    if r.status_code==200:
        return r.json()
    try: payload=r.json()
    except ValueError: payload={}
    message=payload.get("msg","request failed") if isinstance(payload,dict) else "request failed"
    raise RuntimeError(f"Binance HTTP {r.status_code}: {message}")


async def get_once(ep,p=None,*,timeout=2.0):
    """One bounded settlement read; never hold the next market on retries."""
    q=dict(p or{});q["timestamp"]=int(time.time()*1000);q["recvWindow"]=5000
    q=dict(sorted(q.items()));q["signature"]=sign(q)
    def request():
        with SETTLEMENT_HTTP_LOCK:
            return SETTLEMENT_HTTP.get(f"{BASE}{ep}",params=q,timeout=timeout)
    try:
        response=await asyncio.to_thread(request)
        if response.status_code==200:
            return response.json()
    except Exception:
        pass
    return None

def as_float(v, default=0.5):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

def valid_price(v):
    return isinstance(v, (int, float)) and 0 < v < 1

def append_json(path, record):
    with open(path,"a",encoding="utf-8") as f:
        f.write(json.dumps(record,ensure_ascii=False)+"\n")

def paper_live_policy_for(price, rule=None, direction=None, phase=None, regime=None,
                          btc_move_pct=None, regime_chg_5m=None,
                          orderbook_strength=None):
    """Return the exact live tier mirrored by a paper record, if any."""
    normalized_regime=str(regime or "").strip().upper()
    for min_price,max_price,stake,allowed_regimes,policy_id in PAPER_LIVE_STAKE_CONFIG.get(
            (rule,direction,phase),()):
        if not (min_price <= float(price) <= max_price and normalized_regime in allowed_regimes):
            continue
        if (rule,direction,phase) in {("ob","DOWN",30), ("ob","DOWN",120)}:
            try:
                move=float(btc_move_pct)
            except (TypeError, ValueError):
                continue
            if (rule,direction,phase)==("ob","DOWN",30) and move > -0.007:
                continue
            if (rule,direction,phase)==("ob","DOWN",120) and move > 0:
                continue
        if (rule,direction,phase)==("ob","DOWN",120):
            try:
                if float(regime_chg_5m) <= 0:
                    continue
            except (TypeError, ValueError):
                continue
        if (rule,direction,phase)==("ob","UP",120):
            try:
                strength=float(orderbook_strength)
                if not math.isfinite(strength) or strength < 90:
                    continue
            except (TypeError, ValueError):
                continue
        return {
            "min_price":min_price,"max_price":max_price,"stake":stake,
            "allowed_regimes":allowed_regimes,"policy_id":policy_id,
        }
    return None


def paper_stake_for(price, rule=None, direction=None, phase=None, regime=None,
                    btc_move_pct=None, regime_chg_5m=None,
                    orderbook_strength=None):
    """Mirror the approved live size only when both tier and regime match."""
    policy=paper_live_policy_for(
        price,rule,direction,phase,regime,btc_move_pct,
        regime_chg_5m,orderbook_strength
    )
    if policy:
        return policy["stake"]
    return PAPER_STAKE_USDT


def live_paper_order_fields(price, *, rule=None, direction=None, phase=None, regime=None,
                            btc_move_pct=None, regime_chg_5m=None,
                            orderbook_strength=None):
    """Return versioned paper accounting using the observed live fee curve."""
    price=float(price)
    if not valid_price(price):
        raise ValueError("paper entry price must be between zero and one")
    policy=paper_live_policy_for(
        price,rule,direction,phase,regime,btc_move_pct,
        regime_chg_5m,orderbook_strength
    )
    stake=policy["stake"] if policy else PAPER_STAKE_USDT
    # Calibrated from Binance fills: fee/stake is approximately
    # 1.8% * (1-price) / price over the approved 0.55-0.80 bands.
    fee=stake * PAPER_PROVIDER_FEE_BASE * (1-price) / price
    net_shares=(stake-fee)/price
    return {
        "paper_accounting_version":PAPER_ACCOUNTING_VERSION,
        "paper_stake_usdt":stake,
        "paper_live_policy_match":bool(policy),
        "paper_live_policy_id":policy["policy_id"] if policy else None,
        "paper_live_confirmation_only":bool(
            policy and policy["policy_id"] in PAPER_CONFIRMATION_ONLY_POLICY_IDS
        ),
        "paper_live_primary_eligible":bool(
            policy and policy["policy_id"] not in PAPER_CONFIRMATION_ONLY_POLICY_IDS
        ),
        "paper_live_signal_min":policy["min_price"] if policy else None,
        "paper_live_signal_max":policy["max_price"] if policy else None,
        "paper_execution_model":PAPER_EXECUTION_MODEL,
        "paper_fee_model":"binance_empirical_1p8_profit_curve",
        "estimated_fee_usdt":round(fee,8),
        "estimated_win_pnl_fee_impact_usdt":round(fee/price,8),
        "estimated_net_shares":round(net_shares,8),
        "estimated_effective_price":round(stake/net_shares,8),
    }

def apply_live_paper_settlement(trade, won):
    """Attach live-sized PnL while preserving legacy normalized PnL fields."""
    if not str(trade.get("paper_accounting_version", "")).startswith("live_aligned_"):
        return
    # Transitional OPEN records may have been recovered across a deployment.
    trade.setdefault("paper_execution_model",PAPER_EXECUTION_MODEL)
    price=float(trade["mp"])
    stake=float(trade.get("paper_stake_usdt",PAPER_STAKE_USDT))
    fee=float(trade.get("estimated_fee_usdt",0))
    gross_pnl=stake/price-stake if won else -stake
    net_pnl=(stake-fee)/price-stake if won else -stake
    trade.update({
        "live_gross_pnl_usdt":round(gross_pnl,8),
        "live_net_pnl_usdt":round(net_pnl,8),
        "live_pnl_fee_impact_usdt":round(gross_pnl-net_pnl,8),
        "live_fee_embedded":True,
    })

def apply_live_paper_flat_settlement(trade):
    """Mirror Binance's half-value payout for flat or voided markets."""
    if not str(trade.get("paper_accounting_version", "")).startswith("live_aligned_"):
        return None
    trade.setdefault("paper_execution_model",PAPER_EXECUTION_MODEL)
    price=float(trade["mp"])
    stake=float(trade.get("paper_stake_usdt",PAPER_STAKE_USDT))
    fee=float(trade.get("estimated_fee_usdt",0))
    gross_pnl=stake/price*0.5-stake
    net_pnl=(stake-fee)/price*0.5-stake
    trade.update({
        "live_gross_pnl_usdt":round(gross_pnl,8),
        "live_net_pnl_usdt":round(net_pnl,8),
        "live_pnl_fee_impact_usdt":round(gross_pnl-net_pnl,8),
        "live_fee_embedded":True,
        "live_settlement_type":"FLAT_HALF_PAYOUT",
    })
    return net_pnl

def load_open_research_positions():
    """Recover the latest state of research positions after a runner restart."""
    latest={}
    for journal in (RESEARCH_LOG, V74_LOG, V75_LOG):
        if not journal.exists():
            continue
        for line in journal.read_text("utf-8").splitlines():
            try:
                trade=json.loads(line)
                if trade.get("trade_id"):
                    latest[trade["trade_id"]]=trade
            except json.JSONDecodeError:
                pass
    return [trade for trade in latest.values() if trade.get("status")=="OPEN"]

def research_journal(trade):
    version=str(trade.get("strategy_version", ""))
    if version.startswith("v7.4_"):
        return V74_LOG
    if version.startswith("v7.5_"):
        return V75_LOG
    return RESEARCH_LOG

def market_start_ts(title):
    """Parse the actual ET window start from a Binance market title."""
    m=re.search(r"- ([A-Za-z]+) (\d{1,2}), (\d{1,2})(?::(\d{2}))?(AM|PM)-", title or "")
    if not m:
        return None
    month,day,hour,minute,ampm=m.groups()
    try:
        hour=int(hour)%12 + (12 if ampm=="PM" else 0)
        local=datetime(datetime.now(timezone.utc).year,
                       datetime.strptime(month,"%B").month,
                       int(day),hour,int(minute or 0),tzinfo=ZoneInfo("America/New_York"))
        return local.timestamp()
    except (ValueError, ZoneInfoNotFoundError):
        return None

def entry_phase(elapsed, attempted, phases=ENTRY_PHASES):
    for phase in phases:
        if phase not in attempted and phase <= elapsed < phase + PHASE_GRACE:
            return phase
    return None

def empirical_rule(signal, direction, phase):
    names={x.get("name") for x in signal["active_signals"] if x.get("dir")==direction}
    if "market_ob" not in names:
        return None, None
    if direction=="UP" and signal["regime"]!="DOWN_TREND":
        return "strict_up_120s", 0.711
    if direction=="DOWN" and signal["regime"]!="UP_TREND":
        return "strict_down_120s", 0.746
    return None, None

def stable_ob(direction):
    if len(st.ob_samples) < OB_CONFIRM_SAMPLES:
        return False
    if direction=="UP":
        return all(v > 50 for v in st.ob_samples)
    return all(v < -50 for v in st.ob_samples)

def research_candidates(signal):
    """Independent, fixed rules mirroring the logger's reviewed conditions."""
    candidates=[]
    market_down=signal["mkt"] > 10
    market_up=signal["mkt"] < -10
    ob_down=signal["ob"] < -50
    ob_up=signal["ob"] > 50
    taker_down=signal["tk"] < -10
    taker_up=signal["tk"] > 10
    if ob_down:
        candidates.append(("ob", "DOWN"))
    elif ob_up:
        candidates.append(("ob", "UP"))
    if market_down and ob_down and signal["regime"] != "UP_TREND":
        candidates.append(("strict_down", "DOWN"))
    elif market_up and ob_up and signal["regime"] != "DOWN_TREND":
        candidates.append(("strict_up", "UP"))
    if market_down and ob_down and taker_down:
        candidates.append(("market_ob_taker", "DOWN"))
    elif market_up and ob_up and taker_up:
        candidates.append(("market_ob_taker", "UP"))
    return candidates

def v75_candidate(signal, phase, up_mp, down_mp):
    """Return one deduplicated candidate for this phase, with all trigger labels."""
    eligible=[]
    for rule, direction in research_candidates(signal):
        mp=up_mp if direction=="UP" else down_mp
        if phase==30 and rule=="strict_down" and 0.70 <= mp <= 0.80:
            eligible.append((rule, direction, mp))
        elif phase==30 and rule=="market_ob_taker" and 0.55 <= mp <= 0.80:
            eligible.append((rule, direction, mp))
        elif phase==60 and rule=="strict_down" and 0.70 <= mp <= 0.80:
            eligible.append((rule, direction, mp))
        elif phase==60 and rule=="strict_up" and 0.55 <= mp < 0.70:
            eligible.append((rule, direction, mp))
    if not eligible:
        return None
    directions={item[1] for item in eligible}
    if len(directions) != 1:
        return None
    direction=eligible[0][1]
    rules=[item[0] for item in eligible]
    primary="market_ob_taker" if "market_ob_taker" in rules else rules[0]
    return {
        "dir":direction,
        "mp":eligible[0][2],
        "rule":primary,
        "trigger_rules":rules,
    }

# Signals
def ob():
    if not st.bids or not st.asks: return 0
    b=sum(float(p)*float(q) for p,q in sorted(st.bids.items(),key=lambda x:-float(x[0]))[:10])
    a=sum(float(p)*float(q) for p,q in sorted(st.asks.items(),key=lambda x:float(x[0]))[:10])
    return (b-a)/(b+a)*100 if b+a else 0



def tk():
    now=time.time()
    while st.events and st.events[0][0]<now-30: st.events.popleft()
    b=sum(q for _,m,q in st.events if not m); s_=sum(q for _,m,q in st.events if m)
    return (b-s_)/(b+s_)*100 if b+s_ else 0

def regime():
    """
    Soft market-state label for later review. This does not block trades.
    It combines closed 1m candles with the live BTC mid price when available.
    """
    pts = list(st.closes)
    if st.prices:
        live = st.prices[-1][1] if isinstance(st.prices[-1], (list, tuple)) else st.prices[-1]
        if not pts or abs(live - pts[-1]) > 0:
            pts.append(live)
    if len(pts) < 3:
        return {"regime":"UNKNOWN","strength":0,"chg_3m":0,"chg_5m":0,"reason":"not_enough_price_history"}

    chg_3m = (pts[-1] - pts[-3]) / pts[-3] * 100 if pts[-3] else 0
    base_5m = pts[0] if len(pts) < 6 else pts[-6]
    chg_5m = (pts[-1] - base_5m) / base_5m * 100 if base_5m else 0
    steps = [pts[i] - pts[i-1] for i in range(1, len(pts))]
    up_steps = sum(1 for x in steps[-5:] if x > 0)
    down_steps = sum(1 for x in steps[-5:] if x < 0)

    score = chg_5m * 0.7 + chg_3m * 0.3
    if score > 0.03 and up_steps >= down_steps:
        label = "UP_TREND"
        reason = "positive_3m_5m_momentum"
    elif score < -0.03 and down_steps >= up_steps:
        label = "DOWN_TREND"
        reason = "negative_3m_5m_momentum"
    elif abs(score) < 0.015:
        label = "CHOP"
        reason = "flat_momentum"
    else:
        label = "UNCERTAIN"
        reason = "mixed_momentum"

    return {
        "regime": label,
        "strength": round(abs(score), 4),
        "chg_3m": round(chg_3m, 4),
        "chg_5m": round(chg_5m, 4),
        "reason": reason,
        "up_steps": up_steps,
        "down_steps": down_steps
    }

def sig():
    """
    Five independent signal triggers (v6: rsi & continuation removed —
    both were negative-EV per snapshot review):
    1. Market Up/Down price ratio.
    2. Triple combo: Taker + orderbook + market.
    3. Taker + orderbook combo.
    4. Orderbook imbalance direction.
    5. Market + orderbook combo (NEW v6 — replaces rsi/continuation;
       76.1% win, +0.057 EV, 807-sample in review).

    Any single signal can trigger a candidate trade. If signals conflict, the
    majority side wins. Ties mean no trade.
    """
    mkt_score = 0
    if st.mkt and st.mkt.get('up') and st.mkt.get('down'):
        up_p = st.mkt['up']
        down_p = st.mkt['down']
        mkt_bias = down_p - up_p
        mkt_score = mkt_bias * 100

    ob_val = ob()
    ob_score = ob_val

    tk_val = tk()
    rg = regime()

    # v6: RSI signal removed (35.8% win, -1.8pp edge in review).
    # Fields kept as defaults for backward-compatible logging.
    rsi = None
    rsi_bear = 0

    active = []
    mkt_bull = mkt_score < -10
    mkt_bear = mkt_score > 10
    ob_bull = ob_score > 50
    ob_bear = ob_score < -50
    tk_bull = tk_val > 20
    tk_bear = tk_val < -20

    if mkt_bull:
        active.append({"name":"market","dir":"UP"})
    elif mkt_bear:
        active.append({"name":"market","dir":"DOWN"})

    if ob_bull:
        active.append({"name":"ob","dir":"UP"})
    elif ob_bear:
        active.append({"name":"ob","dir":"DOWN"})

    combo_bull = ob_bull and tk_bull
    combo_bear = ob_bear and tk_bear
    if combo_bull:
        active.append({"name":"taker_ob","dir":"UP"})
    elif combo_bear:
        active.append({"name":"taker_ob","dir":"DOWN"})

    triple_bear = mkt_bear and ob_bear and tk_bear
    triple_bull = mkt_bull and ob_bull and tk_bull
    if triple_bull:
        active.append({"name":"triple","dir":"UP"})
    elif triple_bear:
        active.append({"name":"triple","dir":"DOWN"})

    # v6: RSI & continuation signals removed (both negative-EV).
    # NEW: market_ob combo — market + orderbook aligned (no taker needed).
    # Review: 76.1% win, +0.057 EV, 807 samples — most robust tradeable rule.
    mkt_ob_bull = mkt_bull and ob_bull
    mkt_ob_bear = mkt_bear and ob_bear
    if mkt_ob_bull:
        active.append({"name":"market_ob","dir":"UP"})
    elif mkt_ob_bear:
        active.append({"name":"market_ob","dir":"DOWN"})

    up_votes = sum(1 for x in active if x["dir"]=="UP")
    down_votes = sum(1 for x in active if x["dir"]=="DOWN")
    vote_diff = up_votes - down_votes
    if vote_diff > 0:
        decision = "UP"
    elif vote_diff < 0:
        decision = "DOWN"
    else:
        decision = "NONE"

    signal_quality = min(max(up_votes, down_votes), 3) if decision != "NONE" else 0
    # v6.1 FIX F1: probability based on independent source count, not derived signal count.
    # 5 signals derive from only 3 sources (mkt/ob/tk); counting signals inflates p.
    # Example: triple fires → 5 votes → old p=0.85, but only 3 independent confirmations.
    # 3 independent sources × 0.117 ≈ 0.85 (same cap, honest counting).
    indep_up = (1 if mkt_bull else 0) + (1 if ob_bull else 0) + (1 if tk_bull else 0)
    indep_down = (1 if mkt_bear else 0) + (1 if ob_bear else 0) + (1 if tk_bear else 0)
    indep_diff = indep_up - indep_down
    p = max(0.01, min(0.99, 0.5 + indep_diff * 0.117))

    return {
        'p': round(p,4),
        'mkt': round(mkt_score,1),
        'ob': round(ob_score,1),
        'tk': round(tk_val,1),
        'tk_rev': round(tk_val,1),
        'rsi_bear': round(rsi_bear,1),
        'rsi': round(rsi,1) if rsi is not None else None,
        'cont': 1 if st.prev_dir == 'DOWN' else 0,
        'quality': signal_quality,
        'decision': decision,
        'up_votes': up_votes,
        'down_votes': down_votes,
        'indep_up': indep_up,
        'indep_down': indep_down,
        'indep_diff': indep_diff,
        'active_signals': active,
        'triple_bear': triple_bear,
        'triple_bull': triple_bull,
        'combo_bear': combo_bear,
        'combo_bull': combo_bull,
        'regime': rg["regime"],
        'regime_strength': rg["strength"],
        'regime_chg_3m': rg["chg_3m"],
        'regime_chg_5m': rg["chg_5m"],
        'regime_reason': rg["reason"],
        'regime_up_steps': rg.get("up_steps",0),
        'regime_down_steps': rg.get("down_steps",0)
    }

# WS
async def hdl(raw):
    now=time.time()
    st._ws_last=now
    try: d=json.loads(raw)
    except: return
    m=d.get("data",d)
    if isinstance(m,str): m=json.loads(m)
    if "bids" in m and "asks" in m:
        st.bids={b[0]:b[1] for b in m["bids"][:20]};st.asks={a[0]:a[1] for a in m["asks"][:20]}
        if st.bids and st.asks:
            sequence=m.get("lastUpdateId",m.get("u"))
            if stream_sequence_advanced(st._depth_sequence,sequence):
                st._depth_last=now
                st._depth_sequence=sequence
    elif m.get("e")=="aggTrade":
        sequence=m.get("a",m.get("t"))
        if stream_sequence_advanced(st._trade_sequence,sequence):
            st._trade_last=now
            st._trade_sequence=sequence
            st._trade_price=float(m.get("p",0))
            st.events.append((now,m.get("m",False),float(m.get("q",0))))
    elif "k" in m:
        k=m.get("k",m)
        if k.get("x",False): st.closes.append(float(k.get("c",0)))

async def ws_loop():
    while st.running:
        try:
            async with websockets.connect(WS, proxy=PROXY or None, ping_interval=20, ping_timeout=20, close_timeout=5) as w:
                st._ws_connected_at=time.time(); st._force_ws_reconnect=False
                while st.running:
                    msg=await asyncio.wait_for(w.recv(), timeout=35)
                    await hdl(msg)
                    if st._force_ws_reconnect:
                        raise ConnectionError("depth watchdog requested reconnect")
        except Exception as e:
            print(f"[WS] disconnected ({type(e).__name__}: {e}); reconnecting in 3s")
            # v6.1 FIX F3: clear stale orderbook on disconnect so ob() can't
            # compute signals from pre-disconnect data during the reconnect gap.
            st.bids={}; st.asks={}; st.events.clear()
            st._depth_last=0; st._depth_sequence=None
            st._trade_last=0; st._trade_sequence=None; st._trade_price=None
            await asyncio.sleep(3)

def quiet_ws_noise(loop):
    """Silence websockets 15.x 'recv_messages' AttributeError spam from
    connection_lost callbacks when the link drops mid-handshake."""
    def handler(l, ctx):
        exc=ctx.get("exception")
        if isinstance(exc, AttributeError) and "recv_messages" in str(exc):
            return
        l.default_exception_handler(ctx)
    loop.set_exception_handler(handler)

# Poll (market data only, no position management)
def market_poll_delay(now=None):
    """Refresh outcome prices near R30/R60/R120 without constant polling."""
    if not st.mkt or not st.mkt.get("start_ts"):
        return MARKET_POLL_FAST_SECONDS
    clock_now=cached_exchange_time() if now is None else float(now)
    if clock_now is None:
        # Signals fail closed while calibration is unavailable. Keep polling
        # quickly so the market quote is fresh as soon as clock health returns.
        return MARKET_POLL_FAST_SECONDS
    elapsed=clock_now-st.mkt["start_ts"]
    if elapsed >= 300:
        return MARKET_POLL_FAST_SECONDS
    pending=set(RESEARCH_PHASES)|set(ENTRY_PHASES)
    for phase in sorted(pending):
        delta=phase-elapsed
        if -MARKET_POLL_PHASE_TAIL_SECONDS <= delta <= MARKET_POLL_PHASE_LEAD_SECONDS:
            return MARKET_POLL_FAST_SECONDS
        if delta > MARKET_POLL_PHASE_LEAD_SECONDS:
            return min(
                MARKET_POLL_NORMAL_SECONDS,
                max(MARKET_POLL_FAST_SECONDS,delta-MARKET_POLL_PHASE_LEAD_SECONDS),
            )
    return MARKET_POLL_NORMAL_SECONDS


async def poll():
    topic_id=None
    topic_refreshed_at=0.0
    while st.running:
        await asyncio.sleep(market_poll_delay())
        try:
            exchange_now=cached_exchange_time()
            market_rolled=bool(
                st.mkt and st.mkt.get("start_ts")
                and exchange_now is not None
                and exchange_now >= st.mkt["start_ts"]+300
            )
            if topic_id is None or market_rolled or time.time()-topic_refreshed_at>=300:
                lst=await get("/sapi/v1/w3w/wallet/prediction/market/list",{"l1Category":"crypto"})
                refreshed_topic=None
                if isinstance(lst,dict):
                    for mt in lst.get("marketTopics",[]):
                        if "btc" in mt.get("title","").lower() and "5m" in mt.get("title","").lower():
                            refreshed_topic=mt["marketTopicId"]; break
                if not refreshed_topic: continue
                topic_id=refreshed_topic; topic_refreshed_at=time.time()
            d=await get("/sapi/v1/w3w/wallet/prediction/market/detail",{"marketTopicId":topic_id})
            if not isinstance(d,dict): continue
            markets=list(d.get("markets",[]))+[m2 for tl in d.get("timeline",[]) for m2 in tl.get("markets",[])]
            found=next((m for m in markets if m.get("tradingStatus")=="OPEN"),None)
            if not found: continue
            up=next((o for o in found.get("outcomes",[]) if o.get("name")=="Up"),{})
            dn=next((o for o in found.get("outcomes",[]) if o.get("name")=="Down"),{})
            vd=d.get("variantData",{}); start_p=vd.get("startPrice")
            up_price=as_float(up.get("price"),None)
            down_price=as_float(dn.get("price"),None)
            start_price=as_float(start_p,None)
            if start_price is None or start_price <= 0:
                print("[POLL] Open market has no valid startPrice yet; waiting...")
                continue
            if not valid_price(up_price) or not valid_price(down_price):
                print(f"[POLL] Invalid outcome prices UP={up_price} DOWN={down_price}; waiting...")
                continue
            if abs((up_price + down_price) - 1.0) > 0.12:
                print(f"[POLL] Outcome prices look stale UP={up_price} DOWN={down_price}; waiting...")
                continue
            title=found.get("title","")
            start_ts=market_start_ts(title)
            if not start_ts:
                print(f"[POLL] Could not parse market start time from title: {title!r}; waiting...")
                continue
            st._mkt_updated=time.time(); st.mkt={"id":found.get("marketId"),"topic_id":topic_id,
                "status":found.get("tradingStatus"),"title":title,"up":up_price,"down":down_price,
                "up_token_id":up.get("tokenId"),"down_token_id":dn.get("tokenId"),
                "start_p":start_price,"start_ts":start_ts}
        except Exception as e:
            print(f"[POLL] Error: {e}")

# Signal+Trade (owns position management)
async def signals():
    await asyncio.sleep(5)  # let poll run first
    last_market_key=None
    next_feature_sample=0.0
    while st.running:
        await asyncio.sleep(SIGNAL_EVALUATION_INTERVAL_SECONDS)
        # Watchdog: reset mkt if no update for 10min
        if st.mkt and time.time()-st._mkt_updated>600:
            print(f"[WATCHDOG] No new market for {(time.time()-st._mkt_updated)/60:.0f}min, resetting...")
            st.mkt=None; st._mkt_updated=0
        if not st.mkt: continue
        # Window change detection
        market_key=st.mkt.get("id") or st.mkt.get("title")
        if market_key and market_key!=last_market_key:
            await settle()
            # A restart may have happened while a research trade was open.
            # Trades from an older window settle against this window's start,
            # while matching-window trades remain open until the next change.
            matching=[]
            if st.recovery_pos:
                for trade in st.recovery_pos:
                    if trade.get("title")==st.mkt.get("title"):
                        matching.append(trade)
                    else:
                        trade_start=market_start_ts(trade.get("title",""))
                        current_start=st.mkt.get("start_ts")
                        if not trade_start or not current_start or current_start-trade_start>600:
                            trade.update({"status":"UNSETTLED","reason":"stale_restart_gap"})
                            append_json(research_journal(trade),trade)
                            print(f"[RECOVERY] Marked stale trade UNSETTLED: {trade.get('trade_id','?')}")
                        else:
                            st.shadow_pos.append(trade)
                if st.shadow_pos:
                    await settle()
                st.recovery_pos=[]
            st.pos=[]; st.shadow_pos=matching; st.phase_attempts=set(); st.research_attempts=set(); st.ob_samples.clear(); last_market_key=market_key
            next_feature_sample=time.monotonic()
            st.lock_title=st.mkt.get("title","") or st.lock_title
            start_display=st.mkt.get("start_p") or 0
            print(f"\n[NEW] {st.mkt['title']} {st.mkt.get('status','?')} UP={st.mkt['up']} DOWN={st.mkt['down']} BTC@${start_display:.0f}")
            continue  # skip first signal of new window
        if st.mkt.get("status")!="OPEN" or not st.mkt.get("start_p") or st.mkt.get("start_p") <= 0:
            continue

        if not st.bids:
            now=time.time()
            depth_anchor=st._depth_last or st._ws_connected_at
            if depth_anchor and now-depth_anchor>60 and not st._force_ws_reconnect:
                print(f"[WS WATCHDOG] no valid depth for {now-depth_anchor:.0f}s; forcing reconnect")
                st._force_ws_reconnect=True
            continue
        # Stale websocket feed => OB/taker numbers are garbage; do not trade on them.
        if st._ws_last and time.time()-st._ws_last>30:
            if time.time()-st._stale_warned>60:
                print(f"[WS] feed stale for {time.time()-st._ws_last:.0f}s; holding entries")
                st._stale_warned=time.time()
            continue
        healthy,health_reason=price_feed_health()
        if not healthy:
            if time.time()-st._stale_warned>60:
                print(f"[WS] price feed unhealthy ({health_reason}); holding entries")
                st._stale_warned=time.time()
            continue
        # Preserve the reviewed five-second feature cadence. Phase eligibility
        # is checked every 100ms, but momentum and OB confirmation samples are
        # still added only once every five seconds, so strategy semantics do
        # not change.
        best_bid=max(float(p) for p in st.bids)
        best_ask=min(float(p) for p in st.asks)
        btc_mid=(best_bid+best_ask)/2
        up_mp=st.mkt["up"]; down_mp=st.mkt["down"]
        btc_move_pct=(btc_mid-st.mkt["start_p"])/st.mkt["start_p"]*100
        start_ts=st.mkt.get("start_ts")
        if not start_ts:
            continue

        sample_due=time.monotonic()>=next_feature_sample
        if sample_due:
            st.prices.append(btc_mid)
        pending_phases=(
            {value for value in ENTRY_PHASES if value not in st.phase_attempts}
            | {value for value in RESEARCH_PHASES if value not in st.research_attempts}
        )
        phase=None; research_phase=None; elapsed=None
        if pending_phases:
            elapsed,phase,research_phase=synchronized_phase_selection(
                start_ts,st.phase_attempts,st.research_attempts,
            )
            if elapsed is None:
                if time.time()-st._clock_warned>60:
                    print("[CLOCK] Binance phase clock unavailable; holding entries")
                    st._clock_warned=time.time()
                if sample_due:
                    s=sig(); st.ob_samples.append(s["ob"])
                    next_feature_sample=time.monotonic()+FEATURE_SAMPLE_INTERVAL_SECONDS
                continue

        if not sample_due and phase is None and research_phase is None:
            continue
        s=sig(); p=s["p"]
        if sample_due:
            st.ob_samples.append(s["ob"])
            next_feature_sample=time.monotonic()+FEATURE_SAMPLE_INTERVAL_SECONDS
        if phase is None and research_phase is None:
            continue
        if phase is not None:
            st.phase_attempts.add(phase)
        if research_phase is not None:
            st.research_attempts.add(research_phase)

        # Fixed parallel experiment. These entries deliberately use the same
        # definitions as the logger review, without the later v7.1 filters.
        if research_phase is not None:
            for research_rule, research_dir in research_candidates(s):
                research_mp = up_mp if research_dir=="UP" else down_mp
                if not RESEARCH_PRICE_MIN <= research_mp <= RESEARCH_PRICE_MAX:
                    continue
                research={"ts":datetime.now(timezone.utc).isoformat(),"dir":research_dir,
                    "trade_id":uuid.uuid4().hex,
                    "mp":research_mp,"p":p,"up_mkt_p":up_mp,"down_mkt_p":down_mp,
                    "mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],"regime":s["regime"],
                    "regime_strength":s["regime_strength"],
                    "regime_chg_3m":s["regime_chg_3m"],"regime_chg_5m":s["regime_chg_5m"],
                    "regime_reason":s["regime_reason"],"regime_up_steps":s["regime_up_steps"],
                    "regime_down_steps":s["regime_down_steps"],
                    "active_signals":s["active_signals"],"amt":BET,"status":"OPEN",
                    "strategy_version":f"research_v73_{research_rule}_{research_phase}s",
                    "rule":research_rule,"phase":research_phase,"elapsed_sec":round(elapsed,1),
                    "btc_move_pct":round(btc_move_pct,4),"btc_start":st.mkt.get("start_p"),
                    "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
                    "title":st.lock_title or st.mkt.get("title","?")}
                research.update(live_paper_order_fields(
                    research_mp,rule=research_rule,direction=research_dir,phase=research_phase,
                    regime=s["regime"],btc_move_pct=btc_move_pct,
                    regime_chg_5m=s["regime_chg_5m"],orderbook_strength=s["ob"]
                ))
                st.shadow_pos.append(research)
                append_json(RESEARCH_LOG, research)
                print(f"  [RESEARCH {research_phase}s] {research_rule} {research_dir} | price:{research_mp:.2f}")

            # v7.4 is a stricter, parallel precision study. It never changes
            # the v7.3 baseline ledger and keeps each price band separate.
            for research_rule, research_dir in research_candidates(s):
                if not ENABLE_V74:
                    break
                research_mp = up_mp if research_dir=="UP" else down_mp
                label=None
                if research_rule=="strict_down" and research_phase in (60,120) and 0.70 <= research_mp <= 0.80:
                    label=f"v7.4_strict_down_{research_phase}s_070_080"
                elif research_rule=="strict_up" and research_phase==60 and 0.70 <= research_mp <= 0.80:
                    label="v7.4_strict_up_60s_070_080"
                elif research_rule=="strict_up" and research_phase==120 and 0.55 <= research_mp < 0.70:
                    label="v7.4_strict_up_120s_055_070"
                elif research_rule=="strict_up" and research_phase==120 and 0.70 <= research_mp <= 0.80:
                    label="v7.4_strict_up_120s_070_080"
                if not label:
                    continue
                precision={"ts":datetime.now(timezone.utc).isoformat(),"dir":research_dir,
                    "trade_id":uuid.uuid4().hex,"mp":research_mp,"p":p,
                    "up_mkt_p":up_mp,"down_mkt_p":down_mp,"mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],
                    "regime":s["regime"],"active_signals":s["active_signals"],"amt":BET,"status":"OPEN",
                    "strategy_version":label,"rule":research_rule,"phase":research_phase,
                    "elapsed_sec":round(elapsed,1),"btc_move_pct":round(btc_move_pct,4),
                    "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
                    "btc_start":st.mkt.get("start_p"),"title":st.lock_title or st.mkt.get("title","?")}
                precision.update(live_paper_order_fields(
                    research_mp,rule=research_rule,direction=research_dir,phase=research_phase,
                    regime=s["regime"],btc_move_pct=btc_move_pct,
                    regime_chg_5m=s["regime_chg_5m"],orderbook_strength=s["ob"]
                ))
                st.shadow_pos.append(precision)
                append_json(V74_LOG, precision)
                print(f"  [V7.4 {research_phase}s] {research_rule} {research_dir} | price:{research_mp:.2f}")

            # v7.5 models the proposed live behavior: one deduplicated entry
            # per phase, same-direction additions only, and at most three
            # entries in a five-minute window.
            candidate=(
                v75_candidate(s, research_phase, up_mp, down_mp)
                if ENABLE_V75 else None
            )
            if candidate:
                title=st.lock_title or st.mkt.get("title","?")
                prior=[
                    trade for trade in st.shadow_pos
                    if str(trade.get("strategy_version","")).startswith("v7.5_")
                    and trade.get("title")==title
                ]
                same_direction=not prior or all(trade.get("dir")==candidate["dir"] for trade in prior)
                if len(prior) < 3 and same_direction:
                    selected={"ts":datetime.now(timezone.utc).isoformat(),"dir":candidate["dir"],
                        "trade_id":uuid.uuid4().hex,"mp":candidate["mp"],"p":p,
                        "up_mkt_p":up_mp,"down_mkt_p":down_mp,"mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],
                        "regime":s["regime"],"active_signals":s["active_signals"],"amt":BET,"status":"OPEN",
                        "strategy_version":f"v7.5_selected_{research_phase}s",
                        "rule":candidate["rule"],"trigger_rules":candidate["trigger_rules"],
                        "phase":research_phase,"elapsed_sec":round(elapsed,1),
                        "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
                        "btc_move_pct":round(btc_move_pct,4),"btc_start":st.mkt.get("start_p"),
                        "window_entry_index":len(prior)+1,"title":title}
                    selected.update(live_paper_order_fields(
                        candidate["mp"],rule=candidate["rule"],
                        direction=candidate["dir"],phase=research_phase,regime=s["regime"],
                        btc_move_pct=btc_move_pct,regime_chg_5m=s["regime_chg_5m"],
                        orderbook_strength=s["ob"]
                    ))
                    st.shadow_pos.append(selected)
                    append_json(V75_LOG, selected)
                    tags="+".join(candidate["trigger_rules"])
                    print(f"  [V7.5 {research_phase}s] {candidate['dir']} | rules:{tags} price:{candidate['mp']:.2f}")

        # Keep the established v7.x tracks out of this clean experiment.
        if RESEARCH_ONLY:
            continue

        def write_signal_snapshot(direction, fair_p, mp, edge, reason=""):
            with open(SIG_LOG,"a",encoding="utf-8") as f:
                f.write(json.dumps({"ts":datetime.now(timezone.utc).isoformat(),"p_up":p,"fair_p":round(fair_p,4),
                    "mkt_p":mp,"up_mkt_p":up_mp,"down_mkt_p":down_mp,"edge":round(edge,4),
                    "mkt":s["mkt"],"tk":s["tk"],"ob":s["ob"],"rsi_bear":s["rsi_bear"],"cont":s["cont"],
                    "regime":s["regime"],"regime_strength":s["regime_strength"],
                    "regime_chg_3m":s["regime_chg_3m"],"regime_chg_5m":s["regime_chg_5m"],
                    "regime_reason":s["regime_reason"],"regime_up_steps":s["regime_up_steps"],
                    "regime_down_steps":s["regime_down_steps"],
                    "quality":s["quality"],"dir":direction,"up_votes":s["up_votes"],"down_votes":s["down_votes"],
                    "indep_up":s.get("indep_up",0),"indep_down":s.get("indep_down",0),"indep_diff":s.get("indep_diff",0),
                    "active_signals":s["active_signals"],"no_trade_reason":reason,
                    "strategy_version":"v7.1","phase":phase,"elapsed_sec":round(elapsed,1),
                    "btc_move_pct":round(btc_move_pct,4),"ob_confirmations":list(st.ob_samples),
                    "bids":len(st.bids),"asks":len(st.asks)},ensure_ascii=False)+"\n")
            if time.time() - st._last_report > 30:
                write_report()
                st._last_report = time.time()

        d=s["decision"]
        if d=="NONE":
            write_signal_snapshot("NONE", p, up_mp, 0, "tie_or_no_signal")
            continue
        rule, fair_p = empirical_rule(s, d, phase)
        mp = up_mp if d=="UP" else down_mp
        if not rule:
            write_signal_snapshot(d, 0.5, mp, 0, "no_empirical_rule")
            continue
        edge = fair_p-mp
        stable = stable_ob(d)

        def add_shadow(label):
            shadow={"ts":datetime.now(timezone.utc).isoformat(),"dir":d,"mp":mp,"p":p,"fair_p":round(fair_p,4),
                    "up_mkt_p":up_mp,"down_mkt_p":down_mp,"edge":round(edge,4),"mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],
                    "regime":s["regime"],"quality":s["quality"],"active_signals":s["active_signals"],"amt":BET,"status":"OPEN",
                    "strategy_version":label,"rule":rule,"phase":phase,"elapsed_sec":round(elapsed,1),
                    "btc_move_pct":round(btc_move_pct,4),"ob_confirmations":list(st.ob_samples),
                    "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
                    "btc_start":st.mkt.get("start_p"),"title":st.lock_title or st.mkt.get("title","?")}
            st.shadow_pos.append(shadow)
            print(f"  [SHADOW {label}] [{d}] {rule} | Mkt:{mp:.2f} Move:{btc_move_pct:+.3f}%")

        def add_v71b_paper():
            """Paper track that differs from v7.1 only by the BTC move gate."""
            trade={"ts":datetime.now(timezone.utc).isoformat(),"dir":d,"mp":mp,"p":p,"fair_p":round(fair_p,4),
                   "up_mkt_p":up_mp,"down_mkt_p":down_mp,"edge":round(edge,4),"mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],
                   "regime":s["regime"],"quality":s["quality"],"up_votes":s["up_votes"],"down_votes":s["down_votes"],
                   "active_signals":s["active_signals"],"amt":BET,"status":"OPEN","strategy_version":"v7.1b_no_move",
                   "rule":rule,"phase":phase,"elapsed_sec":round(elapsed,1),"btc_move_pct":round(btc_move_pct,4),
                   "ob_confirmations":list(st.ob_samples),"btc_start":st.mkt.get("start_p"),
                   "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
                   "title":st.lock_title or st.mkt.get("title","?")}
            st.pos.append(trade)
            print(f"  [V7.1B {phase}s] [{d}] BUY {d} | Rule:{rule} Move:{btc_move_pct:+.3f}% Mkt:{mp:.2f}")

        # Each narrow shadow relaxes exactly one v7.1 gate, so its result
        # identifies whether that specific gate improves the live strategy.
        if stable and edge >= EDGE:
            if ENTRY_PRICE_MIN <= mp <= ENTRY_PRICE_MAX and abs(btc_move_pct) < MIN_BTC_MOVE_PCT:
                add_v71b_paper()
            if abs(btc_move_pct) >= MIN_BTC_MOVE_PCT:
                if 0.45 <= mp < ENTRY_PRICE_MIN:
                    add_shadow("shadow_v71_price_low")
                elif d=="UP" and ENTRY_PRICE_MAX < mp <= 0.80:
                    add_shadow("shadow_v71_price_high")

        # Research-only broad sample: retain strict market/OB alignment and
        # stable orderbook, but remove the live price, move and fixed-edge
        # gates. This creates enough independent 120s samples to measure EV
        # by price band without changing v7.1 paper entries.
        if stable and 0.20 <= mp <= 0.80:
            add_shadow("shadow_v72_broad_price")
        if mp < ENTRY_PRICE_MIN or mp > ENTRY_PRICE_MAX:
            write_signal_snapshot(d, fair_p, mp, fair_p-mp, "price_out_of_band")
            print(f"[SKIP] {phase}s {rule} {d}={mp:.2f} (tradable {ENTRY_PRICE_MIN:.2f}-{ENTRY_PRICE_MAX:.2f})")
            continue
        if abs(btc_move_pct) < MIN_BTC_MOVE_PCT:
            write_signal_snapshot(d, fair_p, mp, fair_p-mp, "btc_move_too_small")
            continue
        if not stable_ob(d):
            write_signal_snapshot(d, fair_p, mp, fair_p-mp, "ob_not_stable")
            continue
        # Entry decision.
        if edge<EDGE:
            write_signal_snapshot(d, fair_p, mp, edge, "edge_too_low")
            continue
        if len(st.pos)>=MAX:
            write_signal_snapshot(d, fair_p, mp, edge, "window_max_reached")
            continue
        if sum(1 for t in st.pos if t.get("dir")==d) >= MAX_SAME_DIR:
            write_signal_snapshot(d, fair_p, mp, edge, "same_direction_max_reached")
            continue
        if not st.lock_title:
            st.lock_title=st.mkt.get("title","?")

        # Signal log.
        write_signal_snapshot(d, fair_p, mp, edge)

        entry_index = len(st.pos) + 1
        same_dir_entry_index = sum(1 for t in st.pos if t.get("dir")==d) + 1
        trade={"ts":datetime.now(timezone.utc).isoformat(),"dir":d,"mp":mp,"p":p,"fair_p":round(fair_p,4),
               "up_mkt_p":up_mp,"down_mkt_p":down_mp,"edge":round(edge,4),
               "mkt":s["mkt"],"ob":s["ob"],"tk":s["tk"],"rsi_bear":s["rsi_bear"],"cont":s["cont"],
               "regime":s["regime"],"regime_strength":s["regime_strength"],
               "regime_chg_3m":s["regime_chg_3m"],"regime_chg_5m":s["regime_chg_5m"],
               "regime_reason":s["regime_reason"],"regime_up_steps":s["regime_up_steps"],
               "regime_down_steps":s["regime_down_steps"],
               "quality":s["quality"],"up_votes":s["up_votes"],"down_votes":s["down_votes"],
               "indep_up":s.get("indep_up",0),"indep_down":s.get("indep_down",0),"indep_diff":s.get("indep_diff",0),
               "entry_index":entry_index,"same_dir_entry_index":same_dir_entry_index,
               "active_signals":s["active_signals"],"amt":BET,"status":"OPEN",
               "strategy_version":"v7.1","rule":rule,"phase":phase,"elapsed_sec":round(elapsed,1),
               "btc_move_pct":round(btc_move_pct,4),"ob_confirmations":list(st.ob_samples),
               "market_id":st.mkt.get("id"),"market_topic_id":st.mkt.get("topic_id"),
               "btc_start":st.mkt.get("start_p"),"title":st.lock_title}
        st.pos.append(trade)
        qlabel = f"[V{s['quality']}]"
        names=",".join(x["name"]+":"+x["dir"] for x in s["active_signals"])
        print(f"  [V7.1 {phase}s] [{d}] BUY {d} #{entry_index} | Rule:{rule} Regime:{s['regime']} Move:{btc_move_pct:+.3f}% OB3:{list(st.ob_samples)} Hist:{fair_p*100:.1f}% Mkt:{mp*100:.1f}% Edge:{edge*100:.1f}% | {names}")
async def official_direction(positions):
    """Use Binance's resolved 1/0 outcome when it is already available."""
    topic_id=positions[0].get("market_topic_id") if positions else None
    market_id=positions[0].get("market_id") if positions else None
    if not topic_id or not market_id:
        return None
    try:
        detail=await get_once(
            "/sapi/v1/w3w/wallet/prediction/market/detail",
            {"marketTopicId":topic_id},
            timeout=2.0,
        )
        if not isinstance(detail,dict):
            return None
        markets=list(detail.get("markets",[]))+[m for item in detail.get("timeline",[]) for m in item.get("markets",[])]
        market=next((m for m in markets if str(m.get("marketId"))==str(market_id)),None)
        if not market or market.get("status")!="RESOLVED":
            return None
        winner=next((o for o in market.get("outcomes",[]) if as_float(o.get("price"),0)>=0.999),None)
        return winner.get("name").upper() if winner and winner.get("name") in ("Up","Down") else None
    except Exception as exc:
        print(f"[STL] Official result unavailable: {exc}")
        return None


REPORT_TASK=None


async def refresh_reports_in_background():
    try:
        await asyncio.to_thread(write_report)
        await asyncio.to_thread(write_research_report)
        if ENABLE_V74:
            await asyncio.to_thread(write_v74_report)
        if ENABLE_V75:
            await asyncio.to_thread(write_v75_report)
    except Exception as exc:
        print(f"[REPORT] Background refresh failed: {exc}")


async def settle():
    global REPORT_TASK
    if not st.pos and not st.shadow_pos: return
    positions=st.pos or st.shadow_pos
    start_p = positions[0].get("btc_start")
    if not start_p or start_p <= 0:
        print("[STL] Invalid BTC start price; dropping unsettled paper positions for this window")
        st.pos=[]; st.shadow_pos=[]
        return
    end_p = st.mkt.get("start_p") if st.mkt else None
    if not end_p or end_p <= 0:
        if st.closes: end_p = st.closes[-1]
        elif st.bids and st.asks: end_p = (max(float(p) for p in st.bids)+min(float(p) for p in st.asks))/2
        else:
            # v6.1 FIX F2: log UNSETTLED positions instead of silently dropping them.
            # Ensures trade audit trail is complete even when all end-price sources fail.
            for t in st.pos + st.shadow_pos:
                t.update({"status":"UNSETTLED","reason":"no_end_price_source"})
                if str(t.get("strategy_version","")).startswith(("research_", "v7.4_", "v7.5_")):
                    append_json(research_journal(t),t)
                else:
                    append_json(SHADOW_LOG if t.get("strategy_version","").startswith("shadow_") else LOG,t)
            print(f"[STL] UNSETTLED: {len(st.pos)+len(st.shadow_pos)} positions (no end price source)")
            st.pos=[]; st.shadow_pos=[]
            return
    official=await official_direction(positions)
    ch = (end_p-start_p)/start_p*100
    flat = abs(end_p-start_p) < 0.01
    up = official=="UP" if official and not flat else end_p > start_p
    w=0;pnl=0
    for t in st.pos:
        if flat:
            flat_pnl=apply_live_paper_flat_settlement(t)
            ok=(flat_pnl or 0)>0
            normalized_pnl=flat_pnl if flat_pnl is not None else BET*(0.5-t["mp"])
        else:
            ok=(t["dir"]=="UP" and up) or (t["dir"]=="DOWN" and not up)
            apply_live_paper_settlement(t,ok)
            normalized_pnl=BET*(1-t["mp"]) if ok else -BET*t["mp"]
        t.update({"status":"SETTLED","title":t.get("title","?"),"btc_s":round(start_p,2),"btc_e":round(end_p,2),"ch":round(ch,4),"ok":ok,
                   "result_direction":"FLAT" if flat else ("UP" if up else "DOWN"),
                   "settlement_source":"next_window_flat_half_payout" if flat else ("binance_resolved" if official else "next_window_reference"),
                   "pnl":round(normalized_pnl,4)})
        append_json(LOG,t)
        if ok: w+=1;pnl+=t["pnl"]
        else: pnl+=t["pnl"]
    st.stl.extend(st.pos)
    shadow_w=0; shadow_pnl=0
    for t in st.shadow_pos:
        if flat:
            flat_pnl=apply_live_paper_flat_settlement(t)
            ok=(flat_pnl or 0)>0
            normalized_pnl=flat_pnl if flat_pnl is not None else BET*(0.5-t["mp"])
        else:
            ok=(t["dir"]=="UP" and up) or (t["dir"]=="DOWN" and not up)
            apply_live_paper_settlement(t,ok)
            normalized_pnl=BET*(1-t["mp"]) if ok else -BET*t["mp"]
        t.update({"status":"SETTLED","btc_s":round(start_p,2),"btc_e":round(end_p,2),"ch":round(ch,4),"ok":ok,
                  "result_direction":"FLAT" if flat else ("UP" if up else "DOWN"),
                  "settlement_source":"next_window_flat_half_payout" if flat else ("binance_resolved" if official else "next_window_reference"),
                  "pnl":round(normalized_pnl,4)})
        append_json(research_journal(t) if str(t.get("strategy_version","")).startswith(("research_", "v7.4_", "v7.5_")) else SHADOW_LOG,t)
        shadow_w += int(ok); shadow_pnl += t["pnl"]
    direction = "FLAT" if flat else ("UP" if up else "DOWN")
    if not flat:
        st.prev_dir = direction
    if st.pos:
        print(f"[STL] BTC {start_p:.0f}->{end_p:.0f} {direction} {ch:+.3f}% | {w}W/{len(st.pos)-w}L ({w/len(st.pos)*100:.0f}%) | PnL ${pnl:.2f}")
    if st.shadow_pos:
        print(f"[SHADOW STL] {shadow_w}W/{len(st.shadow_pos)-shadow_w}L | PnL ${shadow_pnl:+.2f}")
    # Full-history reports can take seconds. They are observational and must
    # never hold up the new market's R30/R60/R120 signal path.
    if REPORT_TASK is None or REPORT_TASK.done():
        REPORT_TASK=asyncio.create_task(refresh_reports_in_background())

FALLBACK_NEAR_ZERO_MAX_PCT = 0.0001


def settlement_quality(trade):
    """Classify a paper settlement without rewriting historical records."""
    source = str(trade.get("settlement_source", "")).strip().lower()
    if source == "binance_resolved":
        return "OFFICIAL"
    if source == "next_window_reference":
        try:
            near_zero = abs(float(trade.get("ch", 0))) <= FALLBACK_NEAR_ZERO_MAX_PCT
        except (TypeError, ValueError):
            near_zero = False
        return "FALLBACK_ZERO" if near_zero else "FALLBACK"
    if source == "next_window_flat_half_payout":
        return "FALLBACK_ZERO"
    return "LEGACY"


def _quality_stats(rows):
    rows = list(rows)
    wins = sum(bool(trade.get("ok")) for trade in rows)
    pnl = sum(float(trade.get("pnl", 0)) for trade in rows)
    return len(rows), wins, pnl


def append_settlement_quality_section(lines, rows):
    """Keep official, legacy, and fallback outcomes visibly separate."""
    official = [trade for trade in rows if settlement_quality(trade) == "OFFICIAL"]
    legacy = [trade for trade in rows if settlement_quality(trade) == "LEGACY"]
    fallback = [trade for trade in rows if settlement_quality(trade).startswith("FALLBACK")]
    fallback_zero = [trade for trade in rows if settlement_quality(trade) == "FALLBACK_ZERO"]
    lines.extend([
        "  Settlement quality (kept separate)",
        "  Quality              Trades  W/L       Win%    Total PnL  Avg/Trade",
        "  " + "-"*66,
    ])
    for label, group in (
        ("Official Binance", official),
        ("Legacy unmarked", legacy),
        ("Fallback total", fallback),
        ("Fallback near-zero", fallback_zero),
    ):
        count, wins, pnl = _quality_stats(group)
        win_rate = wins / count * 100 if count else 0
        avg = pnl / count if count else 0
        lines.append(
            f"  {label:<20} {count:>4}  {wins}/{count-wins:<5} "
            f"{win_rate:>5.1f}%   ${pnl:+8.2f}  ${avg:+8.3f}"
        )
    lines.extend([
        "",
        "  Ranking policy: Official Binance is primary. Legacy is reference-only.",
        "  Fallback and near-zero fallback are diagnostic-only and must not raise a rule rank.",
        "",
    ])


def append_live_accounting_section(lines, rows):
    """Report only the forward cohort recorded with live-sized accounting."""
    aligned=[trade for trade in rows if trade.get("paper_accounting_version")==PAPER_ACCOUNTING_VERSION]
    settled=[trade for trade in aligned if trade.get("live_net_pnl_usdt") is not None]
    lines.extend([
        "  Live-aligned paper accounting (forward cohort only)",
        "  Model: V57 live S5(+5m>0)/S7 unchanged/S3/ob-UP120 use 8U; OB90 comparison and other research cells remain 2U shadow-only",
        "  Role: S3, non-UNCERTAIN S5/S7, all S6, S1 conflicts, other UP combinations, S2/S4 and all other cells remain quote-shadow only.",
        "  Fees: empirical Binance curve | no simulated slippage",
        "  Scope: signal-price full fills; live FOK rejects, partial fills, and slippage remain live-only execution metrics.",
    ])
    if not settled:
        lines.extend(["  No live-aligned settlements yet; collection starts with the next new signal.", ""])
        return
    wins=sum(bool(trade.get("ok")) for trade in settled)
    stake=sum(float(trade.get("paper_stake_usdt",PAPER_STAKE_USDT)) for trade in settled)
    fees=sum(float(trade.get("estimated_fee_usdt",0)) for trade in settled)
    gross=sum(float(trade.get("live_gross_pnl_usdt",0)) for trade in settled)
    net=sum(float(trade.get("live_net_pnl_usdt",0)) for trade in settled)
    pnl_fee_impact=sum(
        float(trade.get(
            "live_pnl_fee_impact_usdt",
            float(trade.get("live_gross_pnl_usdt",0))-float(trade.get("live_net_pnl_usdt",0)),
        ))
        for trade in settled
    )
    lines.extend([
        f"  Orders: {len(settled)} | {wins}W/{len(settled)-wins}L ({wins/len(settled)*100:.1f}%) | stake ${stake:.2f}",
        f"  Provider fees inside stakes: ${fees:.4f} | winning-payout impact: ${pnl_fee_impact:.4f}",
        f"  Gross PnL ${gross:+.4f} | net PnL ${net:+.4f} | ROI {net/stake*100:+.2f}%",
        "  Gross PnL minus winning-payout impact equals net PnL; do not subtract provider fees again.",
        "",
    ])


def write_v74_report():
    """Report the precision study separately from the v7.3 baseline."""
    rows=[]; latest={}
    if V74_LOG.exists():
        for line in V74_LOG.read_text("utf-8").splitlines():
            try:
                trade=json.loads(line)
                if trade.get("trade_id"):
                    latest[trade["trade_id"]]=trade
            except json.JSONDecodeError:
                pass
    rows=sorted((trade for trade in latest.values() if trade.get("status")=="SETTLED"),
                key=lambda trade:trade.get("ts",""))
    lines=["="*76, "  BTC 5m v7.4 Precision Research - Independent Paper Ledger",
           f"  Time: {datetime.now(timezone.utc).strftime('%m/%d %H:%M UTC')}", "="*76,
           "  Rules: 60s/120s strict_down at 0.70-0.80; 60s strict_up at 0.70-0.80;",
           "  120s strict_up split into 0.55-0.70 and 0.70-0.80. Baseline v7.3 is separate.", ""]
    if not rows:
        lines.append("  No settled v7.4 trades yet.")
    else:
        append_settlement_quality_section(lines, rows)
        append_live_accounting_section(lines, rows)
        lines.extend(["  Group                                Trades  W/L       Win%    Total PnL  Avg/Trade",
                      "  " + "-"*74])
        groups={}
        for trade in rows:
            groups.setdefault(trade.get("strategy_version","?"), []).append(trade)
        for label, group in sorted(groups.items()):
            wins=sum(1 for trade in group if trade.get("ok")); pnl=sum(trade.get("pnl",0) for trade in group)
            lines.append(f"  {label:<36} {len(group):>4}  {wins}/{len(group)-wins:<5} {wins/len(group)*100:>5.1f}%   ${pnl:+8.2f}  ${pnl/len(group):+8.3f}")
        lines.extend(["", "  Individual settled trades (latest 30)",
                      "  Time       Result Group                                Dir  Price  PnL   Window",
                      "  " + "-"*74])
        for trade in rows[-30:]:
            stamp=trade.get("ts","")[11:19]; result="W" if trade.get("ok") else "L"
            title=trade.get("title","?").replace("Bitcoin Up or Down - ", "")[:20]
            lines.append(f"  {stamp:<10} {result:<6} {trade.get('strategy_version','?'):<36} {trade.get('dir','?'):<4} {trade.get('mp',0):.2f}  ${trade.get('pnl',0):+.2f}  {title}")
    open_count=sum(1 for trade in latest.values() if trade.get("status")=="OPEN")
    if open_count:
        lines.extend(["", f"  Open trades awaiting settlement: {open_count}"])
    content="\n".join(lines)+"\n"
    for path in (DATA_DIR / "v74_precision_report.txt",
                 REPORTS_DIR / "v74_precision_report.txt"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

def write_v75_report():
    """Report the deduplicated, live-like candidate study by trade and window."""
    latest={}
    if V75_LOG.exists():
        for line in V75_LOG.read_text("utf-8").splitlines():
            try:
                trade=json.loads(line)
                if trade.get("trade_id"):
                    latest[trade["trade_id"]]=trade
            except json.JSONDecodeError:
                pass
    rows=sorted(
        (trade for trade in latest.values() if trade.get("status")=="SETTLED"),
        key=lambda trade:trade.get("ts",""),
    )
    lines=["="*78, "  BTC 5m v7.5 Deduplicated Candidate Study",
           f"  Time: {datetime.now(timezone.utc).strftime('%m/%d %H:%M UTC')}", "="*78,
           "  One entry per phase | same direction only | maximum 3 entries per window", ""]
    if not rows:
        lines.append("  No settled v7.5 trades yet.")
    else:
        append_settlement_quality_section(lines, rows)
        append_live_accounting_section(lines, rows)
        lines.extend(["  By selected rule and phase",
                      "  Rule                Phase  Trades  W/L       Win%    Total PnL  Avg/Trade",
                      "  " + "-"*72])
        groups={}
        for trade in rows:
            groups.setdefault((trade.get("rule","?"), trade.get("phase","?")), []).append(trade)
        for (rule, phase), group in sorted(groups.items()):
            wins=sum(bool(trade.get("ok")) for trade in group)
            pnl=sum(float(trade.get("pnl",0)) for trade in group)
            lines.append(
                f"  {rule:<19} {str(phase)+'s':<6} {len(group):>4}  "
                f"{wins}/{len(group)-wins:<5} {wins/len(group)*100:>5.1f}%   "
                f"${pnl:+8.2f}  ${pnl/len(group):+8.3f}"
            )

        windows={}
        for trade in rows:
            windows.setdefault(trade.get("title","?"), []).append(trade)
        ordered=sorted(windows.values(), key=lambda group:max(t.get("ts","") for t in group))
        window_pnls=[sum(float(trade.get("pnl",0)) for trade in group) for group in ordered]
        cumulative=peak=max_drawdown=0.0
        for pnl in window_pnls:
            cumulative+=pnl
            peak=max(peak,cumulative)
            max_drawdown=max(max_drawdown,peak-cumulative)
        lines.extend(["", "  Window-level exposure",
                      f"  Windows: {len(ordered)} | Positive: {sum(p>0 for p in window_pnls)} | "
                      f"Negative: {sum(p<0 for p in window_pnls)} | "
                      f"PnL: ${sum(window_pnls):+.2f} | Max drawdown: ${max_drawdown:.2f}"])
        for size in (50,100,200):
            if len(ordered) < size:
                continue
            recent=ordered[-size:]
            trades=[trade for group in recent for trade in group]
            wins=sum(bool(trade.get("ok")) for trade in trades)
            pnl=sum(float(trade.get("pnl",0)) for trade in trades)
            lines.append(
                f"  Last {len(recent):>3} windows: {len(trades):>4} entries | "
                f"{wins/len(trades)*100:>5.1f}% trade win | PnL ${pnl:+.2f}"
            )

        lines.extend(["", "  Latest 30 windows",
                      "  Window                       Dir  Entries  Invest  W/L       PnL  Triggers",
                      "  " + "-"*76])
        for group in ordered[-30:]:
            title=group[0].get("title","?").replace("Bitcoin Up or Down - ","")[:28]
            wins=sum(bool(trade.get("ok")) for trade in group)
            pnl=sum(float(trade.get("pnl",0)) for trade in group)
            invested=sum(float(trade.get("amt",BET)) * float(trade.get("mp",0)) for trade in group)
            tags=sorted({tag for trade in group for tag in trade.get("trigger_rules",[])})
            lines.append(
                f"  {title:<28} {group[0].get('dir','?'):<4} {len(group):>7}  "
                f"${invested:>5.2f}  {wins}/{len(group)-wins:<5} ${pnl:+6.2f}  {'+'.join(tags)}"
            )
    open_count=sum(trade.get("status")=="OPEN" for trade in latest.values())
    if open_count:
        lines.extend(["", f"  Open entries awaiting settlement: {open_count}"])
    content="\n".join(lines)+"\n"
    for path in (DATA_DIR / "v75_candidate_report.txt",
                 REPORTS_DIR / "v75_candidate_report.txt"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

def write_research_report():
    """One clean ledger for the fixed parallel-rule experiment."""
    rows=[]; latest_by_id={}
    if RESEARCH_LOG.exists():
        for line in RESEARCH_LOG.read_text("utf-8").splitlines():
            try:
                trade=json.loads(line)
                if trade.get("trade_id"):
                    latest_by_id[trade["trade_id"]]=trade
            except json.JSONDecodeError:
                pass
    rows=sorted((trade for trade in latest_by_id.values() if trade.get("status")=="SETTLED"),
                key=lambda trade:trade.get("ts",""))
    open_count=sum(1 for trade in latest_by_id.values() if trade.get("status")=="OPEN")
    lines=["="*72, "  BTC 5m Fixed Rule Research - Individual Paper Ledger",
           f"  Time: {datetime.now(timezone.utc).strftime('%m/%d %H:%M UTC')}", "="*72,
           "  Rules: ob, strict_down, strict_up, market_ob_taker | phases: 30s, 60s, 120s",
           "  Price filter: 0.20 to 0.80 | each rule is an independent virtual trade", ""]
    if not rows:
        lines.append("  No settled research trades yet.")
    else:
        append_settlement_quality_section(lines, rows)
        append_live_accounting_section(lines, rows)
        lines.append("  By core rule (all phases combined)")
        lines.append("  Rule                Trades  W/L       Win%    Total PnL  Avg/Trade")
        lines.append("  " + "-"*66)
        combined={}
        for trade in rows:
            combined.setdefault(trade.get("rule","?"), []).append(trade)
        for rule, group in sorted(combined.items()):
            wins=sum(1 for trade in group if trade.get("ok")); pnl=sum(trade.get("pnl",0) for trade in group)
            lines.append(f"  {rule:<19} {len(group):>4}  {wins}/{len(group)-wins:<5} {wins/len(group)*100:>5.1f}%   ${pnl:+8.2f}  ${pnl/len(group):+8.3f}")
        lines.append("")
        lines.append("  By rule and phase")
        lines.append("  Rule                Phase  Trades  W/L       Win%    Total PnL  Avg/Trade")
        lines.append("  " + "-"*70)
        groups={}
        for trade in rows:
            groups.setdefault((trade.get("rule","?"), trade.get("phase","?")), []).append(trade)
        for (rule, phase), group in sorted(groups.items()):
            wins=sum(1 for trade in group if trade.get("ok")); pnl=sum(trade.get("pnl",0) for trade in group)
            lines.append(f"  {rule:<19} {str(phase)+'s':<6} {len(group):>4}  {wins}/{len(group)-wins:<5} {wins/len(group)*100:>5.1f}%   ${pnl:+8.2f}  ${pnl/len(group):+8.3f}")
        lines.extend(["", "  Individual settled trades (latest 30)",
                      "  Time       Result Rule                Phase Dir  Price  PnL   Window",
                      "  " + "-"*70])
        for trade in rows[-30:]:
            stamp=trade.get("ts","")[11:19]
            result="W" if trade.get("ok") else "L"
            title=trade.get("title","?").replace("Bitcoin Up or Down - ", "")[:23]
            lines.append(f"  {stamp:<10} {result:<6} {trade.get('rule','?'):<19} {str(trade.get('phase','?'))+'s':<6} {trade.get('dir','?'):<4} {trade.get('mp',0):.2f}  ${trade.get('pnl',0):+.2f}  {title}")
    if open_count:
        lines.extend(["", f"  Open trades awaiting settlement: {open_count}"])
    content="\n".join(lines)+"\n"
    for path in (DATA_DIR / "rule_research_report.txt",
                 REPORTS_DIR / "rule_research_report.txt"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

def write_report():
    """Write clean TXT report to desktop"""
    trades=[]; shadows=[]; sigs=[]
    unsettled_count=0
    if LOG.exists():
        for l in LOG.read_text("utf-8").strip().split("\n"):
            if l:
                try:
                    t=json.loads(l)
                    # v6.1: skip UNSETTLED records in win-rate stats (they have no result)
                    if t.get("status")=="UNSETTLED": unsettled_count+=1; continue
                    trades.append(t)
                except: pass
    if SIG_LOG.exists():
        for l in SIG_LOG.read_text("utf-8").strip().split("\n"):
            if l:
                try: sigs.append(json.loads(l))
                except: pass
    if SHADOW_LOG.exists():
        for l in SHADOW_LOG.read_text("utf-8").strip().split("\n"):
            if l:
                try:
                    t=json.loads(l)
                    if t.get("status")=="SETTLED": shadows.append(t)
                except: pass

    report_paths = [
        DATA_DIR / "paper_report.txt",
        REPORTS_DIR / "paper_report.txt",
    ]
    sep = "="*58
    lines = [sep]
    lines.append("  BTC 5min Prediction Paper Bot - Report")
    lines.append(f"  Time: {datetime.now(timezone.utc).strftime('%m/%d %H:%M UTC')}")
    lines.append(sep)

    total=len(trades)
    if total==0:
        lines.append("")
        lines.append("  [No trades yet - signal engine running]")
    else:
        wins=sum(1 for t in trades if t.get("ok"))
        pnl=sum(t.get("pnl",0) for t in trades)
        lines.append(f"")
        lines.append(f"  Total: {total} trades | {wins}W/{total-wins}L ({wins/total*100:.1f}%) | PnL ${pnl:+.2f}")
        v7=[t for t in trades if str(t.get("strategy_version","")).startswith("v7") and not str(t.get("strategy_version","")).startswith("v7.1b")]
        v71=[t for t in trades if t.get("strategy_version")=="v7.1"]
        v71b=[t for t in trades if t.get("strategy_version")=="v7.1b_no_move"]
        if v7:
            v7_wins=sum(1 for t in v7 if t.get("ok"))
            v7_pnl=sum(t.get("pnl",0) for t in v7)
            lines.append(f"  V7 only: {len(v7)} trades | {v7_wins}W/{len(v7)-v7_wins}L ({v7_wins/len(v7)*100:.1f}%) | PnL ${v7_pnl:+.2f}")
        else:
            lines.append("  V7 only: no settled trades yet")
        if v71:
            v71_wins=sum(1 for t in v71 if t.get("ok"))
            v71_pnl=sum(t.get("pnl",0) for t in v71)
            lines.append(f"  V7.1 only: {len(v71)} trades | {v71_wins}W/{len(v71)-v71_wins}L ({v71_wins/len(v71)*100:.1f}%) | PnL ${v71_pnl:+.2f}")
        else:
            lines.append("  V7.1 only: no settled trades yet")
        if v71b:
            v71b_wins=sum(1 for t in v71b if t.get("ok"))
            v71b_pnl=sum(t.get("pnl",0) for t in v71b)
            lines.append(f"  V7.1B no-move: {len(v71b)} trades | {v71b_wins}W/{len(v71b)-v71b_wins}L ({v71b_wins/len(v71b)*100:.1f}%) | PnL ${v71b_pnl:+.2f}")
        else:
            lines.append("  V7.1B no-move: no settled trades yet")
        if shadows:
            lines.append("  Shadow research (not included above):")
            for label in ("shadow_v71_no_move","shadow_v71_price_low","shadow_v71_price_high","shadow_v72_broad_price"):
                group=[t for t in shadows if t.get("strategy_version")==label]
                if group:
                    sw=sum(1 for t in group if t.get("ok")); sp=sum(t.get("pnl",0) for t in group)
                    lines.append(f"    {label}: {len(group)} | {sw}W/{len(group)-sw}L ({sw/len(group)*100:.1f}%) | PnL ${sp:+.2f}")
                else:
                    lines.append(f"    {label}: no settled samples yet")
        if unsettled_count:
            lines.append(f"  ({unsettled_count} UNSETTLED positions excluded from stats)")
        lines.append(f"")

        # By window
        lines.append(f"  {'Window':<35} Dir  Trades  W/L      PnL")
        lines.append(f"  {'-'*58}")
        wid_map={}
        for t in trades:
            wid_map.setdefault(t.get("title","?"),[]).append(t)
        for title,ts in wid_map.items():
            w=sum(1 for t in ts if t.get("ok"))
            pnl_=sum(t.get("pnl",0) for t in ts)
            d=ts[0]["dir"] if ts else "?"
            short=title.replace("Bitcoin Up or Down - ","")
            short=short[:35] if len(short)>35 else short
            wr=f"{w}/{len(ts)-w}"
            lines.append(f"  {short:<35} {d:<4} {len(ts):>3}   {wr:<7} ${pnl_:+.2f}")

        # Last trades
        lines.append(f"")
        lines.append(f"  -- Last 5 Trades --")
        lines.append(f"  Time     Res Dir Phase Rule                 Price   PnL")
        lines.append(f"  {'-'*58}")
        for t in trades[-5:]:
            ts_=t.get("ts","")[11:19] if t.get("ts") else "??:??:??"
            ok="W" if t.get("ok") else "L"
            d=t.get("dir","?")
            phase=str(t.get("phase","-"))
            rule=t.get("rule") or "legacy"
            rule=rule[:20]
            price=t.get("mp",0)
            pnl_=t.get("pnl",0)
            lines.append(f"  {ts_}  {ok}  {d:<3} {phase:>5}s {rule:<20} {price:>5.2f} ${pnl_:+.2f}")

    # Current signal
    if sigs:
        s=sigs[-1]
        mp=s.get("mkt_p",0)*100
        fp=s.get("fair_p",s.get("p_up",0))*100
        pu=s.get("p_up",0)*100
        eg=s.get("edge",0)*100
        ql = {3:'V3+ votes',2:'V2 votes',1:'V1 vote'}.get(s.get('quality',0),'none')
        mkt_=s.get("mkt",0)
        ob_=s.get("ob",0)
        tk_=s.get("tk",0)
        rsi_=s.get("rsi_bear",0)
        lines.append(f"")
        lines.append(f"  -- Current Signal --")
        phase=s.get("phase","-")
        lines.append(f"  Strategy: {s.get('strategy_version','legacy')} | Phase: {phase}s")
        lines.append(f"  MktPrice: {mp:.0f}% | HistP: {fp:.0f}% | Edge: {eg:.1f}% | Quality: {ql}")
        if s.get("regime"):
            lines.append(f"  Regime: {s.get('regime')} | Strength: {s.get('regime_strength',0):.3f} | 3m: {s.get('regime_chg_3m',0):+.3f}% | 5m: {s.get('regime_chg_5m',0):+.3f}%")
        if s.get("active_signals"):
            sig_names = ",".join(f"{x.get('name')}:{x.get('dir')}" for x in s.get("active_signals",[]))
            lines.append(f"  Votes: UP {s.get('up_votes',0)} / DOWN {s.get('down_votes',0)} | Signals: {sig_names}")
        if s.get("no_trade_reason"):
            lines.append(f"  NoTrade: {s.get('no_trade_reason')}")
        lines.append(f"  Sig: MKT:{mkt_:.0f} OB:{ob_:.0f} TK:{tk_:.0f} RSI:{rsi_:.0f}")

    lines.append(f"")
    lines.append(sep)

    for report_path in report_paths:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text("\n".join(lines), encoding="utf-8")

async def run_guarded(name, factory):
    while st.running:
        try:
            await factory()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[WATCHDOG] {name} crashed: {e}; restarting in 5s")
            await asyncio.sleep(5)

async def main():
    acquire_lock()
    quiet_ws_noise(asyncio.get_running_loop())
    st.recovery_pos=load_open_research_positions()
    write_report()
    write_research_report()
    if ENABLE_V74:
        write_v74_report()
    if ENABLE_V75:
        write_v75_report()
    if st.recovery_pos:
        print(f"[RECOVERY] {len(st.recovery_pos)} open research trades restored")
    print("="*40+"\nBTC 5m Fixed Rule Research Bot v7.3 | v7.4/v7.5 archived\n"+"="*40)
    tasks=[
        asyncio.create_task(run_guarded("ws_loop", ws_loop)),
        asyncio.create_task(run_guarded("poll", poll)),
        asyncio.create_task(run_guarded("signals", signals)),
    ]
    try:
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        st.running=False
        await settle()
        t=len(st.stl)
        if t:
            w=sum(1 for x in st.stl if x.get("ok"))
            print(f"\n=== SUMMARY: {t} trades, {w}W/{t-w}L ({w/t*100:.1f}%), PnL ${sum(x['pnl'] for x in st.stl):+.2f} ===")
    finally:
        for task in tasks:
            task.cancel()

if __name__=="__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: pass
