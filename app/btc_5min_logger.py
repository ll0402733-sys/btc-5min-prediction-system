#!/usr/bin/env python3
"""BTC 5min Data Logger v3.3 - synchronized phase snapshots and settlements."""

import asyncio, csv, json, time, hashlib, hmac, os, sys, re, msvcrt
from urllib.parse import urlencode
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from pathlib import Path
from collections import deque
import websockets, requests as sync_requests
from btc_exchange_clock import exchange_clock_status, exchange_time
from btc_paths import CREDENTIALS_FILE, CONTROL_LOGS_DIR, DATA_DIR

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
WS="wss://stream.binance.com:443/stream?streams=btcusdt@depth20@100ms/btcusdt@aggTrade/btcusdt@kline_1m"
PROXY=os.environ.get("BTC_BINANCE_PROXY", "")
LOG=DATA_DIR / "btc_5min_data.csv"
SNAP_LOG=DATA_DIR / "btc_5min_snapshots.csv"
LOCK_FILE=DATA_DIR / "btc_5min_logger.lock"
PUBLIC_FEED_STATE=CONTROL_LOGS_DIR / "btc_spot_prediction_feed.json"
SNAPSHOT_PHASES=(30,60,120)

running=True; bids={}; asks={}; events=deque(); closes=deque(maxlen=5); mids=deque(maxlen=6); big_trades=0; last_ts=time.time()
last_ws=0.0        # last websocket message time; stale feed => skip rows instead of logging garbage
last_depth=0.0; depth_sequence=None; last_trade=0.0; trade_sequence=None; last_trade_price=None
MAX_DEPTH_AGE_SEC=10; MAX_TRADE_AGE_SEC=20; MAX_MID_TRADE_DIVERGENCE_BPS=10
_last_err=("",0.0)  # (message, ts) for deduplicating repeated error prints
written_snapshots=set()
written_settles=set()
LOCK_HANDLE=None
current_market_public=None

def atomic_json(path, value):
    """Publish a secret-free local state without exposing partial JSON reads."""
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temp.write_text(json.dumps(value,ensure_ascii=True,separators=(",",":")),encoding="utf-8")
    last_error=None
    for delay in (0,0.01,0.05,0.15):
        if delay:
            time.sleep(delay)
        try:
            os.replace(temp,path)
            return
        except PermissionError as exc:
            # Windows readers can briefly deny replacement even though they
            # only opened the old state for reading. Keep the same complete
            # temp file and retry; never fall back to an in-place partial write.
            last_error=exc
    raise last_error

def best_bid_ask():
    if not bids or not asks:
        return None,None
    return max(float(p) for p in bids),min(float(p) for p in asks)

def public_feed_snapshot(now=None):
    """Return the local hand-off consumed by read-only timing experiments."""
    now=time.time() if now is None else now
    clock=exchange_clock_status(now)
    captured_epoch=(
        now+float(clock["offset_ms"])/1000
        if clock.get("synced") is True else now
    )
    best_bid,best_ask=best_bid_ask()
    mid=(best_bid+best_ask)/2 if best_bid is not None and best_ask is not None else None
    healthy,reason=price_feed_health(now)
    if clock.get("synced") is not True:
        healthy=False
        reason=f"exchange_clock_{clock.get('reason','unknown')}"
    market=dict(current_market_public) if isinstance(current_market_public,dict) else None
    return {
        "schema_version":"btc_spot_prediction_feed_v1",
        "captured_at":datetime.fromtimestamp(captured_epoch,timezone.utc).isoformat(),
        "captured_at_epoch_ms":round(captured_epoch*1000),
        "symbol":"BTCUSDT",
        "source":"binance_spot_depth20_100ms",
        "best_bid":best_bid,
        "best_ask":best_ask,
        "spot_mid":mid,
        "spread_pct":calc_spread(),
        "depth_received_at_epoch_ms":round(last_depth*1000) if last_depth else None,
        "trade_received_at_epoch_ms":round(last_trade*1000) if last_trade else None,
        "depth_age_ms":round((now-last_depth)*1000,1) if last_depth else None,
        "trade_age_ms":round((now-last_trade)*1000,1) if last_trade else None,
        "healthy":healthy,
        "health_reason":reason,
        "exchange_clock":clock,
        "market":market,
    }

async def publish_public_feed_loop():
    while running:
        try:
            atomic_json(PUBLIC_FEED_STATE,public_feed_snapshot())
        except OSError as exc:
            global _last_err
            msg=f"public feed write {type(exc).__name__}: {exc}"
            if msg!=_last_err[0] or time.time()-_last_err[1]>60:
                print(f"[ERR] {msg}")
                _last_err=(msg,time.time())
        await asyncio.sleep(0.5)

def acquire_lock():
    global LOCK_HANDLE
    LOCK_HANDLE=open(LOCK_FILE,"a+b")
    LOCK_HANDLE.seek(0)
    try:
        msvcrt.locking(LOCK_HANDLE.fileno(),msvcrt.LK_NBLCK,1)
    except OSError:
        print("[FATAL] Another btc_5min_logger.py instance is already running")
        sys.exit(1)

def sign(p):
    return hmac.new(SECRET_KEY.encode(),urlencode(p).encode(),hashlib.sha256).hexdigest()
async def get(ep,p=None):
    # Retry with backoff: transient SSL/proxy drops caused whole windows to be missed.
    base=p or{}
    for attempt,delay in enumerate((0,2,5)):
        if delay: await asyncio.sleep(delay)
        q=dict(base);q["timestamp"]=int(time.time()*1000);q["recvWindow"]=5000
        q=dict(sorted(q.items()));q["signature"]=sign(q)
        try:
            r=await asyncio.to_thread(lambda: sync_requests.get(f"{BASE}{ep}",params=q,headers={"X-MBX-APIKEY":API_KEY},proxies={"http":PROXY,"https":PROXY},timeout=15))
            if r.status_code==200: return r.json()
            try: payload=r.json()
            except ValueError: payload={}
            message=payload.get("msg","request failed") if isinstance(payload,dict) else "request failed"
            error=RuntimeError(f"Binance HTTP {r.status_code}: {message}")
            if attempt==2: raise error
        except Exception:
            if attempt==2: raise
    return None

def as_float(v, default=None):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

def market_start_ts(title):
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

def load_written_state():
    """Recover phase/settlement keys so a supervisor restart cannot duplicate rows."""
    prev="-"
    if not SNAP_LOG.exists():
        return prev
    try:
        with open(SNAP_LOG,"r",encoding="utf-8-sig",newline="") as f:
            for row in csv.DictReader(f):
                window=row.get("window","")
                phase=row.get("phase","")
                if not window or not phase:
                    continue
                if phase=="SETTLE":
                    written_settles.add(window)
                    if row.get("result_direction") in ("UP","DOWN"):
                        prev=row["result_direction"]
                else:
                    written_snapshots.add((window,str(phase)))
    except (OSError, csv.Error):
        pass
    return prev

def rsi_5():
    if len(closes)<5: return ""
    c=list(closes);g=sum(max(0,c[i]-c[i-1]) for i in range(1,len(c)));l=sum(max(0,c[i-1]-c[i]) for i in range(1,len(c)))
    if g+l==0: return ""
    return round(100-100/(1+g/max(l,0.0001)),1)

def mid_price():
    if not bids or not asks: return None
    return (min(float(p) for p in asks) + max(float(p) for p in bids)) / 2

def price_feed_health(now=None):
    now=time.time() if now is None else now
    mid=mid_price()
    if mid is None:
        return False,"missing_depth"
    if not last_depth or now-last_depth>MAX_DEPTH_AGE_SEC:
        return False,"stale_depth"
    if not last_trade or now-last_trade>MAX_TRADE_AGE_SEC:
        return False,"stale_trade"
    if last_trade_price and abs(mid-last_trade_price)/last_trade_price*10000>MAX_MID_TRADE_DIVERGENCE_BPS:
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

def regime_label(current_mid=None):
    pts = list(closes)
    if current_mid:
        pts.append(current_mid)
    if len(pts) < 3:
        return ("UNKNOWN",0,0,0,"not_enough_price_history",0,0)
    chg_3m = (pts[-1] - pts[-3]) / pts[-3] * 100 if pts[-3] else 0
    base_5m = pts[0] if len(pts) < 6 else pts[-6]
    chg_5m = (pts[-1] - base_5m) / base_5m * 100 if base_5m else 0
    steps = [pts[i] - pts[i-1] for i in range(1, len(pts))]
    up_steps = sum(1 for x in steps[-5:] if x > 0)
    down_steps = sum(1 for x in steps[-5:] if x < 0)
    score = chg_5m * 0.7 + chg_3m * 0.3
    if score > 0.03 and up_steps >= down_steps:
        return ("UP_TREND",round(abs(score),4),round(chg_3m,4),round(chg_5m,4),"positive_3m_5m_momentum",up_steps,down_steps)
    if score < -0.03 and down_steps >= up_steps:
        return ("DOWN_TREND",round(abs(score),4),round(chg_3m,4),round(chg_5m,4),"negative_3m_5m_momentum",up_steps,down_steps)
    if abs(score) < 0.015:
        return ("CHOP",round(abs(score),4),round(chg_3m,4),round(chg_5m,4),"flat_momentum",up_steps,down_steps)
    return ("UNCERTAIN",round(abs(score),4),round(chg_3m,4),round(chg_5m,4),"mixed_momentum",up_steps,down_steps)

def ob_imbalance():
    if not bids or not asks: return 0
    tb=sum(float(p)*float(q) for p,q in sorted(bids.items(),key=lambda x:-float(x[0]))[:10])
    ta=sum(float(p)*float(q) for p,q in sorted(asks.items(),key=lambda x:float(x[0]))[:10])
    return round((tb-ta)/(tb+ta)*100,1) if tb+ta else 0

def calc_spread():
    if not bids or not asks: return ""
    best_bid=max(float(p) for p in bids); best_ask=min(float(p) for p in asks)
    mid=(best_bid+best_ask)/2
    return round((best_ask-best_bid)/mid*100,4)

LEGACY_HEADER = [
    "ts","window","btc_start","btc_end","direction","chg_pct",
    "mkt_up_price","mkt_down_price","mkt_volume",
    "rsi_5",
    "taker_buy_30s","taker_sell_30s",
    "taker_buy_5m","taker_sell_5m","taker_delta_5m",
    "big_trades_5m",
    "bid_ask_spread","orderbook_imbalance",
    "regime","regime_strength","regime_chg_3m","regime_chg_5m",
    "regime_reason","regime_up_steps","regime_down_steps",
    "prev_dir",
]

SNAP_HEADER = [
    "ts","window","phase","elapsed_sec",
    "btc_start","btc_now","result_direction","chg_pct",
    "mkt_up_price","mkt_down_price","mkt_volume",
    "rsi_5",
    "taker_buy_30s","taker_sell_30s",
    "taker_buy_5m","taker_sell_5m","taker_delta_5m",
    "big_trades_5m",
    "bid_ask_spread","orderbook_imbalance",
    "regime","regime_strength","regime_chg_3m","regime_chg_5m",
    "regime_reason","regime_up_steps","regime_down_steps",
    "prev_dir",
]

def ensure_csv(path, header):
    if not path.exists():
        with open(path,"w",encoding="utf-8",newline="") as f:
            csv.writer(f).writerow(header)

def collect_metrics(start_p, prev_dir):
    # Stale websocket feed => OB/taker/mid are garbage; skip the row entirely.
    if last_ws and time.time()-last_ws>30:
        print(f"[STALE] ws feed silent for {time.time()-last_ws:.0f}s; skipping row")
        return None
    healthy,reason=price_feed_health()
    if not healthy:
        print(f"[STALE] price feed unhealthy ({reason}); skipping row")
        return None
    mid=mid_price()
    start_num=as_float(start_p)
    if mid is None or start_num is None:
        return None
    now=time.time()
    while events and events[0][0] < now-310:
        events.popleft()
    tbuy30=sum(q for t,m,q in events if t>now-30 and not m)
    tsell30=sum(q for t,m,q in events if t>now-30 and m)
    tbuy5m=sum(q for t,m,q in events if t>now-310 and not m)
    tsell5m=sum(q for t,m,q in events if t>now-310 and m)
    delta5m=round(tbuy5m-tsell5m,4)
    bt5m=sum(1 for t,m,q in events if t>now-310 and q>=0.5)
    direction="UP" if mid>start_num else "DOWN"
    chg=round((mid-start_num)/start_num*100,3)
    rg,rg_strength,rg_chg_3m,rg_chg_5m,rg_reason,rg_up_steps,rg_down_steps=regime_label(mid)
    return {
        "mid":round(mid,2),
        "direction":direction,
        "chg":chg,
        "rsi":rsi_5(),
        "tbuy30":round(tbuy30,4),
        "tsell30":round(tsell30,4),
        "tbuy5m":round(tbuy5m,4),
        "tsell5m":round(tsell5m,4),
        "delta5m":delta5m,
        "bt5m":bt5m,
        "spread":calc_spread(),
        "ob":ob_imbalance(),
        "regime":rg,
        "regime_strength":rg_strength,
        "regime_chg_3m":rg_chg_3m,
        "regime_chg_5m":rg_chg_5m,
        "regime_reason":rg_reason,
        "regime_up_steps":rg_up_steps,
        "regime_down_steps":rg_down_steps,
        "prev_dir":prev_dir,
    }

def write_snapshot(market, phase, prev_dir):
    key=(market["title"][:60],str(phase))
    if key in written_snapshots:
        return True
    m=collect_metrics(market["start_p"], prev_dir)
    if not m:
        return False
    record_now=exchange_time() or time.time()
    elapsed=round(record_now-market["seen_at"],1)
    vals=[
        datetime.fromtimestamp(record_now,timezone.utc).isoformat(),market["title"][:60],phase,elapsed,
        market["start_p"],m["mid"],"",m["chg"],
        market.get("up_price",""),market.get("down_price",""),market.get("market_volume",""),
        m["rsi"],
        m["tbuy30"],m["tsell30"],
        m["tbuy5m"],m["tsell5m"],m["delta5m"],
        m["bt5m"],
        m["spread"],m["ob"],
        m["regime"],m["regime_strength"],m["regime_chg_3m"],m["regime_chg_5m"],
        m["regime_reason"],m["regime_up_steps"],m["regime_down_steps"],
        m["prev_dir"],
    ]
    with open(SNAP_LOG,"a",encoding="utf-8",newline="") as f:
        csv.writer(f).writerow(vals)
    written_snapshots.add(key)
    print(f"[SNAP {phase}s] {market['title'][:32]}... BTC {m['mid']} RSI:{m['rsi']} OB:{m['ob']} TK:{m['delta5m']}")
    return True

def settle_market(market, prev_dir):
    window_key=market["title"][:60]
    if window_key in written_settles:
        return prev_dir
    m=collect_metrics(market["start_p"], prev_dir)
    if not m:
        return prev_dir
    record_now=exchange_time() or time.time()
    elapsed=round(record_now-market["seen_at"],1)
    legacy_vals=[
        datetime.fromtimestamp(record_now,timezone.utc).isoformat(),market["title"][:60],
        market["start_p"],m["mid"],m["direction"],m["chg"],
        market.get("up_price",""),market.get("down_price",""),market.get("market_volume",""),
        m["rsi"],
        m["tbuy30"],m["tsell30"],
        m["tbuy5m"],m["tsell5m"],m["delta5m"],
        m["bt5m"],
        m["spread"],m["ob"],
        m["regime"],m["regime_strength"],m["regime_chg_3m"],m["regime_chg_5m"],
        m["regime_reason"],m["regime_up_steps"],m["regime_down_steps"],
        prev_dir,
    ]
    snap_vals=[
        datetime.fromtimestamp(record_now,timezone.utc).isoformat(),market["title"][:60],"SETTLE",elapsed,
        market["start_p"],m["mid"],m["direction"],m["chg"],
        market.get("up_price",""),market.get("down_price",""),market.get("market_volume",""),
        m["rsi"],
        m["tbuy30"],m["tsell30"],
        m["tbuy5m"],m["tsell5m"],m["delta5m"],
        m["bt5m"],
        m["spread"],m["ob"],
        m["regime"],m["regime_strength"],m["regime_chg_3m"],m["regime_chg_5m"],
        m["regime_reason"],m["regime_up_steps"],m["regime_down_steps"],
        prev_dir,
    ]
    with open(LOG,"a",encoding="utf-8",newline="") as f:
        csv.writer(f).writerow(legacy_vals)
    with open(SNAP_LOG,"a",encoding="utf-8",newline="") as f:
        csv.writer(f).writerow(snap_vals)
    written_settles.add(window_key)
    print(f"[SETTLE] {market['title'][:35]}... {m['direction']} {m['chg']:+.3f}% RSI:{m['rsi']} Delta:{m['delta5m']} Big:{m['bt5m']}")
    return m["direction"]

async def handle(raw):
    global big_trades, last_ts, last_ws, last_depth, depth_sequence, last_trade, trade_sequence
    global last_trade_price
    now=time.time()
    last_ws=now
    try: d=json.loads(raw)
    except: return
    m=d.get("data",d)
    if isinstance(m,str): m=json.loads(m)
    if "bids" in m and "asks" in m:
        global bids, asks
        bids={b[0]:b[1] for b in m["bids"][:20]}; asks={a[0]:a[1] for a in m["asks"][:20]}
        mid=mid_price()
        if mid is not None:
            sequence=m.get("lastUpdateId",m.get("u"))
            if stream_sequence_advanced(depth_sequence,sequence):
                last_depth=now
                depth_sequence=sequence
    elif m.get("e")=="aggTrade":
        sequence=m.get("a",m.get("t"))
        if stream_sequence_advanced(trade_sequence,sequence):
            qty=float(m.get("q",0))
            last_trade=now
            trade_sequence=sequence
            last_trade_price=float(m.get("p",0))
            events.append((now,m.get("m",False),qty))
            if qty>=0.5: big_trades+=1
    elif "k" in m:
        kk=m.get("k",m)
        if kk.get("x",False): closes.append(float(kk.get("c",0)))

async def ws_loop():
    global running, bids, asks, last_depth, depth_sequence, last_trade, trade_sequence, last_trade_price
    while running:
        try:
            async with websockets.connect(WS, proxy=PROXY or None, ping_interval=20, ping_timeout=20, close_timeout=5) as w:
                while running:
                    msg=await asyncio.wait_for(w.recv(), timeout=35)
                    await handle(msg)
        except Exception as e:
            print(f"[WS] disconnected ({type(e).__name__}: {e}); reconnecting in 3s")
            bids={}; asks={}; last_depth=0.0; depth_sequence=None
            last_trade=0.0; trade_sequence=None; last_trade_price=None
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

async def main():
    global running, current_market_public
    acquire_lock()
    quiet_ws_noise(asyncio.get_running_loop())
    print("BTC Data Logger v3.3 started ->", LOG)
    print("Snapshot log ->", SNAP_LOG)

    ensure_csv(LOG, LEGACY_HEADER)
    ensure_csv(SNAP_LOG, SNAP_HEADER)

    ws_task = asyncio.create_task(ws_loop())
    public_feed_task = asyncio.create_task(publish_public_feed_loop())
    await asyncio.sleep(3)

    current_market=None; prev_dir=load_written_state()

    while running:
        try:
            lst=await get("/sapi/v1/w3w/wallet/prediction/market/list",{"l1Category":"crypto"})
            tid=None; market_volume=""; topic={}
            if isinstance(lst,dict):
                for mt in lst.get("marketTopics",[]):
                    if "btc" in mt.get("title","").lower() and "5m" in mt.get("title","").lower():
                        topic=mt
                        tid=mt["marketTopicId"]; market_volume=mt.get("tradeVolume",""); break
            if tid:
                d=await get("/sapi/v1/w3w/wallet/prediction/market/detail",{"marketTopicId":tid})
                if isinstance(d,dict):
                    start_p=d.get("variantData",{}).get("startPrice","")
                    title=d.get("question","") or d.get("title","")
                    up_price=""; down_price=""
                    markets=list(d.get("markets",[]))+[m2 for tl in d.get("timeline",[]) for m2 in tl.get("markets",[])]
                    open_market=next((m for m in markets if m.get("tradingStatus")=="OPEN"),None)
                    if open_market:
                        os_=open_market.get("outcomes",[])
                        up_price=next((o.get("price") for o in os_ if o.get("name")=="Up"),"")
                        down_price=next((o.get("price") for o in os_ if o.get("name")=="Down"),"")

                    if title and start_p:
                        variant=d.get("variantData",{}) or topic.get("variantData",{}) or {}
                        start_at_ms=d.get("startDate") or topic.get("startDate")
                        end_at_ms=d.get("endDate") or topic.get("endDate")
                        try: start_epoch=float(start_at_ms)/1000
                        except (TypeError,ValueError): start_epoch=market_start_ts(title) or time.time()
                        if current_market is None or title != current_market["title"]:
                            if current_market:
                                prev_dir=settle_market(current_market, prev_dir)
                            current_market={
                                "title":title,
                                "start_p":start_p,
                                "market_volume":market_volume,
                                "up_price":up_price,
                                "down_price":down_price,
                                "seen_at":start_epoch,
                                "snapshots":set(),
                            }
                            print(f"[NEWLOG] {title[:45]} start={start_p} UP={up_price} DOWN={down_price}")
                        else:
                            current_market["start_p"]=start_p
                            current_market["market_volume"]=market_volume
                            current_market["up_price"]=up_price
                            current_market["down_price"]=down_price

                        current_market_public={
                            "market_topic_id":tid,
                            "market_id":open_market.get("marketId") if open_market else None,
                            "title":title,
                            "start_at_epoch_ms":start_at_ms,
                            "end_at_epoch_ms":end_at_ms,
                            "start_price":start_p,
                            "price_feed_provider":variant.get("priceFeedProvider"),
                            "price_feed_symbol":variant.get("priceFeedSymbol"),
                            "up_display_price":up_price,
                            "down_display_price":down_price,
                            "trading_status":open_market.get("tradingStatus") if open_market else None,
                            "market_refreshed_at_epoch_ms":round(time.time()*1000),
                        }

                        phase_now=exchange_time(require_sync=True)
                        if phase_now is None:
                            await asyncio.sleep(1)
                            continue
                        elapsed=phase_now-current_market["seen_at"]
                        for phase in SNAPSHOT_PHASES:
                            # Do not backfill missed phases after a late start/restart.
                            if phase <= elapsed < phase+25 and phase not in current_market["snapshots"]:
                                if write_snapshot(current_market, phase, prev_dir):
                                    current_market["snapshots"].add(phase)
        except Exception as e:
            # Deduplicate repeated identical errors (SSL outage bursts used to spam the log).
            global _last_err
            msg=f"{type(e).__name__}: {e}"
            if msg!=_last_err[0] or time.time()-_last_err[1]>60:
                print(f"[ERR] {msg}")
                _last_err=(msg,time.time())

        await asyncio.sleep(10)

    ws_task.cancel()
    public_feed_task.cancel()

if __name__=="__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: pass
