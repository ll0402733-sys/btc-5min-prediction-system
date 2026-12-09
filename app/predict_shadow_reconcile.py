"""Persist official Predict shadow results; API-key-only reads, no submissions."""
from __future__ import annotations
import argparse,json,os,time,msvcrt
from pathlib import Path
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from contextlib import ExitStack
from btc_paths import CONTROL_LOGS_DIR as LOGS,REPORTS_DIR
from predict_execution import PredictReadOnlyClient,unwrap_data
from predict_shadow_evidence import read_rows,identity,normalize,stamp,summarize

REGULAR=LOGS/'predict_quote_shadow.jsonl'
REVERSAL=LOGS/'price_reversal_predict_shadow.jsonl'
EVIDENCE=LOGS/'predict_quote_evidence.jsonl'
R30_EVIDENCE=LOGS/'predict_r30_evidence.jsonl'
STATE=LOGS/'predict_shadow_reconcile_state.json'
CACHE=REPORTS_DIR/'predict_shadow_official_cache.json'
LOCK=LOGS/'predict_shadow_reconcile.lock'
IO_RETRY_DELAYS=(0,.02,.05,.1,.2,.4,.8)
IO_HEALTH=dict(schema='shadow_reconcile_io_v1',permission_retries=0,permission_failures=0,last_permission_error=None)

def io_error(exc):
    return dict(error_type=type(exc).__name__,operation=getattr(exc,'shadow_io_operation',None),
                file=Path(exc.filename).name if getattr(exc,'filename',None) else getattr(exc,'shadow_io_file',None),
                target=Path(exc.filename2).name if getattr(exc,'filename2',None) else None,
                errno=getattr(exc,'errno',None),winerror=getattr(exc,'winerror',None))

def retry_permission(operation,path,action):
    for attempt,delay in enumerate(IO_RETRY_DELAYS):
        if delay:time.sleep(delay)
        try:return action()
        except OSError as exc:
            exc.shadow_io_operation=operation
            exc.shadow_io_file=path.name
            if not isinstance(exc,PermissionError):raise
            IO_HEALTH['last_permission_error']=dict(io_error(exc),at=datetime.now(timezone.utc).isoformat())
            if attempt==len(IO_RETRY_DELAYS)-1:
                IO_HEALTH['permission_failures']+=1
                raise
            IO_HEALTH['permission_retries']+=1

def atomic(path,value,text=False):
    tmp=path.with_name('.'+path.name+'.'+str(os.getpid())+'.tmp')
    payload=value if text else json.dumps(value,ensure_ascii=False)
    retry_permission('write_temp',tmp,lambda:tmp.write_text(payload,encoding='utf-8'))
    retry_permission('replace',path,lambda:os.replace(tmp,path))

def load(path):
    try:return json.loads(retry_permission('read_cache',path,lambda:path.read_text(encoding='utf-8-sig')))
    except (FileNotFoundError,ValueError):return {}

def record_failure(exc):
    failure=dict(updated_at=datetime.now(timezone.utc).isoformat(),mode='ERROR',**io_error(exc),io_health=dict(IO_HEALTH))
    print('[SHADOW RESULTS ERROR] '+json.dumps(failure),flush=True)
    try:atomic(STATE,failure)
    except OSError as state_error:
        # A busy status file must not terminate the settlement worker either.
        print('[SHADOW RESULTS STATE ERROR] '+json.dumps(io_error(state_error)),flush=True)

def cycle(max_markets=80):
    regular_bytes=REGULAR.stat().st_size;reversal_bytes=REVERSAL.stat().st_size
    regular={}
    for r in retry_permission('read_source',REGULAR,lambda:read_rows(REGULAR)):regular.setdefault(identity(r),r)
    reversal={r['attempt_id']:r for r in retry_permission('read_source',REVERSAL,lambda:read_rows(REVERSAL)) if r.get('attempt_id') and r.get('node')=='R30' and r.get('predict_market_id')}
    now=time.time();cache=load(CACHE)
    needed={str(r['predict_market_id']):stamp(r.get('logged_at') or r.get('capture_time')) for r in [*regular.values(),*reversal.values()] if r.get('predict_market_id')}
    missing=[mid for mid in needed if cache.get(mid,{}).get('status')!='RESOLVED' or cache[mid].get('feeRateBps') is None]
    missing=[mid for mid in missing if cache.get(mid,{}).get('retry_at',0)<=now]
    missing.sort(key=lambda mid:(cache.get(mid,{}).get('last_attempt',0),-needed[mid]))
    with ExitStack() as stack:
        clients=[]
        for _ in range(2):
            client=PredictReadOnlyClient()
            stack.callback(client.session.close)
            clients.append(client)
        def fetch(item):
            index,mid=item;time.sleep(.25)
            try:
                m=unwrap_data(clients[index%2]._get('/v1/markets/'+mid));v=m.get('variantData') or {}
                result=(m.get('resolution') or {}).get('name')
                if not result and m.get('status')=='RESOLVED' and v.get('startPrice') is not None and v.get('startPrice')==v.get('endPrice'):result='FLAT'
                return mid,dict(status=m.get('status'),resolution=result,feeRateBps=m.get('feeRateBps'),startPrice=v.get('startPrice'),endPrice=v.get('endPrice'),fetched_at=datetime.now(timezone.utc).isoformat(),last_attempt=time.time(),retry_at=time.time()+30)
            except Exception as exc:
                response=getattr(getattr(exc,'__cause__',None),'response',None)
                status=response.status_code if response is not None else None
                return mid,dict(error_type=type(exc).__name__,http_status=status,last_attempt=time.time(),retry_at=time.time()+(300 if status==429 else 120))
        # Each thread owns one Session; submit two at a time to avoid sharing clients.
        with ThreadPoolExecutor(max_workers=2) as pool:
            batch=missing[:max_markets]
            for i in range(0,len(batch),2):
                for mid,result in pool.map(fetch,list(enumerate(batch[i:i+2]))):cache[mid]=result
                if i%100==0:print(f'[SHADOW RESULTS] fetched={min(i+2,len(batch))}/{len(batch)}',flush=True)
    atomic(CACHE,cache)
    normal=[normalize(r,cache.get(str(r.get('predict_market_id')),{})) for r in regular.values()]
    reverse=[normalize(r,cache.get(str(r.get('predict_market_id')),{}),reversal=True) for r in reversal.values()]
    atomic(EVIDENCE,''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in normal),True)
    atomic(R30_EVIDENCE,''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in reverse),True)
    state=dict(updated_at=datetime.now(timezone.utc).isoformat(),mode='READ_ONLY',pid=os.getpid(),regular=summarize(normal),r30=summarize(reverse),remaining_official_markets=sum(cache.get(mid,{}).get('status')!='RESOLVED' for mid in needed),source_regular_bytes=regular_bytes,source_r30_bytes=reversal_bytes,io_health=dict(IO_HEALTH))
    atomic(STATE,state)
    atomic(REPORTS_DIR/'predict_shadow_settlement_report.txt','Predict影子官方结算与费用\n所有收益是假设全额成交；不是账户利润。\n'+json.dumps(state,ensure_ascii=False,indent=2)+'\n',True)
    print('[SHADOW RESULTS] '+json.dumps(state),flush=True)
    return state

def main():
    p=argparse.ArgumentParser();p.add_argument('--once',action='store_true');p.add_argument('--max-markets',type=int,default=80);p.add_argument('--interval',type=float,default=30);a=p.parse_args()
    with LOCK.open('a+b') as h:
        h.seek(0);h.write(b'1');h.flush();h.seek(0)
        try:msvcrt.locking(h.fileno(),msvcrt.LK_NBLCK,1)
        except OSError:raise SystemExit('another shadow reconciler is running')
        try:
            while True:
                try:cycle(a.max_markets)
                except Exception as e:
                    record_failure(e)
                    if a.once:raise
                if a.once:break
                time.sleep(a.interval)
        finally:h.seek(0);msvcrt.locking(h.fileno(),msvcrt.LK_UNLCK,1)
if __name__=='__main__':main()
