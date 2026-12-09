"""Pure-file Predict quote accounting. No wallet, network or order methods."""
from __future__ import annotations
import json, math, hashlib
from decimal import Decimal, InvalidOperation
from pathlib import Path
from datetime import datetime, timezone

PROTOCOL = 'predict_quote_evidence_v1'

def read_rows(path: Path):
    if not path.exists(): return []
    rows=[]
    with path.open(encoding='utf-8-sig') as handle:
        for line in handle:
            try: rows.append(json.loads(line))
            except json.JSONDecodeError: continue
    return rows

def identity(row, reversal=False):
    if reversal: return str(row.get('attempt_id',''))
    key=(row.get('predict_market_id') or row.get('title'),row.get('cell_id'),
         None if row.get('predict_market_id') else row.get('logged_at'))
    return hashlib.sha256(json.dumps(key).encode()).hexdigest()

def stamp(value):
    try:return datetime.fromisoformat(str(value).replace('Z','+00:00')).timestamp()
    except (ValueError,TypeError):return 0.0

def number(value):
    result=Decimal(str(value))
    if not result.is_finite():raise ValueError('non-finite amount')
    return result

def normalize(row, market, *, reversal=False):
    out=dict(row)
    out.update(evidence_id=identity(row,reversal),quote_protocol_version=PROTOCOL,
               time=row.get('capture_time') if reversal else row.get('logged_at'),
               live_signal_regime=row.get('market_regime') if reversal else row.get('regime'),
               settlement_status='PENDING',settled=False,accounting_model='predict_buy_share_fee_v1',
               full_fill_assumption=True,settlement_source=None)
    if row.get('status') not in {'QUOTED','SETTLED'}:return out
    try:
        price=number(row.get('quote_price') if reversal else row['quote_average_price'])
        shares=number(row.get('gross_shares') if reversal else row['planned_shares'])
        cost=number(row['planned_spend_usdt'])
        if not (0<price<1 and shares>0 and cost>0):raise ValueError('invalid quote')
        out.update(quote_price=str(price),stake=str(cost),amount_usdt=str(cost))
        if not reversal:
            lo,hi=map(Decimal,str(row['cell_id']).rsplit(':',1)[1].split('-'))
            signal=number(row['signal_price'])
            worst=number(row['quote_worst_price']); ceiling=number(row['signed_max_price'])
            fit=lo<=signal<=hi and lo<=price<=hi and worst<=hi and ceiling<=hi
            out.update(shadow_live_equivalent_executable=fit,research_executable=fit,
                       quote_matches_selected_band=lo<=price<=hi,
                       display_matches_selected_band=None,
                       price_drift=float(price-signal),signal_to_quote_drift=float(price-signal),
                       up_shadow_policy='up_positive_7d_regime_v1')
        fee=number(market.get('feeRateBps'))
        if not 0<=fee<=10000:raise ValueError('invalid fee rate')
        fee_shares=fee/10000*min(price,1-price)*shares/price
        net=shares-fee_shares
        if net<=0:raise ValueError('fee consumes shares')
        out.update(fee_rate_bps=str(fee),estimated_fee_shares=str(fee_shares),
                   net_shares=str(net),effective_price_including_fee=str(cost/net))
        result=str(market.get('resolution') or '').upper()
        if market.get('status')!='RESOLVED' or result not in {'UP','DOWN','FLAT'}:return out
        payout=net if result==row.get('direction') else net/2 if result=='FLAT' else Decimal(0)
        out.update(settled=True,settlement_status='SETTLED',settlement_source='predict_resolved',
                   result_direction=result,won=result==row.get('direction'),
                   estimated_net_pnl=str(payout-cost),net_pnl_usdt=str(payout-cost),
                   official_start_price=market.get('startPrice'),official_settlement_price=market.get('endPrice'),
                   settlement_fetched_at=market.get('fetched_at'),gross_shares=str(shares))
        if reversal:
            if row.get('settlement_source')=='binance_resolved':
                out.update(legacy_binance_result_direction=row.get('result_direction'),
                           legacy_binance_net_pnl_usdt=row.get('net_pnl_usdt'))
            out.update(status='SETTLED',pnl_source='predict_official_result_and_estimated_full_fill',
                       settlement_observation_source='predict_market_api')
    except (KeyError,ValueError,TypeError,InvalidOperation):
        out.update(settlement_status='INVALID_OR_MISSING_ACCOUNTING',settled=False)
    return out

def summarize(rows):
    rows=list(rows); quoted=[r for r in rows if r.get('status') in {'QUOTED','SETTLED'}]
    settled=[r for r in quoted if r.get('settled') and r.get('settlement_source')=='predict_resolved']
    cost=sum(float(r['stake']) for r in settled);pnl=sum(float(r['estimated_net_pnl']) for r in settled)
    return dict(attempts=len(rows),quoted=len(quoted),settled=len(settled),pending=len(quoted)-len(settled),
                wins=sum(r['won'] for r in settled),losses=sum(not r['won'] for r in settled),
                cost=cost,net_pnl=pnl,roi=pnl/cost if cost else None)
