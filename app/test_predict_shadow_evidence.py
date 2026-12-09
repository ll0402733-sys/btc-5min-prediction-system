import unittest,json,tempfile
from pathlib import Path
from unittest.mock import patch
from decimal import Decimal
import predict_shadow_evidence as evidence
import btc_strategy_selector as selector

class EvidenceTests(unittest.TestCase):
    def quote(self):return dict(status='QUOTED',predict_market_id=10,cell_id='ob:UP:120:0.40-0.54',regime='CHOP',direction='UP',signal_price=.50,quote_average_price='.5',quote_worst_price='.5',signed_max_price='.51',planned_shares='4',planned_spend_usdt='2',logged_at=selector.utc_now().isoformat())
    def market(self,result='UP'):return dict(status='RESOLVED',resolution=result,feeRateBps=200,startPrice=100,endPrice=101)
    def test_buy_share_fee_and_losing_cost(self):
        win=evidence.normalize(self.quote(),self.market());loss=evidence.normalize(self.quote(),self.market('DOWN'))
        self.assertEqual(Decimal(win['net_shares']),Decimal('3.92'))
        self.assertEqual(Decimal(win['estimated_net_pnl']),Decimal('1.92'))
        self.assertEqual(Decimal(loss['estimated_net_pnl']),Decimal('-2'))
    def test_zero_fee_valid_missing_fee_not_ranked(self):
        m=self.market();m['feeRateBps']=0
        self.assertEqual(Decimal(evidence.normalize(self.quote(),m)['net_shares']),Decimal('4'))
        del m['feeRateBps'];self.assertFalse(evidence.normalize(self.quote(),m)['settled'])
    def test_execution_ceiling_rejects_band_drift(self):
        q=self.quote();q['signed_max_price']='.55'
        self.assertFalse(evidence.normalize(q,self.market())['research_executable'])
    def test_predict_official_used_without_binance_join(self):
        q=evidence.normalize(self.quote(),self.market())
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'evidence.jsonl';p.write_text(json.dumps(q)+'\n',encoding='utf-8')
            result=selector.summarize_quote_shadow([],p)
        self.assertEqual(result[('CHOP',q['cell_id'])]['samples'],1)
        self.assertAlmostEqual(result[('CHOP',q['cell_id'])]['net_pnl'],1.92)
    def test_predict_unknown_resolution_cannot_settle(self):
        m=self.market();m['resolution']=None
        self.assertFalse(evidence.normalize(self.quote(),m)['settled'])
    def test_quote_time_is_preserved_after_settlement(self):
        q=self.quote();r=evidence.normalize(q,self.market())
        self.assertEqual(r['time'],q['logged_at'])
    def test_reversal_records_original_binance_result(self):
        q=self.quote();q.update(attempt_id='a',status='SETTLED',quote_price='.5',gross_shares='4',settlement_source='binance_resolved',result_direction='DOWN',net_pnl_usdt=-2,capture_time=q['logged_at'])
        r=evidence.normalize(q,self.market(),reversal=True)
        self.assertEqual(r['legacy_binance_result_direction'],'DOWN')
        self.assertEqual(r['result_direction'],'UP')
        self.assertEqual(r['settlement_source'],'predict_resolved')
    def test_reversal_correction_is_idempotent(self):
        import btc_price_reversal_shadow as r30
        q=self.quote();q.update(attempt_id='a',node='R30',status='SETTLED',quote_price='.5',gross_shares='4',settlement_source='binance_resolved',result_direction='DOWN',net_pnl_usdt=-2,capture_time=q['logged_at'])
        settled=evidence.normalize(q,self.market(),reversal=True);latest={'a':q}
        with patch.object(r30,'read_predict_evidence',return_value=[settled]),patch.object(r30,'load_latest_trajectory_observations',return_value={}),patch.object(r30,'final_path_fields',return_value={}),patch.object(r30,'append_json') as append:
            self.assertEqual(r30.apply_predict_settlements(latest),1)
            self.assertEqual(r30.apply_predict_settlements(latest),0)
            self.assertEqual(append.call_count,1)
            self.assertEqual(latest['a']['legacy_binance_result_direction'],'DOWN')
if __name__=='__main__':unittest.main()
