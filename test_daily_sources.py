import unittest
from datetime import datetime, timezone
from unittest.mock import patch
import daily_sources as d
import update_holdings as core


class DailySourceTests(unittest.TestCase):
    def basket(self):
        rows = [dict(assetType="EQUITY",ticker=f"S{i}",shrtName=f"Security {i}",
            shareQuantity=100,marketValue=1000,weighting=0.4) for i in range(250)]
        return dict(portId="0958",trdDate="12/07/2026 00:00:00",equityHldgCnt=250,holding=rows)

    def test_daily_basket_keeps_native_weights_and_effective_date(self):
        with patch.object(core,"utc_now",return_value=datetime(2026,12,6,tzinfo=timezone.utc)):
            result = d.parse_vanguard_daily(self.basket())
        self.assertEqual(result.source_date,"2026-12-07")
        self.assertEqual(result.frame.iloc[0]["weight"],0.4)
        self.assertEqual(result.frame.iloc[0]["shares"],100)

    def test_partial_basket_and_wrong_fund_rejected(self):
        for field,value in [("portId","0967"),("equityHldgCnt",251)]:
            payload=self.basket();payload[field]=value
            with patch.object(core,"utc_now",return_value=datetime(2026,12,6,tzinfo=timezone.utc)):
                with self.assertRaises(core.HoldingsError):d.parse_vanguard_daily(payload)

    def test_missing_effective_date_is_not_replaced_with_retrieval_date(self):
        payload=self.basket();del payload["trdDate"]
        with self.assertRaises(core.HoldingsError):d.parse_vanguard_daily(payload)

    def test_stale_and_far_future_dates_rejected(self):
        with patch.object(core,"utc_now",return_value=datetime(2026,12,6,tzinfo=timezone.utc)):
            for value in ["2026-10-28","2026-12-08","2027-01-01"]:
                with self.assertRaises(core.HoldingsError):core.validate_vanguard_source_date(value)

    def test_only_next_weekday_effective_date_allowed(self):
        with patch.object(core,"utc_now",return_value=datetime(2026,12,4,tzinfo=timezone.utc)):
            core.validate_vanguard_source_date("2026-12-07")
            with self.assertRaises(core.HoldingsError):core.validate_vanguard_source_date("2026-12-08")

    def test_globalx_link_discovery_uses_provider_date_not_machine_date(self):
        link="https://assets.globalxetfs.com/holdings/mlpx_full-holdings_20261204.csv"
        self.assertEqual(d.globalx_asset_link(f'<a href="{link}">Full holdings</a>'),
            "https://assets.globalxetfs.com/funds/holdings/mlpx_full-holdings_20261204.csv")
        with self.assertRaises(core.HoldingsError):d.globalx_asset_link('<a href="https://example.com/mlpx.csv">Holdings</a>')

    def test_globalx_csv_requires_real_asof_date_and_correct_fund(self):
        for text in ['Global X MLP and Energy Infrastructure ETF\nTicker,Name\n',
                     'Other fund\nFund Holdings Data as of 12/04/2026']:
            with self.assertRaises(core.HoldingsError):d.parse_globalx_csv(text)

    def test_ishares_legal_footer_is_not_a_holding(self):
        from types import SimpleNamespace
        text=('Fund Holdings as of,"Dec 03, 2026"\n'
              'Ticker,Name,Weight (%),Market Value,Quantity,Exchange\n'
              'AAPL,Apple Inc,100,1000,5,NASDAQ\n'
              '"The content contained herein is owned or licensed by BlackRock and others.\nLegal notice."\n')
        with patch.object(core,"http_get",return_value=SimpleNamespace(text=text)):
            result=core.fetch_ishares(None,"ACWI",30)
        self.assertEqual(len(result.frame),1)
        self.assertEqual(result.source_date,"2026-12-03")
        self.assertEqual(result.frame.iloc[0]["weight"],100)

    def test_ishares_refresh_key_never_becomes_source_date(self):
        from types import SimpleNamespace
        text=('iShares MSCI ACWI ETF\nFund Holdings as of,"Dec 09, 2026"\n'
              'Ticker,Name,Weight (%),Market Value,Quantity,Exchange\n'
              'AAPL,Apple Inc,100,1000,5,NASDAQ\n')
        with patch.object(core,"time") as clock, patch.object(
            core,"http_get",return_value=SimpleNamespace(text=text)
        ) as get:
            clock.time_ns.side_effect=[101,102]
            for key in [101,102]:
                result=core.fetch_ishares(None,"ACWI",30)
                self.assertEqual(get.call_args.args[1],
                    core.ISHARES_ACWI_URL+f"?maintenance_refresh={key}")
                self.assertEqual(result.source_date,"2026-12-09")
                self.assertEqual(result.frame.iloc[0]["weight"],100)

    def test_ishares_missing_holdings_date_fails_even_with_other_dates(self):
        from types import SimpleNamespace
        for header in ['Inception Date,"Mar 26, 2008"',
                       'Fund Holdings as of,"unavailable"']:
            text=header+'\nTicker,Name,Weight (%),Market Value,Quantity,Exchange\nAAPL,Apple Inc,100,1000,5,NASDAQ\n'
            with patch.object(core,"http_get",return_value=SimpleNamespace(text=text)):
                with self.assertRaisesRegex(core.HoldingsError,"holdings date missing"):
                    core.fetch_ishares(None,"ACWI",30)


if __name__ == "__main__":unittest.main()
