"""Production entry point using issuer daily compositions."""
import update_holdings as pipeline
from daily_sources import fetch_vanguard_daily, fetch_globalx_daily

pipeline.SCRIPT_REVISION = "2026-12-06-issuer-daily-endpoints-v1"
pipeline.FETCHERS["VGT"] = fetch_vanguard_daily
pipeline.FETCHERS["MLPX"] = fetch_globalx_daily

if __name__ == "__main__":
    raise SystemExit(pipeline.main())
