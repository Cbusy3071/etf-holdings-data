"""Current issuer endpoints for daily VGT and MLPX compositions."""
from __future__ import annotations

import math
import re
from datetime import datetime
import pandas as pd
import update_holdings as core

VANGUARD_PROFILE = "https://investor.vanguard.com/irr/funds/profile/0958-AdditionalFundData"
VANGUARD_BASKETS = "https://investor.vanguard.com/api/investment-retail-webservice/gix-gemp-extrapi"
GLOBALX_DIRECTORY = "https://globalxetfs.com.br/en/funds/mlpx/"


def parse_vanguard_daily(payload):
    if not isinstance(payload, dict) or payload.get("portId") != "0958":
        raise core.HoldingsError("VGT: daily basket fund identity mismatch")
    try:
        source_date = datetime.strptime(payload["trdDate"], "%m/%d/%Y %H:%M:%S").date().isoformat()
    except (KeyError, TypeError, ValueError) as exc:
        raise core.HoldingsError("VGT: daily basket effective date missing/invalid") from exc
    core.validate_vanguard_source_date(source_date)
    rows = payload.get("holding")
    if not isinstance(rows, list) or not rows:
        raise core.HoldingsError("VGT: empty daily basket")
    equity = [r for r in rows if isinstance(r, dict) and r.get("assetType") == "EQUITY"]
    if len(equity) != payload.get("equityHldgCnt"):
        raise core.HoldingsError("VGT: daily basket equity count mismatch")
    required = {"ticker", "shrtName", "shareQuantity", "marketValue", "weighting"}
    if any(not required.issubset(row) for row in equity):
        raise core.HoldingsError("VGT: incomplete daily basket records")
    frame = core.standardise(pd.DataFrame(equity), ticker="ticker", name="shrtName",
        weight="weighting", shares="shareQuantity", mval="marketValue", isin="isin", sedol="sedol")
    for col in ("weight", "shares", "market_value"):
        values = pd.to_numeric(frame[col], errors="coerce")
        if values.isna().any() or not values.map(math.isfinite).all() or values.lt(0).any():
            raise core.HoldingsError(f"VGT: invalid daily basket {col}")
    frame = core.drop_nonsecurity_rows(frame)
    core.validate_live_frame("VGT", frame, None)
    return core.FetchResult(frame, source_date, "vanguard_daily_pcf_provider_weight")


def fetch_vanguard_daily(session, etf, timeout):
    if etf.upper() != "VGT":
        raise core.HoldingsError("Daily Vanguard source supports VGT only")
    response = core.http_get(session, VANGUARD_PROFILE, timeout)
    metadata = response.json().get("holdingDetails", {}).get("portfolioCompositionFile", {})
    basket, usage = metadata.get("basketId"), metadata.get("usageCode")
    if not all(isinstance(x, str) and re.fullmatch(r"[A-Za-z0-9]+", x) for x in (basket, usage)):
        raise core.HoldingsError("VGT: daily basket metadata missing/invalid")
    # Metadata's asOfDate belongs to MONTHLY holdings. Only the daily basket's
    # own trdDate may date this composition.
    response = core.http_get(session, f"{VANGUARD_BASKETS}/{basket}/{usage}/holdings", timeout)
    return parse_vanguard_daily(response.json())


def globalx_asset_link(page):
    # Discover the dated US fund asset on Global X's own regional site.
    links = re.findall(r'https://assets\.globalxetfs\.com/(?:funds/)?holdings/mlpx_full-holdings_\d{8}\.csv', page)
    if len(set(links)) != 1:
        raise core.HoldingsError("MLPX: missing/ambiguous dated issuer holdings link")
    link = links[0]
    # Regional HTML omits /funds; current issuer assets use /funds/holdings.
    return link.replace(".com/holdings/", ".com/funds/holdings/", 1)


def parse_globalx_csv(text):
    match = re.search(r"Fund Holdings Data as of (\d{2}/\d{2}/\d{4})", text[:1000])
    if not match:
        raise core.HoldingsError("MLPX: issuer CSV as-of date missing")
    if not re.search(r"Global X MLP (?:and|&) Energy Infrastructure ETF", text[:200]):
        raise core.HoldingsError("MLPX: issuer CSV fund identity mismatch")
    source_date = datetime.strptime(match[1], "%m/%d/%Y").date()
    if source_date > core.utc_now().date():
        raise core.HoldingsError("MLPX: future issuer CSV date")
    parsed = core.sniff_csv(text, ["ticker", "name"])
    frame = core.standardise(parsed, ticker=core.pick_col(parsed,["ticker"]),
        name=core.pick_col(parsed,["name"]), weight=core.pick_col(parsed,["% of net assets"]),
        shares=core.pick_col(parsed,["shares held"]), mval=core.pick_col(parsed,["market value"]),
        sedol=core.pick_col(parsed,["sedol"]))
    frame, precision = core.recompute_weights(frame, require_all_market_values=False)
    frame = core.drop_nonsecurity_rows(frame)
    core.validate_live_frame("MLPX", frame, None)
    return core.FetchResult(frame, source_date.isoformat(), f"globalx_issuer_csv_{precision}")


def fetch_globalx_daily(session, etf, timeout):
    if etf.upper() != "MLPX":
        raise core.HoldingsError("Dated Global X source supports MLPX only")
    directory = core.http_get(session, GLOBALX_DIRECTORY, timeout)
    response = core.http_get(session, globalx_asset_link(directory.text), timeout)
    return parse_globalx_csv(response.text)
