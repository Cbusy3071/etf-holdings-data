"""Production CSV checks, shared with read-only live CI verification."""
import pandas as pd

path = "data/ETF_Holdings_Latest.csv"
df = pd.read_csv(path)

expected_columns = [
    "source_date",
    "retrieved_at_utc",
    "fund_ticker",
    "provider",
    "rank",
    "holding_ticker",
    "holding_name",
    "weight",
    "shares_held",
    "market_value_usd",
]

expected_funds = {
    "VGT",
    "ACWI",
    "XLF",
    "XLI",
    "XLC",
    "PPH",
    "MLPX",
    "GRID",
    "SOXQ",
}

if list(df.columns) != expected_columns:
    raise SystemExit(
        f"Unexpected CSV columns: {list(df.columns)}"
    )

actual_funds = set(
    df["fund_ticker"]
    .dropna()
    .astype(str)
    .unique()
)

if actual_funds != expected_funds:
    raise SystemExit(
        f"ETF mismatch. Expected {expected_funds}, got {actual_funds}"
    )

source_dates = {}

for ticker, group in df.groupby("fund_ticker"):
    parsed = pd.to_datetime(
        group["source_date"],
        errors="coerce",
    ).dropna()

    if parsed.empty:
        raise SystemExit(f"{ticker}: no valid source_date")

    dates = sorted({value.date() for value in parsed})

    if len(dates) != 1:
        raise SystemExit(
            f"{ticker}: mixed source dates {dates}"
        )

    source_dates[str(ticker)] = dates[0]

anchor_funds = ("XLF", "XLI", "XLC")
anchor_dates = {
    ticker: source_dates[ticker]
    for ticker in anchor_funds
}

if len(set(anchor_dates.values())) != 1:
    raise SystemExit(
        "State Street anchor funds disagree: "
        + ", ".join(
            f"{ticker}={value.isoformat()}"
            for ticker, value in anchor_dates.items()
        )
    )

anchor_date = next(iter(anchor_dates.values()))
today_utc = pd.Timestamp.now(tz="UTC").date()

def weekday_steps(start, end):
    count = 0
    cursor = start
    while cursor < end:
        cursor = (
            pd.Timestamp(cursor)
            + pd.Timedelta(days=1)
        ).date()
        if cursor.weekday() < 5:
            count += 1
    return count

anchor_age = weekday_steps(anchor_date, today_utc)
if anchor_age > 2:
    raise SystemExit(
        "State Street anchor is stale: "
        f"{anchor_date.isoformat()} vs {today_utc.isoformat()} "
        f"({anchor_age} business days)"
    )

max_lag_business_days = {
    "VGT": 1,
    "ACWI": 1,
    "XLF": 0,
    "XLI": 0,
    "XLC": 0,
    "PPH": 2,
    "MLPX": 1,
    "GRID": 1,
    "SOXQ": 1,
}

stale = []

for ticker, allowed_lag in max_lag_business_days.items():
    source_date = source_dates[ticker]

    if source_date > anchor_date:
        lead = weekday_steps(anchor_date, source_date)
        if ticker == "VGT" and lead <= 1:
            continue
        stale.append(
            f"{ticker}={source_date} is ahead of anchor={anchor_date}"
        )
        continue

    lag = weekday_steps(source_date, anchor_date)
    if lag > allowed_lag:
        stale.append(
            f"{ticker}={source_date} lags anchor={anchor_date} "
            f"by {lag} business day(s) (limit {allowed_lag})"
        )

if stale:
    raise SystemExit(
        "Refusing to publish stale ETF composition:\n  - "
        + "\n  - ".join(stale)
    )

for ticker, group in df.groupby("fund_ticker"):
    weights = pd.to_numeric(group["weight"], errors="coerce")
    if weights.isna().any():
        raise SystemExit(
            f"{ticker}: {int(weights.isna().sum())} "
            "holdings have blank/non-numeric weights"
        )

    total_weight = float(weights.sum())
    if not (97.0 <= total_weight <= 103.0):
        raise SystemExit(
            f"{ticker}: weight sum {total_weight:.8f}% "
            "outside acceptable range"
        )

print(
    f"Validated {len(df):,} rows across {len(actual_funds)} ETFs"
)
print(f"Daily anchor: {anchor_date.isoformat()}")
print(
    "VGT daily PCF: "
    f"{source_dates['VGT'].isoformat()}"
)

for ticker, group in df.groupby("fund_ticker"):
    print(
        ticker,
        len(group),
        f"weight={group['weight'].sum():.8f}%",
        f"source_date={group['source_date'].iloc[0]}",
    )
