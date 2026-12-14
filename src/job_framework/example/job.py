"""Daily positions: each account's net quantity and gross notional in each security for the run's day, from the day's
trades, and each account's latest activity. A run is for one trade date; rerunning it replaces that day's positions
and leaves every other day's alone.

This file is the job: who owns it, what it reads, what it writes and how, and the transform between them. The
transform and the check are pure: they see pandas frames, never a database, so a run replays from its snapshot."""

from datetime import date, datetime
from decimal import Decimal
from typing import Annotated

import job_framework as jf
import pandas as pd

Meta = jf.Meta(
    owner=jf.Owner(team="Fixed Income Quant", primary="fi-oncall", slack="#contoso-fi-alerts"), description="Each account's daily positions and latest activity, for the morning portfolio reports."
)


class Trade(jf.Row):
    trade_id: Annotated[str, jf.MaxLength(32)]
    account_id: Annotated[str, jf.MaxLength(20)]
    security_id: Annotated[str, jf.MaxLength(12)]
    trade_date: date
    side: Annotated[str, jf.MaxLength(4)]
    quantity: Annotated[Decimal, jf.Precision(18, 4)]
    price: Annotated[Decimal, jf.Precision(18, 6)]
    booked_at: Annotated[datetime, jf.Zone("America/New_York")]


class Account(jf.Row):
    account_id: Annotated[str, jf.MaxLength(20)]
    name: Annotated[str, jf.MaxLength(100)]
    closed: bool


class DailyPosition(jf.Row):
    trade_date: date
    account_id: Annotated[str, jf.MaxLength(20)]
    security_id: Annotated[str, jf.MaxLength(12)]
    net_quantity: Annotated[Decimal, jf.Precision(18, 4)]
    gross_notional: Annotated[Decimal, jf.Precision(22, 2)]
    trades: int


class AccountActivity(jf.Row):
    account_id: Annotated[str, jf.MaxLength(20)]
    last_trade_date: date
    last_booked_at: jf.UtcDatetime


class Params(jf.Params):
    include_closed_accounts: bool = False
    """Whether trades in closed accounts count."""


class Inputs(jf.Inputs):
    trades = jf.Query(Trade, source="source", sql="sql/trades.sql", empty="allow")
    accounts = jf.Query(Account, source="source", sql="sql/accounts.sql", empty="error")


class Outputs(jf.Outputs):
    positions = jf.Table(DailyPosition, destination="warehouse", table="daily_positions", key=("trade_date", "account_id", "security_id"), write=jf.ReplaceWhere(date="trade_date"))
    activity = jf.Table(AccountActivity, destination="warehouse", table="account_activity", key=("account_id",), write=jf.Upsert())


def transform(inputs: Inputs, params: Params) -> Outputs:
    trades = inputs.trades.merge(inputs.accounts[["account_id", "closed"]], on="account_id", how="inner", validate="many_to_one")
    if not params.include_closed_accounts:
        trades = trades.loc[~trades["closed"]]
    signed = trades["quantity"].where(trades["side"] == "BUY", -trades["quantity"])
    trades = trades.assign(signed_qty=signed, notional=trades["quantity"] * trades["price"])
    positions = trades.groupby(["trade_date", "account_id", "security_id"], as_index=False, sort=True).agg(
        net_quantity=("signed_qty", "sum"), gross_notional=("notional", "sum"), trades=("trade_id", "size")
    )
    activity = trades.groupby("account_id", as_index=False, sort=True).agg(last_trade_date=("trade_date", "max"), last_booked_at=("booked_at", "max"))
    return Outputs(positions=positions.assign(gross_notional=positions["gross_notional"].round(2)), activity=activity)


def check(inputs: Inputs, outputs: Outputs) -> list[str]:
    """Reasons not to write, beyond the framework's own checks. `outputs` holds the frames as written."""
    reasons: list[str] = []
    if unknown := int((~inputs.trades["account_id"].isin(inputs.accounts["account_id"])).sum()):
        reasons.append(f"{unknown} trades are in accounts the accounts table does not list")
    if sides := sorted(set(inputs.trades["side"].dropna()) - {"BUY", "SELL"}):
        reasons.append(f"trades have sides other than BUY and SELL: {sides}")
    if inputs.as_of_date is not None and (other := int((outputs.positions["trade_date"] != pd.Timestamp(inputs.as_of_date)).sum())):
        reasons.append(f"{other} positions are for a trade date other than {inputs.as_of_date}")
    return reasons
