"""The row contracts: what a row image of each captured table must look like (checks C1 and C2).

One Pydantic model per table. A field has the type that silver stores, so a parsed row can be
written as it is. A column that is new in the source has no field and is left out: C5 lets a new
nullable column pass, and silver gets it only with a migration.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, PlainValidator, ValidationError
from pydantic_core import from_json

# The columns whose value C2 judges. Everything else that can be wrong with a row is C1.
C2_COLUMNS = ("amount_minor", "side", "currency")

MAX_SHOWN = 100  # characters of a value in a message


class ContractBroken(Exception):
    """A row image does not match the contract of its table."""

    def __init__(self, check: str, reason: str) -> None:
        super().__init__(reason)
        self.check = check  # C1 or C2; validate.py raises it for C3 too
        self.reason = reason


def _uuid_text(value: str) -> str:
    UUID(value)  # raises ValueError
    return value


def _json_text(value: str) -> str:
    from_json(value)  # raises ValueError
    return value


def _time_with_zone(value: object) -> datetime:
    # Not Pydantic's own datetime type: that one reads text made of digits as seconds since 1970.
    if not isinstance(value, str):
        raise ValueError("Input should be ISO text")
    time = datetime.fromisoformat(value)
    # Without an offset it would be stored as UTC, whatever it was meant to be.
    if time.tzinfo is None:
        raise ValueError("Input should have a time zone")
    return time


# The bounds are those of the Postgres column. PyArrow raises an error for a larger number, and one
# bad row would then end the run instead of going to quarantine.
BigInt = Annotated[int, Field(ge=-(2**63), le=2**63 - 1)]
Int = Annotated[int, Field(ge=-(2**31), le=2**31 - 1)]
PositiveBigInt = Annotated[int, Field(gt=0, le=2**63 - 1)]
# Silver stores ids and JSON as text, so both are checked and then kept as they came.
UuidText = Annotated[str, AfterValidator(_uuid_text)]
JsonText = Annotated[str, AfterValidator(_json_text)]
Time = Annotated[datetime, PlainValidator(_time_with_zone)]

Currency = Literal["EUR", "USD", "JPY"]
Side = Literal["DEBIT", "CREDIT"]


class Row(BaseModel):
    # strict: without it Pydantic takes 1.0, "1" and True for the integer 1.
    model_config = ConfigDict(strict=True, extra="ignore")


class Account(Row):
    id: BigInt
    code: Literal["PROCESSOR_RECEIVABLE", "BANK_CASH", "FEE_REVENUE", "SUSPENSE", "MERCHANT_PAYABLE"]
    merchant_id: UuidText | None  # may be null, may not be missing
    currency: Currency
    normal_side: Side
    allow_negative: bool
    balance_minor: BigInt
    held_minor: BigInt
    version: BigInt
    created_at: Time


class JournalEntry(Row):
    id: UuidText
    entry_type: Literal["CAPTURE", "SETTLEMENT", "PAYOUT", "REVERSAL"]
    business_key: str
    currency: Currency
    reverses_entry_id: UuidText | None
    metadata: JsonText
    created_at: Time


class JournalLine(Row):
    id: BigInt
    entry_id: UuidText
    line_no: Int
    account_id: BigInt
    side: Side
    amount_minor: PositiveBigInt


class SourceCheckpoint(Row):
    id: UuidText
    line_count: BigInt
    totals: JsonText
    balances: JsonText
    created_at: Time


CONTRACTS: dict[str, type[Row]] = {
    "accounts": Account,
    "journal_entries": JournalEntry,
    "journal_lines": JournalLine,
    "source_checkpoints": SourceCheckpoint,
}


def shown(value: object) -> str:
    """A value from the source, for a message to a person. The writer of a row chooses its text, so a
    line break is written as \\n and a long value is cut: neither can pass for the message itself."""
    text = repr(value)
    return text if len(text) <= MAX_SHOWN else f"{text[:MAX_SHOWN]}... ({len(text)} characters)"


def parse(source_table: str, image: Mapping[str, Any]) -> dict[str, Any]:
    """The row with the types that silver uses, or ContractBroken."""
    try:
        return CONTRACTS[source_table].model_validate(image).model_dump()
    except ValidationError as error:
        problems = error.errors()
        only_c2 = all(
            problem["type"] != "missing" and problem["loc"][0] in C2_COLUMNS for problem in problems
        )
        reason = "; ".join(
            f"{problem['loc'][0]} is missing"
            if problem["type"] == "missing"
            else f"{problem['loc'][0]} is {shown(problem['input'])}: {problem['msg']}"
            for problem in problems
        )
        raise ContractBroken("C2" if only_c2 else "C1", reason) from error
