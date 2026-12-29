"""One sound row image per captured table, and short ways to build change events from them."""

from __future__ import annotations

from typing import Any

from lake.applier.assembly import ChangeEvent, SourceTransaction

Image = dict[str, Any]

ENTRY_ID = "11111111-1111-4111-8111-111111111111"
ACCOUNT: Image = {
    "id": 1,
    "code": "BANK_CASH",
    "merchant_id": None,
    "currency": "EUR",
    "normal_side": "DEBIT",
    "allow_negative": True,
    "balance_minor": 0,
    "held_minor": 0,
    "version": 0,
    "created_at": "2026-12-28T10:24:23.258728Z",
}
ENTRY: Image = {
    "id": ENTRY_ID,
    "entry_type": "SETTLEMENT",
    "business_key": f"settlement:{ENTRY_ID}",
    "currency": "EUR",
    "reverses_entry_id": None,
    "metadata": "{}",
    "created_at": "2026-12-28T10:25:42.792660Z",
}
LINE: Image = {
    "id": 1,
    "entry_id": ENTRY_ID,
    "line_no": 1,
    "account_id": 1,
    "side": "DEBIT",
    "amount_minor": 500,
}
CHECKPOINT: Image = {
    "id": ENTRY_ID,
    "line_count": 0,
    "totals": "{}",
    "balances": "{}",
    "created_at": "2026-12-28T10:25:42.792660Z",
}
IMAGES = {
    "accounts": ACCOUNT,
    "journal_entries": ENTRY,
    "journal_lines": LINE,
    "source_checkpoints": CHECKPOINT,
}


def event(
    table: str,
    op: str,
    after: Image | None,
    *,
    before: Image | None = None,
    key: str | None = None,
    lsn: int = 90,
    tx: int = 10,
) -> ChangeEvent:
    return ChangeEvent(table, op, lsn, tx, key=key, before=before, after=after)


def transaction(*events: ChangeEvent, tx: int = 10, end_lsn: int = 100) -> SourceTransaction:
    return SourceTransaction(tx, end_lsn, events)
