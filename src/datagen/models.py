"""Core value objects shared by every generator stage."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Optional

# Canonical column order of the daily batch files — the Bronze ingest contract.
TXN_COLUMNS = [
    "txn_id",
    "event_ts",
    "txn_type",
    "amount",
    "orig_account",
    "dest_account",
    "orig_name",
    "dest_name",
    "orig_balance_before",
    "orig_balance_after",
    "dest_balance_before",
    "dest_balance_after",
    "channel",
    "currency",
]

# Deliberately no TXN_TYPES/CHANNELS enumerations here. They existed as
# unreferenced tuples, which is worse than nothing: they look authoritative
# while enforcing nothing. The vocabularies live where they are used — persona
# and scenario strategies choose them — and the pipeline treats txn_type as an
# open string, since a real feed can send a code you have never seen and that
# row still has to land in Bronze as evidence.


@dataclass
class Customer:
    """KYC-style customer record — the PII-heavy dimension the pipeline must govern."""

    customer_id: str
    name: str
    date_of_birth: date
    address: str
    national_id: str
    phone: str
    email: str
    occupation: str
    risk_rating: str  # low | medium | high
    kyc_verified_on: date


@dataclass
class Account:
    account_id: str
    customer_id: str
    account_number: str  # IBAN-style real-world identifier — PII, masked in Silver
    name: str
    persona: str
    opened_on: date
    region: str
    opening_balance: float


@dataclass
class Transaction:
    txn_id: str
    event_ts: datetime
    txn_type: str
    amount: Optional[float]
    orig_account: Optional[str]
    dest_account: Optional[str]
    orig_name: Optional[str]
    dest_name: Optional[str]
    channel: str
    currency: str = "USD"
    # Set instead of `amount` when the value is "a share of whatever the account
    # holds at that moment" — a drain empties an account, it does not transfer a
    # sum decided weeks earlier. The Ledger resolves it into `amount`; it is
    # internal to generation and never reaches TXN_COLUMNS.
    amount_fraction: Optional[float] = None
    # Stamped by the Ledger after all stages have emitted their transactions.
    orig_balance_before: Optional[float] = None
    orig_balance_after: Optional[float] = None
    dest_balance_before: Optional[float] = None
    dest_balance_after: Optional[float] = None


@dataclass
class GroundTruthLabel:
    scenario_id: str
    scenario_type: str
    account_ids: list[str]
    txn_ids: list[str]
    params: dict = field(default_factory=dict)


@dataclass
class CorruptionRecord:
    txn_id: str
    corruption_type: str
    field: Optional[str] = None
