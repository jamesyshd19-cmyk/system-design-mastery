"""Event sourcing: store what happened, not just the current state.

A normal table stores the latest balance: 70. If it's wrong, you can't tell why, and the old
values are gone. *Event sourcing* stores every change as an immutable *event* (Opened,
Deposited 100, Withdrew 30) in an append-only log, and computes the current state by replaying
them. The history isn't a side table: it IS the data.

Reading order:
    1. Event, EventStore  - append-only streams with optimistic concurrency.
    2. Account            - turns events into state (apply) and commands into events (withdraw).
    3. SnapshotStore      - saved states, so rebuilding doesn't replay every event ever.

Terms used below:
    stream     - the events of one thing (one bank account), in order.
    version    - how many events a stream has. Event n has version n.
    expected version - "I decided this based on version 4". If someone appended since, the
                       append is refused, so decisions are never made on stale state.
    projection - a read-optimised view built by replaying events (a "materialised view").
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)  # frozen: an event, once written, never changes
class Event:
    stream: str
    version: int
    kind: str
    amount: int = 0


class ConcurrencyError(Exception):
    """The stream changed since you read it. Re-read and decide again."""


class EventStore:
    def __init__(self) -> None:
        self._streams: dict[str, list[Event]] = {}

    def append(self, stream: str, kind: str, amount: int, expected_version: int | None) -> Event:
        """Add one event. expected_version=None skips the concurrency check (see the demo)."""
        events = self._streams.setdefault(stream, [])
        if expected_version is not None and len(events) != expected_version:
            raise ConcurrencyError(f"{stream}: expected version {expected_version}, "
                                   f"found {len(events)}")
        event = Event(stream, len(events) + 1, kind, amount)
        events.append(event)
        return event

    def read(self, stream: str, after_version: int = 0) -> list[Event]:
        return list(self._streams.get(stream, [])[after_version:])


@dataclass
class Account:
    """Current state, derived entirely from events. Never saved directly."""
    balance: int = 0
    is_open: bool = False
    version: int = 0
    events_applied: int = field(default=0, compare=False)  # to show replay cost in the demo

    def apply(self, event: Event) -> None:
        # The only place state changes. Replaying the same events always gives the same state.
        if event.kind == "Opened":
            self.is_open = True
        elif event.kind == "Deposited":
            self.balance += event.amount
        elif event.kind == "Withdrew":
            self.balance -= event.amount
        self.version = event.version
        self.events_applied += 1

    @classmethod
    def load(cls, store: EventStore, stream: str, upto_version: int | None = None,
             snapshot: Account | None = None) -> Account:
        """Replay events (optionally starting from a snapshot, optionally stopping early)."""
        # A snapshot after the target already includes events beyond it.
        if snapshot is not None and (upto_version is None or snapshot.version <= upto_version):
            account = Account(snapshot.balance, snapshot.is_open, snapshot.version)
        else:
            account = Account()
        for event in store.read(stream, after_version=account.version):
            if upto_version is not None and event.version > upto_version:
                break  # time travel: the state as it was at upto_version
            account.apply(event)
        return account

    def withdraw(self, store: EventStore, stream: str, amount: int) -> Event:
        """A command: check the rules against current state, then record the decision."""
        if amount <= 0:
            raise ValueError(f"amount must be positive, got {amount}")
        if amount > self.balance:
            raise ValueError(f"insufficient funds: balance {self.balance}, asked {amount}")
        return store.append(stream, "Withdrew", amount, expected_version=self.version)


class SnapshotStore:
    """Saved Account states. A cache: deleting every snapshot loses nothing but speed."""

    def __init__(self, every: int) -> None:
        if every < 1:
            raise ValueError(f"every must be >= 1, got {every}")
        self.every = every
        self._latest: dict[str, Account] = {}

    def maybe_save(self, stream: str, account: Account) -> None:
        if account.version % self.every == 0:
            self._latest[stream] = Account(account.balance, account.is_open, account.version)

    def latest(self, stream: str) -> Account | None:
        return self._latest.get(stream)
