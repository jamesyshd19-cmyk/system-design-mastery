"""Tests for event_sourcing.py."""

from __future__ import annotations

import unittest

from event_sourcing import Account, ConcurrencyError, EventStore, SnapshotStore


def opened_with(store: EventStore, stream: str, *deposits: int) -> Account:
    store.append(stream, "Opened", 0, expected_version=0)
    for deposit in deposits:
        store.append(stream, "Deposited", deposit, expected_version=None)
    return Account.load(store, stream)


class EventStoreTest(unittest.TestCase):
    def test_versions_count_up_per_stream(self) -> None:
        store = EventStore()
        self.assertEqual(store.append("a", "Opened", 0, expected_version=0).version, 1)
        self.assertEqual(store.append("a", "Deposited", 5, expected_version=1).version, 2)
        self.assertEqual(store.append("b", "Opened", 0, expected_version=0).version, 1)

    def test_a_stale_expected_version_is_refused(self) -> None:
        store = EventStore()
        store.append("a", "Opened", 0, expected_version=0)
        with self.assertRaises(ConcurrencyError):
            store.append("a", "Deposited", 5, expected_version=0)
        self.assertEqual(len(store.read("a")), 1)

    def test_events_cannot_be_changed(self) -> None:
        event = EventStore().append("a", "Opened", 0, expected_version=0)
        with self.assertRaises(AttributeError):
            event.amount = 999  # type: ignore[misc]

    def test_unknown_streams_are_empty(self) -> None:
        self.assertEqual(EventStore().read("nope"), [])


class AccountTest(unittest.TestCase):
    def test_state_is_the_fold_of_the_events(self) -> None:
        store = EventStore()
        account = opened_with(store, "a", 100, 50)
        account.withdraw(store, "a", 30)
        reloaded = Account.load(store, "a")
        self.assertEqual((reloaded.balance, reloaded.version, reloaded.is_open), (120, 4, True))

    def test_time_travel_stops_at_a_version(self) -> None:
        store = EventStore()
        opened_with(store, "a", 100, 50, 25)
        self.assertEqual(Account.load(store, "a", upto_version=2).balance, 100)
        self.assertEqual(Account.load(store, "a", upto_version=3).balance, 150)

    def test_withdraw_refuses_more_than_the_balance(self) -> None:
        store = EventStore()
        account = opened_with(store, "a", 10)
        with self.assertRaises(ValueError):
            account.withdraw(store, "a", 11)
        with self.assertRaises(ValueError):
            account.withdraw(store, "a", 0)

    def test_two_decisions_on_the_same_version_cannot_both_be_written(self) -> None:
        store = EventStore()
        first = opened_with(store, "a", 70)
        second = Account.load(store, "a")
        first.withdraw(store, "a", 60)
        with self.assertRaises(ConcurrencyError):
            second.withdraw(store, "a", 60)
        self.assertEqual(Account.load(store, "a").balance, 10)


class SnapshotTest(unittest.TestCase):
    def test_loading_from_a_snapshot_gives_the_same_state_with_less_replay(self) -> None:
        store, snapshots = EventStore(), SnapshotStore(every=10)
        live = opened_with(store, "a")
        for _ in range(25):
            live.apply(store.append("a", "Deposited", 2, expected_version=live.version))
            snapshots.maybe_save("a", live)
        full = Account.load(store, "a")
        fast = Account.load(store, "a", snapshot=snapshots.latest("a"))
        self.assertEqual(full, fast)  # same balance, open flag and version
        self.assertEqual((full.events_applied, fast.events_applied), (26, 6))

    def test_loading_at_a_version_with_a_snapshot(self) -> None:
        store, snapshots = EventStore(), SnapshotStore(every=3)
        live = opened_with(store, "a", 100, 50)
        snapshots.maybe_save("a", live)
        snapshot = snapshots.latest("a")
        self.assertIsNotNone(snapshot)
        store.append("a", "Withdrew", 30, expected_version=3)
        store.append("a", "Deposited", 25, expected_version=4)

        for version, events_applied in ((0, 0), (2, 2), (3, 0), (4, 1)):
            with self.subTest(version=version):
                expected = Account.load(store, "a", upto_version=version)
                actual = Account.load(store, "a", upto_version=version, snapshot=snapshot)
                self.assertEqual(actual, expected)
                self.assertEqual(actual.events_applied, events_applied)

    def test_bad_interval_raises(self) -> None:
        with self.assertRaises(ValueError):
            SnapshotStore(every=0)


if __name__ == "__main__":
    unittest.main()
