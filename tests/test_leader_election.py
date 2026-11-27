import unittest

from leader_election_validator import (
    AcquireAttempt,
    LeaderElectionVerifier,
    Lease,
    LeaseSpec,
    Reconcile,
    RenewAttempt,
    RestartInstance,
    SetClockSkew,
    StatusWrite,
    WatcherEvent,
)
from leader_election_validator.report import (
    LEASE_EXPIRED,
    NO_HOLDER,
    OK,
    STALE_RESOURCE_VERSION,
    WRONG_HOLDER,
)


def build_verifier(holder="old", renew_time=0, rv=1, duration=10, resources=None):
    lease = Lease(
        spec=LeaseSpec(
            holder_identity=holder,
            renew_time=renew_time,
            lease_duration=duration,
            resource_version=rv,
        ),
        resources=dict(resources or {"configmap-a": 1}),
    )
    return LeaderElectionVerifier(lease)


class DoubleLeaderTest(unittest.TestCase):
    def setUp(self):
        # old holds a lease last renewed at tick 0, valid through tick 10.
        self.verifier = build_verifier()

    def test_old_leader_late_write_overwrites_new_leader(self):
        events = [
            # old's clock runs 8 ticks behind, so its local lease view stays
            # valid after the authoritative lease has already expired.
            SetClockSkew(0, "old", -8),
            WatcherEvent(0, "old", 1, "old", 0),
            WatcherEvent(0, "new", 1, "old", 0),
            # old renews once and then goes quiet; new observes the renewal.
            RenewAttempt(3, "old"),
            WatcherEvent(4, "new", 2, "old", 3),
            # The authoritative lease expires at tick 13 and new takes over.
            AcquireAttempt(14, "new"),
            WatcherEvent(15, "new", 3, "new", 14),
            # New leader reconciles first and bumps the resource RV.
            Reconcile(16, "new", "configmap-a", 1),
            # old never saw the takeover and its skewed clock hides expiry.
            Reconcile(17, "old", "configmap-a", 1),
        ]
        report = self.verifier.run(events)

        by_instance = {v.instance: v for v in report.verdicts}
        self.assertTrue(by_instance["new"].accepted)
        self.assertTrue(by_instance["new"].owns_truth)

        late = by_instance["old"]
        self.assertFalse(late.accepted)
        self.assertFalse(late.owns_truth)
        self.assertTrue(late.believes_owner)
        self.assertEqual(late.reason, WRONG_HOLDER)
        self.assertTrue(late.overwrite)
        self.assertEqual(late.overwrites_instance, "new")
        self.assertEqual(late.overwrites_tick, 16)

        self.assertEqual(len(report.unauthorized_writes), 1)
        self.assertEqual(len(report.overwrites), 1)
        holders = [interval.holder for interval in report.leader_intervals]
        self.assertEqual(holders, ["old", "new"])
        self.assertTrue(report.leader_intervals[-1].active_at_end)

        actions = {a.action for a in report.recovery_actions}
        self.assertIn("step-down-and-relist", actions)

    def test_skewed_clock_makes_expired_lease_look_valid(self):
        # With a large enough skew the server shows no holder at all.
        events = [
            SetClockSkew(0, "old", -9),
            WatcherEvent(0, "old", 1, "old", 0),
            Reconcile(18, "old", "configmap-a", 1),
        ]
        report = self.verifier.run(events)
        unauthorized = report.unauthorized_writes
        self.assertEqual(len(unauthorized), 1)
        self.assertEqual(unauthorized[0].instance, "old")
        self.assertEqual(unauthorized[0].reason, LEASE_EXPIRED)
        self.assertTrue(unauthorized[0].believes_owner)
        # old's skewed clock makes tick 18 look like local tick 13.
        self.assertEqual(unauthorized[0].now_local, 9)


class LeaseExpiryTest(unittest.TestCase):
    def test_expired_lease_blocks_reconcile_until_reacquire(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            Reconcile(5, "old", "configmap-a", 1),
            Reconcile(12, "old", "configmap-a", 2),
        ]
        report = verifier.run(events)
        self.assertEqual([v.reason for v in report.verdicts], [OK, LEASE_EXPIRED])
        self.assertFalse(report.verdicts[1].owns_truth)

    def test_renew_within_expiry_extends_ownership(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            RenewAttempt(8, "old"),
            WatcherEvent(9, "old", 2, "old", 8),
            Reconcile(15, "old", "configmap-a", 1),
        ]
        report = verifier.run(events)
        self.assertEqual(len(report.unauthorized_writes), 0)
        self.assertTrue(report.verdicts[0].accepted)

    def test_renew_after_expiry_is_rejected_and_acquire_succeeds(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            WatcherEvent(0, "new", 1, "old", 0),
            RenewAttempt(14, "old"),
            AcquireAttempt(14, "new"),
            WatcherEvent(15, "new", 2, "new", 14),
            Reconcile(16, "new", "configmap-a", 1),
        ]
        report = verifier.run(events)
        actions = [(a.instance, a.action) for a in report.recovery_actions]
        self.assertIn(("old", "retry-election"), actions)
        self.assertTrue(report.verdicts[0].accepted)


class RenewalRaceTest(unittest.TestCase):
    def test_renew_rejected_when_another_holder_took_over(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            WatcherEvent(0, "new", 1, "old", 0),
            AcquireAttempt(14, "new"),
            # old wakes up and tries to renew a lease it no longer holds.
            RenewAttempt(15, "old"),
        ]
        report = verifier.run(events)
        retry = [a for a in report.recovery_actions if a.instance == "old"]
        self.assertEqual(len(retry), 1)
        self.assertEqual(retry[0].reason, "lease-optimistic-concurrency-failure")
        self.assertEqual(report.leader_intervals[-1].holder, "new")


class RestartAndCacheTest(unittest.TestCase):
    def test_restart_wipes_cache_and_blocks_until_watch_relist(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            RestartInstance(2, "old"),
            Reconcile(3, "old", "configmap-a", 1),
            WatcherEvent(4, "old", 1, "old", 0),
            Reconcile(5, "old", "configmap-a", 1),
        ]
        report = verifier.run(events)
        self.assertEqual(
            [v.reason for v in report.verdicts], [NO_HOLDER, OK]
        )
        actions = {a.action for a in report.recovery_actions}
        self.assertIn("rebuild-lease-cache", actions)

    def test_stale_watcher_events_are_ignored(self):
        verifier = build_verifier()
        events = [
            RenewAttempt(2, "old"),
            WatcherEvent(3, "new", 2, "old", 2),
            # Older RV must not roll the cache backwards.
            WatcherEvent(4, "new", 1, "old", 0),
        ]
        verifier.run(events)
        rv, holder, renew = verifier._observed("new")
        self.assertEqual(rv, 2)
        self.assertEqual(renew, 2)

    def test_wrong_holder_write_is_rejected(self):
        verifier = build_verifier(holder="alpha", renew_time=5)
        events = [
            WatcherEvent(0, "beta", 1, "alpha", 5),
            Reconcile(6, "beta", "configmap-a", 1),
        ]
        report = verifier.run(events)
        verdict = report.verdicts[0]
        self.assertEqual(verdict.reason, WRONG_HOLDER)
        self.assertFalse(verdict.accepted)

    def test_stale_resource_version_conflict(self):
        verifier = build_verifier(resources={"configmap-a": 5})
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            Reconcile(4, "old", "configmap-a", 2),
        ]
        report = verifier.run(events)
        self.assertEqual(report.verdicts[0].reason, STALE_RESOURCE_VERSION)


class IntervalReportingTest(unittest.TestCase):
    def test_leader_intervals_cover_expiry_and_takeover(self):
        verifier = build_verifier()
        report = verifier.run(
            [
                AcquireAttempt(14, "new"),
                RenewAttempt(18, "new"),
            ]
        )
        first, second = report.leader_intervals
        self.assertEqual(first.holder, "old")
        self.assertEqual(first.ended_by, "expire")
        self.assertEqual(first.end_tick, 10)
        self.assertEqual(second.holder, "new")
        self.assertTrue(second.active_at_end)

    def test_report_dict_is_json_ready(self):
        verifier = build_verifier()
        report = verifier.run(
            [
                WatcherEvent(0, "old", 1, "old", 0),
                Reconcile(5, "old", "configmap-a", 1),
            ]
        )
        data = report.to_dict()
        self.assertEqual(data["unauthorized_write_count"], 0)
        self.assertEqual(data["overwrite_count"], 0)
        self.assertIn("leader_intervals", data)

    def test_restarted_old_leader_is_blocked_after_new_leader_takeover(self):
        verifier = build_verifier()
        events = [
            WatcherEvent(0, "old", 1, "old", 0),
            WatcherEvent(0, "new", 1, "old", 0),
            RestartInstance(2, "old"),
            AcquireAttempt(14, "new"),
            WatcherEvent(15, "new", 2, "new", 14),
            Reconcile(16, "new", "configmap-a", 1),
            # old restarts but never relists; it has no lease in cache.
            Reconcile(17, "old", "configmap-a", 2),
        ]
        report = verifier.run(events)
        blocked = report.unauthorized_writes
        self.assertEqual(len(blocked), 1)
        self.assertEqual(blocked[0].instance, "old")
        self.assertEqual(blocked[0].reason, NO_HOLDER)
        actions = {(a.instance, a.action) for a in report.recovery_actions}
        self.assertIn(("old", "rebuild-lease-cache"), actions)
        self.assertIn(("old", "reacquire-lease-before-write"), actions)

    def test_status_write_alias_matches_reconcile(self):
        self.assertIs(StatusWrite, Reconcile)


if __name__ == "__main__":
    unittest.main()
