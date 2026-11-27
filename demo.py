"""Offline demonstration of the double-leader / stale-write scenario.

Run with ``python demo.py``.  Nothing here connects to a cluster; the whole
scenario is a sequence of logical events replayed in-process.
"""

import json

from leader_election_validator import (
    AcquireAttempt,
    LeaderElectionVerifier,
    Lease,
    LeaseSpec,
    Reconcile,
    RenewAttempt,
    SetClockSkew,
    WatcherEvent,
)


def build_scenario():
    lease = Lease(
        spec=LeaseSpec(
            holder_identity="old",
            renew_time=3,
            lease_duration=10,
            resource_version=2,
        ),
        resources={"configmap-a": 1},
    )
    events = [
        # old's clock lags, hiding the real lease expiry from its cache view.
        SetClockSkew(0, "old", -8),
        WatcherEvent(0, "old", 2, "old", 3),
        WatcherEvent(0, "new", 2, "old", 3),
        # Authoritative lease expires at tick 13; new acquires at tick 14.
        AcquireAttempt(14, "new"),
        WatcherEvent(15, "new", 3, "new", 14),
        # New leader writes first, then the stale old leader writes late.
        Reconcile(16, "new", "configmap-a", 1),
        Reconcile(17, "old", "configmap-a", 1),
        # old later tries to renew a lease it no longer holds.
        RenewAttempt(18, "old"),
    ]
    return lease, events


def main():
    lease, events = build_scenario()
    verifier = LeaderElectionVerifier(lease)
    report = verifier.run(events)

    print("== reconcile ownership verdicts ==")
    for verdict in report.verdicts:
        status = "ALLOWED" if verdict.accepted else "BLOCKED"
        print(
            "tick={tick:>2} {inst:<4} {status:<7} owns_truth={truth} "
            "believes={belief} reason={reason}".format(
                tick=verdict.tick,
                inst=verdict.instance,
                status=status,
                truth=verdict.owns_truth,
                belief=verdict.believes_owner,
                reason=verdict.reason,
            )
        )

    print("\n== unauthorized / overwrite writes ==")
    for verdict in report.overwrites:
        print(
            "{inst} overwrote {prev} (last write tick {ptick}) on {resource}".format(
                inst=verdict.instance,
                prev=verdict.overwrites_instance,
                ptick=verdict.overwrites_tick,
                resource=verdict.resource,
            )
        )

    print("\n== leader intervals ==")
    for interval in report.leader_intervals:
        end = "active" if interval.active_at_end else interval.end_tick
        print(
            "{holder}: {start} -> {end} ({ended})".format(
                holder=interval.holder,
                start=interval.start_tick,
                end=end,
                ended=interval.ended_by or "active",
            )
        )

    print("\n== recovery actions ==")
    for action in report.recovery_actions:
        print(
            "tick={tick:>2} {inst:<4} [{sev:<6}] {act}: {detail}".format(
                tick=action.tick,
                inst=action.instance,
                sev=action.severity,
                act=action.action,
                detail=action.detail,
            )
        )

    print("\n== machine-readable report ==")
    print(json.dumps(report.to_dict(), indent=2, ensure_ascii=False))

    return 1 if report.unauthorized_writes else 0


if __name__ == "__main__":
    raise SystemExit(main())
