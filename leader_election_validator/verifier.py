"""The offline leader-election state machine.

The verifier replays an ordered stream of logical events against an
authoritative in-memory Lease.  Each controller instance keeps its own
possibly-lagged cache and its own possibly-skewed clock, which lets the
simulation reproduce stale-leader writes without any real API server.
"""

from typing import Any, Dict, List, Optional, Tuple

from .models import (
    AcquireAttempt,
    Lease,
    Reconcile,
    RestartInstance,
    SetClockSkew,
    WatcherEvent,
    RenewAttempt,
)
from .report import (
    LeaderInterval,
    OK,
    WRONG_HOLDER,
    NO_HOLDER,
    LEASE_EXPIRED,
    STALE_RESOURCE_VERSION,
    RecoveryAction,
    Report,
    Verdict,
)


class LeaderElectionVerifier:
    """Replay leader-election events and decide ownership of every write."""

    def __init__(self, lease: Lease) -> None:
        if not isinstance(lease, Lease):
            raise TypeError("lease must be a leader_election_validator.Lease")
        self._lease = lease
        self._server = lease.spec
        self._resources: Dict[str, int] = dict(lease.resources)

        self._cache_rv: Dict[str, int] = {}
        self._cache: Dict[str, Dict[str, Any]] = {}
        self._skew: Dict[str, int] = {}
        self._restart_count: Dict[str, int] = {}

        self._write_history: Dict[str, List[Dict[str, Any]]] = {}
        self._intervals: List[LeaderInterval] = []
        self._open_interval: Optional[LeaderInterval] = None

        self.report = Report()
        self._sync_intervals(0)

    # ------------------------------------------------------------------ run
    def run(self, events: List[Any]) -> Report:
        """Replay ``events`` in order and return the populated :class:`Report`."""
        for event in sorted(events, key=lambda item: item.tick):
            tick = event.tick
            # Close any interval that expired before this event mutates state.
            self._sync_intervals(tick)
            if isinstance(event, WatcherEvent):
                self._process_watcher(event)
            elif isinstance(event, Reconcile):
                self._process_reconcile(event)
            elif isinstance(event, RenewAttempt):
                self._process_renew(event)
            elif isinstance(event, AcquireAttempt):
                self._process_acquire(event)
            elif isinstance(event, RestartInstance):
                self._process_restart(event)
            elif isinstance(event, SetClockSkew):
                self._skew[event.instance] = event.offset
            else:
                raise TypeError("unsupported event type: %r" % type(event))
            self._sync_intervals(tick)
        self._close_open_interval(None)
        self.report.leader_intervals = list(self._intervals)
        return self.report

    # --------------------------------------------------------------- caches
    def _local_now(self, instance: str, tick: int) -> int:
        return tick + self._skew.get(instance, 0)

    def _observed(self, instance: str) -> Tuple[int, Optional[str], Optional[int]]:
        rv = self._cache_rv.get(instance)
        if rv is None:
            return -1, None, None
        cached = self._cache[instance]
        return rv, cached["holder_identity"], cached["renew_time"]

    def _believes_owner(
        self, instance: str, tick: int
    ) -> Tuple[bool, Optional[str], Optional[int], int]:
        rv, holder, renew_time = self._observed(instance)
        now = self._local_now(instance, tick)
        if holder is None or renew_time is None:
            return False, holder, renew_time, rv
        valid = now < renew_time + self._server.lease_duration
        return valid and holder == instance, holder, renew_time, rv

    def _truth_owner(self, tick: int) -> Optional[str]:
        if self._server.is_valid_at(tick):
            return self._server.holder_identity
        return None

    # ------------------------------------------------------------- reconcile
    def _process_reconcile(self, event: Reconcile) -> None:
        instance = event.instance
        tick = event.tick
        now_local = self._local_now(instance, tick)

        believes, obs_holder, obs_renew, obs_rv = self._believes_owner(instance, tick)
        truth = self._truth_owner(tick)
        owns_truth = truth == instance

        reason, detail = self._classify(
            instance, now_local, obs_holder, obs_renew, obs_rv, truth
        )

        current_rv = self._resources.get(event.resource, 0)
        rv_stale = event.resource_version < current_rv
        if owns_truth and rv_stale and reason == OK:
            reason = STALE_RESOURCE_VERSION
            detail = (
                "write uses resourceVersion %d but %s is at %d"
                % (event.resource_version, event.resource, current_rv)
            )

        accepted = reason == OK
        verdict = Verdict(
            tick=tick,
            instance=instance,
            resource=event.resource,
            now_local=now_local,
            owns_truth=owns_truth,
            believes_owner=believes,
            accepted=accepted,
            reason=reason,
            detail=detail,
            observed_holder=obs_holder,
            observed_renew_time=obs_renew,
            observed_resource_version=obs_rv,
            server_holder=self._server.holder_identity,
            server_renew_time=self._server.renew_time,
            server_resource_version=self._server.resource_version,
            resource_version=event.resource_version,
        )
        self._record_overwrite(verdict)

        if accepted:
            self._resources[event.resource] = event.resource_version + 1
            self._write_history.setdefault(event.resource, []).append(
                {
                    "tick": tick,
                    "instance": instance,
                    "resource_version": event.resource_version + 1,
                }
            )

        if not accepted:
            self.report.recovery_actions.append(self._recovery_for(verdict))
        self.report.verdicts.append(verdict)

    def _classify(
        self,
        instance: str,
        now_local: int,
        obs_holder: Optional[str],
        obs_renew: Optional[int],
        obs_rv: int,
        truth: Optional[str],
    ) -> Tuple[str, str]:
        duration = self._server.lease_duration
        if obs_holder is None:
            return NO_HOLDER, "instance has no usable lease in its local cache"

        if obs_holder != instance:
            return (
                WRONG_HOLDER,
                "cache shows holder %r, not this instance" % obs_holder,
            )

        local_valid = now_local < (obs_renew or 0) + duration
        if not local_valid:
            return (
                LEASE_EXPIRED,
                "local lease view expired at local tick %d"
                % ((obs_renew or 0) + duration),
            )

        if truth is None:
            return (
                LEASE_EXPIRED,
                "stale lease view: local cache is valid but the authoritative "
                "lease already expired (watcher lag or clock skew)",
            )
        if truth != instance:
            return (
                WRONG_HOLDER,
                "stale lease view: local cache still names this instance but "
                "the authoritative holder is %r (watcher lag or clock skew)"
                % truth,
            )
        return OK, "instance is the authoritative holder with a fresh lease"

    def _record_overwrite(self, verdict: Verdict) -> None:
        history = self._write_history.get(verdict.resource)
        if not history:
            return
        last = history[-1]
        if last["instance"] != verdict.instance:
            verdict.overwrite = True
            verdict.overwrites_instance = last["instance"]
            verdict.overwrites_tick = last["tick"]

    # ------------------------------------------------------------- mutators
    def _process_watcher(self, event: WatcherEvent) -> None:
        known_rv = self._cache_rv.get(event.instance, -1)
        if event.resource_version <= known_rv:
            return
        if event.resource_version > self._server.resource_version:
            raise ValueError(
                "watcher event RV %d is ahead of the authoritative lease RV %d"
                % (event.resource_version, self._server.resource_version)
            )
        self._cache_rv[event.instance] = event.resource_version
        self._cache[event.instance] = {
            "holder_identity": event.holder_identity,
            "renew_time": event.renew_time,
        }

    def _process_renew(self, event: RenewAttempt) -> None:
        instance = event.instance
        tick = event.tick
        if self._server.holder_identity != instance:
            self._fail(
                tick,
                instance,
                "renew rejected: authoritative holder is %r"
                % self._server.holder_identity,
            )
            return
        if not self._server.is_valid_at(tick):
            self._fail(
                tick,
                instance,
                "renew rejected: lease already expired at tick %d"
                % (self._server.renew_time + self._server.lease_duration),
            )
            return
        self._server.renew_time = tick
        self._server.resource_version += 1

    def _process_acquire(self, event: AcquireAttempt) -> None:
        instance = event.instance
        tick = event.tick
        if self._server.is_valid_at(tick):
            self._fail(
                tick,
                instance,
                "acquire rejected: lease is still held by %r"
                % self._server.holder_identity,
            )
            return
        self._server.holder_identity = instance
        self._server.renew_time = tick
        self._server.resource_version += 1

    def _process_restart(self, event: RestartInstance) -> None:
        instance = event.instance
        self._cache.pop(instance, None)
        self._cache_rv.pop(instance, None)
        self._restart_count[instance] = self._restart_count.get(instance, 0) + 1
        self.report.recovery_actions.append(
            RecoveryAction(
                tick=event.tick,
                instance=instance,
                severity="info",
                action="rebuild-lease-cache",
                reason="instance-restart",
                detail=(
                    "in-memory cache wiped on restart; wait for a watch event "
                    "or relist before reconciling"
                ),
            )
        )

    def _fail(self, tick: int, instance: str, detail: str) -> None:
        self.report.recovery_actions.append(
            RecoveryAction(
                tick=tick,
                instance=instance,
                severity="warning",
                action="retry-election",
                reason="lease-optimistic-concurrency-failure",
                detail=detail,
            )
        )

    # -------------------------------------------------------------- intervals
    def _sync_intervals(self, tick: int) -> None:
        current = self._server.holder_identity if self._server.is_valid_at(tick) else None
        if self._open_interval is None:
            if current is not None:
                self._open_interval = LeaderInterval(
                    holder=current,
                    start_tick=tick,
                    end_tick=None,
                    expires_at=(
                        self._server.renew_time + self._server.lease_duration
                    ),
                    start_resource_version=self._server.resource_version,
                    end_resource_version=None,
                    ended_by="",
                    active_at_end=True,
                )
            return

        if current == self._open_interval.holder:
            return

        if current is None:
            self._open_interval.end_tick = (
                self._server.renew_time + self._server.lease_duration
            )
            self._open_interval.end_resource_version = self._server.resource_version
            self._open_interval.ended_by = "expire"
        else:
            self._open_interval.end_tick = tick
            self._open_interval.end_resource_version = self._server.resource_version
            self._open_interval.ended_by = (
                "takeover"
                if tick >= self._open_interval.expires_at
                else "preempted"
            )
        self._open_interval.active_at_end = False
        self._intervals.append(self._open_interval)
        self._open_interval = None

        if current is not None:
            self._open_interval = LeaderInterval(
                holder=current,
                start_tick=tick,
                end_tick=None,
                expires_at=(
                    self._server.renew_time + self._server.lease_duration
                ),
                start_resource_version=self._server.resource_version,
                end_resource_version=None,
                ended_by="",
                active_at_end=True,
            )

    def _close_open_interval(self, tick: Optional[int]) -> None:
        if self._open_interval is None:
            return
        if tick is None:
            self._open_interval.active_at_end = True
            self._intervals.append(self._open_interval)
            self._open_interval = None
            return
        self._sync_intervals(tick)

    # ------------------------------------------------------------- recovery
    def _recovery_for(self, verdict: Verdict) -> RecoveryAction:
        mapping = {
            WRONG_HOLDER: ("high", "step-down-and-relist"),
            NO_HOLDER: ("high", "reacquire-lease-before-write"),
            LEASE_EXPIRED: ("high", "stop-write-and-reacquire"),
            STALE_RESOURCE_VERSION: ("medium", "refetch-and-retry"),
        }
        severity, action = mapping[verdict.reason]
        return RecoveryAction(
            tick=verdict.tick,
            instance=verdict.instance,
            severity=severity,
            action=action,
            reason=verdict.reason,
            detail=verdict.detail,
        )
