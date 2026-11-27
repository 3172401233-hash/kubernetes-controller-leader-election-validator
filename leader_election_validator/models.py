"""Input data structures for the offline leader-election validator.

All time values are integer *logical ticks*.  There is no wall clock and no
network call: clock differences between instances are modelled explicitly
with ``SetClockSkew`` and every lease interaction arrives as an event.
"""

from dataclasses import dataclass, field
from typing import Dict, Optional


@dataclass
class LeaseSpec:
    """Mutable state of a coordination.k8s.io/v1 Lease object."""

    holder_identity: Optional[str] = None
    renew_time: Optional[int] = None
    lease_duration: int = 10
    resource_version: int = 0

    def is_valid_at(self, now: int) -> bool:
        """Return True when the lease is still held at logical tick ``now``."""
        if self.holder_identity is None or self.renew_time is None:
            return False
        return now < self.renew_time + self.lease_duration


@dataclass
class Lease:
    """A lease object plus an optional starting set of managed resources."""

    spec: LeaseSpec
    resources: Dict[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if isinstance(self.spec, dict):
            self.spec = LeaseSpec(**self.spec)


@dataclass
class WatcherEvent:
    """A lease watch notification delivered to one instance's cache.

    ``resource_version`` is the RV carried by the watch event.  When the
    instance cache already holds a newer RV the event is treated as stale and
    ignored, reproducing client-cache / watch lag behaviour.
    """

    tick: int
    instance: str
    resource_version: int
    holder_identity: Optional[str]
    renew_time: Optional[int]


@dataclass
class Reconcile:
    """One reconcile attempt followed by a status write-back.

    The instance decides ownership from its local cache and its own (possibly
    skewed) clock, then writes ``resource`` back at the same logical tick.
    """

    tick: int
    instance: str
    resource: str
    resource_version: int


# Alias kept so callers can name the write-back step explicitly if preferred.
StatusWrite = Reconcile


@dataclass
class RenewAttempt:
    """A holder trying to refresh the lease with an optimistic-concurrency put."""

    tick: int
    instance: str


@dataclass
class AcquireAttempt:
    """An instance trying to take over an empty/expired lease."""

    tick: int
    instance: str


@dataclass
class RestartInstance:
    """An instance process restart, which wipes its in-memory lease cache."""

    tick: int
    instance: str


@dataclass
class SetClockSkew:
    """Set the per-instance clock offset relative to the shared logical clock."""

    tick: int
    instance: str
    offset: int
