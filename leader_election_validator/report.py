"""Structured outputs produced by :class:`LeaderElectionVerifier`."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# Verdict reason codes.  Every non-``ok`` code describes one way an instance
# wrote status for a resource it did not currently own.
OK = "ok"
WRONG_HOLDER = "wrong_holder"
NO_HOLDER = "no_holder"
LEASE_EXPIRED = "lease_expired"
STALE_LEASE_VIEW = "stale_lease_view"
STALE_RESOURCE_VERSION = "stale_resource_version"


@dataclass
class Verdict:
    """Ownership decision and write-back outcome for one reconcile event."""

    tick: int
    instance: str
    resource: str
    now_local: int
    owns_truth: bool
    believes_owner: bool
    accepted: bool
    reason: str
    detail: str
    observed_holder: Optional[str]
    observed_renew_time: Optional[int]
    observed_resource_version: int
    server_holder: Optional[str]
    server_renew_time: Optional[int]
    server_resource_version: int
    resource_version: int
    overwrite: bool = False
    overwrites_instance: Optional[str] = None
    overwrites_tick: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class LeaderInterval:
    """One continuous interval during which a holder kept the lease valid."""

    holder: str
    start_tick: int
    end_tick: Optional[int]
    expires_at: int
    start_resource_version: int
    end_resource_version: Optional[int]
    ended_by: str
    active_at_end: bool

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class RecoveryAction:
    """A concrete remediation the controller should take."""

    tick: int
    instance: str
    severity: str
    action: str
    reason: str
    detail: str

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Report:
    """Full simulation result."""

    verdicts: List[Verdict] = field(default_factory=list)
    leader_intervals: List[LeaderInterval] = field(default_factory=list)
    recovery_actions: List[RecoveryAction] = field(default_factory=list)

    @property
    def unauthorized_writes(self) -> List[Verdict]:
        return [v for v in self.verdicts if not v.accepted]

    @property
    def overwrites(self) -> List[Verdict]:
        return [v for v in self.verdicts if v.overwrite]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "verdicts": [v.to_dict() for v in self.verdicts],
            "leader_intervals": [i.to_dict() for i in self.leader_intervals],
            "recovery_actions": [a.to_dict() for a in self.recovery_actions],
            "unauthorized_write_count": len(self.unauthorized_writes),
            "overwrite_count": len(self.overwrites),
        }
