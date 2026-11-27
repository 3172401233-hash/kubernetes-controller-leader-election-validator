"""Offline leader-election / lease ownership validator.

The package is a pure-Python state machine.  It never opens a network
connection and never talks to a real Kubernetes cluster; every clock value
and every API interaction is supplied as an explicit logical event.
"""

from .models import (
    Lease,
    LeaseSpec,
    WatcherEvent,
    Reconcile,
    RenewAttempt,
    AcquireAttempt,
    RestartInstance,
    SetClockSkew,
    StatusWrite,
)
from .verifier import LeaderElectionVerifier
from .report import Verdict, RecoveryAction

__all__ = [
    "Lease",
    "LeaseSpec",
    "WatcherEvent",
    "Reconcile",
    "RenewAttempt",
    "AcquireAttempt",
    "RestartInstance",
    "SetClockSkew",
    "StatusWrite",
    "LeaderElectionVerifier",
    "Verdict",
    "RecoveryAction",
]
