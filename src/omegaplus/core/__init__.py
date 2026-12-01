"""Core simulation primitives: event engine, RNG substreams, types, benchmark."""

from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager, describe_rng_scheme
from omegaplus.core.types import (
    BenchConfig,
    BenchPointResult,
    BenchReport,
    ConflictKnowledgeLabel,
    ConflictMode,
    ConflictPolicy,
    EventKind,
    GossipContent,
    OpType,
    OutcomeLabel,
    SyncMode,
    TxnMode,
)

__all__ = [
    "BenchConfig",
    "BenchPointResult",
    "BenchReport",
    "ConflictKnowledgeLabel",
    "ConflictMode",
    "ConflictPolicy",
    "EventEngine",
    "EventKind",
    "GossipContent",
    "OpType",
    "OutcomeLabel",
    "RNGManager",
    "SyncMode",
    "TxnMode",
    "describe_rng_scheme",
]
