"""Deterministic RNG substreams keyed by stable identifiers (PLAN §7.0)."""

from __future__ import annotations

import hashlib
from typing import Any

import numpy as np

from omegaplus.core.types import OpType

# Fixed integer codes ensure deterministic SeedSequence entropy across processes.
OP_TYPE_CODES: dict[OpType, int] = {op: idx for idx, op in enumerate(OpType)}


def _encode_id(value: int | str | None, name: str) -> int:
    """Encode an optional integer or string identifier into a non-negative integer."""
    if value is None:
        return 0
    if isinstance(value, int) and not isinstance(value, bool):
        if value < 0:
            raise ValueError(f"{name} must be >= 0 or None, got {value}")
        return value + 1
    if isinstance(value, str):
        digest = hashlib.blake2b(value.encode("utf-8"), digest_size=4).digest()
        return 1_000_000_000 + int.from_bytes(digest, "big")
    raise TypeError(f"{name} must be int, str, or None, got {type(value).__name__}")


def describe_rng_scheme() -> dict[str, Any]:
    """Return metadata describing the RNG substream derivation for `manifest.json`."""
    return {
        "generator": "numpy.random.PCG64",
        "seeding": "numpy.random.SeedSequence",
        "entropy_tuple": [
            "master_seed",
            "op_type_code",
            "scheduler_key",
            "job_key",
            "attempt_no",
            "sub_index",
        ],
        "op_type_codes": {op.value: code for op, code in OP_TYPE_CODES.items()},
        "id_encoding": "None -> 0; non-negative int x -> x + 1; str -> 1e9 + uint32(blake2b)",
    }


class RNGManager:
    """Produces independent NumPy Generators keyed by stable simulation coordinates."""

    __slots__ = ("master_seed",)

    def __init__(self, master_seed: int) -> None:
        if isinstance(master_seed, bool) or not isinstance(master_seed, int) or master_seed < 0:
            raise ValueError(f"master_seed must be a non-negative integer, got {master_seed!r}")
        self.master_seed = master_seed

    def entropy_tuple(
        self,
        op_type: OpType | str,
        *,
        scheduler_id: int | str | None = None,
        job_id: int | None = None,
        attempt_no: int = 0,
        sub_index: int = 0,
    ) -> tuple[int, int, int, int, int, int]:
        """Compute the exact non-negative SeedSequence entropy tuple."""
        op = op_type if isinstance(op_type, OpType) else OpType(op_type)
        if attempt_no < 0:
            raise ValueError(f"attempt_no must be >= 0, got {attempt_no}")
        if sub_index < 0:
            raise ValueError(f"sub_index must be >= 0, got {sub_index}")
        return (
            self.master_seed,
            OP_TYPE_CODES[op],
            _encode_id(scheduler_id, "scheduler_id"),
            _encode_id(job_id, "job_id"),
            attempt_no,
            sub_index,
        )

    def stream(
        self,
        op_type: OpType | str,
        *,
        scheduler_id: int | str | None = None,
        job_id: int | None = None,
        attempt_no: int = 0,
        sub_index: int = 0,
    ) -> np.random.Generator:
        """Create an independent `np.random.Generator` for `(op_type, scheduler, job, attempt, sub)`."""
        entropy = self.entropy_tuple(
            op_type,
            scheduler_id=scheduler_id,
            job_id=job_id,
            attempt_no=attempt_no,
            sub_index=sub_index,
        )
        return np.random.Generator(np.random.PCG64(np.random.SeedSequence(entropy)))
