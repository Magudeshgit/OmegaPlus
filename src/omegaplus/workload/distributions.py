"""Parametric and empirical CDF distribution samplers (PLAN §7.5)."""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Literal

import numpy as np
from pydantic import BaseModel, Field, model_validator

_EMPIRICAL_CACHE: dict[tuple[str, str | int, str | None, float], np.ndarray] = {}


def _load_empirical_values(
    file_path: str,
    column: int | str,
    delimiter: str | None,
    value_scale: float,
) -> np.ndarray:
    key = (str(Path(file_path).resolve()), column, delimiter, float(value_scale))
    cached = _EMPIRICAL_CACHE.get(key)
    if cached is not None:
        return cached

    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Empirical CDF file not found: {file_path}")

    values: list[float] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        if isinstance(column, str):
            reader = csv.DictReader(handle, delimiter=delimiter or ",")
            if reader.fieldnames is None or column not in reader.fieldnames:
                raise ValueError(f"Column {column!r} not found in {file_path}")
            for row in reader:
                raw = (row[column] or "").strip()
                if raw:
                    values.append(float(raw) * value_scale)
        else:
            for line in handle:
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                parts = stripped.split(delimiter) if delimiter else stripped.split()
                if column >= len(parts):
                    raise ValueError(
                        f"Column index {column} out of bounds in {file_path}: {stripped!r}"
                    )
                values.append(float(parts[column]) * value_scale)

    if not values:
        raise ValueError(f"No numeric values loaded from empirical CDF file: {file_path}")

    arr = np.sort(np.asarray(values, dtype=np.float64))
    _EMPIRICAL_CACHE[key] = arr
    return arr


class DistributionSpec(BaseModel):
    """Config-validated probability distribution for workload attributes."""

    kind: Literal["exponential", "lognormal", "pareto", "empirical_cdf"] = Field(
        description="Distribution family."
    )
    mean: float | None = Field(default=None, gt=0.0, description="Mean for exponential.")
    median: float | None = Field(default=None, gt=0.0, description="Median for lognormal.")
    mu: float | None = Field(default=None, description="Log-space mean for lognormal.")
    sigma: float | None = Field(default=None, gt=0.0, description="Log-space std for lognormal.")
    scale: float | None = Field(default=None, gt=0.0, description="Minimum scale x_m for pareto.")
    shape: float | None = Field(default=None, gt=0.0, description="Tail index alpha for pareto.")
    file: str | None = Field(default=None, description="Path to empirical CDF data file.")
    column: int | str = Field(default=0, description="Column index or header name.")
    delimiter: str | None = Field(default=None, description="Optional field delimiter.")
    value_scale: float = Field(default=1.0, gt=0.0, description="Multiplier for empirical values.")
    min_value: float | None = Field(default=None, ge=0.0, description="Optional lower bound.")
    max_value: float | None = Field(default=None, gt=0.0, description="Optional upper bound.")

    @model_validator(mode="after")
    def _validate_params(self) -> DistributionSpec:
        if self.kind == "exponential":
            if self.mean is None:
                raise ValueError("exponential distribution requires 'mean'")
        elif self.kind == "lognormal":
            if self.sigma is None or (self.median is None and self.mu is None):
                raise ValueError("lognormal requires 'sigma' and either 'median' or 'mu'")
        elif self.kind == "pareto":
            if self.scale is None or self.shape is None:
                raise ValueError("pareto requires 'scale' (x_m) and 'shape' (alpha)")
        elif self.kind == "empirical_cdf":
            if not self.file:
                raise ValueError("empirical_cdf requires 'file'")
        if (
            self.min_value is not None
            and self.max_value is not None
            and self.min_value > self.max_value
        ):
            raise ValueError("min_value must be <= max_value")
        return self

    def _draw_raw(self, rng: np.random.Generator) -> float:
        if self.kind == "exponential":
            assert self.mean is not None
            return float(rng.exponential(self.mean))
        if self.kind == "lognormal":
            assert self.sigma is not None
            mu = self.mu if self.mu is not None else math.log(float(self.median))
            return float(rng.lognormal(mean=mu, sigma=self.sigma))
        if self.kind == "pareto":
            assert self.scale is not None and self.shape is not None
            return float(self.scale * (1.0 + rng.pareto(self.shape)))
        if self.kind == "empirical_cdf":
            assert self.file is not None
            arr = _load_empirical_values(self.file, self.column, self.delimiter, self.value_scale)
            u = float(rng.uniform(0.0, 1.0))
            pos = u * (arr.size - 1)
            lo = int(math.floor(pos))
            hi = int(math.ceil(pos))
            if lo == hi:
                return float(arr[lo])
            frac = pos - lo
            return float(arr[lo] + frac * (arr[hi] - arr[lo]))
        raise ValueError(f"Unsupported distribution kind: {self.kind}")  # pragma: no cover

    def sample_positive(
        self,
        rng: np.random.Generator,
        *,
        upper_cap: float | None = None,
    ) -> float:
        """Sample a strictly positive float respecting `[min_value, min(max_value, upper_cap)]`."""
        hi = self.max_value
        if upper_cap is not None:
            hi = upper_cap if hi is None else min(hi, upper_cap)
        lo = self.min_value if self.min_value is not None else 1e-6
        if hi is not None and lo > hi:
            lo = min(lo, hi)

        for _ in range(32):
            val = self._draw_raw(rng)
            if val <= 0.0:
                continue
            if self.min_value is not None and val < self.min_value:
                continue
            if hi is not None and val > hi:
                continue
            return val

        val = max(lo, self._draw_raw(rng))
        if hi is not None:
            val = min(val, hi)
        return max(1e-6, val)

    def sample_int(self, rng: np.random.Generator, *, minimum: int = 1) -> int:
        """Sample a positive integer count (rounded up, capped by `max_value` if set)."""
        val = self.sample_positive(rng)
        n = max(minimum, int(math.ceil(val)))
        if self.max_value is not None:
            n = min(n, max(minimum, int(self.max_value)))
        return n
