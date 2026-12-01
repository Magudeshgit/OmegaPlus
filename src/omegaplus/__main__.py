"""Module entrypoint (`python -m omegaplus`) with Windows spawn guard."""

from __future__ import annotations

import multiprocessing
import sys

from omegaplus.cli import main

if __name__ == "__main__":
    multiprocessing.freeze_support()
    sys.exit(main())
