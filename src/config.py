from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

ROOT_DIR: Path = Path(__file__).resolve().parent.parent
DATA_DIR: Path = ROOT_DIR / "data"
RAW_DATA_DIR: Path = DATA_DIR / "raw"
PROCESSED_DATA_DIR: Path = DATA_DIR / "processed"


def configure_logging(level: int = logging.INFO) -> None:
    """Configure a simple console logger for the project."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )


def get_output_path(filename: str, processed: bool = False) -> Path:
    """Return the full path for a generated data file."""
    base_dir = PROCESSED_DATA_DIR if processed else RAW_DATA_DIR
    return base_dir / filename
