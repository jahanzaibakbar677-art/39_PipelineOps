"""Structured logging setup shared by the CLI and library code."""

from __future__ import annotations

import logging
from pathlib import Path

_CONFIGURED = False


def get_logger(name: str = "pipelineops", log_dir: str | Path = "logs") -> logging.Logger:
    global _CONFIGURED
    logger = logging.getLogger(name)

    if not _CONFIGURED:
        log_path = Path(log_dir)
        log_path.mkdir(parents=True, exist_ok=True)

        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        file_handler = logging.FileHandler(log_path / "pipelineops.log", encoding="utf-8")
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        root = logging.getLogger("pipelineops")
        root.setLevel(logging.INFO)
        root.addHandler(file_handler)
        root.addHandler(stream_handler)
        root.propagate = False

        _CONFIGURED = True

    return logger
