"""Consistent logging across CLI runs, notebooks and Airflow tasks."""

from __future__ import annotations

import logging
import os
import sys
import warnings
from pathlib import Path

FORMAT = "%(asctime)s %(levelname)-7s %(name)-28s %(message)s"
DATEFMT = "%H:%M:%S"


def configure(level: str | None = None, *, log_file: Path | None = None) -> None:
    level_name = (level or os.environ.get("SUKA_LOG_LEVEL", "INFO")).upper()
    root = logging.getLogger()
    root.setLevel(getattr(logging, level_name, logging.INFO))

    for handler in list(root.handlers):
        root.removeHandler(handler)

    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(logging.Formatter(FORMAT, DATEFMT))
    root.addHandler(stream)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(logging.Formatter(FORMAT, DATEFMT))
        root.addHandler(file_handler)

    # These libraries log a line per HTTP call or per metric at INFO, which
    # buries the pipeline's own output.
    for noisy in ("kafka", "chromadb", "httpx", "urllib3", "great_expectations", "sentence_transformers"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    # huggingface_hub warns on every model load that the request is
    # unauthenticated. It is advice about rate limits, not a problem: the
    # models here are public and cached after the first run. Left alone it is
    # the first thing printed by every command.
    for chatty in ("huggingface_hub", "transformers", "filelock"):
        logging.getLogger(chatty).setLevel(logging.ERROR)
    warnings.filterwarnings("ignore", message=r".*unauthenticated requests.*")
    warnings.filterwarnings("ignore", category=FutureWarning, module="sentence_transformers")
