"""Per-process logging setup.

Each process configures the root logger once, so that every module logger in
the process (raft.election, raft.networking.peer_client, chat_server.server,
...) is captured. Records go to the console.
"""

from __future__ import annotations

import logging

from config import LoggingConfig

# Marks the handler this module installs, so setup_logging stays idempotent.
_HANDLER_MARKER = "_chatservice_handler"


def setup_logging(name: str, config: LoggingConfig) -> logging.Logger:
    """Configure console logging for one process and return its named logger.

    The handler is attached to the root logger so that messages from every
    module logger propagate to it.
    """
    root = logging.getLogger()
    root.setLevel(config.level)

    if not any(getattr(handler, _HANDLER_MARKER, False) for handler in root.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(config.format))
        setattr(handler, _HANDLER_MARKER, True)
        root.addHandler(handler)

    return logging.getLogger(name)
