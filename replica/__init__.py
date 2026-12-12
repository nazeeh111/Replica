"""Replica, an evidence-bounded Valkey Streams simulator."""

__version__ = "0.1.0"

from .bench import example
from .evidence import check, profile
from .server import Replica
from .streams import Unsupported

__all__ = ["Replica", "Unsupported", "check", "example", "profile"]
