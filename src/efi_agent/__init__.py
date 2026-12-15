"""Client of the AVefi submission API; see :mod:`efi_agent.delivery`."""

from .delivery import (
    API_URLS,
    MAX_BYTES,
    MAX_RECORDS,
    InvalidRecords,
    RunResult,
    collect,
    deliver,
    prepare,
)

__all__ = [
    "API_URLS",
    "InvalidRecords",
    "MAX_BYTES",
    "MAX_RECORDS",
    "RunResult",
    "collect",
    "deliver",
    "prepare",
]
