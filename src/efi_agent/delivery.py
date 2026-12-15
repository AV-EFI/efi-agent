"""Deliver AVefi records from Python, e.g. from a converter.

The command line uses the same functions. A converter such as
collections2efi calls :func:`deliver` with the records it produced and
reads the PIDs from the journal afterwards::

    from efi_agent import deliver

    result = deliver(
        records,
        api_url=API_URLS["testbed"],
        username="21.11155/SDK",
        password=password,
        journal_path="sdk-pids.json",
    )
    if not result:
        ...

Records are AVefi JSON documents as dicts. Schema objects from
``avefi_schema.model_pydantic_v2`` are accepted as well and converted.
"""

from collections.abc import Iterable
import json
import logging
import pathlib

from avefi_validate import CheckResult

from .packaging import (
    Package,
    apply_journal,
    connected_groups,
    journal_pids,
    pack,
    parse_record,
)
from .submission_client import SubmissionClient
from .submit import (
    API_URLS,
    MAX_BYTES,
    MAX_RECORDS,
    RunResult,
    check_api_url,
    check_records,
    collect_submissions,
    read_json,
    run_submissions,
    state_path_for,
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

log = logging.getLogger(__name__)


class InvalidRecords(Exception):
    """The records failed the local checks; nothing was sent.

    Attributes
    ----------
    result : avefi_validate.CheckResult
        The diagnostics, with the numbers of invalid records and of
        records depending on them.

    """

    def __init__(self, result: CheckResult):
        self.result = result
        super().__init__(
            f"{result.invalid} invalid records, {result.dependants}"
            f" dependants, {len(result.diagnostics)} diagnostics"
        )


def _as_dicts(records: Iterable) -> list[dict]:
    """Return ``records`` as JSON dicts, converting schema objects."""
    converted = []
    for record in records:
        if hasattr(record, "model_dump"):
            record = record.model_dump(mode="json", exclude_none=True)
        converted.append(json.loads(json.dumps(record)))
    return converted


def prepare(
    records: Iterable,
    journal: list[dict] | None = None,
    *,
    check: bool = True,
    max_records: int = MAX_RECORDS,
    max_bytes: int = MAX_BYTES,
) -> list[Package]:
    """Check ``records`` and split them into submissions.

    Records whose local identifier has a PID in ``journal`` become
    updates of that PID. Records that reference each other stay in the
    same submission.

    Parameters
    ----------
    records : iterable of dict or schema objects
        The AVefi records to deliver.
    journal : list of dict, optional
        Entries of a PID journal, as written by :func:`deliver`.
    check : bool
        Run the checks of the API locally first.
    max_records, max_bytes : int
        Limits of one submission; at most the limits of the API.

    Returns
    -------
    list of Package
        The submissions, each with ``body`` (bytes to POST) and
        ``record_count``.

    Raises
    ------
    InvalidRecords
        The records failed the local checks.
    efi_agent.packaging.PackagingError
        Records that reference each other exceed the limits together.

    """
    if not 0 < max_records <= MAX_RECORDS or not 0 < max_bytes <= MAX_BYTES:
        raise ValueError(
            f"Limits must be at most {MAX_RECORDS} records and"
            f" {MAX_BYTES} bytes"
        )
    records = _as_dicts(records)
    originals = json.loads(json.dumps(records))
    assigned = apply_journal(records, journal_pids(journal or []))
    log.info(
        "Read %s records, %s of them already have a PID in the journal",
        len(records),
        assigned,
    )
    if check:
        result = check_records([parse_record(r) for r in records])
        if not result.passed:
            raise InvalidRecords(result)
    else:
        log.warning("Local checks skipped")
    packages = pack(
        records,
        connected_groups(records),
        max_records,
        max_bytes,
        originals=originals,
    )
    log.info("Split into %s submissions", len(packages))
    return packages


def _client(api_url: str, username: str, password: str) -> SubmissionClient:
    try:
        check_api_url(api_url)
    except Exception as exc:
        raise ValueError(str(exc)) from exc
    return SubmissionClient(api_url, username, password)


def deliver(
    records: Iterable,
    *,
    api_url: str,
    username: str,
    password: str,
    journal_path: str | pathlib.Path,
    state_path: str | pathlib.Path | None = None,
    check: bool = True,
    wait: bool = True,
    timeout: float | None = None,
    max_records: int = MAX_RECORDS,
    max_bytes: int = MAX_BYTES,
    max_in_flight: int = 4,
    poll_interval: float = 5.0,
) -> RunResult:
    """Check, split and submit ``records``; collect the PIDs.

    This is ``efi-agent submit`` without the command line. The journal
    at ``journal_path`` is read first and extended with the result of
    each finished submission; the state file next to it lets a second
    call resume instead of submitting again.

    Parameters
    ----------
    records : iterable of dict or schema objects
        The AVefi records to deliver.
    api_url : str
        Base URL of the API including the version, e.g.
        ``API_URLS["testbed"]``. Must use HTTPS except for localhost.
    username, password : str
        Handle of the data provider and its password.
    journal_path : str or pathlib.Path
        PID journal to read and extend.
    state_path : str or pathlib.Path, optional
        Default: the journal path with ``.state.json`` appended.
    check : bool
        Run the checks of the API locally first.
    wait : bool
        Wait until the API has finished the submissions.
    timeout : float, optional
        Stop waiting after this many seconds.
    max_records, max_bytes, max_in_flight, poll_interval
        As the options of ``efi-agent submit``.

    Returns
    -------
    RunResult
        True in a boolean context when every submission succeeded;
        ``exit_code`` gives the code the command line would exit with.

    Raises
    ------
    InvalidRecords
        The records failed the local checks; nothing was sent.
    ValueError
        The address does not use HTTPS, or the limits are too high.

    """
    journal_path = pathlib.Path(journal_path)
    state_path = pathlib.Path(state_path or state_path_for(journal_path))
    pid_journal = read_json(journal_path, [])
    packages = prepare(
        records,
        pid_journal,
        check=check,
        max_records=max_records,
        max_bytes=max_bytes,
    )
    with _client(api_url, username, password) as client:
        return run_submissions(
            client,
            packages,
            pid_journal,
            journal_path,
            state_path,
            max_in_flight=max_in_flight,
            poll_interval=poll_interval,
            wait=wait,
            timeout=timeout,
        )


def collect(
    *,
    api_url: str,
    username: str,
    password: str,
    journal_path: str | pathlib.Path,
    state_path: str | pathlib.Path | None = None,
    tokens: Iterable[str] = (),
    wait: bool = False,
    timeout: float | None = None,
    poll_interval: float = 5.0,
) -> RunResult:
    """Collect results the API had not finished; ``efi-agent status``.

    Without ``tokens``, every submission of the state file that has not
    finished is asked about. PIDs of finished submissions are added to
    the journal.
    """
    journal_path = pathlib.Path(journal_path)
    state_path = pathlib.Path(state_path or state_path_for(journal_path))
    pid_journal = read_json(journal_path, [])
    with _client(api_url, username, password) as client:
        return collect_submissions(
            client,
            pid_journal,
            journal_path,
            state_path,
            tokens=tuple(tokens),
            wait=wait,
            poll_interval=poll_interval,
            timeout=timeout,
        )
