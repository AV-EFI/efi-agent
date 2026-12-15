"""``efi-agent submit`` and ``status``: the submission API client."""

from dataclasses import dataclass
from datetime import UTC, datetime
import json
import logging
import os
import pathlib
import sys
import time
from urllib.parse import urlsplit

from avefi_validate import (
    PLACEHOLDER_ISSUER_ID,
    CheckResult,
    get_schema_validator,
    pass_checks,
)
import click

from .cli import cli_main
from .packaging import (
    PackagingError,
    apply_journal,
    connected_groups,
    journal_pids,
    load_records,
    pack,
    parse_record,
)
from .submission_client import (
    FINISHED,
    AuthenticationFailed,
    PayloadTooLarge,
    QueueFull,
    Rejected,
    SubmissionClient,
    SubmissionError,
)

log = logging.getLogger(__name__)
PASSWORD_ENV = "EFI_AGENT_PASSWORD"
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
MAX_REPORTED_DIAGNOSTICS = 20
# Limits of one submission, as configured in the API
# (SUBMISSION_MAX_RECORDS and SUBMISSION_MAX_BODY_BYTES).
MAX_RECORDS = 2000
MAX_BYTES = 10 * 1024 * 1024
API_URLS = {
    "testbed": "https://testbed.av-efi.net/rest/v1",
    "production": "https://www.av-efi.net/rest/v1",
}


def check_records(records: list) -> CheckResult:
    """Check parsed records with the rules the API applies on intake."""
    return pass_checks(
        records,
        get_schema_validator(),
        placeholder_issuer_id=PLACEHOLDER_ISSUER_ID,
    )


def resolve_api_url(env: str | None, api_url: str | None) -> str:
    """Return the API address from ``--api-url`` or ``--env``.

    There is deliberately no default, so nobody delivers to production
    by accident.

    Raises
    ------
    click.UsageError
        Neither option was given.

    """
    url = api_url or API_URLS.get(env or "")
    if not url:
        raise click.UsageError(
            "Choose the API with --env testbed or --env production"
            " (or give --api-url)"
        )
    check_api_url(url)
    return url


def check_api_url(url: str) -> None:
    """Refuse API addresses that would send the password unencrypted.

    Plain HTTP is accepted for local test servers only.

    Raises
    ------
    click.BadParameter
        The address does not use HTTPS or has no host.

    """
    parts = urlsplit(url)
    if not parts.hostname:
        raise click.BadParameter(
            f"{url!r} is not a URL", param_hint="--api-url"
        )
    if parts.scheme == "https":
        return
    if parts.scheme == "http" and parts.hostname in LOCAL_HOSTS:
        return
    raise click.BadParameter(
        f"{url!r} must start with https://, otherwise the password would be"
        " sent unencrypted",
        param_hint="--api-url",
    )


def _read_json(path: pathlib.Path, default):
    if not path.exists() or path.stat().st_size == 0:
        return default
    with path.open() as f:
        return json.load(f)


def _write_json(path: pathlib.Path, data) -> None:
    """Write ``data`` atomically, so an interrupted run leaves no stub."""
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")
    tmp.replace(path)


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _describe(diagnostic: dict) -> str:
    """One line for a validator diagnostic: record, place, message."""
    where = " ".join(
        str(diagnostic[k]) for k in ("record", "pointer") if diagnostic.get(k)
    )
    message = diagnostic.get("message") or diagnostic.get("code", "")
    return f"{where}: {message}" if where else str(message)


def _report_rejection(label: str, exc: Rejected) -> None:
    body = exc.body
    log.error(
        "%s rejected: %s (invalid: %s, dependants: %s)",
        label,
        body.get("detail"),
        body.get("invalid"),
        body.get("dependants"),
    )
    for diagnostic in body.get("diagnostics", [])[:MAX_REPORTED_DIAGNOSTICS]:
        log.error("  %s", _describe(diagnostic))


def _check_or_exit(records: list[dict]) -> None:
    """Run the local checks; report the problems and exit if any."""
    try:
        result = check_records([parse_record(r) for r in records])
    except Exception:
        log.exception("Could not parse the records")
        sys.exit(1)
    if result.passed:
        return
    log.error(
        "The records failed the checks (%s diagnostics, %s invalid"
        " records, %s dependants); nothing submitted",
        len(result.diagnostics),
        result.invalid,
        result.dependants,
    )
    for diagnostic in result.diagnostics[:MAX_REPORTED_DIAGNOSTICS]:
        log.error("  %s", _describe(diagnostic.to_dict()))
    if len(result.diagnostics) > MAX_REPORTED_DIAGNOSTICS:
        log.error(
            "  ... and %s more",
            len(result.diagnostics) - MAX_REPORTED_DIAGNOSTICS,
        )
    log.error(
        "'avefi-validate --remove-invalid FILE' drops invalid records"
        " and their dependants"
    )
    sys.exit(1)


def merge_journal(journal: list[dict], token: str, entries) -> int:
    """Append succeeded journal entries of a job; return how many."""
    known = {
        (e.get("action"), e.get("pid"), e.get("local_id")) for e in journal
    }
    added = 0
    for entry in entries:
        if entry.get("outcome") != "succeeded":
            continue
        key = (entry.get("action"), entry.get("pid"), entry.get("local_id"))
        if key in known:
            continue
        known.add(key)
        journal.append(
            {
                "outcome": "succeeded",
                "action": entry.get("action"),
                "pid": entry.get("pid"),
                "local_id": entry.get("local_id"),
                "record_type": entry.get("record_type"),
                "submission": token,
            }
        )
        added += 1
    return added


EXIT_PENDING = 3


@dataclass
class RunResult:
    """Outcome of submitting or collecting.

    Attributes
    ----------
    problems : int
        Submissions that were rejected or failed, and API errors.
    pending : int
        Submissions the API is still working on.
    timed_out : bool
        Waiting stopped at ``--timeout`` with submissions pending.

    """

    problems: int = 0
    pending: int = 0
    timed_out: bool = False

    def __bool__(self) -> bool:
        """Return whether the run ended without problems or timeout."""
        return self.problems == 0 and not self.timed_out

    @property
    def exit_code(self) -> int:
        """Exit code: 0 done, 1 problems, 3 still pending at timeout."""
        if self.problems:
            return 1
        return EXIT_PENDING if self.timed_out else 0


class _Run:
    """Submissions of one journal: state file, PID journal, polling."""

    def __init__(
        self,
        client: SubmissionClient,
        pid_journal: list[dict],
        journal_path: pathlib.Path,
        state_path: pathlib.Path,
    ):
        self.client = client
        self.pid_journal = pid_journal
        self.journal_path = journal_path
        self.state_path = state_path
        self.state = _read_json(state_path, {"submissions": {}})
        self.jobs = self.state.setdefault("submissions", {})
        self.labels = {}
        self.in_flight = {}
        self.to_send = []
        self.problems = 0

    def label(self, key: str) -> str:
        if key not in self.labels:
            token = self.jobs.get(key, {}).get("token", "")
            self.labels[key] = f"Submission {token[:8] or key[:8]}"
        return self.labels[key]

    def save(self) -> None:
        _write_json(self.state_path, self.state)

    def plan(self, packages) -> None:
        """Sort ``packages`` into done, still running and to be sent."""
        for number, package in enumerate(packages, 1):
            self.labels[package.key] = f"Submission {number}"
            job = self.jobs.get(package.key, {})
            if job.get("status") == "succeeded":
                log.info("%s already succeeded", self.label(package.key))
            elif _unfinished(job):
                self.in_flight[package.key] = job["token"]
            else:
                self.to_send.append(package)

    def resume_unfinished(self) -> None:
        """Follow every submission of the state file not finished yet."""
        for key, job in self.jobs.items():
            if _unfinished(job):
                self.in_flight[key] = job["token"]

    def track(self, token: str) -> None:
        """Follow the submission ``token``, adding it to the state."""
        key = next(
            (k for k, job in self.jobs.items() if job.get("token") == token),
            None,
        )
        if key is None:
            key = f"token:{token}"
            self.jobs[key] = {"token": token, "status": "queued"}
        if self.jobs[key].get("status") not in FINISHED:
            self.in_flight[key] = token
        else:
            log.info(
                "%s already %s", self.label(key), self.jobs[key]["status"]
            )

    def send_ready(self, max_in_flight: int) -> None:
        """Submit packages while fewer than ``max_in_flight`` are queued."""
        while self.to_send and len(self.in_flight) < max_in_flight:
            package = self.to_send[0]
            label = self.label(package.key)
            try:
                accepted = self.client.submit(package.body)
            except QueueFull as exc:
                log.info("API queue is full (%s), waiting", exc)
                return
            except Rejected as exc:
                _report_rejection(label, exc)
                self.jobs[package.key] = {
                    "status": "rejected",
                    "records": package.record_count,
                    "detail": exc.body.get("detail"),
                    "updated_at": _now(),
                }
                self.save()
                self.to_send.pop(0)
                self.problems += 1
                continue
            self.jobs[package.key] = {
                "token": accepted.token,
                "status": accepted.status,
                "records": package.record_count,
                "submitted_at": _now(),
            }
            self.save()
            self.in_flight[package.key] = accepted.token
            self.to_send.pop(0)
            log.info(
                "%s accepted: %s records, token %s",
                label,
                package.record_count,
                accepted.token,
            )

    def poll_once(self) -> None:
        """Ask for the status of each submission in flight once.

        Finished submissions get their journal entries copied into the
        PID journal.
        """
        for key, token in list(self.in_flight.items()):
            status = self.client.status(token)
            job = self.jobs[key]
            job["status"] = status["status"]
            job["updated_at"] = _now()
            if status["status"] not in FINISHED:
                log.debug("%s is %s", self.label(key), status["status"])
                self.save()
                continue
            entries = self.client.journal(token)
            added = merge_journal(self.pid_journal, token, entries)
            _write_json(self.journal_path, self.pid_journal)
            job["completed_operations"] = status.get("completed_operations")
            job["failed_operations"] = status.get("failed_operations")
            del self.in_flight[key]
            if status["status"] == "succeeded":
                log.info(
                    "%s succeeded, %s journal entries", self.label(key), added
                )
            else:
                self.problems += 1
                job["failure_code"] = status.get("failure_code")
                job["failure_message"] = status.get("failure_message")
                log.error(
                    "%s failed: %s (%s); %s operations had succeeded and"
                    " are in the journal, run again to retry the rest",
                    self.label(key),
                    status.get("failure_message"),
                    status.get("failure_code"),
                    added,
                )
                for entry in entries:
                    if entry.get("outcome") == "failed":
                        log.error(
                            "  %s %s: %s",
                            entry.get("record_type") or "",
                            entry.get("local_id") or entry.get("pid"),
                            entry.get("error_message"),
                        )
            self.save()

    def result(self, timed_out: bool = False) -> RunResult:
        pending = len(self.in_flight)
        if timed_out and pending:
            log.warning(
                "Stopped waiting: %s submissions are still being processed."
                " Run 'efi-agent status' with the same journal to collect"
                " their results",
                pending,
            )
        elif pending:
            log.info(
                "%s submissions are still being processed; run 'efi-agent"
                " status' with the same journal to collect their results",
                pending,
            )
        return RunResult(self.problems, pending, timed_out and pending > 0)


def _unfinished(job: dict) -> bool:
    return bool(job.get("token")) and job.get("status") not in (
        *FINISHED,
        "rejected",
    )


def _deadline(timeout: float | None, clock) -> float | None:
    return None if timeout is None else clock() + timeout


def _expired(deadline: float | None, clock) -> bool:
    return deadline is not None and clock() >= deadline


def run_submissions(
    client: SubmissionClient,
    packages,
    pid_journal: list[dict],
    journal_path: pathlib.Path,
    state_path: pathlib.Path,
    *,
    max_in_flight: int,
    poll_interval: float,
    wait: bool,
    timeout: float | None = None,
    sleep=time.sleep,
    clock=time.monotonic,
) -> RunResult:
    """Submit ``packages``, follow the jobs and update journal and state.

    With ``wait`` the submissions are followed until the API has
    finished them, or until ``timeout`` seconds have passed.

    Returns
    -------
    RunResult
        True in a boolean context if every package succeeded (or, with
        ``wait=False``, was accepted).

    """
    run = _Run(client, pid_journal, journal_path, state_path)
    run.plan(packages)
    deadline = _deadline(timeout, clock)
    timed_out = False
    try:
        while run.to_send or (wait and run.in_flight):
            run.send_ready(max_in_flight)
            if not wait:
                if run.to_send:
                    sleep(poll_interval)
                continue
            if _expired(deadline, clock):
                timed_out = True
                break
            sleep(poll_interval)
            run.poll_once()
    except AuthenticationFailed as exc:
        log.error("%s", exc)
        run.problems += 1
    except (PayloadTooLarge, SubmissionError) as exc:
        log.error("%s; run again to resume", exc)
        run.problems += 1
    finally:
        run.save()
    return run.result(timed_out)


def collect_submissions(
    client: SubmissionClient,
    pid_journal: list[dict],
    journal_path: pathlib.Path,
    state_path: pathlib.Path,
    *,
    tokens=(),
    wait: bool,
    poll_interval: float,
    timeout: float | None = None,
    sleep=time.sleep,
    clock=time.monotonic,
) -> RunResult:
    """Ask the API about submitted records and update journal and state.

    Without ``tokens``, every submission of the state file that has not
    finished is asked about. Each is asked once, or with ``wait`` until
    it has finished or ``timeout`` seconds have passed.
    """
    run = _Run(client, pid_journal, journal_path, state_path)
    if tokens:
        for token in tokens:
            run.track(token)
    else:
        run.resume_unfinished()
    if not run.in_flight:
        log.info("No submissions waiting for results")
    deadline = _deadline(timeout, clock)
    timed_out = False
    try:
        if run.in_flight:
            run.poll_once()
        while wait and run.in_flight:
            if _expired(deadline, clock):
                timed_out = True
                break
            sleep(poll_interval)
            run.poll_once()
    except AuthenticationFailed as exc:
        log.error("%s", exc)
        run.problems += 1
    except SubmissionError as exc:
        log.error("%s; run again to resume", exc)
        run.problems += 1
    finally:
        run.save()
    return run.result(timed_out)


def _connect(env, api_url, username) -> SubmissionClient:
    """Open a client for the chosen API, asking for the password."""
    url = resolve_api_url(env, api_url)
    if not username:
        raise click.UsageError("--username is required")
    password = os.environ.get(PASSWORD_ENV) or click.prompt(
        "Password", hide_input=True
    )
    return SubmissionClient(url, username, password)


def _api_options(command):
    """Add the options shared by the commands that talk to the API."""
    for option in reversed(
        [
            click.option(
                "-j",
                "--journal",
                type=click.Path(dir_okay=False, writable=True),
                required=True,
                help="PID journal, extended with the results of each"
                " submission. Journals of the former 'push' command work"
                " as well.",
            ),
            click.option(
                "--state",
                type=click.Path(dir_okay=False, writable=True),
                help="File recording the token and status of each"
                " submission. Default: JOURNAL.state.json.",
            ),
            click.option(
                "--env",
                "env",
                type=click.Choice(sorted(API_URLS)),
                envvar="EFI_AGENT_ENV",
                help="AVefi API to talk to: the test environment or"
                " production (env: EFI_AGENT_ENV). There is no default.",
            ),
            click.option(
                "--api-url",
                envvar="EFI_AGENT_API_URL",
                help="Base URL of the API including the version,"
                " overriding --env, e.g."
                " https://testbed.av-efi.net/rest/v1"
                " (env: EFI_AGENT_API_URL).",
            ),
            click.option(
                "-u",
                "--username",
                envvar="EFI_AGENT_USERNAME",
                help="Handle of the data provider used as user name, e.g."
                " 21.11155/TIB (env: EFI_AGENT_USERNAME). The password is"
                f" read from {PASSWORD_ENV} or asked for.",
            ),
            click.option(
                "--poll-interval",
                type=click.FloatRange(min=0),
                default=5.0,
                show_default=True,
                help="Seconds between status requests.",
            ),
            click.option(
                "--timeout",
                type=click.FloatRange(min=0),
                help="Stop waiting after this many seconds; submissions"
                " still being processed can be collected later with"
                " 'efi-agent status' (exit code 3).",
            ),
        ]
    ):
        command = option(command)
    return command


def _paths(journal: str, state: str | None):
    return pathlib.Path(journal), pathlib.Path(
        state or f"{journal}.state.json"
    )


@cli_main.command()
@_api_options
@click.option(
    "--max-records",
    type=click.IntRange(min=1, max=MAX_RECORDS),
    default=MAX_RECORDS,
    show_default=True,
    help="Records per submission.",
)
@click.option(
    "--max-bytes",
    type=click.IntRange(min=1024, max=MAX_BYTES),
    default=MAX_BYTES,
    show_default=True,
    help="Bytes per submission.",
)
@click.option(
    "--max-in-flight",
    type=click.IntRange(min=1),
    default=4,
    show_default=True,
    help="Submissions queued at the API at the same time.",
)
@click.option(
    "--no-wait",
    is_flag=True,
    help="Submit and exit without waiting for the results. Collect them"
    " later with 'efi-agent status'.",
)
@click.option(
    "--no-check",
    is_flag=True,
    help="Skip the local checks and leave them to the API, e.g. when the"
    " API runs a different version of the AVefi schema.",
)
@click.option(
    "--dry-run",
    "dry_run_dir",
    type=click.Path(file_okay=False, writable=True),
    help="Check and split the records, write the submissions as JSON"
    " files to this directory and send nothing.",
)
@click.argument(
    "input_files",
    nargs=-1,
    required=True,
    type=click.Path(dir_okay=False, exists=True),
)
def submit(
    input_files,
    journal,
    state,
    env,
    api_url,
    username,
    poll_interval,
    timeout,
    max_records,
    max_bytes,
    max_in_flight,
    no_wait,
    no_check,
    dry_run_dir,
):
    """Submit AVefi records to the AVefi API, creating or updating PIDs.

    Records are checked with the same rules as on the server, split into
    submissions that keep connected records together, and submitted.
    Local identifiers that already have a PID in the journal are
    submitted as updates of that PID. By default the command waits until
    the API has processed every submission.

    """
    if not dry_run_dir:
        # Fail on missing options before reading and checking the input.
        resolve_api_url(env, api_url)
        if not username:
            raise click.UsageError("--username is required")
    journal_path, state_path = _paths(journal, state)
    pid_journal = _read_json(journal_path, [])

    records = load_records(pathlib.Path(p) for p in input_files)
    originals = json.loads(json.dumps(records))
    assigned = apply_journal(records, journal_pids(pid_journal))
    log.info(
        "Read %s records, %s of them already have a PID in the journal",
        len(records),
        assigned,
    )
    if no_check:
        log.warning("Local checks skipped (--no-check)")
    else:
        _check_or_exit(records)

    try:
        packages = pack(
            records,
            connected_groups(records),
            max_records,
            max_bytes,
            originals=originals,
        )
    except PackagingError as exc:
        log.error("%s", exc)
        sys.exit(1)
    log.info("Split into %s submissions", len(packages))

    if dry_run_dir:
        out = pathlib.Path(dry_run_dir)
        out.mkdir(parents=True, exist_ok=True)
        for number, package in enumerate(packages, 1):
            (out / f"submission-{number:04d}.json").write_bytes(package.body)
            log.info(
                "submission-%04d.json: %s records, %s bytes",
                number,
                package.record_count,
                len(package.body),
            )
        return

    with _connect(env, api_url, username) as client:
        result = run_submissions(
            client,
            packages,
            pid_journal,
            journal_path,
            state_path,
            max_in_flight=max_in_flight,
            poll_interval=poll_interval,
            wait=not no_wait,
            timeout=timeout,
        )
    sys.exit(result.exit_code)


@cli_main.command()
@_api_options
@click.option(
    "--token",
    "tokens",
    multiple=True,
    help="Ask about this submission only; can be given more than once."
    " Default: every submission of the state file still being processed.",
)
@click.option(
    "--wait",
    is_flag=True,
    help="Ask again until the API has finished the submissions, or until"
    " --timeout.",
)
def status(
    journal,
    state,
    env,
    api_url,
    username,
    poll_interval,
    timeout,
    tokens,
    wait,
):
    """Collect the results of submitted records from the AVefi API.

    Asks for the status of submissions the API was still processing
    when 'submit' ended (--no-wait, --timeout or an interruption), adds
    the PIDs of finished submissions to the journal and lists all
    submissions of the state file.

    """
    journal_path, state_path = _paths(journal, state)
    pid_journal = _read_json(journal_path, [])
    with _connect(env, api_url, username) as client:
        result = collect_submissions(
            client,
            pid_journal,
            journal_path,
            state_path,
            tokens=tokens,
            wait=wait,
            poll_interval=poll_interval,
            timeout=timeout,
        )
    _print_overview(state_path)
    sys.exit(result.exit_code)


def _print_overview(state_path: pathlib.Path) -> None:
    jobs = _read_json(state_path, {"submissions": {}}).get("submissions", {})
    for job in jobs.values():
        click.echo(
            f"{job.get('status', '?'):<10} {job.get('records', '?'):>6}"
            f" records  {job.get('token') or '-'}"
        )
