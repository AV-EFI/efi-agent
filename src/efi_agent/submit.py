"""``efi-agent submit``: deliver records through the submission API."""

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


@cli_main.command()
@click.option(
    "-j",
    "--journal",
    type=click.Path(dir_okay=False, writable=True),
    required=True,
    help="PID journal, read before and extended after each submission."
    " Journals of the former 'push' command work as well.",
)
@click.option(
    "--env",
    "env",
    type=click.Choice(sorted(API_URLS)),
    envvar="EFI_AGENT_ENV",
    help="AVefi API to deliver to: the test environment or production"
    " (env: EFI_AGENT_ENV). There is no default.",
)
@click.option(
    "--api-url",
    envvar="EFI_AGENT_API_URL",
    help="Base URL of the API including the version, overriding --env,"
    " e.g. https://testbed.av-efi.net/rest/v1 (env: EFI_AGENT_API_URL).",
)
@click.option(
    "-u",
    "--username",
    envvar="EFI_AGENT_USERNAME",
    help="Handle of the data provider used as user name, e.g."
    " 21.11155/TIB (env: EFI_AGENT_USERNAME). The password is read from"
    f" {PASSWORD_ENV} or asked for.",
)
@click.option(
    "--state",
    type=click.Path(dir_okay=False, writable=True),
    help="File recording the token of each submission, so a later run"
    " resumes instead of submitting again. Default: JOURNAL.state.json.",
)
@click.option(
    "--max-records",
    type=click.IntRange(min=1),
    default=MAX_RECORDS,
    show_default=True,
    help="Records per submission.",
)
@click.option(
    "--max-bytes",
    type=click.IntRange(min=1024),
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
    "--poll-interval",
    type=click.FloatRange(min=0),
    default=5.0,
    show_default=True,
    help="Seconds between status requests.",
)
@click.option(
    "--no-wait",
    is_flag=True,
    help="Submit and exit without waiting for the results. Run the same"
    " command again to collect them.",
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
    env,
    api_url,
    username,
    state,
    max_records,
    max_bytes,
    max_in_flight,
    poll_interval,
    no_wait,
    no_check,
    dry_run_dir,
):
    """Submit AVefi records to the AVefi API, creating or updating PIDs.

    Records are checked with the same rules as on the server, split into
    submissions that keep connected records together, and submitted.
    Local identifiers that already have a PID in the journal are
    submitted as updates of that PID.

    """
    if not dry_run_dir:
        # Fail on missing options before reading and checking the input.
        api_url = resolve_api_url(env, api_url)
        if not username:
            raise click.UsageError("--username is required")
    journal_path = pathlib.Path(journal)
    state_path = pathlib.Path(state or f"{journal}.state.json")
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

    password = os.environ.get(PASSWORD_ENV) or click.prompt(
        "Password", hide_input=True
    )
    with SubmissionClient(api_url, username, password) as client:
        ok = run_submissions(
            client,
            packages,
            pid_journal,
            journal_path,
            state_path,
            max_in_flight=max_in_flight,
            poll_interval=poll_interval,
            wait=not no_wait,
        )
    sys.exit(0 if ok else 1)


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
    sleep=time.sleep,
) -> bool:
    """Submit ``packages``, follow the jobs and update journal and state.

    Returns
    -------
    bool
        True if every package has succeeded (or, with ``wait=False``, was
        accepted).

    """
    state = _read_json(state_path, {"submissions": {}})
    jobs = state.setdefault("submissions", {})
    labels = {p.key: f"Submission {n}" for n, p in enumerate(packages, 1)}
    in_flight = {}
    to_send = []
    for package in packages:
        job = jobs.get(package.key, {})
        if job.get("status") == "succeeded":
            log.info("%s already succeeded", labels[package.key])
        elif job.get("token") and job.get("status") not in (
            *FINISHED,
            "rejected",
        ):
            in_flight[package.key] = job["token"]
        else:
            to_send.append(package)
    problems = 0

    def save_state():
        _write_json(state_path, state)

    try:
        while to_send or (wait and in_flight):
            while to_send and len(in_flight) < max_in_flight:
                package = to_send[0]
                label = labels[package.key]
                try:
                    accepted = client.submit(package.body)
                except QueueFull as exc:
                    log.info("API queue is full (%s), waiting", exc)
                    break
                except Rejected as exc:
                    _report_rejection(label, exc)
                    jobs[package.key] = {
                        "status": "rejected",
                        "records": package.record_count,
                        "detail": exc.body.get("detail"),
                        "updated_at": _now(),
                    }
                    save_state()
                    to_send.pop(0)
                    problems += 1
                    continue
                jobs[package.key] = {
                    "token": accepted.token,
                    "status": accepted.status,
                    "records": package.record_count,
                    "submitted_at": _now(),
                }
                save_state()
                in_flight[package.key] = accepted.token
                to_send.pop(0)
                log.info(
                    "%s accepted: %s records, token %s",
                    label,
                    package.record_count,
                    accepted.token,
                )
            if not wait:
                if to_send:
                    sleep(poll_interval)
                continue
            sleep(poll_interval)
            for key, token in list(in_flight.items()):
                status = client.status(token)
                job = jobs[key]
                job["status"] = status["status"]
                job["updated_at"] = _now()
                if status["status"] not in FINISHED:
                    continue
                entries = client.journal(token)
                added = merge_journal(pid_journal, token, entries)
                _write_json(journal_path, pid_journal)
                job["completed_operations"] = status.get(
                    "completed_operations"
                )
                job["failed_operations"] = status.get("failed_operations")
                del in_flight[key]
                if status["status"] == "succeeded":
                    log.info(
                        "%s succeeded, %s journal entries",
                        labels[key],
                        added,
                    )
                else:
                    problems += 1
                    job["failure_code"] = status.get("failure_code")
                    job["failure_message"] = status.get("failure_message")
                    log.error(
                        "%s failed: %s (%s); %s operations had succeeded"
                        " and are in the journal, run again to retry the"
                        " rest",
                        labels[key],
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
                save_state()
    except AuthenticationFailed as exc:
        log.error("%s", exc)
        save_state()
        return False
    except (PayloadTooLarge, SubmissionError) as exc:
        log.error("%s; run again to resume", exc)
        save_state()
        return False
    if in_flight:
        log.info(
            "%s submissions are still being processed; run the same"
            " command again to collect their results",
            len(in_flight),
        )
    return problems == 0
