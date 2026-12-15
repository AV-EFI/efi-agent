"""``efi-agent submit`` against a simulated submission API."""

import itertools
import json

import click
from click.testing import CliRunner
import httpx
import pytest
from test_packaging import hierarchy

from efi_agent import submit as submit_module
from efi_agent.main import cli_main
from efi_agent.packaging import connected_groups, pack, parse_record
from efi_agent.submission_client import SubmissionClient
from efi_agent.submit import (
    API_URLS,
    RunResult,
    check_api_url,
    check_records,
    collect_submissions,
    resolve_api_url,
    run_submissions,
)


class FakeApi:
    """Just enough of /rest/v1/submissions to drive the client.

    A job is processed on the first status request after it was queued.
    Records with an AVefiResource identifier are updated, all others
    get a new PID. ``fail_after`` makes a job fail after that many
    operations; ``reject`` answers the next POSTs with 422; ``full``
    answers the next POSTs with 409; ``hold`` answers that many status
    requests with "running" before a job is processed.

    """

    def __init__(self):
        self.jobs = {}
        self.posts = []
        self.fail_after = None
        self.reject = 0
        self.full = 0
        self.hold = 0
        self.counter = 0

    def handler(self, request):
        path = request.url.path.removeprefix("/rest/v1/submissions")
        if request.method == "POST":
            return self._post(request)
        token, _, rest = path.strip("/").partition("/")
        if rest == "journal":
            after = int(request.url.params.get("after", 0))
            entries = [
                e for e in self.jobs[token]["journal"] if e["sequence"] > after
            ]
            return httpx.Response(
                200, json={"entries": entries, "next_after": None}
            )
        return httpx.Response(200, json=self._status(token))

    def _post(self, request):
        if self.full:
            self.full -= 1
            return httpx.Response(409, json={"detail": "jobs"})
        if self.reject:
            self.reject -= 1
            return httpx.Response(
                422,
                json={
                    "detail": "Submission contains invalid AVefi records",
                    "invalid": 1,
                    "dependants": 0,
                    "diagnostics": [{"code": "schema.violation"}],
                },
            )
        records = json.loads(request.content)
        token = f"t{len(self.posts) + 1}"
        self.posts.append(records)
        self.jobs[token] = {"records": records, "status": "queued"}
        return httpx.Response(
            202,
            json={
                "token": token,
                "status": "queued",
                "status_url": f"/rest/v1/submissions/{token}",
            },
        )

    def _status(self, token):
        job = self.jobs[token]
        if job["status"] in ("queued", "running"):
            if self.hold:
                self.hold -= 1
                job["status"] = "running"
                job.setdefault("journal", [])
            else:
                self._process(job)
        done = sum(e["outcome"] == "succeeded" for e in job["journal"])
        return {
            "token": token,
            "status": job["status"],
            "record_count": len(job["records"]),
            "completed_operations": done,
            "failed_operations": len(job["journal"]) - done,
            "failure_code": job.get("failure_code"),
            "failure_message": job.get("failure_message"),
        }

    def _process(self, job):
        job["journal"] = []
        for n, record in enumerate(job["records"], 1):
            ids = {i["category"]: i["id"] for i in record["has_identifier"]}
            local_id = ids.get("avefi:LocalResource")
            record_type = record["category"].split(":")[1]
            if self.fail_after is not None and n > self.fail_after:
                job["journal"].append(
                    {
                        "sequence": n,
                        "outcome": "failed",
                        "local_id": local_id,
                        "record_type": record_type,
                        "error_code": "dependency_unavailable",
                        "error_message": "Handle service is unavailable",
                    }
                )
                job["status"] = "failed"
                job["failure_code"] = "retry_exhausted"
                job["failure_message"] = "Retry limit reached"
                return
            if "avefi:AVefiResource" in ids:
                action, pid = "UPDATE", ids["avefi:AVefiResource"]
            else:
                self.counter += 1
                action, pid = "CREATE", f"21.11155/P{self.counter}"
            job["journal"].append(
                {
                    "sequence": n,
                    "outcome": "succeeded",
                    "action": action,
                    "pid": pid,
                    "local_id": local_id,
                    "record_type": record_type,
                }
            )
        job["status"] = "succeeded"


@pytest.fixture
def api():
    return FakeApi()


@pytest.fixture
def client(api):
    return SubmissionClient(
        "https://api.test/rest/v1",
        "21.11155/TIB",
        "secret",
        transport=httpx.MockTransport(api.handler),
        sleep=lambda _: None,
    )


def _packages(records, max_records=6):
    originals = json.loads(json.dumps(records))
    return pack(
        records, connected_groups(records), max_records, 10**6, originals
    )


def _run(client, tmp_path, packages, journal=None, **kwargs):
    journal = [] if journal is None else journal
    options = {"max_in_flight": 4, "poll_interval": 0, "wait": True}
    options.update(kwargs)
    ok = run_submissions(
        client,
        packages,
        journal,
        tmp_path / "pids.json",
        tmp_path / "state.json",
        sleep=lambda _: None,
        **options,
    )
    return ok, journal


def test_all_packages_are_submitted_and_journalled(api, client, tmp_path):
    records = hierarchy(1) + hierarchy(2) + hierarchy(3)

    ok, journal = _run(client, tmp_path, _packages(records))

    assert ok
    assert [len(p) for p in api.posts] == [6, 3]
    assert {e["local_id"] for e in journal} == {
        "w1",
        "m1",
        "i1.0",
        "w2",
        "m2",
        "i2.0",
        "w3",
        "m3",
        "i3.0",
    }
    written = json.loads((tmp_path / "pids.json").read_text())
    assert written == journal
    state = json.loads((tmp_path / "state.json").read_text())
    assert {j["status"] for j in state["submissions"].values()} == {
        "succeeded"
    }


def test_a_second_run_submits_nothing(api, client, tmp_path):
    records = hierarchy(1) + hierarchy(2)
    ok, journal = _run(client, tmp_path, _packages(records))
    assert ok

    from efi_agent.packaging import apply_journal, journal_pids

    again = hierarchy(1) + hierarchy(2)
    originals = json.loads(json.dumps(again))
    apply_journal(again, journal_pids(journal))
    packages = pack(again, connected_groups(again), 6, 10**6, originals)
    ok, _ = _run(client, tmp_path, packages, journal=journal)

    assert ok
    assert len(api.posts) == 1


def test_no_wait_then_resume_polls_instead_of_resubmitting(
    api, client, tmp_path
):
    records = hierarchy(1) + hierarchy(2) + hierarchy(3)
    packages = _packages(records)

    ok, journal = _run(client, tmp_path, packages, wait=False)
    assert ok
    assert journal == []
    assert len(api.posts) == 2

    ok, journal = _run(client, tmp_path, packages)

    assert ok
    assert len(api.posts) == 2
    assert len(journal) == 9


def test_failed_job_keeps_partial_pids_and_rerun_updates_them(
    api, client, tmp_path
):
    from efi_agent.packaging import apply_journal, journal_pids

    api.fail_after = 2
    records = hierarchy(1)
    ok, journal = _run(client, tmp_path, _packages(records))

    assert not ok
    assert [e["local_id"] for e in journal] == ["w1", "m1"]

    api.fail_after = None
    again = hierarchy(1)
    originals = json.loads(json.dumps(again))
    apply_journal(again, journal_pids(journal))
    packages = pack(again, connected_groups(again), 6, 10**6, originals)
    ok, journal = _run(client, tmp_path, packages, journal=journal)

    assert ok
    resent = api.posts[-1]
    assert resent[0]["has_identifier"][-1] == {
        "category": "avefi:AVefiResource",
        "id": "21.11155/P1",
    }
    assert [e["action"] for e in journal] == [
        "CREATE",
        "CREATE",
        "UPDATE",
        "UPDATE",
        "CREATE",
    ]


def test_full_queue_is_waited_for(api, client, tmp_path):
    api.full = 2

    ok, journal = _run(client, tmp_path, _packages(hierarchy(1)))

    assert ok
    assert len(journal) == 3


def test_rejected_package_does_not_stop_the_others(api, client, tmp_path):
    api.reject = 1
    records = hierarchy(1) + hierarchy(2) + hierarchy(3)

    ok, journal = _run(client, tmp_path, _packages(records))

    assert not ok
    assert len(api.posts) == 1
    assert {e["local_id"] for e in journal} == {"w3", "m3", "i3.0"}
    state = json.loads((tmp_path / "state.json").read_text())
    assert sorted(j["status"] for j in state["submissions"].values()) == [
        "rejected",
        "succeeded",
    ]


def _write(tmp_path, records):
    path = tmp_path / "input.json"
    path.write_text(json.dumps(records))
    return str(path)


def test_cli_dry_run_writes_the_submissions(tmp_path):
    source = _write(tmp_path, hierarchy(1) + hierarchy(2))
    out = tmp_path / "out"

    result = CliRunner().invoke(
        cli_main,
        [
            "submit",
            "--journal",
            str(tmp_path / "pids.json"),
            "--max-records",
            "3",
            "--dry-run",
            str(out),
            source,
        ],
    )

    assert result.exit_code == 0, result.output
    files = sorted(out.iterdir())
    assert [f.name for f in files] == [
        "submission-0001.json",
        "submission-0002.json",
    ]
    assert len(json.loads(files[0].read_text())) == 3


def test_cli_stops_on_invalid_records_before_sending(tmp_path, monkeypatch):
    records = hierarchy(1)
    records[1]["is_manifestation_of"] = [
        {"category": "avefi:LocalResource", "id": "missing"}
    ]
    source = _write(tmp_path, records)
    monkeypatch.setattr(
        submit_module,
        "SubmissionClient",
        lambda *a, **k: pytest.fail("must not connect"),
    )

    result = CliRunner().invoke(
        cli_main,
        [
            "submit",
            "--journal",
            str(tmp_path / "pids.json"),
            "--api-url",
            "https://api.test/rest/v1",
            "--username",
            "21.11155/TIB",
            source,
        ],
        env={"EFI_AGENT_PASSWORD": "secret"},
    )

    assert result.exit_code == 1


def test_cli_submits_with_credentials_from_the_environment(
    api, tmp_path, monkeypatch
):
    source = _write(tmp_path, hierarchy(1))
    seen = {}

    def client_factory(url, username, password):
        seen.update(url=url, username=username, password=password)
        return SubmissionClient(
            url,
            username,
            password,
            transport=httpx.MockTransport(api.handler),
            sleep=lambda _: None,
        )

    monkeypatch.setattr(submit_module, "SubmissionClient", client_factory)

    result = CliRunner().invoke(
        cli_main,
        [
            "submit",
            "--journal",
            str(tmp_path / "pids.json"),
            "--poll-interval",
            "0",
            source,
        ],
        env={
            "EFI_AGENT_API_URL": "https://api.test/rest/v1",
            "EFI_AGENT_USERNAME": "21.11155/TIB",
            "EFI_AGENT_PASSWORD": "secret",
        },
    )

    assert result.exit_code == 0, result.output
    assert seen == {
        "url": "https://api.test/rest/v1",
        "username": "21.11155/TIB",
        "password": "secret",
    }
    journal = json.loads((tmp_path / "pids.json").read_text())
    assert [e["local_id"] for e in journal] == ["w1", "m1", "i1.0"]
    assert (tmp_path / "pids.json.state.json").exists()


def test_cli_run_twice_sends_nothing_the_second_time(
    api, tmp_path, monkeypatch
):
    source = _write(tmp_path, hierarchy(1) + hierarchy(2))

    def client_factory(url, username, password):
        return SubmissionClient(
            url,
            username,
            password,
            transport=httpx.MockTransport(api.handler),
            sleep=lambda _: None,
        )

    monkeypatch.setattr(submit_module, "SubmissionClient", client_factory)
    args = [
        "submit",
        "--journal",
        str(tmp_path / "pids.json"),
        "--api-url",
        "https://api.test/rest/v1",
        "--username",
        "21.11155/TIB",
        "--poll-interval",
        "0",
        source,
    ]
    env = {"EFI_AGENT_PASSWORD": "secret"}

    first = CliRunner().invoke(cli_main, args, env=env)
    second = CliRunner().invoke(cli_main, args, env=env)

    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert len(api.posts) == 1
    journal = json.loads((tmp_path / "pids.json").read_text())
    assert len(journal) == 6


@pytest.mark.parametrize(
    "url",
    [
        "https://www.av-efi.net/rest/v1",
        "https://testbed.av-efi.net/rest/v1/",
        "http://localhost:8000/rest/v1",
        "http://127.0.0.1/rest/v1",
    ],
)
def test_api_url_accepted(url):
    check_api_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "http://www.av-efi.net/rest/v1",
        "ftp://www.av-efi.net/rest/v1",
        "www.av-efi.net/rest/v1",
    ],
)
def test_api_url_refused(url):
    with pytest.raises(click.BadParameter):
        check_api_url(url)


def test_cli_refuses_plain_http_before_asking_for_the_password(tmp_path):
    source = _write(tmp_path, hierarchy(1))

    result = CliRunner().invoke(
        cli_main,
        ["submit", "--journal", str(tmp_path / "pids.json"), source],
        env={
            "EFI_AGENT_API_URL": "http://www.av-efi.net/rest/v1",
            "EFI_AGENT_USERNAME": "21.11155/TIB",
        },
    )

    assert result.exit_code == 2
    assert "https://" in result.output
    assert "Password" not in result.output


def _fake_client(api):
    def client_factory(url, username, password):
        return SubmissionClient(
            url,
            username,
            password,
            transport=httpx.MockTransport(api.handler),
            sleep=lambda _: None,
        )

    return client_factory


def _with_preferred_manifestation_title(records):
    """Make the manifestation fail the title rule of av-efi-schema 0.7."""
    records[1]["has_primary_title"]["type"] = "PreferredTitle"
    return records


@pytest.mark.parametrize(
    ("env", "url"),
    [
        ("testbed", "https://testbed.av-efi.net/rest/v1"),
        ("production", "https://www.av-efi.net/rest/v1"),
    ],
)
def test_env_selects_the_api(env, url):
    assert resolve_api_url(env, None) == url == API_URLS[env]


def test_api_url_overrides_env():
    url = "https://api.test/rest/v1"

    assert resolve_api_url("production", url) == url


def test_api_url_from_env_is_checked_for_https():
    with pytest.raises(click.BadParameter):
        resolve_api_url(None, "http://www.av-efi.net/rest/v1")


def test_cli_without_env_stops_before_reading_the_records(
    tmp_path, monkeypatch
):
    source = _write(tmp_path, hierarchy(1))
    monkeypatch.setattr(
        submit_module,
        "load_records",
        lambda *a, **k: pytest.fail("must not read the input"),
    )

    result = CliRunner().invoke(
        cli_main,
        ["submit", "--journal", str(tmp_path / "pids.json"), source],
        env={"EFI_AGENT_USERNAME": "21.11155/TIB"},
    )

    assert result.exit_code == 2
    assert "--env testbed or --env production" in result.output


def test_cli_env_testbed_submits_to_the_test_environment(
    api, tmp_path, monkeypatch
):
    source = _write(tmp_path, hierarchy(1))
    urls = []
    factory = _fake_client(api)

    def recording_factory(url, username, password):
        urls.append(url)
        return factory(url, username, password)

    monkeypatch.setattr(submit_module, "SubmissionClient", recording_factory)

    result = CliRunner().invoke(
        cli_main,
        [
            "submit",
            "--env",
            "testbed",
            "--journal",
            str(tmp_path / "pids.json"),
            "--poll-interval",
            "0",
            source,
        ],
        env={
            "EFI_AGENT_USERNAME": "21.11155/TIB",
            "EFI_AGENT_PASSWORD": "secret",
        },
    )

    assert result.exit_code == 0, result.output
    assert urls == ["https://testbed.av-efi.net/rest/v1"]


def test_local_checks_apply_the_rules_of_schema_0_7():
    records = _with_preferred_manifestation_title(hierarchy(1))

    result = check_records([parse_record(r) for r in records])

    assert not result.passed
    assert result.invalid >= 1


def test_cli_no_check_leaves_the_checks_to_the_api(api, tmp_path, monkeypatch):
    source = _write(
        tmp_path, _with_preferred_manifestation_title(hierarchy(1))
    )
    monkeypatch.setattr(submit_module, "SubmissionClient", _fake_client(api))
    args = [
        "submit",
        "--api-url",
        "https://api.test/rest/v1",
        "--journal",
        str(tmp_path / "pids.json"),
        "--poll-interval",
        "0",
        source,
    ]
    env = {
        "EFI_AGENT_USERNAME": "21.11155/TIB",
        "EFI_AGENT_PASSWORD": "secret",
    }

    checked = CliRunner().invoke(cli_main, args, env=env)
    unchecked = CliRunner().invoke(cli_main, [*args, "--no-check"], env=env)

    assert checked.exit_code == 1
    assert unchecked.exit_code == 0, unchecked.output
    assert len(api.posts) == 1


def _clock(step=10):
    """Return a clock that advances ``step`` seconds per reading."""
    ticks = itertools.count(0, step)
    return lambda: next(ticks)


def test_run_result_exit_codes():
    assert RunResult().exit_code == 0
    assert RunResult(pending=2).exit_code == 0
    assert RunResult(pending=2, timed_out=True).exit_code == 3
    assert RunResult(problems=1, timed_out=True).exit_code == 1
    assert not RunResult(pending=2, timed_out=True)


def test_timeout_stops_waiting_and_status_collects_later(
    api, client, tmp_path
):
    api.hold = 100
    packages = _packages(hierarchy(1))

    result, journal = _run(
        client, tmp_path, packages, timeout=25, clock=_clock()
    )

    assert result.timed_out and result.pending == 1
    assert result.exit_code == 3
    assert journal == []

    api.hold = 0
    collected = collect_submissions(
        client,
        journal,
        tmp_path / "pids.json",
        tmp_path / "state.json",
        wait=False,
        poll_interval=0,
        sleep=lambda _: None,
    )

    assert collected and collected.pending == 0
    assert [e["local_id"] for e in journal] == ["w1", "m1", "i1.0"]
    assert len(api.posts) == 1


def test_status_waits_until_the_api_has_finished(api, client, tmp_path):
    _run(client, tmp_path, _packages(hierarchy(1)), wait=False)
    api.hold = 3
    journal = []

    result = collect_submissions(
        client,
        journal,
        tmp_path / "pids.json",
        tmp_path / "state.json",
        wait=True,
        poll_interval=0,
        sleep=lambda _: None,
    )

    assert result and result.pending == 0
    assert len(journal) == 3


def test_status_without_wait_asks_once(api, client, tmp_path):
    _run(client, tmp_path, _packages(hierarchy(1)), wait=False)
    api.hold = 3

    result = collect_submissions(
        client,
        [],
        tmp_path / "pids.json",
        tmp_path / "state.json",
        wait=False,
        poll_interval=0,
        sleep=lambda _: pytest.fail("must not wait"),
    )

    assert result and result.pending == 1


def test_status_follows_a_given_token_without_state(api, client, tmp_path):
    accepted = client.submit(json.dumps(hierarchy(1)).encode())
    journal = []

    result = collect_submissions(
        client,
        journal,
        tmp_path / "pids.json",
        tmp_path / "state.json",
        tokens=[accepted.token],
        wait=False,
        poll_interval=0,
    )

    assert result
    assert len(journal) == 3
    state = json.loads((tmp_path / "state.json").read_text())
    assert [j["token"] for j in state["submissions"].values()] == [
        accepted.token
    ]


def test_cli_status_collects_what_submit_left_behind(
    api, tmp_path, monkeypatch
):
    source = _write(tmp_path, hierarchy(1))
    monkeypatch.setattr(submit_module, "SubmissionClient", _fake_client(api))
    journal = str(tmp_path / "pids.json")
    env = {
        "EFI_AGENT_ENV": "testbed",
        "EFI_AGENT_USERNAME": "21.11155/TIB",
        "EFI_AGENT_PASSWORD": "secret",
    }

    submitted = CliRunner().invoke(
        cli_main, ["submit", "-j", journal, "--no-wait", source], env=env
    )
    collected = CliRunner().invoke(
        cli_main, ["status", "-j", journal, "--poll-interval", "0"], env=env
    )

    assert submitted.exit_code == 0, submitted.output
    assert collected.exit_code == 0, collected.output
    assert "succeeded" in collected.output
    assert len(json.loads((tmp_path / "pids.json").read_text())) == 3


def test_cli_max_records_cannot_exceed_the_api_limit(tmp_path):
    source = _write(tmp_path, hierarchy(1))

    result = CliRunner().invoke(
        cli_main,
        [
            "submit",
            "-j",
            str(tmp_path / "pids.json"),
            "--max-records",
            "2001",
            "--dry-run",
            str(tmp_path / "out"),
            source,
        ],
    )

    assert result.exit_code == 2
