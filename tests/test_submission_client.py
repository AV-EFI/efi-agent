"""HTTP client for the submission endpoints."""

import json

import httpx
import pytest

from efi_agent.submission_client import (
    AuthenticationFailed,
    PayloadTooLarge,
    QueueFull,
    Rejected,
    SubmissionClient,
    Unavailable,
)


def _client(handler, **kwargs):
    return SubmissionClient(
        "https://api.test/rest/v1/",
        "21.11155/TIB",
        "secret",
        transport=httpx.MockTransport(handler),
        sleep=lambda _: None,
        **kwargs,
    )


def test_submit_posts_the_body_unchanged_with_basic_auth():
    seen = {}

    def handler(request):
        seen["url"] = str(request.url)
        seen["body"] = request.content
        seen["auth"] = request.headers["authorization"]
        seen["type"] = request.headers["content-type"]
        return httpx.Response(
            202,
            json={
                "token": "t1",
                "status": "queued",
                "status_url": "/rest/v1/submissions/t1",
            },
        )

    accepted = _client(handler).submit(b'[{"a":1}]')

    assert accepted.token == "t1"
    assert seen["url"] == "https://api.test/rest/v1/submissions"
    assert seen["body"] == b'[{"a":1}]'
    assert seen["auth"].startswith("Basic ")
    assert seen["type"] == "application/json"


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (401, AuthenticationFailed),
        (409, QueueFull),
        (413, PayloadTooLarge),
    ],
)
def test_submit_maps_status_codes(status, error):
    client = _client(
        lambda request: httpx.Response(status, json={"detail": "x"})
    )

    with pytest.raises(error):
        client.submit(b"[]")


def test_rejection_carries_the_diagnostics():
    body = {
        "detail": "Submission contains invalid AVefi records",
        "invalid": 1,
        "dependants": 2,
        "diagnostics": [{"code": "schema.violation"}],
    }
    client = _client(lambda request: httpx.Response(422, json=body))

    with pytest.raises(Rejected) as info:
        client.submit(b"[]")

    assert info.value.body == body


def test_server_errors_are_retried_then_reported():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(503, json={"detail": "Service Unavailable"})

    with pytest.raises(Unavailable):
        _client(handler, retries=3).status("t1")

    assert len(calls) == 3


def test_transport_errors_are_retried():
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) < 3:
            raise httpx.ConnectError("down", request=request)
        return httpx.Response(200, json={"status": "running"})

    assert _client(handler).status("t1") == {"status": "running"}
    assert len(calls) == 3


def test_journal_follows_the_cursor():
    pages = {
        "0": {"entries": [{"sequence": 1}, {"sequence": 2}], "next_after": 2},
        "2": {"entries": [{"sequence": 3}], "next_after": None},
    }

    def handler(request):
        assert request.url.path == "/rest/v1/submissions/t1/journal"
        return httpx.Response(
            200, content=json.dumps(pages[request.url.params["after"]])
        )

    entries = _client(handler).journal("t1")

    assert [e["sequence"] for e in entries] == [1, 2, 3]
