"""The Python interface for converters such as collections2efi."""

import json
import pathlib
import re

from avefi_schema import model_pydantic_v2 as efi
from click.testing import CliRunner
import httpx
import pytest
from test_packaging import hierarchy
from test_submit import FakeApi

import efi_agent
from efi_agent import (
    InvalidRecords,
    collect,
    deliver,
    prepare,
)
from efi_agent import delivery as delivery_module
from efi_agent.main import cli_main
from efi_agent.packaging import parse_record
from efi_agent.submission_client import SubmissionClient
from efi_agent.submit import check_records

DOCS = pathlib.Path(__file__).parent.parent / "docs"


@pytest.fixture
def api(monkeypatch):
    fake = FakeApi()

    def client_factory(url, username, password):
        return SubmissionClient(
            url,
            username,
            password,
            transport=httpx.MockTransport(fake.handler),
            sleep=lambda _: None,
        )

    monkeypatch.setattr(delivery_module, "SubmissionClient", client_factory)
    return fake


def _credentials(tmp_path):
    return {
        "api_url": efi_agent.API_URLS["testbed"],
        "username": "21.11155/SDK",
        "password": "secret",
        "journal_path": tmp_path / "pids.json",
    }


def test_prepare_splits_and_applies_the_journal():
    journal = [
        {
            "outcome": "succeeded",
            "action": "CREATE",
            "pid": "21.11155/W1",
            "local_id": "w1",
        }
    ]

    packages = prepare(hierarchy(1) + hierarchy(2), journal, max_records=3)

    assert [p.record_count for p in packages] == [3, 3]
    first = json.loads(packages[0].body)
    ids = {i["category"]: i["id"] for i in first[0]["has_identifier"]}
    assert ids["avefi:AVefiResource"] == "21.11155/W1"


def test_prepare_raises_with_the_check_result():
    records = hierarchy(1)
    records[1]["has_primary_title"]["type"] = "PreferredTitle"

    with pytest.raises(InvalidRecords) as excinfo:
        prepare(records)

    assert excinfo.value.result.invalid >= 1
    assert prepare(records, check=False)


def test_prepare_accepts_schema_objects():
    records = [parse_record(r) for r in hierarchy(1)]

    assert isinstance(records[0], efi.WorkVariant)
    assert [p.record_count for p in prepare(records)] == [3]


def test_prepare_refuses_limits_above_the_api():
    with pytest.raises(ValueError):
        prepare(hierarchy(1), max_records=2001)


def test_deliver_registers_pids_in_the_journal(api, tmp_path):
    result = deliver(hierarchy(1), poll_interval=0, **_credentials(tmp_path))

    assert result and result.exit_code == 0
    journal = json.loads((tmp_path / "pids.json").read_text())
    assert [e["local_id"] for e in journal] == ["w1", "m1", "i1.0"]
    assert (tmp_path / "pids.json.state.json").exists()


def test_deliver_twice_sends_nothing_the_second_time(api, tmp_path):
    deliver(hierarchy(1), poll_interval=0, **_credentials(tmp_path))
    deliver(hierarchy(1), poll_interval=0, **_credentials(tmp_path))

    assert len(api.posts) == 1


def test_deliver_refuses_plain_http(api, tmp_path):
    credentials = _credentials(tmp_path)
    credentials["api_url"] = "http://www.av-efi.net/rest/v1"

    with pytest.raises(ValueError, match="https://"):
        deliver(hierarchy(1), **credentials)


def test_collect_after_deliver_without_waiting(api, tmp_path):
    deliver(hierarchy(1), wait=False, **_credentials(tmp_path))
    assert not (tmp_path / "pids.json").exists()

    result = collect(**_credentials(tmp_path))

    assert result
    assert len(json.loads((tmp_path / "pids.json").read_text())) == 3


def test_the_complete_example_in_the_docs_passes_the_checks():
    text = (DOCS / "records.md").read_text()
    section = text.split("## A complete example", 1)[1]
    block = re.search(r"```json\n(.*?)\n```", section, re.S).group(1)

    result = check_records([parse_record(r) for r in json.loads(block)])

    assert result.passed, [d.to_dict() for d in result.diagnostics]


def test_version_option_names_the_package_version():
    result = CliRunner().invoke(cli_main, ["--version"])

    assert result.exit_code == 0
    assert "0.2.0" in result.output
