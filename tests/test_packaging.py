"""Splitting records into submissions for ``efi-agent submit``."""

import json

import pytest

from efi_agent.packaging import (
    PackagingError,
    apply_journal,
    connected_groups,
    encode,
    journal_pids,
    load_records,
    pack,
)


def _local(identifier):
    return {"category": "avefi:LocalResource", "id": identifier}


def _pid(identifier):
    return {"category": "avefi:AVefiResource", "id": identifier}


def _title(kind="TitleProper"):
    return {"type": kind, "has_name": "Test"}


def hierarchy(n, items=1):
    """Work ``wN`` with manifestation ``mN`` and ``items`` items."""
    records = [
        {
            "category": "avefi:WorkVariant",
            "type": "Monographic",
            "has_primary_title": _title("PreferredTitle"),
            "has_identifier": [_local(f"w{n}")],
        },
        {
            "category": "avefi:Manifestation",
            "has_primary_title": _title(),
            "has_identifier": [_local(f"m{n}")],
            "is_manifestation_of": [_local(f"w{n}")],
        },
    ]
    for i in range(items):
        records.append(
            {
                "category": "avefi:Item",
                "has_primary_title": _title(),
                "has_identifier": [_local(f"i{n}.{i}")],
                "is_item_of": _local(f"m{n}"),
            }
        )
    return records


def _ids(records):
    return [r["has_identifier"][0]["id"] for r in records]


def test_load_records_accepts_single_records_and_lists(tmp_path):
    one, many = tmp_path / "one.json", tmp_path / "many.json"
    one.write_text(json.dumps(hierarchy(1)[0]))
    many.write_text(json.dumps(hierarchy(2)))

    records = load_records([one, many])

    assert _ids(records) == ["w1", "w2", "m2", "i2.0"]


def test_connected_groups_follow_references_in_input_order():
    records = hierarchy(1) + hierarchy(2, items=2)
    # Interleave to check that grouping does not depend on order
    records = [records[i] for i in (0, 3, 1, 4, 2, 5, 6)]

    groups = connected_groups(records)

    assert [_ids([records[i] for i in g]) for g in groups] == [
        ["w1", "m1", "i1.0"],
        ["w2", "m2", "i2.0", "i2.1"],
    ]


def test_series_parts_join_the_group_of_their_parent():
    series = {
        "category": "avefi:WorkVariant",
        "type": "Serial",
        "has_primary_title": _title("PreferredTitle"),
        "has_identifier": [_local("s")],
    }
    part1, part2 = hierarchy(1), hierarchy(2)
    for part in (part1, part2):
        part[0]["type"] = "Analytic"
        part[0]["is_part_of"] = [_local("s")]

    groups = connected_groups([series, *part1, *part2])

    assert len(groups) == 1


def test_references_to_pids_do_not_connect_records():
    a, b = hierarchy(1), hierarchy(2)
    b[1]["is_manifestation_of"].append(_pid("21.11155/EXISTING"))

    assert len(connected_groups(a + b)) == 2


def test_duplicate_identifiers_are_reported():
    records = hierarchy(1) + hierarchy(1)

    with pytest.raises(PackagingError, match="w1"):
        connected_groups(records)


def test_pack_respects_the_record_limit_and_keeps_groups_whole():
    records = []
    for n in range(5):
        records += hierarchy(n, items=1)  # 3 records each
    groups = connected_groups(records)

    packages = pack(records, groups, max_records=7, max_bytes=10**6)

    assert [p.record_count for p in packages] == [6, 6, 3]
    for package in packages:
        ids = _ids(package.records)
        works = {i[1:] for i in ids if i.startswith("w")}
        assert {i[1:].split(".")[0] for i in ids} == works
        assert json.loads(package.body) == package.records


def test_pack_respects_the_byte_limit():
    records = hierarchy(1) + hierarchy(2) + hierarchy(3)
    groups = connected_groups(records)
    one_group = len(encode(records[:3]))

    packages = pack(records, groups, max_records=100, max_bytes=2 * one_group)

    assert [p.record_count for p in packages] == [3, 3, 3]
    assert all(len(p.body) <= 2 * one_group for p in packages)


def test_pack_fills_earlier_packages_first():
    records = hierarchy(1, items=3) + hierarchy(2) + hierarchy(3)
    groups = connected_groups(records)

    packages = pack(records, groups, max_records=6, max_bytes=10**6)

    assert [p.record_count for p in packages] == [5, 6]
    assert _ids(packages[1].records) == [
        "w2",
        "m2",
        "i2.0",
        "w3",
        "m3",
        "i3.0",
    ]


def test_a_group_larger_than_the_limit_is_an_error():
    records = hierarchy(1, items=5)

    with pytest.raises(PackagingError, match="7 connected records"):
        pack(records, connected_groups(records), 6, 10**6)


def test_journal_pids_skip_failures_and_accept_old_push_entries():
    journal = [
        {"action": "CREATE", "pid": "21.11155/A", "local_id": "w1"},
        {
            "outcome": "succeeded",
            "action": "CREATE",
            "pid": "21.11155/B",
            "local_id": "m1",
        },
        {"outcome": "failed", "action": "CREATE", "local_id": "i1.0"},
        {"action": "UPDATE", "pid": "21.11155/C", "local_id": None},
    ]

    assert journal_pids(journal) == {"w1": "21.11155/A", "m1": "21.11155/B"}


def test_apply_journal_turns_known_records_into_updates():
    records = hierarchy(1) + hierarchy(2)
    pids = {"w1": "21.11155/W1", "m1": "21.11155/M1"}

    assigned = apply_journal(records, pids)

    assert assigned == 2
    work, manifestation, item = records[:3]
    assert work["has_identifier"] == [_local("w1"), _pid("21.11155/W1")]
    assert manifestation["is_manifestation_of"] == [_pid("21.11155/W1")]
    assert item["is_item_of"] == _pid("21.11155/M1")
    assert records[3]["has_identifier"] == [_local("w2")]


def test_apply_journal_leaves_records_that_already_carry_a_pid():
    records = hierarchy(1)
    records[0]["has_identifier"].append(_pid("21.11155/OWN"))

    assigned = apply_journal(records, {"w1": "21.11155/OTHER"})

    assert assigned == 0
    assert records[0]["has_identifier"][-1] == _pid("21.11155/OWN")


def test_package_key_survives_journal_rewrites():
    first = hierarchy(1)
    second = json.loads(json.dumps(first))
    originals = json.loads(json.dumps(first))
    apply_journal(second, {"w1": "21.11155/W1"})

    a = pack(first, connected_groups(first), 10, 10**6, originals)[0]
    b = pack(second, connected_groups(second), 10, 10**6, originals)[0]

    assert a.body != b.body
    assert a.key == b.key
