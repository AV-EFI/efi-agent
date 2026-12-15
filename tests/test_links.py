"""References that keep records in one submission."""

from avefi_schema import model_pydantic_v2 as efi
import pytest

from efi_agent.links import iter_record_links


def _local(identifier):
    return {"category": "avefi:LocalResource", "id": identifier}


def _item(**links):
    return efi.MovingImageRecordTypeAdapter.validate_python(
        {
            "category": "avefi:Item",
            "has_primary_title": {"type": "TitleProper", "has_name": "Test"},
            "has_identifier": [_local("i1")],
            "is_item_of": _local("m1"),
            **links,
        }
    )


def test_item_links_include_same_as_like_the_api_scheduler():
    # Since av-efi-schema 0.8, same_as on items takes PIDs or DOIs only.
    pid = {"category": "avefi:AVefiResource", "id": "21.11155/ABC"}
    item = _item(same_as=[pid])

    assert list(iter_record_links(item)) == [
        ("is_item_of", ("avefi:LocalResource", "m1")),
        ("same_as", ("avefi:AVefiResource", "21.11155/ABC")),
    ]


def test_other_types_are_refused():
    with pytest.raises(ValueError):
        list(iter_record_links(object()))
