"""References between AVefi records, as the API orders them.

``submit`` keeps records that point to each other in one submission, so
the API can resolve local identifiers within that submission. The list
of reference attributes must match the one the API's scheduler uses
(``iter_record_links`` in ``app/helpers/task_manager.py`` of AV-EFI/api).
"""

from avefi_schema import model_pydantic_v2 as efi

LINK_ATTRIBUTES = {
    efi.WorkVariant: ("is_part_of", "is_variant_of"),
    # has_item is left out: the API derives it from is_item_of.
    efi.Manifestation: ("is_manifestation_of", "same_as"),
    efi.Item: ("is_item_of", "same_as", "is_copy_of", "is_derivative_of"),
}


def hashable_id(identifier: efi.AuthorityResource) -> tuple[str, str]:
    """Return ``(category, id)`` of ``identifier`` for use as a key."""
    return (identifier.category, identifier.id)


def iter_record_links(record):
    """Yield ``(attribute, hashable id)`` for each reference in ``record``.

    Parameters
    ----------
    record : efi.MovingImageRecord
        A WorkVariant, Manifestation or Item.

    Raises
    ------
    ValueError
        If ``record`` is none of the above.

    """
    attributes = next(
        (
            names
            for record_type, names in LINK_ATTRIBUTES.items()
            if isinstance(record, record_type)
        ),
        None,
    )
    if attributes is None:
        raise ValueError(f"Cannot handle {type(record)} (record={record})")
    for attr_name in attributes:
        attr = getattr(record, attr_name)
        if attr is None:
            attr = []
        elif not isinstance(attr, list):
            attr = [attr]
        for identifier in attr:
            yield (attr_name, hashable_id(identifier))
