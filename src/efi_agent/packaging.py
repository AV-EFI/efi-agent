"""Prepare AVefi records for the submission API.

Records are kept as the JSON objects read from the input files and are
only parsed into schema models to find their identifiers and references.
What is sent is therefore exactly what the data provider supplied, apart
from identifiers taken from the PID journal.

Records that reference each other by a local identifier are validated as
a whole by the API, so such records always travel in the same
submission. Connected groups are then packed into submissions that stay
within the record and byte limits of the API.

"""

from collections.abc import Iterable
from dataclasses import dataclass, field
import hashlib
import json
import pathlib

from avefi_schema import model_pydantic_v2 as efi

from .links import hashable_id, iter_record_links

LOCAL = "avefi:LocalResource"
AVEFI = "avefi:AVefiResource"
LINK_ATTRIBUTES = (
    "is_part_of",
    "is_variant_of",
    "is_manifestation_of",
    "is_item_of",
    "same_as",
    "is_copy_of",
    "is_derivative_of",
)


class PackagingError(ValueError):
    """The input cannot be split into valid submissions."""


@dataclass
class Package:
    """One submission: the records and the exact bytes to be sent."""

    records: list[dict]
    body: bytes = field(repr=False)
    key: str = ""

    def __post_init__(self):
        """Default ``key`` to the digest of ``body``."""
        if not self.key:
            self.key = hashlib.sha256(self.body).hexdigest()

    @property
    def record_count(self) -> int:
        return len(self.records)


def load_records(paths: Iterable[pathlib.Path]) -> list[dict]:
    """Read records from JSON files holding one record or a list."""
    records = []
    for path in paths:
        with path.open() as f:
            data = json.load(f)
        if isinstance(data, list):
            records.extend(data)
        else:
            records.append(data)
    return records


def parse_record(record: dict) -> efi.MovingImageRecord:
    """Return the schema model for one record dict."""
    return efi.MovingImageRecordTypeAdapter.validate_python(record)


def journal_pids(journal: list[dict]) -> dict[str, str]:
    """Map local identifiers to PIDs from a ``push``/``submit`` journal.

    Entries without an ``outcome`` come from journals written by
    ``push`` before outcomes were recorded and count as successful.

    """
    pids = {}
    for entry in journal:
        if entry.get("outcome", "succeeded") != "succeeded":
            continue
        local_id, pid = entry.get("local_id"), entry.get("pid")
        if local_id and pid:
            pids[local_id] = pid
    return pids


def _identifiers(value) -> list:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def apply_journal(records: list[dict], pids: dict[str, str]) -> int:
    """Replace known local identifiers by their PIDs, in place.

    A record whose local identifier already has a PID gets that PID as
    an additional ``avefi:AVefiResource`` identifier, so the API updates
    the PID instead of creating a second one. The local identifier is
    kept, which keeps it in the journal of the new submission. References
    to records with a known PID point to the PID afterwards, so they also
    resolve when the referenced record is not part of the submission.

    Returns
    -------
    int
        Number of records that were given a PID.

    """
    assigned = 0
    for record in records:
        ids = _identifiers(record.get("has_identifier"))
        has_pid = any(i.get("category") == AVEFI for i in ids)
        local = [i["id"] for i in ids if i.get("category") == LOCAL]
        if not has_pid:
            for local_id in local:
                if local_id in pids:
                    record["has_identifier"] = [
                        *ids,
                        {"category": AVEFI, "id": pids[local_id]},
                    ]
                    assigned += 1
                    break
        for attr in LINK_ATTRIBUTES:
            value = record.get(attr)
            if value is None:
                continue
            refs = value if isinstance(value, list) else [value]
            for ref in refs:
                if ref.get("category") == LOCAL and ref.get("id") in pids:
                    ref["category"] = AVEFI
                    ref["id"] = pids[ref["id"]]
    return assigned


def connected_groups(records: list[dict]) -> list[list[int]]:
    """Return indices of records connected by references, in input order.

    Two records belong together when one references an identifier of
    the other. References to records outside the input (usually PIDs)
    do not connect anything.

    """
    owner = {}
    models = []
    for index, record in enumerate(records):
        model = parse_record(record)
        models.append(model)
        for identifier in model.has_identifier or []:
            key = hashable_id(identifier)
            if key in owner:
                raise PackagingError(
                    f"Identifier {key[1]} ({key[0]}) is used by more than"
                    f" one record"
                )
            owner[key] = index

    parent = list(range(len(records)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for index, model in enumerate(models):
        for _attr, key in iter_record_links(model):
            target = owner.get(key)
            if target is not None:
                a, b = find(index), find(target)
                if a != b:
                    parent[max(a, b)] = min(a, b)

    groups: dict[int, list[int]] = {}
    for index in range(len(records)):
        groups.setdefault(find(index), []).append(index)
    return list(groups.values())


def encode(records: list[dict]) -> bytes:
    """Return the request body for ``records``."""
    return json.dumps(
        records, ensure_ascii=False, separators=(",", ":")
    ).encode()


def pack(
    records: list[dict],
    groups: list[list[int]],
    max_records: int,
    max_bytes: int,
    originals: list[dict] | None = None,
) -> list[Package]:
    """Pack connected groups into submissions within both limits.

    Groups are placed first-fit in input order, so a package holds the
    records of a file in roughly their original order and repeated runs
    on the same input yield the same packages.

    ``originals`` are the records as read, before :func:`apply_journal`.
    A package's ``key`` is derived from them, so it stays the same when
    a later run finds the package's PIDs in the journal.

    Raises
    ------
    PackagingError
        If a single connected group exceeds a limit on its own.

    """
    sizes = [len(encode([r])) for r in records]
    bins: list[dict] = []
    for group in groups:
        count = len(group)
        # Body of a list: brackets plus one comma between records
        nbytes = sum(sizes[i] for i in group) + count
        if count > max_records or nbytes + 2 > max_bytes:
            first = records[group[0]]
            raise PackagingError(
                f"{count} connected records ({nbytes} bytes) exceed the"
                f" submission limits ({max_records} records,"
                f" {max_bytes} bytes); first record:"
                f" {first.get('has_identifier')}"
            )
        for b in bins:
            if (
                b["count"] + count <= max_records
                and b["bytes"] + nbytes + 2 <= max_bytes
            ):
                b["indices"].extend(group)
                b["count"] += count
                b["bytes"] += nbytes
                break
        else:
            bins.append(
                {"indices": list(group), "count": count, "bytes": nbytes}
            )
    packages = []
    for b in bins:
        indices = sorted(b["indices"])
        chosen = [records[i] for i in indices]
        key = ""
        if originals is not None:
            source = encode([originals[i] for i in indices])
            key = hashlib.sha256(source).hexdigest()
        packages.append(Package(records=chosen, body=encode(chosen), key=key))
    return packages
