# Preparing records

`efi-agent` reads JSON files that contain either one AVefi record or a list
of records. The structure of a record is defined by the
[AVefi schema](https://av-efi.github.io/av-efi-schema/); this page explains
what matters for delivery.

## Three kinds of records

| Category | Describes | Points to |
|---|---|---|
| `avefi:WorkVariant` | The work, e.g. a film or an episode | its series or collection with `is_part_of` (optional) |
| `avefi:Manifestation` | A version of the work, e.g. a release or cut | the work with `is_manifestation_of` |
| `avefi:Item` | A physical or digital copy you hold | the manifestation with `is_item_of` |

A work with two manifestations and three items, as part of a series:

```mermaid
flowchart BT
    I1["Item<br/>item-4711-1-a"] -- is_item_of --> M1["Manifestation<br/>manifestation-4711-1"]
    I2["Item<br/>item-4711-1-b"] -- is_item_of --> M1
    I3["Item<br/>item-4711-2-a"] -- is_item_of --> M2["Manifestation<br/>manifestation-4711-2"]
    M1 -- is_manifestation_of --> W["WorkVariant (Analytic)<br/>work-4711"]
    M2 -- is_manifestation_of --> W
    W -. is_part_of .-> S["WorkVariant (Serial)<br/>series-12"]
```

The arrows are the references in the records: each record points to the
one above it.

Every manifestation needs a work and at least one item. A new work without
a manifestation, or a new manifestation without an item, is rejected as a
*dangling record* (`record.dangling`). This does not apply to records that
already have a PID, or to records another record of the delivery points to,
such as a series whose episodes have the manifestations. When a record is
rejected, the records that point to it are rejected too
(`record.depends_on_invalid`).

## Identifiers

Each record lists its identifiers in `has_identifier`. For a new record use
a **local identifier** that is unique within your institution and stable
over time, typically the key from your collection database:

```json
"has_identifier": [{"category": "avefi:LocalResource", "id": "work-4711"}]
```

Other records of the same delivery point to it with the same object:

```json
"is_manifestation_of": [{"category": "avefi:LocalResource", "id": "work-4711"}]
```

Once a record has a PID, `efi-agent` remembers the pair in the
[journal](journal.md). On the next delivery it adds the PID to the record
and to all references to it, so the PID is updated instead of a second one
being created. You can also give the PID yourself:

```json
"has_identifier": [
  {"category": "avefi:LocalResource", "id": "work-4711"},
  {"category": "avefi:AVefiResource", "id": "21.11155/1E8D79CD-51C1-4C59-A628-CA22A0E7AB0E"}
]
```

Records that point to each other by local identifiers must be delivered
together. `submit` takes care of this when it splits large deliveries.

## The data provider

The data provider is recorded in `described_by`. With `submit` the API fills
it in from your account, so you may leave it out. If you include it, for
example to keep the key from your database in `has_source_key`, use your own
ISIL:

```json
"described_by": [
  {
    "has_issuer_id": "https://w3id.org/isil/DE-89",
    "has_issuer_name": "Technische Informationsbibliothek (TIB)",
    "has_source_key": ["4711"]
  }
]
```

`described_by` is a list for works and a single object for manifestations
and items. Do not use the placeholder issuer
`https://w3id.org/avefi/issuer/unspecified`; records naming it are rejected.

## A complete example

```json
[
  {
    "category": "avefi:WorkVariant",
    "type": "Monographic",
    "has_identifier": [{"category": "avefi:LocalResource", "id": "work-4711"}],
    "has_primary_title": {"type": "PreferredTitle", "has_name": "Der Rhein"},
    "has_event": [
      {
        "category": "avefi:ProductionEvent",
        "has_date": "1958",
        "located_in": [{"category": "avefi:GeographicName", "has_name": "Deutschland"}],
        "has_activity": [
          {
            "category": "avefi:DirectingActivity",
            "type": "Director",
            "has_agent": [{"category": "avefi:Agent", "type": "Person", "has_name": "Muster, Erika"}]
          }
        ]
      }
    ]
  },
  {
    "category": "avefi:Manifestation",
    "has_identifier": [{"category": "avefi:LocalResource", "id": "manifestation-4711-1"}],
    "has_primary_title": {"type": "TitleProper", "has_name": "Der Rhein"},
    "is_manifestation_of": [{"category": "avefi:LocalResource", "id": "work-4711"}]
  },
  {
    "category": "avefi:Item",
    "has_identifier": [{"category": "avefi:LocalResource", "id": "item-4711-1-a"}],
    "has_primary_title": {"type": "TitleProper", "has_name": "Der Rhein"},
    "is_item_of": {"category": "avefi:LocalResource", "id": "manifestation-4711-1"}
  }
]
```

## Rules that are easy to miss

- **Work types** are `Monographic`, `Serial`, `Analytic` (a part, e.g. an
  episode) and `Collection`.
- **Primary title of manifestations and items**: `TitleProper` or
  `SuppliedDevisedTitle`. `PreferredTitle` is only allowed for works.
- **Dates** follow ISO 8601 / EDTF: `1958`, `1958-05-03`, `1952/1953`,
  `1958~` (approximately), `1958?` (uncertain).
- **`same_as` on items** points to PIDs (`avefi:AVefiResource`) or DOIs
  only, not to local identifiers (since av-efi-schema 0.8).
- **Withdrawn items**: `has_access_status: Removed` is only accepted for
  items that already have a PID. An item that was never registered is
  simply left out.
- **Person names**: `has_name` in the form `Surname, Forename`; give
  institutions `type: CorporateBody` instead of splitting their name.
- **Matching**: AVefi compares works by title, year of production, country
  of production and director. Fill in `located_in` with the country and use
  `DirectingActivity` with type `Director` where you know the director, and
  add GND identifiers in `same_as` where you have them.

## Checking files

Run the same checks the API runs:

```console
$ avefi-validate records/*.json
INFO avefi_validate.cli: records/tib.json: all 3 records passed the checks successfully
```

`avefi-validate --remove-invalid FILE` rewrites a file without the invalid
records and the records that depend on them; `-v` shows the code of each
problem. `efi-agent submit --dry-run DIR ...` runs these checks as well and
shows how the delivery would be split.
