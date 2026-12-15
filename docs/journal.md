# The PID journal

The journal is a JSON file in which `efi-agent` records which of your
records got which PID. `submit` reads it before it starts, and `submit`
and `status` add the results of each finished submission.

```json
[
  {
    "outcome": "succeeded",
    "action": "CREATE",
    "pid": "21.11155/1E8D79CD-51C1-4C59-A628-CA22A0E7AB0E",
    "local_id": "work-4711",
    "record_type": "WorkVariant",
    "submission": "3f0c9a52-…"
  },
  {
    "outcome": "succeeded",
    "action": "UPDATE",
    "pid": "21.11155/1E8D79CD-51C1-4C59-A628-CA22A0E7AB0E",
    "local_id": "work-4711",
    "record_type": "WorkVariant",
    "submission": "8b21d0e4-…"
  }
]
```

| Field | Meaning |
|---|---|
| `action` | `CREATE` for a new PID, `UPDATE` for a changed record, `GET` when an existing PID was only read |
| `pid` | The PID |
| `local_id` | Your local identifier of the record, if it had one |
| `record_type` | `WorkVariant`, `Manifestation` or `Item` |
| `outcome` | `succeeded`; journals written by the former `push` command may lack this field |
| `submission` | The API token of the submission (`submit` only) |

## Why you must keep it

The journal is the link between your local identifiers and the PIDs. On the
next delivery `efi-agent` uses it to update the existing PIDs. Without the
journal, a record delivered again gets a **second PID**, and the AVefi
search shows the film twice.

- Keep one journal per institution and use it for every delivery.
- Back it up like your collection database.
- Do not edit it by hand. If two journals have to be combined, append the
  entries of one to the other.

If a journal is lost, the PIDs can be added to the records instead: an
`avefi:AVefiResource` identifier in `has_identifier` makes `efi-agent` update
that PID (see [Preparing records](records.md#identifiers)).

## The state file of `submit`

`submit` also writes `JOURNAL.state.json`. It lists each submission with
its token, status and record count, and is what lets a second run resume
instead of starting over. It can be deleted once all submissions have
succeeded; the next run will then send all records again as updates.
