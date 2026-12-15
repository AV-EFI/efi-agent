# Reference scenario: a delivery of HDF

This page walks through a complete delivery with the figures of a real
one: the holdings of the Haus des Dokumentarfilms (HDF) as they are in
AVefi, 32,204 records (works, manifestations and items). Other
institutions follow the same steps with their own handle and files.

```mermaid
flowchart TD
    A["Export from the collection database<br/>hdf/*.json"] --> B["1. Preview<br/>--dry-run"]
    B --> C["2. Test environment<br/>--env testbed"]
    C --> D["3. Production<br/>--env production"]
    D --> E["4. Later deliveries<br/>same command, same journal"]
    C -. "--timeout reached" .-> S["efi-agent status"]
    D -. "--timeout reached" .-> S
```

The commands below assume:

```console
$ export EFI_AGENT_USERNAME=21.11155/HDF
$ export EFI_AGENT_PASSWORD=...   # or leave it unset to be asked
```

## 1. Preview

```console
$ efi-agent submit -j hdf-pids-testbed.json --dry-run preview/ hdf/*.json
INFO efi_agent.delivery: Read 32204 records, 0 of them already have a PID in the journal
INFO efi_agent.delivery: Split into 17 submissions
```

Nothing is sent and no credentials are needed. The checks take about a
minute for this delivery; `preview/` then holds 17 files with at most 2000
records each. If the checks fail, nothing is written: fix the records (see
[Troubleshooting](troubleshooting.md)) and run the preview again.

## 2. Test environment

```console
$ efi-agent submit --env testbed -j hdf-pids-testbed.json hdf/*.json
INFO efi_agent.submit: Submission 1 accepted: 2000 records, token 3f0c…
…
INFO efi_agent.submit: Submission 17 succeeded, … journal entries
```

At most four submissions wait at the API at the same time; the others are
sent as soon as one is finished. The command ends when all 17 have
succeeded and exits with 0. `hdf-pids-testbed.json` then has an entry for
every record with its local identifier and its PID in the test
environment.

A delivery of this size can take a while. To not keep the terminal open,
add `--timeout 600`: after ten minutes the command stops waiting and exits
with 3, and

```console
$ efi-agent status --env testbed -j hdf-pids-testbed.json --wait
```

collects the rest later, also from another terminal or the next day.

## 3. Production

Deliver to production with a journal of its own; the PIDs of the test
environment are not valid there:

```console
$ efi-agent submit --env production -j hdf-pids.json hdf/*.json
```

Keep `hdf-pids.json` and its state file `hdf-pids.json.state.json`
together, ideally under version control or in a backup.

## 4. Later deliveries

Export the holdings again and run the **same command with the same
journal**:

```console
$ efi-agent submit --env production -j hdf-pids.json hdf/*.json
```

- Records whose local identifier is in the journal are sent as updates of
  their PID, new records get a new PID.
- Submissions whose records have not changed since a successful delivery
  are skipped.
- A delivery that was interrupted continues where it stopped.

## Worth checking before the first delivery

The checks catch what the API would reject. Some things pass them but
still affect how the records are shown and whether works of different
institutions are recognised as the same:

- Person names in the form `Surname, Forename` without a trailing comma or
  blank; institutions as `type: CorporateBody` with their full name.
- The country of production in `located_in` of the production event, not
  only as a subject; the matching compares it.
- The key of your collection database in `has_source_key` of
  `described_by`, if you can. Until the AVefi API records the local
  identifiers itself, the journal is otherwise the only link between your
  records and their PIDs.
