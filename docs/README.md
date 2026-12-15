# efi-agent

`efi-agent` is the command line tool data providers use to register their
film records in AVefi. It reads AVefi records from JSON files, checks them
and hands them to the AVefi API, which gets a persistent identifier (PID)
for each new record and updates the PIDs of records that were delivered
before.

## Contents

| Page | What it covers |
|---|---|
| [Preparing records](records.md) | File format, the three record types, local identifiers, checking files before delivery |
| [Delivering with `submit`](submit.md) | Delivery through the AVefi API, collecting results later with `status` |
| [Reference scenario: HDF](example-hdf.md) | A complete delivery of 32,204 records, from the preview to later updates |
| [Using efi-agent from Python](library.md) | `deliver`, `collect` and `prepare` for converters such as collections2efi |
| [The PID journal](journal.md) | What the journal records and why you must keep it |
| [Troubleshooting](troubleshooting.md) | Error messages and what to do about them |

## Which command to use

| Command | Use it when |
|---|---|
| `submit` | You deliver records. The AVefi API checks them, queues them and registers the PIDs. You only need the user name and password of your institution's handle. |
| `status` | `submit` ended before the API had finished (`--no-wait`, `--timeout`, an interruption) and you want the results. |

Earlier versions also had `push`, which wrote directly to the handle
system, and `move-out`. Both are gone; journals written by `push` work with
`submit`.

## Installation

`efi-agent` needs Python 3.11 or newer. The simplest way is
[uv](https://docs.astral.sh/uv/), which installs the tool into its own
environment:

```console
$ uv tool install git+https://github.com/AV-EFI/efi-agent.git
$ efi-agent --help
Usage: efi-agent [OPTIONS] COMMAND [ARGS]...

Commands:
  status  Collect the results of submitted records from the AVefi API.
  submit  Submit AVefi records to the AVefi API, creating or updating PIDs.
```

`efi-agent --version` shows the installed version. Update later with
`uv tool upgrade efi-agent`. With pip, use a virtual
environment:

```console
$ python3 -m venv efi-agent-env
$ efi-agent-env/bin/pip install "efi-agent @ git+https://github.com/AV-EFI/efi-agent.git"
$ efi-agent-env/bin/efi-agent --help
```

### With Docker

From a checkout of this repository:

```console
$ docker compose build
$ docker compose run --rm efi-agent submit --help
```

The checkout is mounted at `/data`, so input files and the journal are read
and written relative to the checkout.

## Quick start

```console
$ export EFI_AGENT_ENV=testbed
$ export EFI_AGENT_USERNAME=21.11155/TIB
$ efi-agent submit --journal tib-pids-testbed.json --dry-run preview/ records/*.json
$ efi-agent submit --journal tib-pids-testbed.json records/*.json
Password:
```

Ask the AVefi team for the user name and password of your institution. The
first command checks the records and shows how they would be split without
sending anything; the second delivers them to the test environment. Once
that works, deliver to production with `EFI_AGENT_ENV=production` and a
journal of its own, e.g. `tib-pids.json`. Keep the journal: it is the only
record of which local identifier got which PID (see
[The PID journal](journal.md)).

## Checking records without efi-agent

The checks `efi-agent` runs before sending come from the `avefi-validate`
tool in [av-efi-schema](https://github.com/AV-EFI/av-efi-schema). It is
installed together with `efi-agent`, in the version `efi-agent` was
released with, and can be used on its own:

```console
$ avefi-validate records/*.json
```
