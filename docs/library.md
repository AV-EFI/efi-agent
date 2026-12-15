# Using efi-agent from Python

Converters that produce AVefi records themselves, such as
[collections2efi](https://github.com/AV-EFI/collections2efi), can deliver
them without writing files and calling the command line. The command line
uses the same functions, so both behave the same way.

```mermaid
flowchart LR
    C["Your converter"] -- records --> P["prepare()<br/>check and split"]
    P --> D["deliver()<br/>submit and wait"]
    D -- submissions --> API["AVefi API"]
    API -- PIDs --> J[("PID journal")]
    J -. local_id → PID .-> C
```

## Installation

Add `efi-agent` as a dependency of your project, for example with uv:

```console
$ uv add "efi-agent @ git+https://github.com/AV-EFI/efi-agent.git"
```

## Delivering

```python
import os

from efi_agent import API_URLS, InvalidRecords, deliver

try:
    result = deliver(
        records,  # list of AVefi records as dicts or schema objects
        api_url=API_URLS["testbed"],
        username="21.11155/SDK",
        password=os.environ["EFI_AGENT_PASSWORD"],
        journal_path="sdk-pids-testbed.json",
    )
except InvalidRecords as exc:
    for diagnostic in exc.result.diagnostics:
        print(diagnostic.to_dict())
    raise

if not result:
    print(f"{result.problems} submissions failed, {result.pending} pending")
```

`deliver` does what `efi-agent submit` does:

1. reads the journal and turns records whose local identifier already has a
   PID into updates,
2. checks the records (`check=False` leaves that to the API),
3. splits them into submissions that keep connected records together,
4. submits them and waits until the API has finished (`wait=False` returns
   after submitting, `timeout=` stops waiting after that many seconds),
5. adds the PIDs of finished submissions to the journal.

The state file next to the journal makes a second call with the same
records resume instead of submitting again.

Records can be dicts in the JSON form of the
[AVefi schema](https://av-efi.github.io/av-efi-schema/) or objects of
`avefi_schema.model_pydantic_v2`; objects are converted with
`model_dump(mode="json", exclude_none=True)`.

## Results

`deliver` and `collect` return a `RunResult`:

| Attribute | Meaning |
|---|---|
| `bool(result)` | True if every submission succeeded (with `wait=False`: was accepted) |
| `problems` | Submissions that were rejected or failed, and API errors |
| `pending` | Submissions the API is still working on |
| `timed_out` | Waiting stopped at `timeout` with submissions pending |
| `exit_code` | The exit code of the command line: 0, 1 or 3 |

The PIDs are in the journal, a JSON list with one entry per operation:

```python
import json

for entry in json.load(open("sdk-pids-testbed.json")):
    if entry["action"] == "CREATE":
        write_back(entry["local_id"], entry["pid"])
```

See [The PID journal](journal.md) for all fields.

## Collecting later

```python
from efi_agent import collect

result = collect(
    api_url=API_URLS["testbed"],
    username="21.11155/SDK",
    password=password,
    journal_path="sdk-pids-testbed.json",
    wait=True,
    timeout=600,
)
```

`collect` is `efi-agent status`: it asks about the submissions of the state
file the API had not finished and adds their PIDs to the journal.
`tokens=[...]` asks about given submissions only.

## Only checking and splitting

```python
from efi_agent import prepare

packages = prepare(records, journal_entries)
for package in packages:
    print(package.record_count, len(package.body))
```

`prepare` raises `InvalidRecords` if the checks fail and
`efi_agent.packaging.PackagingError` if records that reference each other
exceed the limits of one submission together. Each package has the
request body in `body`.

## Errors

| Exception | When |
|---|---|
| `efi_agent.InvalidRecords` | The local checks failed; nothing was sent. `.result` holds the diagnostics. |
| `ValueError` | The address does not use HTTPS, or the limits are above those of the API |
| `efi_agent.packaging.PackagingError` | Connected records exceed the limits of one submission |

Errors of the API during submitting and waiting (rejected submissions,
wrong credentials, network problems) are logged with the `logging` module
under `efi_agent` and counted in `result.problems`; they do not raise.
