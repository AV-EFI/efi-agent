License: MIT
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

# efi-agent

Deliver film records in the [AVefi schema][] to AVefi from the command
line. `efi-agent submit` checks the records, splits them into submissions
and sends them to the AVefi API, which registers or updates their PIDs.

```console
$ uv tool install git+https://github.com/AV-EFI/efi-agent.git
$ efi-agent submit --env testbed --username 21.11155/TIB \
    --journal tib-pids-testbed.json records/*.json
Password:
```

`--env` selects the API: `testbed` (https://testbed.av-efi.net/rest/v1) or
`production` (https://www.av-efi.net/rest/v1). There is no default.
`efi-agent status` collects results the API had not finished when
`submit` ended.

The documentation for data providers is in [docs/](docs/README.md):

- [Preparing records](docs/records.md)
- [Delivering with `submit`](docs/submit.md)
- [Reference scenario: HDF](docs/example-hdf.md)
- [Using efi-agent from Python](docs/library.md)
- [The PID journal](docs/journal.md)
- [Troubleshooting](docs/troubleshooting.md)

The validation and the order in which PIDs are written live in the AVefi
API ([AV-EFI/api](https://github.com/AV-EFI/api)); `efi-agent` is the
client of its submission endpoints.

## Development

```console
$ uv sync --group dev
$ uv run pytest
$ pre-commit run --all-files
```

The code follows the linting rules of
[efi-conv](https://github.com/AV-EFI/efi-conv) (ruff, numpy docstrings).
`uv lock --upgrade` picks up the newest av-efi-schema; it is still
changing, so it is worth doing regularly.

CI is defined in `.github/workflows/main.yml`:

- Quality checks (lint) and tests (Python 3.11 and 3.15) run for every
  pull request and for pushes to `main`. Pushes to other branches are
  checked as soon as a pull request exists for them.
- The Docker image is built, but not published, for every pull request.
- Only pushes to `main` in the `AV-EFI/efi-agent` repository build and
  publish the image to `ghcr.io/av-efi/efi-agent`, with a signed build
  attestation. Forks and other branches never publish.

[AVefi schema]: https://av-efi.github.io/av-efi-schema/
