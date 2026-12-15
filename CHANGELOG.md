# Changelog

## 0.2.0 (unreleased)

efi-agent is now the client of the submission API of
[AV-EFI/api](https://github.com/AV-EFI/api). The API checks the records and
writes the PIDs; data providers need only the user name and password of
their handle.

- `efi-agent submit` checks records locally, splits them into submissions
  of at most 2000 records and 10 MiB, submits them and adds the PIDs to the
  journal. `--env testbed|production` selects the API, without a default.
- `efi-agent status` collects results the API had not finished when
  `submit` ended (`--no-wait`, `--timeout`, interruptions).
- Python interface for converters: `efi_agent.deliver`, `collect` and
  `prepare`.
- `efi-agent --version`.
- Documentation for data providers in `docs/`.

Removed:

- `efi-agent push`, which wrote directly to the handle system, and
  `efi-agent move-out`. Journals written by `push` keep working with
  `submit`.

## 0.1.0

`push` and `move-out`, writing directly to the handle system.
