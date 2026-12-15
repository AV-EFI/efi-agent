# OpenCode Agent Instructions

## AI Attribution Requirement

**IMPORTANT**: When making git commits, add an `Assisted-by` trailer
naming the agent and model, as described in the Linux kernel's
guidelines for AI coding assistants:

    Assisted-by: <agent>:<model>

Place it last, after a blank line. Do not add `Signed-off-by`; the
developer certifies the DCO.

Reference: https://docs.kernel.org/process/coding-assistants.html

## Setup
- Install dependencies: `uv sync --no-python-downloads`
- Run the CLI: `uv run efi-agent --help`

## Development
- Install pre-commit hooks: `pipx install pre-commit && pre-commit install`

## Quality Checks
- Run all hooks: `pre-commit run --all-files`
- Lint: `uv run ruff check --output-format=github`
- Format: `uv run ruff format --diff`
- Tests: `uv run pytest`

## Dependencies
- Update the lock file: `uv lock --upgrade`

## Commit Messages
- Keep subject and body lines at most 72 characters.
- Subject in the imperative mood; body explains the reasoning.

## Project Structure
- `src/efi_agent`: Main package
- `tests`: pytest suite, with a simulated submission API
- `docs`: Documentation for data providers
- `.github/workflows/main.yml`: CI workflow
- `.pre-commit-config.yaml`: Pre-commit hooks
- `Dockerfile`: Container image

## CI
See the "Development" section of `README.md` for which events run
which jobs.
