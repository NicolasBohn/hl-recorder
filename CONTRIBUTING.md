# Contributing

Thanks for your interest in hl-recorder. Bug reports, small fixes and focused features are welcome.

## Before you start

- For anything larger than a small fix, open an issue first so we can agree on the approach.
- Keep the recorder read-only: no order sending, no API keys, no account data.
- Keep dependencies minimal (currently `websockets` and `pyarrow`).

## Development setup

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

## Checks

All of these run in CI and must pass:

```bash
ruff check .
ruff format --check .
mypy hl_recorder
pytest -q
```

Tests must not touch the network. Use the scripted fake socket in `tests/fakes.py` and the
sample messages in `tests/fixtures/messages.jsonl`. If you add support for a new message shape,
add a real (anonymised) sample to the fixtures.

## Pull requests

- One logical change per pull request, with a short description of why.
- Add or update tests for behaviour changes.
- Update the README when you change configuration, file layout or schema.

## Reporting security issues

Please do not open a public issue for security problems. Contact the maintainer by email
(see the profile page) and encrypt with the published PGP key.
