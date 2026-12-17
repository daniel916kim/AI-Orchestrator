# Development

Use Python 3.12 or newer on macOS or Linux. The `.python-version` file selects
3.12 for tools that support it; pip does not install Python or read that file.

Run these commands from the repository root:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
ai-orchestrator --help
```

The requirements file installs the local package in editable mode, so source
changes are immediately available without reinstalling it. The current CLI
supports help and version output; agent execution is not implemented yet.

`pyproject.toml` contains package metadata, runtime dependency declarations, the
build configuration, and tool settings. `requirements.txt` installs the project
and pins the development tools. Build and transitive dependencies are not fully
locked by this file.

When adding a runtime dependency, declare it in `pyproject.toml`. When adding or
updating a development tool, edit `requirements.txt`. Then rerun the install
command and appropriate checks.

```sh
python -m unittest discover -s tests -v
ruff check --no-cache .
ruff format --check --no-cache .
mypy --cache-dir=/dev/null
python -m pip check
python -m ai_orchestrator --version
```

These check commands avoid creating Ruff and mypy cache folders. Automated
behavior tests use a deterministic fake terminal client with temporary artifact
directories and bounded execution; no AI clients or credentials are required.
See [the fixture protocol and scenarios](tests/fixtures/README.md). These checks
use pipes; PTY compatibility checks will follow in the spike harness.

To type-check the fixture and tests as well as application code:

```sh
mypy --cache-dir=/dev/null src/ai_orchestrator tests
```

To build a wheel:

```sh
python -m pip wheel --no-deps --wheel-dir dist .
```

The build backend and its dependencies are installed into a temporary isolated
environment automatically. Keep `.venv/`, `dist/`, and generated runtime files
out of Git. No `.env` file or provider API credentials are needed.
