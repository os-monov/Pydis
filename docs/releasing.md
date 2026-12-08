# Package releases

The PyPI distribution is `pydis-harness`; the import package and CLI are `pydis`.
The release workflow builds CPython 3.11+ ABI3 wheels for macOS and Linux on
ARM64 and x86-64, plus Windows x86-64, and a source distribution.

macOS and Linux run the full installed-wheel test suite. Windows runs codec and
in-memory agent checks; local persistence requires POSIX directory syncing.
Every wheel also runs an installation and agent smoke test on Python 3.11.

## Publishing

Configure a PyPI Trusted Publisher for:

- Project: `pydis-harness`
- GitHub owner: `os-monov`
- Repository: `Pydis`
- Workflow: `release.yml`
- Environment: `pypi`

Set this up in the PyPI account's Publishing settings for the first release.
A pending publisher does not reserve the name; the first successful upload creates
the project. No PyPI token is stored in the repository.

Keep the version in `pyproject.toml` and `pydis.__version__` synchronized. After
reviewing a passing build on `main`, push a matching `vX.Y.Z` tag. The workflow
rebuilds and tests the artifacts, verifies the tag against their version, and
publishes through the `pypi` environment. Ordinary pushes and manual workflow
runs only build and test.

Uploaded versions cannot be replaced. Fixes require a new version. The tested
artifacts are also available from the workflow run before publication.
