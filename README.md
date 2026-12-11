# xmigrate

[![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit&logoColor=white)](https://github.com/pre-commit/pre-commit)
[![Tests status][tests-badge]][tests-link]
[![Linting status][linting-badge]][linting-link]
[![Documentation status][documentation-badge]][documentation-link]
[![License][license-badge]](./LICENSE.md)
[![Coverage Status](https://coveralls.io/repos/github/UCL-MIRSG/xmigrate/badge.svg?branch=main)](https://coveralls.io/github/UCL-MIRSG/xmigrate?branch=main)

<!-- prettier-ignore-start -->
[tests-badge]:              https://github.com/UCL-MIRSG/xmigrate/actions/workflows/tests.yml/badge.svg
[tests-link]:               https://github.com/UCL-MIRSG/xmigrate/actions/workflows/tests.yml
[linting-badge]:            https://github.com/UCL-MIRSG/xmigrate/actions/workflows/linting.yml/badge.svg
[linting-link]:             https://github.com/UCL-MIRSG/xmigrate/actions/workflows/linting.yml
[documentation-badge]:      https://github.com/UCL-MIRSG/xmigrate/actions/workflows/docs.yml/badge.svg
[documentation-link]:       https://github.com/UCL-MIRSG/xmigrate/actions/workflows/docs.yml
[license-badge]:            https://img.shields.io/badge/License-MIT-yellow.svg
<!-- prettier-ignore-end -->

A Python package to migrate projects from one XNAT to another

## Getting Started

### Prerequisites

`xmigrate` copies project archives with `fpsync`, which runs several `rsync`
processes in parallel. Both the `migrate` command (unless `include_rsync` is
false) and the `rsync` command need `fpsync` and `rsync` on your `PATH`.
`fpsync` is part of the [fpart](https://github.com/martymac/fpart) package:

```sh
# macOS
brew install fpart

# Debian/Ubuntu
sudo apt-get install fpart rsync
```

The number of parallel `rsync` processes is set with `parallel_jobs` (default:
the number of CPUs, up to 8).

### Installation

<!-- How to build or install the application. -->

We recommend installing in a project specific virtual environment created using
a environment management tool such as
[uv](https://docs.astral.sh/uv/#installation).

First, create a local clone of the repository:

```sh
git clone https://github.com/UCL-MIRSG/xmigrate.git
cd xmigrate
```

Then install `xmigrate` in editable mode using `uv`:

```sh
uv venv --python=3.13
source .venv/bin/activate
uv sync --group test
```

### Running `xmigrate`

First, configure `xmigrate` using `xmigrate.toml`. See `xmigrate.toml.sample`
for an example.

Also, configure `secrets.toml` for destination database connection. See
`secrets.toml.sample` (`sslcert` and `sslkey` are optional depending on your
`sslmode`).

Then run the `migrate` command to either migrate all projects (if
`source_projects` argument is None) or migrate a subset of projects from source
to destination (`include_rsync` can be set to true or false) using:

```sh
xmigrate migrate
```

You can also separately run the `rsync` command to either rsync all projects (if
`source_projects` argument is None) or rsync a subset of projects from source to
destination using:

```sh
xmigrate rsync
```

For testing, you may also want to set your environment variables using mise.

N.B. Having a project specific .netrc can be helpful instead of the default
~/.netrc which may contain localhost. This can override the specified ports in
xnat4tests so source and destination XNATs are on same port rather than the
necessary different ports.

You can set up a mise.toml as below:

```sh
[env]
XNAT4TEST_KEEP_INSTANCE=true #This speeds up developer time by keeping the docker containers live
NETRC="path/to/your/.netrc" #Project specific .netrc can be helpful instead of default ~/.netrc
```

and activate it as below:

```sh
mise en
```

For development if you want to install a new package, add it to `pyproject.toml`
dependency-groups and then to update the `uv.lock` file run:

```sh
uv lock
```

The integration tests start source and destination XNAT instances in Docker (on
ports 8888 and 8889, which must be free) and run the migration with rsync, so
they need a running Docker daemon as well as `fpsync` (see
[Prerequisites](#prerequisites)).

To run the integration tests from the command line:

```sh
cd xmigrate
pytest tests/integration
```

The tests run against XNAT 1.10 by default. To test against XNAT 1.9, set
`XNAT_TEST_VERSION`:

```sh
XNAT_TEST_VERSION=1.9 pytest tests/integration
```

CI runs the integration tests against both versions. The XNAT and plugin
versions for each are set in `XNAT_TEST_VERSIONS` in
`tests/_helper_functions.py`.

N.B. Currently, the submission object of the custom forms PUT API call is
hardcoded so if the custom forms API changes then this will also need to be
changed.
