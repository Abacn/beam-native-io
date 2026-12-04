<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Contributing to `beam-native-io`

This repository hosts multiple compiled-language Python I/O connectors for Apache Beam. Each connector is independently versioned and released, while sharing build, verification, and release tooling.

## Core Design Principle: 100% Self-Contained Packages

Every package under `packages/<pkg>/` **must be 100% self-contained**:

1. **Standalone PEP 517 builds**: Running `pip install ./packages/<pkg>` or `python -m build ./packages/<pkg>` (both `sdist` and `wheel`) must succeed without referencing files outside `packages/<pkg>/` (no `../..` paths in `CMakeLists.txt`, `pyproject.toml`, `Cargo.toml`, or patches).
2. **No cross-package native source coupling**: Keep native sources (`csrc/`, Rust crates, etc.), build files, vendored code, patches, and micro-benchmarks inside `packages/<pkg>/`. Even when two C++ I/Os share similar patterns (e.g., adapting Python file objects to a C++ stream interface), keep each binding self-contained so source distributions remain valid and package releases stay decoupled.
3. **Independent build backends**: Each package chooses whatever PEP 517 build backend fits its native stack (`scikit-build-core` + CMake, `maturin` + Cargo, Bazel, `hatchling`, etc.).
4. **Flat distribution and import names**: Use flat top-level PyPI distribution names (`apache-beam-<io>`) and import package names (`apache_beam_<io>`), rather than PEP 420 namespace packages, to avoid editable-install and Dataflow `--extra_package` edge cases with compiled extensions.
5. **Standard `[test]` extra**: Every package's `pyproject.toml` must define a `[project.optional-dependencies]` `test` extra (at minimum `pytest>=7.0`) so contributors can consistently run:
   ```bash
   pip install -e "./packages/<pkg>[test]"
   pytest packages/<pkg>
   ```
6. **Reproducible vendoring**: Never hand-edit vendored upstream third-party files. Keep a reproducible fetch script and explicit `.patch` files under `packages/<pkg>/scripts/` (see [`packages/sstable/scripts/vendor_tsl.py`](packages/sstable/scripts/vendor_tsl.py)).

## Shared Build & Verification Contract (`wheel_build.env`)

Shared scripts under `scripts/` discover package metadata automatically:
- Distribution `name`, normalized `wheel_prefix`, `version`, and canonical PEP 440 `wheel_version` are read directly from `packages/<pkg>/pyproject.toml` by [`scripts/pkg_metadata.py`](scripts/pkg_metadata.py).
- Native build hooks and verification tests are declared in `packages/<pkg>/wheel_build.env`:

```bash
# Debian/Bookworm apt packages needed inside the Linux build container.
LINUX_APT_PACKAGES=(
  build-essential
  cmake
  ninja-build
  libsnappy-dev
)

# PEP 517 build backend packages installed for --no-isolation builds.
BUILD_REQUIRES=(
  scikit-build-core
  pybind11
)

# Set to 1 if `python -m build` accepts `-Cbuild-dir=<dir>` (e.g., scikit-build-core).
USE_CMAKE_BUILD_DIR=1

# Set to 1 for pure-Python packages (skips auditwheel / delocate).
IS_PURE_PYTHON=0

# Extra arguments passed to `python -m build --wheel` per platform.
LINUX_BUILD_ARGS=()
MACOS_BUILD_ARGS=()

# Test files (relative to packages/<pkg>/) run via `python -X faulthandler <file> -v`
# inside the official apache/beam_python<ver>_sdk container and locally after wheel install.
VERIFY_TEST_FILES=(
  "src/apache_beam_<io>/<io>_test.py"
  "src/apache_beam_<io>/<io>io_test.py"
)
```

## Adding a New I/O Package

1. Create `packages/<pkg>/` with:
   - `pyproject.toml` (including `[project.optional-dependencies]` `test = ["pytest>=7.0", ...]`)
   - `README.md` (package-specific documentation and build prerequisites)
   - `wheel_build.env` (build and container-verification contract)
   - Native build files and sources (e.g., `CMakeLists.txt`, `csrc/`)
   - Python package and tests under `src/apache_beam_<pkg>/`
   - Any package-specific vendoring, patch, or benchmark scripts under `packages/<pkg>/scripts/`
2. Add Apache-2.0 license headers to all new source files.
3. Verify locally in the root `.venv`:
   ```bash
   .venv/bin/pip install -e "./packages/<pkg>[test]"
   .venv/bin/pytest packages/<pkg>
   ```
4. Verify the Linux `x86_64` wheel and Beam SDK container tests:
   ```bash
   ./scripts/build_linux_wheel.sh --package <pkg>
   ```
5. Register the package in the root [`README.md`](README.md) package table.

## Versioning & Independent Releases

- Each package maintains its own semantic version in `packages/<pkg>/pyproject.toml`.
- Git tags are scoped per package using `<pkg>/v<X.Y.Z>` (for example, `sstable/v0.2.0`, `arrayrecord/v0.1.0`). The historical `v0.1.0` tag for `apache-beam-sstable` is preserved as-is.
- Build and optionally publish a package's release wheels with:
  ```bash
  ./scripts/build_release_wheels.sh --package <pkg>
  ./scripts/build_release_wheels.sh --package <pkg> --publish
  ```
