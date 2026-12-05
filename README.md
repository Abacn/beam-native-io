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

# `beam-native-io`

High-performance, compiled-language (C++, Rust, Cython) Python SDK I/O connectors for [Apache Beam](https://beam.apache.org/).

Each connector in `packages/` is a self-contained Python distribution with its own version, native build configuration, and independent release schedule, while sharing wheel-building, Beam SDK container verification, and release tooling under `scripts/`.

## Packages

| Package | Directory | Native Backend | Description |
| :--- | :--- | :--- | :--- |
| **`apache-beam-sstable`** | [`packages/sstable`](packages/sstable/) | C++17 (`tsl::table`) | Splittable `ReadFromSSTable` / `ReadAllFromSSTable`, dynamically-sharded externally-sorted `WriteToSSTable`, `LookupInSSTable`, and Python bindings (`SSTableReader`, `SSTableBuilder`, `SortingSSTableBuilder`). |
| **`apache-beam-arrayrecord`** | [`packages/arrayrecord`](packages/arrayrecord/) | `array-record` (C++ / Riegeli via PyPI) | Beam `FileSystems`-compatible `ReadFromArrayRecord` / `ReadAllFromArrayRecord` (with optional native `riegeli::GcsReader`) and dynamically-sharded `WriteToArrayRecord`. |

## Repository Layout

```text
beam-native-io/
├── packages/
│   ├── sstable/              # Self-contained PEP 517 package (`apache-beam-sstable`)
│   │   ├── pyproject.toml
│   │   ├── CMakeLists.txt
│   │   ├── wheel_build.env   # Build/verify contract for shared scripts
│   │   ├── csrc/             # Native bindings + vendored C++ sources
│   │   ├── src/              # Python package & unit/Beam tests
│   │   └── scripts/          # Package-local vendoring, patches, benchmarks
│   └── arrayrecord/          # Self-contained PEP 517 package (`apache-beam-arrayrecord`)
│       ├── pyproject.toml
│       ├── wheel_build.env
│       ├── src/
│       └── scripts/
├── scripts/                  # Shared wheel-build, verification, and release scripts
│   ├── pkg_metadata.py
│   ├── build_linux_wheel.sh
│   └── build_release_wheels.sh
├── CONTRIBUTING.md           # Package self-containment rules & contribution guide
├── LICENSE
└── NOTICE
```

## Quick Start (Local Development)

Create a single shared virtual environment at the repository root and install any package(s) editably with their `[test]` extra:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip

# Install one or more packages with test dependencies
pip install -e "./packages/sstable[test]"

# Run a package's unit and Beam test suite
pytest packages/sstable
```

See each package's README (e.g., [`packages/sstable/README.md`](packages/sstable/README.md)) for system C++/native build prerequisites and Dataflow load-testing instructions.

## Building Wheels for Cloud Dataflow & Releases

Build and verify a `manylinux_2_34_x86_64` wheel inside an official `apache/beam_python<ver>_sdk` container:

```bash
./scripts/build_linux_wheel.sh --package sstable
```

Build the full release matrix (`macOS arm64` + `Linux x86_64` for Python 3.11–3.14) and optionally tag & publish to GitHub Releases:

```bash
./scripts/build_release_wheels.sh --package sstable
./scripts/build_release_wheels.sh --package sstable --publish
```

Built wheels are written to `wheelhouse/` and can be passed directly to Cloud Dataflow via `--extra_package`.

## Contributing

Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) before adding a new I/O package or modifying shared build scripts.
