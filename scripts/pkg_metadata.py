#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Reads package metadata from packages/<pkg>/pyproject.toml for shared scripts."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

try:
  import tomllib
except ImportError:  # pragma: no cover - Python < 3.11 fallback
  try:
    import tomli as tomllib  # type: ignore[no-redef]
  except ImportError as exc:
    raise SystemExit(
        "Python 3.11+ (or tomli) is required to parse pyproject.toml. "
        "Run with .venv/bin/python."
    ) from exc


def _normalize_wheel_name(dist_name: str) -> str:
  """PEP 427 / PEP 503 wheel distribution name normalization."""
  return re.sub(r"[-_.]+", "_", dist_name).lower()


def _normalize_wheel_version(version: str) -> str:
  """PEP 440 canonical version matching wheel filenames (e.g., 0.2.0.dev -> 0.2.0.dev0)."""
  try:
    from packaging.version import Version  # pylint: disable=import-outside-toplevel

    return str(Version(version))
  except ImportError:
    return re.sub(r"\.dev$", ".dev0", version)


def _list_packages(packages_root: Path) -> list[str]:
  if not packages_root.is_dir():
    return []
  return sorted(
      p.name
      for p in packages_root.iterdir()
      if p.is_dir() and (p / "pyproject.toml").is_file()
  )


def _resolve_package(packages_root: Path, package_arg: str) -> tuple[str, Path]:
  cleaned = package_arg.strip().rstrip("/")
  if cleaned.startswith("packages/"):
    cleaned = cleaned[len("packages/") :]
  pkg_dir = packages_root / cleaned
  pyproject = pkg_dir / "pyproject.toml"
  if not pyproject.is_file():
    available = _list_packages(packages_root)
    avail_str = ", ".join(available) if available else "(none)"
    raise SystemExit(
        f"Package {package_arg!r} not found at {pyproject}. "
        f"Available packages: {avail_str}"
    )
  return cleaned, pkg_dir


def main() -> None:
  repo_root = Path(__file__).resolve().parent.parent
  packages_root = repo_root / "packages"

  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument(
      "--list",
      action="store_true",
      help="List available package directory names under packages/.",
  )
  parser.add_argument(
      "--package",
      help="Package directory name under packages/ (e.g. sstable).",
  )
  parser.add_argument(
      "--field",
      choices=["package", "pkg_dir", "name", "wheel_prefix", "version", "wheel_version"],
      help="Metadata field to print.",
  )
  args = parser.parse_args()

  if args.list:
    for pkg in _list_packages(packages_root):
      print(pkg)
    return

  if not args.package:
    available = _list_packages(packages_root)
    avail_str = ", ".join(available) if available else "(none)"
    parser.error(f"--package is required (available: {avail_str})")

  pkg_key, pkg_dir = _resolve_package(packages_root, args.package)
  with (pkg_dir / "pyproject.toml").open("rb") as f:
    data = tomllib.load(f)

  project = data.get("project", {})
  dist_name = project.get("name")
  version = project.get("version")
  if not dist_name or not version:
    raise SystemExit(
        f"{pkg_dir / 'pyproject.toml'} must define [project].name and [project].version"
    )

  fields = {
      "package": pkg_key,
      "pkg_dir": str(pkg_dir),
      "name": dist_name,
      "wheel_prefix": _normalize_wheel_name(dist_name),
      "version": version,
      "wheel_version": _normalize_wheel_version(version),
  }

  if args.field:
    print(fields[args.field])
  else:
    for k, v in fields.items():
      print(f"{k}={v}")


if __name__ == "__main__":
  try:
    main()
  except KeyboardInterrupt:
    sys.exit(130)
