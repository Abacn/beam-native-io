#!/usr/bin/env bash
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
# Build release wheels for a package under packages/<pkg>/ (macOS arm64 using
# current .venv, Linux x86_64 for Python 3.11..3.14 via build_linux_wheel.sh)
# and optionally tag & publish to GitHub Releases.
#
# Usage:
#   ./scripts/build_release_wheels.sh --package <pkg> [--macos-only | --linux-only | --publish-only] [--publish] [--tag <pkg>/vX.Y.Z]

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_BIN="${REPO_ROOT}/.venv/bin"
PYTHON_BIN="${PYTHON_BIN:-${VENV_BIN}/python}"
if [[ ! -x "${PYTHON_BIN}" ]]; then
  PYTHON_BIN="python3"
fi
DELOCATE_BIN="${DELOCATE_BIN:-${VENV_BIN}/delocate-wheel}"

LINUX_PYTHON_VERSIONS=(3.11 3.12 3.13 3.14)
PACKAGE="${PACKAGE:-}"
TAG="${TAG:-}"
GITHUB_REMOTE="${GITHUB_REMOTE:-upstream-gh}"
GITHUB_REPO="${GITHUB_REPO:-Abacn/beam-native-io}"

BUILD_MACOS=1
BUILD_LINUX=1
PUBLISH=0

usage() {
  local available
  available="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --list | tr '\n' ' ')"
  cat <<EOF
Usage: $0 --package <pkg> [--macos-only | --linux-only | --publish-only] [--publish] [--tag <tag>]

Available packages: ${available}
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --package|-p)
      PACKAGE="$2"
      shift 2
      ;;
    --macos-only)
      BUILD_MACOS=1
      BUILD_LINUX=0
      shift
      ;;
    --linux-only)
      BUILD_MACOS=0
      BUILD_LINUX=1
      shift
      ;;
    --publish-only)
      BUILD_MACOS=0
      BUILD_LINUX=0
      PUBLISH=1
      shift
      ;;
    --publish)
      PUBLISH=1
      shift
      ;;
    --tag)
      TAG="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "${PACKAGE}" ]]; then
  echo "Error: --package is required." >&2
  usage >&2
  exit 1
fi

PACKAGE="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field package)"
PKG_DIR="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field pkg_dir)"
DIST_NAME="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field name)"
WHEEL_PREFIX="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field wheel_prefix)"
VERSION="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field version)"
WHEEL_VERSION="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field wheel_version)"

if [[ -z "${TAG}" ]]; then
  TAG="${PACKAGE}/v${VERSION}"
fi

WHEEL_BUILD_ENV="${PKG_DIR}/wheel_build.env"
if [[ ! -f "${WHEEL_BUILD_ENV}" ]]; then
  echo "Error: missing build config ${WHEEL_BUILD_ENV}" >&2
  exit 1
fi

BUILD_REQUIRES=()
MACOS_BUILD_ARGS=()
VERIFY_TEST_FILES=()
USE_CMAKE_BUILD_DIR=0
IS_PURE_PYTHON=0
# shellcheck source=/dev/null
source "${WHEEL_BUILD_ENV}"

mkdir -p "${REPO_ROOT}/wheelhouse"

# ---------------------------------------------------------------------------
# 1. Build & verify macOS arm64 wheel using current .venv
# ---------------------------------------------------------------------------
if [[ "${BUILD_MACOS}" == "1" ]]; then
  echo "=================================================================="
  echo "Building macOS arm64 wheel for ${DIST_NAME} (${VERSION}) using ${VENV_BIN}/python"
  echo "=================================================================="

  if [[ "${IS_PURE_PYTHON}" != "1" && ! -x "${DELOCATE_BIN}" ]]; then
    PIP_INSTALL_ARGS=(delocate build)
    if [[ ${#BUILD_REQUIRES[@]} -gt 0 ]]; then
      PIP_INSTALL_ARGS+=("${BUILD_REQUIRES[@]}")
    fi
    "${VENV_BIN}/pip" install --quiet "${PIP_INSTALL_ARGS[@]}"
  fi

  MACOS_BUILD_DIR="${REPO_ROOT}/build/${PACKAGE}/macos_arm64"
  MACOS_DIST_DIR="${REPO_ROOT}/build/${PACKAGE}/dist_macos_arm64"
  rm -rf "${MACOS_BUILD_DIR}" "${MACOS_DIST_DIR}"
  mkdir -p "${MACOS_BUILD_DIR}" "${MACOS_DIST_DIR}"

  BUILD_CMD=("${VENV_BIN}/python" -m build --wheel --no-isolation --outdir "${MACOS_DIST_DIR}")
  if [[ "${USE_CMAKE_BUILD_DIR}" == "1" ]]; then
    BUILD_CMD+=("-Cbuild-dir=${MACOS_BUILD_DIR}")
  fi
  if [[ ${#MACOS_BUILD_ARGS[@]} -gt 0 ]]; then
    BUILD_CMD+=("${MACOS_BUILD_ARGS[@]}")
  fi
  BUILD_CMD+=("${PKG_DIR}")

  "${BUILD_CMD[@]}"

  if [[ "${IS_PURE_PYTHON}" == "1" ]]; then
    rm -f "${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-py3-none-any.whl
    cp "${MACOS_DIST_DIR}"/*.whl "${REPO_ROOT}/wheelhouse/"
    MACOS_WHL="$(ls "${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-py3-none-any.whl | head -n 1)"
  else
    rm -f "${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-*macosx*arm64.whl
    "${DELOCATE_BIN}" -w "${REPO_ROOT}/wheelhouse" -v "${MACOS_DIST_DIR}"/*.whl
    MACOS_WHL="$(ls "${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-*macosx*arm64.whl | head -n 1)"
  fi

  echo "--- [macOS arm64] Verifying ${MACOS_WHL} ---"
  "${VENV_BIN}/pip" install --quiet --force-reinstall --no-deps "${MACOS_WHL}"
  for test_rel in "${VERIFY_TEST_FILES[@]}"; do
    "${VENV_BIN}/python" -X faulthandler "${PKG_DIR}/${test_rel}" -v
  done
fi

# ---------------------------------------------------------------------------
# 2. Build & verify Linux x86_64 wheels (Python 3.11 - 3.14)
# ---------------------------------------------------------------------------
if [[ "${BUILD_LINUX}" == "1" ]]; then
  echo "=================================================================="
  echo "Building Linux x86_64 wheels for ${DIST_NAME} (Python: ${LINUX_PYTHON_VERSIONS[*]})"
  echo "=================================================================="

  for py_ver in "${LINUX_PYTHON_VERSIONS[@]}"; do
    echo "--- [Linux x86_64] Running build_linux_wheel.sh --package ${PACKAGE} --python-tag ${py_ver} ---"
    bash "${REPO_ROOT}/scripts/build_linux_wheel.sh" \
      --package "${PACKAGE}" \
      --python-tag "${py_ver}"
  done
fi

echo "=================================================================="
echo "Built wheels for ${DIST_NAME} (${WHEEL_VERSION}) in ${REPO_ROOT}/wheelhouse:"
ls -lh "${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-*.whl
echo "=================================================================="

# ---------------------------------------------------------------------------
# 3. Tag & publish to GitHub Releases
# ---------------------------------------------------------------------------
if [[ "${PUBLISH}" == "1" ]]; then
  echo "=================================================================="
  echo "Tagging ${TAG} and publishing to GitHub Releases (${GITHUB_REPO})"
  echo "=================================================================="

  if [[ -z "${GH_TOKEN:-}" && -z "${GITHUB_TOKEN:-}" ]]; then
    if ! gh auth status >/dev/null 2>&1; then
      CRED_TOKEN="$(printf "protocol=https\nhost=github.com\n\n" | git credential fill | sed -n 's/^password=//p')"
      if [[ -n "${CRED_TOKEN}" ]]; then
        export GH_TOKEN="${CRED_TOKEN}"
      fi
    fi
  fi

  if ! git rev-parse "${TAG}" >/dev/null 2>&1; then
    git tag -a "${TAG}" -m "Release ${DIST_NAME} ${TAG}"
  fi

  git push "${GITHUB_REMOTE}" HEAD
  git push "${GITHUB_REMOTE}" "${TAG}"

  WHEELS=("${REPO_ROOT}"/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-*.whl)

  if gh release view "${TAG}" --repo "${GITHUB_REPO}" >/dev/null 2>&1; then
    echo "Release ${TAG} already exists; uploading wheel assets..."
    gh release upload "${TAG}" "${WHEELS[@]}" --clobber --repo "${GITHUB_REPO}"
  else
    gh release create "${TAG}" "${WHEELS[@]}" \
      --repo "${GITHUB_REPO}" \
      --title "${DIST_NAME} ${TAG}" \
      --generate-notes
  fi

  echo "Published GitHub Release:"
  gh release view "${TAG}" --repo "${GITHUB_REPO}" --json url,assets
fi
