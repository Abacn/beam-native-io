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
# Build a linux/x86_64 wheel for a package under packages/<pkg>/ using Podman
# and verify wheel installation and tests inside an official Apache Beam SDK
# container image.
#
# Usage:
#   ./scripts/build_linux_wheel.sh --package <pkg> [--python-tag 3.11] [--beam-version 2.77.0] [--beam-sdk-image <image>] [--skip-build]

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-${REPO_ROOT}/.venv/bin/python}"
if [[ ! -x "${PYTHON_BIN}" ]]; then
  PYTHON_BIN="python3"
fi

PACKAGE="${PACKAGE:-}"
PYTHON_TAG="${PYTHON_TAG:-3.11}"
BEAM_VERSION="${BEAM_VERSION:-2.77.0}"
BEAM_SDK_IMAGE="${BEAM_SDK_IMAGE:-}"
SKIP_BUILD="${SKIP_BUILD:-0}"
CONTAINER_ENGINE="${CONTAINER_ENGINE:-/opt/homebrew/bin/podman}"

usage() {
  local available
  available="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --list | tr '\n' ' ')"
  cat <<EOF
Usage: $0 --package <pkg> [--python-tag <ver>] [--beam-version <ver>] [--beam-sdk-image <img_uri>] [--skip-build]

Available packages: ${available}
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --package|-p)
      PACKAGE="$2"
      shift 2
      ;;
    --python-tag)
      PYTHON_TAG="$2"
      shift 2
      ;;
    --beam-version)
      BEAM_VERSION="$2"
      shift 2
      ;;
    --beam-sdk-image)
      BEAM_SDK_IMAGE="$2"
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
    *)
      if [[ -z "${PACKAGE}" ]]; then
        PACKAGE="$1"
        shift
      else
        echo "Unexpected positional argument: $1" >&2
        usage >&2
        exit 1
      fi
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
WHEEL_VERSION="$("${PYTHON_BIN}" "${REPO_ROOT}/scripts/pkg_metadata.py" --package "${PACKAGE}" --field wheel_version)"

WHEEL_BUILD_ENV="${PKG_DIR}/wheel_build.env"
if [[ ! -f "${WHEEL_BUILD_ENV}" ]]; then
  echo "Error: missing build config ${WHEEL_BUILD_ENV}" >&2
  exit 1
fi

PY_ABI="cp${PYTHON_TAG//./}"
BUILD_IMAGE="docker.io/library/python:${PYTHON_TAG}-bookworm"
if [[ -z "${BEAM_SDK_IMAGE}" ]]; then
  BEAM_SDK_IMAGE="docker.io/apache/beam_python${PYTHON_TAG}_sdk:${BEAM_VERSION}"
fi

mkdir -p "${REPO_ROOT}/wheelhouse"

if [[ "${SKIP_BUILD}" != "1" ]]; then
  echo "1. Building linux/x86_64 wheel for ${DIST_NAME} (packages/${PACKAGE}) using ${BUILD_IMAGE} via ${CONTAINER_ENGINE}..."

  "${CONTAINER_ENGINE}" run --rm \
    --platform linux/amd64 \
    -e PACKAGE="${PACKAGE}" \
    -e WHEEL_PREFIX="${WHEEL_PREFIX}" \
    -e WHEEL_VERSION="${WHEEL_VERSION}" \
    -e PY_ABI="${PY_ABI}" \
    -v "${REPO_ROOT}:/workspace" \
    -w /workspace \
    "${BUILD_IMAGE}" \
    bash -c '
      set -euo pipefail
      export DEBIAN_FRONTEND=noninteractive
      export CMAKE_BUILD_PARALLEL_LEVEL=2

      LINUX_APT_PACKAGES=()
      BUILD_REQUIRES=()
      LINUX_BUILD_ARGS=()
      USE_CMAKE_BUILD_DIR=0
      IS_PURE_PYTHON=0
      source "/workspace/packages/${PACKAGE}/wheel_build.env"

      if [[ ${#LINUX_APT_PACKAGES[@]} -gt 0 ]]; then
        apt-get update -qq
        apt-get install -y -qq --no-install-recommends "${LINUX_APT_PACKAGES[@]}"
      fi

      PIP_TOOLS=(pip build)
      if [[ "${IS_PURE_PYTHON}" != "1" ]]; then
        PIP_TOOLS+=(auditwheel patchelf)
      fi
      if [[ ${#BUILD_REQUIRES[@]} -gt 0 ]]; then
        PIP_TOOLS+=("${BUILD_REQUIRES[@]}")
      fi
      python -m pip install --quiet --upgrade "${PIP_TOOLS[@]}"

      rm -rf /tmp/dist /tmp/wheelhouse
      BUILD_DIR="/workspace/build/${PACKAGE}/linux_x86_64_${PY_ABI}"
      mkdir -p /tmp/dist /tmp/wheelhouse "${BUILD_DIR}"

      BUILD_CMD=(python -m build --wheel --no-isolation --outdir /tmp/dist)
      if [[ "${USE_CMAKE_BUILD_DIR}" == "1" ]]; then
        BUILD_CMD+=("-Cbuild-dir=${BUILD_DIR}")
      fi
      if [[ ${#LINUX_BUILD_ARGS[@]} -gt 0 ]]; then
        BUILD_CMD+=("${LINUX_BUILD_ARGS[@]}")
      fi
      BUILD_CMD+=("/workspace/packages/${PACKAGE}")

      "${BUILD_CMD[@]}"

      if [[ "${IS_PURE_PYTHON}" == "1" ]]; then
        cp /tmp/dist/*.whl /tmp/wheelhouse/
        rm -f /workspace/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-py3-none-any.whl
      else
        auditwheel repair /tmp/dist/*.whl -w /tmp/wheelhouse
        rm -f /workspace/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-"${PY_ABI}"-"${PY_ABI}"-*linux*.whl
      fi
      cp /tmp/wheelhouse/*.whl /workspace/wheelhouse/
      ls -lh /workspace/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-*.whl
    '
fi

echo "2. Verifying ${DIST_NAME} wheel installation and tests inside ${BEAM_SDK_IMAGE}..."

"${CONTAINER_ENGINE}" run --rm \
  --platform linux/amd64 \
  -e PACKAGE="${PACKAGE}" \
  -e WHEEL_PREFIX="${WHEEL_PREFIX}" \
  -e WHEEL_VERSION="${WHEEL_VERSION}" \
  -e PY_ABI="${PY_ABI}" \
  -v "${REPO_ROOT}:/workspace" \
  -w /tmp \
  --entrypoint /bin/bash \
  "${BEAM_SDK_IMAGE}" \
  -c '
    set -euo pipefail
    IS_PURE_PYTHON=0
    VERIFY_PIP_DEPS=()
    VERIFY_TEST_FILES=()
    source "/workspace/packages/${PACKAGE}/wheel_build.env"

    if [[ ${#VERIFY_PIP_DEPS[@]} -gt 0 ]]; then
      pip install --quiet "${VERIFY_PIP_DEPS[@]}"
    fi

    if [[ "${IS_PURE_PYTHON}" == "1" ]]; then
      WHL_GLOB=(/workspace/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-py3-none-any.whl)
    else
      WHL_GLOB=(/workspace/wheelhouse/"${WHEEL_PREFIX}"-"${WHEEL_VERSION}"-"${PY_ABI}"-"${PY_ABI}"-*manylinux*_x86_64.whl)
    fi
    pip install --no-deps "${WHL_GLOB[@]}"

    # Note: pyarrow on x86_64 crashes on dlopen under QEMU user-mode emulation on Apple Silicon.
    if [[ "$(uname -r | grep -c aarch64)" -gt 0 ]]; then
      pip uninstall -y -q pyarrow || true
    fi

    for test_rel in "${VERIFY_TEST_FILES[@]}"; do
      echo "--- Running ${test_rel} ---"
      python -X faulthandler "/workspace/packages/${PACKAGE}/${test_rel}" -v
    done
  '
