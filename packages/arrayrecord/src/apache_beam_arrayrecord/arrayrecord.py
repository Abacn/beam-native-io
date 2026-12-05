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

"""Thin Beam FileSystems bridge helpers over ``array_record``."""

from __future__ import annotations

import contextlib
import importlib.util
import os
import tempfile
from typing import Iterator, Optional, Union

from array_record.python import array_record_module

_INT32_MAX = (1 << 31) - 1
_STREAM_CHUNK_SIZE = 8 * 1024 * 1024  # 8 MiB


def is_local_path(path: str) -> bool:
  """Returns True if ``path`` refers to the local OS filesystem."""
  return "://" not in path


def is_gcs_path(path: str) -> bool:
  """Returns True if ``path`` uses the ``gs://`` URI scheme."""
  return path.startswith("gs://")


def is_gcs_installed() -> bool:
  """Returns True if GCS support (``google-cloud-storage``) is installed."""
  return importlib.util.find_spec("google.cloud.storage") is not None


def resolve_use_native_gcs_read(
    path: str, use_native_gcs_read: Optional[bool]
) -> bool:
  """Resolves whether ``path`` should use native ``riegeli::GcsReader``.

  * ``None`` (default): ``True`` if ``path`` is ``gs://`` and GCS is installed;
    otherwise ``False``.
  * ``True``: requires ``path`` to be ``gs://`` (raises ``ValueError``
    otherwise) and GCS to be installed (raises ``RuntimeError`` otherwise).
  * ``False``: always ``False`` (routes remote reads through Beam
    ``FileSystems``).
  """
  if use_native_gcs_read is True:
    if not is_gcs_path(path):
      raise ValueError(
          f"use_native_gcs_read=True requires a gs:// path, got {path!r}"
      )
    if not is_gcs_installed():
      raise RuntimeError(
          "use_native_gcs_read=True requested, but GCS support "
          "(google-cloud-storage) is not installed."
      )
    return True
  if use_native_gcs_read is False:
    return False
  return is_gcs_path(path) and is_gcs_installed()


def read_range(
    reader: array_record_module.ArrayRecordReader, begin: int, end: int
) -> list[bytes]:
  """Reads records in ``[begin, end)``, handling ``int32`` overflow above 2^31 - 1."""
  if begin >= end:
    return []
  if end <= _INT32_MAX:
    return reader.read(begin, end)
  return reader.read(list(range(begin, end)))


def _create_temp_file(prefix: str, temp_dir: Optional[str] = None) -> str:
  if temp_dir is not None:
    os.makedirs(temp_dir, exist_ok=True)
  fd, tmp_path = tempfile.mkstemp(
      prefix=prefix, suffix=".arrayrecord", dir=temp_dir
  )
  os.close(fd)
  return tmp_path


def _unlink_quietly(path: Optional[str]) -> None:
  if not path:
    return
  try:
    os.unlink(path)
  except FileNotFoundError:
    pass


def _upload_to_beam_fs(
    local_path: str,
    remote_path: str,
    mime_type: str = "application/octet-stream",
) -> None:
  from apache_beam.io.filesystem import CompressionTypes
  from apache_beam.io.filesystems import FileSystems

  with open(local_path, "rb") as src:
    with FileSystems.create(
        remote_path,
        mime_type=mime_type,
        compression_type=CompressionTypes.UNCOMPRESSED,
    ) as dst:
      while chunk := src.read(_STREAM_CHUNK_SIZE):
        dst.write(chunk)


def _download_from_beam_fs(
    remote_path: str, temp_dir: Optional[str] = None
) -> str:
  from apache_beam.io.filesystem import CompressionTypes
  from apache_beam.io.filesystems import FileSystems

  local_path = _create_temp_file("beam-ar-read-", temp_dir=temp_dir)
  try:
    with FileSystems.open(
        remote_path, compression_type=CompressionTypes.UNCOMPRESSED
    ) as src:
      with open(local_path, "wb") as dst:
        while chunk := src.read(_STREAM_CHUNK_SIZE):
          dst.write(chunk)
  except Exception:
    _unlink_quietly(local_path)
    raise
  return local_path


@contextlib.contextmanager
def open_array_record_reader(
    path: str,
    options: str = "",
    *,
    use_native_gcs_read: Optional[bool] = None,
    temp_dir: Optional[str] = None,
) -> Iterator[array_record_module.ArrayRecordReader]:
  """Opens an ``array_record.ArrayRecordReader`` for local, native GCS, or Beam FileSystems paths."""
  native_gcs = resolve_use_native_gcs_read(path, use_native_gcs_read)
  staging_path: Optional[str] = None
  if is_local_path(path) or native_gcs:
    target = path
  else:
    staging_path = _download_from_beam_fs(path, temp_dir=temp_dir)
    target = staging_path

  reader = None
  try:
    reader = array_record_module.ArrayRecordReader(target, options)
    yield reader
  finally:
    try:
      if reader is not None:
        reader.close()
    finally:
      _unlink_quietly(staging_path)


class ArrayRecordWriter:
  """Context-managed ArrayRecord writer supporting local and Beam FileSystems paths.

  Local destinations write directly via ``array_record``'s ``FdWriter``.
  Remote destinations write to a local temporary file under ``temp_dir``,
  stream-upload in 8 MiB chunks through Beam ``FileSystems.create()`` on
  ``close()``, and unlink the temporary file immediately.
  """

  def __init__(
      self,
      path: str,
      options: str = "group_size:1,zstd:3",
      *,
      temp_dir: Optional[str] = None,
      mime_type: str = "application/octet-stream",
  ) -> None:
    self._dest_path = path
    self._mime_type = mime_type
    self._is_remote = not is_local_path(path)
    self._staging_path: Optional[str] = None
    self._closed = False
    self.bytes_written = 0

    if self._is_remote:
      self._staging_path = _create_temp_file("beam-ar-write-", temp_dir=temp_dir)
      target = self._staging_path
    else:
      parent = os.path.dirname(os.path.abspath(path))
      if parent:
        os.makedirs(parent, exist_ok=True)
      target = path

    try:
      self._writer = array_record_module.ArrayRecordWriter(target, options)
    except Exception:
      _unlink_quietly(self._staging_path)
      self._staging_path = None
      raise

  def write(self, record: Union[bytes, bytearray, memoryview]) -> None:
    if not isinstance(record, bytes):
      if isinstance(record, (bytearray, memoryview)):
        record = bytes(record)
      else:
        raise TypeError(
            f"ArrayRecordWriter expects bytes, got {type(record).__name__}"
        )
    self._writer.write(record)
    self.bytes_written += len(record)

  def close(self) -> None:
    if self._closed:
      return
    self._closed = True
    try:
      self._writer.close()
      if self._is_remote and self._staging_path is not None:
        _upload_to_beam_fs(
            self._staging_path, self._dest_path, mime_type=self._mime_type
        )
    finally:
      _unlink_quietly(self._staging_path)
      self._staging_path = None

  def abandon(self) -> None:
    """Closes the writer and deletes local staging without uploading."""
    if self._closed:
      return
    self._closed = True
    try:
      if self._writer.is_open():
        self._writer.close()
    except Exception:
      pass
    finally:
      _unlink_quietly(self._staging_path)
      self._staging_path = None

  def __enter__(self) -> "ArrayRecordWriter":
    return self

  def __exit__(self, exc_type, exc_val, exc_tb) -> None:
    if exc_type is not None:
      self.abandon()
    else:
      self.close()
