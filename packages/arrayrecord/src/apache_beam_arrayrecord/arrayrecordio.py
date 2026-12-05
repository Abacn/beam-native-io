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

"""Apache Beam Python SDK IO connector for ArrayRecord files."""

from __future__ import annotations

import os
from typing import Any, Iterator, Optional

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.io import filebasedsink
from apache_beam.io import fileio
from apache_beam.io.filesystem import CompressionTypes, FileMetadata
from apache_beam.io.filesystems import FileSystems
from apache_beam.io.restriction_trackers import (
    OffsetRange,
    OffsetRestrictionTracker,
)
from apache_beam.pvalue import EmptySideInput
from apache_beam.transforms import PTransform
from apache_beam.transforms.core import RestrictionProvider
from apache_beam.transforms.display import DisplayDataItem

from apache_beam_arrayrecord.arrayrecord import (
    ArrayRecordWriter,
    is_gcs_installed,
    is_local_path,
    open_array_record_reader,
    read_range,
    resolve_use_native_gcs_read,
)

DEFAULT_REMOTE_MAX_BYTES_PER_SHARD = 512 * 1024 * 1024  # 512 MiB
DEFAULT_DESIRED_BUNDLE_SIZE = 64 * 1024 * 1024  # 64 MiB
DEFAULT_MIN_BUNDLE_SIZE = 1 * 1024 * 1024  # 1 MiB
DEFAULT_READ_BATCH_SIZE = 4096
_UNSET: Any = object()


class _ReadArrayRecordDoFn(beam.DoFn, RestrictionProvider):
  """Splittable DoFn reading ArrayRecord ``FileMetadata`` entries.

  * Direct paths (local POSIX, or ``gs://`` when ``use_native_gcs_read``
    resolves to ``True``): splits record indices ``OffsetRange(0, num_records)``
    into ``desired_bundle_size`` bundles and reads in C++ parallel batches.
  * Generic Beam ``FileSystems`` paths (``s3://``, ``hdfs://``, custom schemes,
    or ``gs://`` when ``use_native_gcs_read=False``): uses a single whole-file
    restriction ``OffsetRange(0, 1)`` so the file is downloaded through
    ``FileSystems.open()`` exactly once.
  """

  def __init__(
      self,
      *,
      coder: coders.Coder = coders.BytesCoder(),
      options: str = "readahead_buffer_size:16M",
      use_native_gcs_read: Optional[bool] = None,
      splittable: bool = True,
      desired_bundle_size: int = DEFAULT_DESIRED_BUNDLE_SIZE,
      min_bundle_size: int = DEFAULT_MIN_BUNDLE_SIZE,
      read_batch_size: int = DEFAULT_READ_BATCH_SIZE,
      temp_dir: Optional[str] = None,
      with_record_index: bool = False,
      with_filename: bool = False,
  ) -> None:
    self._coder = coder
    self._is_raw_bytes = isinstance(coder, coders.BytesCoder)
    self._options = options
    self._use_native_gcs_read = use_native_gcs_read
    self._splittable = bool(splittable)
    self._desired_bundle_size = max(1, int(desired_bundle_size))
    self._min_bundle_size = max(1, int(min_bundle_size))
    self._read_batch_size = max(1, int(read_batch_size))
    self._temp_dir = temp_dir
    self._with_record_index = bool(with_record_index)
    self._with_filename = bool(with_filename)

  def _is_direct(self, path: str) -> bool:
    return is_local_path(path) or resolve_use_native_gcs_read(
        path, self._use_native_gcs_read
    )

  def initial_restriction(self, element: FileMetadata) -> OffsetRange:
    if not self._is_direct(element.path):
      return OffsetRange(0, 1)
    with open_array_record_reader(
        element.path,
        "readahead_buffer_size:0,max_parallelism:0",
        use_native_gcs_read=self._use_native_gcs_read,
    ) as reader:
      return OffsetRange(0, reader.num_records())

  def create_tracker(self, restriction: OffsetRange) -> OffsetRestrictionTracker:
    return OffsetRestrictionTracker(restriction)

  def split(
      self, element: FileMetadata, restriction: OffsetRange
  ) -> Iterator[OffsetRange]:
    if (
        not self._splittable
        or not self._is_direct(element.path)
        or restriction.size() <= 1
    ):
      yield restriction
      return
    avg_bytes = max(
        1.0, float(max(1, element.size_in_bytes or 1)) / float(restriction.size())
    )
    desired_records = max(1, int(round(self._desired_bundle_size / avg_bytes)))
    min_records = max(1, int(round(self._min_bundle_size / avg_bytes)))
    yield from restriction.split(desired_records, min_records)

  def restriction_size(
      self, element: FileMetadata, restriction: OffsetRange
  ) -> float:
    if restriction.size() <= 0:
      return 0.0
    if not self._is_direct(element.path):
      return float(max(1, element.size_in_bytes or 1))
    return float(restriction.size())

  def _format(self, path: str, idx: int, raw: bytes) -> Any:
    val = raw if self._is_raw_bytes else self._coder.decode(raw)
    if self._with_record_index:
      val = (idx, val)
    if self._with_filename:
      return (path, val)
    return val

  def process(
      self,
      element: FileMetadata,
      restriction_tracker: OffsetRestrictionTracker = beam.DoFn.RestrictionParam(),
  ) -> Iterator[Any]:
    path = element.path
    if not self._is_direct(path):
      if not restriction_tracker.try_claim(0):
        return
      with open_array_record_reader(
          path,
          self._options,
          use_native_gcs_read=False,
          temp_dir=self._temp_dir,
      ) as reader:
        total = reader.num_records()
        for begin in range(0, total, self._read_batch_size):
          end = min(begin + self._read_batch_size, total)
          for idx, raw in enumerate(read_range(reader, begin, end), start=begin):
            yield self._format(path, idx, raw)
      return

    cur = restriction_tracker.current_restriction()
    if cur.start >= cur.stop:
      return

    with open_array_record_reader(
        path, self._options, use_native_gcs_read=self._use_native_gcs_read
    ) as reader:
      pos = cur.start
      while True:
        batch_end = pos
        while (
            batch_end - pos < self._read_batch_size
            and restriction_tracker.try_claim(batch_end)
        ):
          batch_end += 1
        if batch_end == pos:
          break
        for idx, raw in enumerate(read_range(reader, pos, batch_end), start=pos):
          yield self._format(path, idx, raw)
        if batch_end - pos < self._read_batch_size:
          break
        pos = batch_end


class ReadFromArrayRecord(PTransform):
  """A ``PTransform`` for reading ArrayRecord files into a ``PCollection``.

  ``use_native_gcs_read`` is resolved once at construction time:
  * ``None`` (default): ``True`` if ``file_pattern`` is ``gs://`` and GCS is
    installed; otherwise ``False`` (local paths use ``FdReader``, other remote
    schemes use Beam ``FileSystems.open()``).
  * ``True``: requires a ``gs://`` ``file_pattern`` (raises ``ValueError``
    otherwise) and uses native ``riegeli::GcsReader``.
  * ``False``: always reads remote paths through Beam ``FileSystems.open()``.
  """

  def __init__(
      self,
      file_pattern: str,
      *,
      coder: coders.Coder = coders.BytesCoder(),
      options: str = "readahead_buffer_size:16M",
      use_native_gcs_read: Optional[bool] = None,
      splittable: bool = True,
      validate: bool = True,
      desired_bundle_size: int = DEFAULT_DESIRED_BUNDLE_SIZE,
      min_bundle_size: int = DEFAULT_MIN_BUNDLE_SIZE,
      read_batch_size: int = DEFAULT_READ_BATCH_SIZE,
      temp_dir: Optional[str] = None,
      with_record_index: bool = False,
      with_filename: bool = False,
  ) -> None:
    super().__init__()
    resolved_native_gcs = resolve_use_native_gcs_read(
        file_pattern, use_native_gcs_read
    )
    self._file_pattern = file_pattern
    self._validate = bool(validate)
    self._use_native_gcs_read = resolved_native_gcs
    self._options = options
    self._splittable = bool(splittable)
    self._read_dofn = _ReadArrayRecordDoFn(
        coder=coder,
        options=options,
        use_native_gcs_read=resolved_native_gcs,
        splittable=splittable,
        desired_bundle_size=desired_bundle_size,
        min_bundle_size=min_bundle_size,
        read_batch_size=read_batch_size,
        temp_dir=temp_dir,
        with_record_index=with_record_index,
        with_filename=with_filename,
    )

  def display_data(self) -> dict[str, Any]:
    return {
        "file_pattern": DisplayDataItem(
            self._file_pattern, label="File Pattern"
        ),
        "use_native_gcs_read": DisplayDataItem(
            self._use_native_gcs_read, label="Use Native GCS Read"
        ),
        "options": DisplayDataItem(self._options, label="Reader Options"),
        "splittable": DisplayDataItem(self._splittable, label="Splittable"),
    }

  def expand(self, pbegin: beam.pvalue.PBegin) -> beam.PCollection:
    empty_treatment = (
        fileio.EmptyMatchTreatment.DISALLOW
        if self._validate
        else fileio.EmptyMatchTreatment.ALLOW
    )
    return (
        pbegin
        | "MatchFiles"
        >> fileio.MatchFiles(
            self._file_pattern, empty_match_treatment=empty_treatment
        )
        | "ReadArrayRecords" >> beam.ParDo(self._read_dofn)
    )


class ReadAllFromArrayRecord(PTransform):
  """A ``PTransform`` that reads ArrayRecord files from a ``PCollection[str]`` of patterns."""

  def __init__(
      self,
      *,
      coder: coders.Coder = coders.BytesCoder(),
      options: str = "readahead_buffer_size:16M",
      use_native_gcs_read: Optional[bool] = None,
      splittable: bool = True,
      desired_bundle_size: int = DEFAULT_DESIRED_BUNDLE_SIZE,
      min_bundle_size: int = DEFAULT_MIN_BUNDLE_SIZE,
      read_batch_size: int = DEFAULT_READ_BATCH_SIZE,
      temp_dir: Optional[str] = None,
      with_record_index: bool = False,
      with_filename: bool = False,
  ) -> None:
    super().__init__()
    if use_native_gcs_read is True and not is_gcs_installed():
      raise RuntimeError(
          "use_native_gcs_read=True requested, but GCS support "
          "(google-cloud-storage) is not installed."
      )
    self._use_native_gcs_read = use_native_gcs_read
    self._options = options
    self._splittable = bool(splittable)
    self._read_dofn = _ReadArrayRecordDoFn(
        coder=coder,
        options=options,
        use_native_gcs_read=use_native_gcs_read,
        splittable=splittable,
        desired_bundle_size=desired_bundle_size,
        min_bundle_size=min_bundle_size,
        read_batch_size=read_batch_size,
        temp_dir=temp_dir,
        with_record_index=with_record_index,
        with_filename=with_filename,
    )

  def display_data(self) -> dict[str, Any]:
    return {
        "use_native_gcs_read": DisplayDataItem(
            str(self._use_native_gcs_read), label="Use Native GCS Read"
        ),
        "options": DisplayDataItem(self._options, label="Reader Options"),
        "splittable": DisplayDataItem(self._splittable, label="Splittable"),
    }

  def expand(self, pcoll: beam.PCollection[str]) -> beam.PCollection:
    return (
        pcoll
        | "MatchAll"
        >> fileio.MatchAll(
            empty_match_treatment=fileio.EmptyMatchTreatment.ALLOW
        )
        | "ReadArrayRecords" >> beam.ParDo(self._read_dofn)
    )


class _ArrayRecordSinkWriter(filebasedsink.FileBasedSinkWriter):
  """Writer for ``_ArrayRecordSink`` supporting record and byte rollover."""

  def at_capacity(self) -> bool:
    return bool(
        (
            self.sink.max_records_per_shard
            and self.num_records_written >= self.sink.max_records_per_shard
        )
        or (
            self.sink.max_bytes_per_shard
            and self.temp_handle.bytes_written >= self.sink.max_bytes_per_shard
        )
    )


class _ArrayRecordSink(filebasedsink.FileBasedSink):
  """A ``FileBasedSink`` for writing ArrayRecord shards across Beam FileSystems."""

  def __init__(
      self,
      file_path_prefix: str,
      file_name_suffix: str = "",
      num_shards: int = 0,
      shard_name_template: Optional[
          str
      ] = filebasedsink.DEFAULT_SHARD_NAME_TEMPLATE,
      coder: coders.Coder = coders.BytesCoder(),
      options: str = "group_size:1,zstd:3",
      temp_dir: Optional[str] = None,
      max_records_per_shard: Optional[int] = None,
      max_bytes_per_shard: Any = _UNSET,
      skip_if_empty: bool = False,
      triggering_frequency: Optional[int] = None,
  ) -> None:
    if max_bytes_per_shard is _UNSET:
      if (
          num_shards == 0
          and isinstance(file_path_prefix, str)
          and not is_local_path(file_path_prefix)
      ):
        resolved_max_bytes: Optional[int] = DEFAULT_REMOTE_MAX_BYTES_PER_SHARD
      else:
        resolved_max_bytes = None
    else:
      resolved_max_bytes = max_bytes_per_shard

    super().__init__(
        file_path_prefix=file_path_prefix,
        coder=coder,
        file_name_suffix=file_name_suffix,
        num_shards=num_shards,
        shard_name_template=shard_name_template,
        mime_type="application/octet-stream",
        compression_type=CompressionTypes.UNCOMPRESSED,
        max_records_per_shard=max_records_per_shard,
        max_bytes_per_shard=resolved_max_bytes,
        skip_if_empty=skip_if_empty,
        triggering_frequency=triggering_frequency,
    )
    self._is_raw_bytes = isinstance(coder, coders.BytesCoder)
    self._options = options
    self._temp_dir = temp_dir

  def display_data(self) -> dict[str, Any]:
    res = super().display_data()
    res["options"] = DisplayDataItem(self._options, label="Writer Options")
    return res

  def open_writer(self, init_result: Any, uid: str) -> _ArrayRecordSinkWriter:
    if isinstance(init_result, EmptySideInput):
      file_path_prefix = self.file_path_prefix.get()
      init_result = self._create_temp_dir(file_path_prefix)
      FileSystems.mkdirs(init_result)

    file_path_prefix = self.file_path_prefix.get()
    file_name_suffix = self.file_name_suffix.get()
    suffix = "." + os.path.basename(file_path_prefix) + file_name_suffix
    writer_path = FileSystems.join(init_result, uid) + suffix
    return _ArrayRecordSinkWriter(self, writer_path)

  def open(self, temp_path: str) -> ArrayRecordWriter:
    return ArrayRecordWriter(
        temp_path,
        self._options,
        temp_dir=self._temp_dir,
        mime_type=self.mime_type,
    )

  def write_record(self, file_handle: ArrayRecordWriter, value: Any) -> None:
    file_handle.write(value if self._is_raw_bytes else self.coder.encode(value))

  def close(self, file_handle: Optional[ArrayRecordWriter]) -> None:
    if file_handle is not None:
      file_handle.close()


class WriteToArrayRecord(PTransform):
  """A ``PTransform`` for writing records to sharded ArrayRecord files."""

  def __init__(
      self,
      file_path_prefix: str,
      file_name_suffix: str = "",
      num_shards: int = 0,
      shard_name_template: Optional[
          str
      ] = filebasedsink.DEFAULT_SHARD_NAME_TEMPLATE,
      *,
      coder: coders.Coder = coders.BytesCoder(),
      options: str = "group_size:1,zstd:3",
      temp_dir: Optional[str] = None,
      max_records_per_shard: Optional[int] = None,
      max_bytes_per_shard: Any = _UNSET,
      skip_if_empty: bool = False,
      triggering_frequency: Optional[int] = None,
  ) -> None:
    super().__init__()
    self._sink = _ArrayRecordSink(
        file_path_prefix=file_path_prefix,
        file_name_suffix=file_name_suffix,
        num_shards=num_shards,
        shard_name_template=shard_name_template,
        coder=coder,
        options=options,
        temp_dir=temp_dir,
        max_records_per_shard=max_records_per_shard,
        max_bytes_per_shard=max_bytes_per_shard,
        skip_if_empty=skip_if_empty,
        triggering_frequency=triggering_frequency,
    )

  def expand(self, pcoll: beam.PCollection) -> beam.PCollection[str]:
    if (
        not pcoll.is_bounded
        and self._sink.shard_name_template
        == filebasedsink.DEFAULT_SHARD_NAME_TEMPLATE
    ):
      self._sink.shard_name_template = (
          filebasedsink.DEFAULT_WINDOW_SHARD_NAME_TEMPLATE
      )
      self._sink.shard_name_format = self._sink._template_to_format(
          self._sink.shard_name_template
      )
      self._sink.shard_name_glob_format = self._sink._template_to_glob_format(
          self._sink.shard_name_template
      )
    return pcoll | beam.io.Write(self._sink)

  def display_data(self) -> dict[str, Any]:
    return {"sink_dd": self._sink}
