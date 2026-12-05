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

"""Unit and Beam pipeline tests for apache_beam_arrayrecord.arrayrecordio."""

from __future__ import annotations

import glob
import os
import shutil
import tempfile
import unittest

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.io.filesystem import (
    CompressionTypes,
    FileMetadata,
    FileSystem,
    MatchResult,
)
from apache_beam.io.filesystems import FileSystems
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from apache_beam_arrayrecord.arrayrecord import ArrayRecordWriter
from apache_beam_arrayrecord.arrayrecordio import (
    ReadAllFromArrayRecord,
    ReadFromArrayRecord,
    WriteToArrayRecord,
    _ReadArrayRecordDoFn,
)


class _MockRemoteFileSystem(FileSystem):
  """In-process custom Beam FileSystem (`mockfs://`) backed by a local dir."""

  _root_dir: str = ""
  open_counts: dict[str, int] = {}

  @classmethod
  def configure(cls, root_dir: str) -> None:
    cls._root_dir = root_dir
    cls.open_counts = {}

  @classmethod
  def scheme(cls) -> str:
    return "mockfs"

  def _to_local(self, path: str) -> str:
    if not path.startswith("mockfs://"):
      raise ValueError(f"Expected mockfs:// URI, got {path!r}")
    rel = path[len("mockfs://") :].lstrip("/")
    return os.path.join(self._root_dir, rel)

  def _to_uri(self, local_path: str) -> str:
    rel = os.path.relpath(local_path, self._root_dir)
    return "mockfs://" + rel.replace(os.sep, "/")

  def join(self, basepath: str, *paths: str) -> str:
    result = basepath.rstrip("/")
    for p in paths:
      result = result + "/" + p.lstrip("/")
    return result

  def split(self, path: str) -> tuple[str, str]:
    stripped = path.rstrip("/")
    idx = stripped.rfind("/")
    if idx < len("mockfs://"):
      return (stripped, "")
    return (stripped[:idx], stripped[idx + 1 :])

  def mkdirs(self, path: str) -> None:
    os.makedirs(self._to_local(path), exist_ok=True)

  def has_dirs(self) -> bool:
    return True

  def _list(self, dir_or_prefix: str):
    local = self._to_local(dir_or_prefix)
    if os.path.isdir(local):
      for name in sorted(os.listdir(local)):
        full = os.path.join(local, name)
        if os.path.isfile(full):
          yield FileMetadata(self._to_uri(full), os.path.getsize(full))

  def match(self, patterns: list[str], limits=None) -> list[MatchResult]:
    results = []
    for pattern in patterns:
      local_pat = self._to_local(pattern)
      matched = [
          FileMetadata(self._to_uri(f), os.path.getsize(f))
          for f in sorted(glob.glob(local_pat))
          if os.path.isfile(f)
      ]
      results.append(MatchResult(pattern, matched))
    return results

  def create(
      self,
      path: str,
      mime_type: str = "application/octet-stream",
      compression_type: str = CompressionTypes.AUTO,
  ):
    local = self._to_local(path)
    os.makedirs(os.path.dirname(local), exist_ok=True)
    return open(local, "wb")

  def open(
      self,
      path: str,
      mime_type: str = "application/octet-stream",
      compression_type: str = CompressionTypes.AUTO,
  ):
    self.open_counts[path] = self.open_counts.get(path, 0) + 1
    return open(self._to_local(path), "rb")

  def copy(
      self, source_file_names: list[str], destination_file_names: list[str]
  ) -> None:
    for src, dst in zip(source_file_names, destination_file_names):
      dst_local = self._to_local(dst)
      os.makedirs(os.path.dirname(dst_local), exist_ok=True)
      shutil.copy2(self._to_local(src), dst_local)

  def rename(
      self, source_file_names: list[str], destination_file_names: list[str]
  ) -> None:
    for src, dst in zip(source_file_names, destination_file_names):
      dst_local = self._to_local(dst)
      os.makedirs(os.path.dirname(dst_local), exist_ok=True)
      os.replace(self._to_local(src), dst_local)

  def exists(self, path: str) -> bool:
    return os.path.exists(self._to_local(path))

  def size(self, path: str) -> int:
    return os.path.getsize(self._to_local(path))

  def last_updated(self, path: str) -> float:
    return os.path.getmtime(self._to_local(path))

  def checksum(self, path: str) -> str:
    return str(self.size(path))

  def metadata(self, path: str) -> FileMetadata:
    return FileMetadata(path, self.size(path), self.last_updated(path))

  def delete(self, paths: list[str]) -> None:
    for p in paths:
      local = self._to_local(p)
      if os.path.isdir(local):
        shutil.rmtree(local, ignore_errors=True)
      elif os.path.exists(local):
        os.unlink(local)

  def delete_glob(self, path: str) -> None:
    for local in glob.glob(self._to_local(path)):
      if os.path.isdir(local):
        shutil.rmtree(local, ignore_errors=True)
      elif os.path.exists(local):
        os.unlink(local)


class ArrayRecordIOTest(unittest.TestCase):

  def setUp(self) -> None:
    self._tmpdir = tempfile.TemporaryDirectory()
    self.tmp_path = self._tmpdir.name

  def tearDown(self) -> None:
    self._tmpdir.cleanup()

  def test_write_and_read_roundtrip(self) -> None:
    records = [f"rec-{i:05d}-{'v' * (i % 64)}".encode() for i in range(600)]
    for idx, (options, num_shards) in enumerate([
        ("group_size:1,zstd:3", 0),
        ("group_size:16,snappy", 3),
        ("group_size:8,uncompressed", 0),
    ]):
      with self.subTest(options=options, num_shards=num_shards):
        prefix = os.path.join(self.tmp_path, f"run_{idx}", "data")
        with TestPipeline() as p:
          _ = p | beam.Create(records) | WriteToArrayRecord(
              prefix,
              file_name_suffix=".arrayrecord",
              num_shards=num_shards,
              options=options,
          )

        shards = sorted(glob.glob(prefix + "*.arrayrecord"))
        self.assertGreaterEqual(len(shards), 1)
        if num_shards > 0:
          self.assertEqual(len(shards), num_shards)

        with TestPipeline() as p:
          read_back = p | ReadFromArrayRecord(
              prefix + "*.arrayrecord",
              desired_bundle_size=4096,
              min_bundle_size=1024,
              read_batch_size=64,
          )
          assert_that(read_back, equal_to(records))

  def test_write_rollover_and_empty_handling(self) -> None:
    records = [f"payload-{i:04d}-{'a' * 128}".encode() for i in range(250)]

    prefix_rec = os.path.join(self.tmp_path, "roll_rec", "data")
    with TestPipeline() as p:
      _ = p | beam.Create(records) | WriteToArrayRecord(
          prefix_rec,
          file_name_suffix=".arrayrecord",
          max_records_per_shard=60,
          options="group_size:4,zstd:3",
      )
    self.assertGreaterEqual(len(glob.glob(prefix_rec + "*.arrayrecord")), 5)
    with TestPipeline() as p:
      assert_that(
          p | ReadFromArrayRecord(prefix_rec + "*.arrayrecord"),
          equal_to(records),
      )

    prefix_bytes = os.path.join(self.tmp_path, "roll_bytes", "data")
    with TestPipeline() as p:
      _ = p | beam.Create(records) | WriteToArrayRecord(
          prefix_bytes,
          file_name_suffix=".arrayrecord",
          max_bytes_per_shard=8000,
          options="group_size:4,zstd:3",
      )
    self.assertGreaterEqual(len(glob.glob(prefix_bytes + "*.arrayrecord")), 4)
    with TestPipeline() as p:
      assert_that(
          p | ReadFromArrayRecord(prefix_bytes + "*.arrayrecord"),
          equal_to(records),
      )

    prefix_skip = os.path.join(self.tmp_path, "empty_skip", "data")
    with TestPipeline() as p:
      _ = p | beam.Create([]) | WriteToArrayRecord(
          prefix_skip, file_name_suffix=".arrayrecord", skip_if_empty=True
      )
    self.assertEqual(glob.glob(prefix_skip + "*.arrayrecord"), [])

    prefix_keep = os.path.join(self.tmp_path, "empty_keep", "data")
    with TestPipeline() as p:
      _ = p | beam.Create([]) | WriteToArrayRecord(
          prefix_keep, file_name_suffix=".arrayrecord", skip_if_empty=False
      )
    with TestPipeline() as p:
      assert_that(
          p | ReadFromArrayRecord(prefix_keep + "*.arrayrecord", validate=False),
          equal_to([]),
      )

    missing_pat = os.path.join(self.tmp_path, "missing", "*.arrayrecord")
    with self.assertRaises(Exception):
      with TestPipeline() as p:
        _ = p | ReadFromArrayRecord(missing_pat, validate=True)
    with TestPipeline() as p:
      assert_that(
          p | ReadFromArrayRecord(missing_pat, validate=False), equal_to([])
      )

  def test_custom_coder_and_read_all_with_metadata(self) -> None:
    items = [f"unicode-record-{i}-αβγ" for i in range(120)]
    prefix = os.path.join(self.tmp_path, "coded", "shard")
    with TestPipeline() as p:
      _ = p | beam.Create(items) | WriteToArrayRecord(
          prefix,
          file_name_suffix=".arrayrecord",
          num_shards=2,
          coder=coders.StrUtf8Coder(),
          options="group_size:8,zstd:3",
      )

    shards = sorted(glob.glob(prefix + "*.arrayrecord"))
    self.assertEqual(len(shards), 2)

    with TestPipeline() as p:
      indexed = (
          p
          | beam.Create(shards)
          | ReadAllFromArrayRecord(
              coder=coders.StrUtf8Coder(),
              with_record_index=True,
              with_filename=True,
          )
      )
      assert_that(indexed | beam.Map(lambda kv: kv[1][1]), equal_to(items))

  def test_sdf_initial_and_dynamic_splitting(self) -> None:
    records = [
        f"item-{i:04d}-{'z' * (10 + (i % 50))}".encode() for i in range(137)
    ]
    for group_size in (1, 16):
      with self.subTest(group_size=group_size):
        path = os.path.join(self.tmp_path, f"split_g{group_size}.arrayrecord")
        with ArrayRecordWriter(path, f"group_size:{group_size},zstd:3") as w:
          for rec in records:
            w.write(rec)

        meta = FileMetadata(path, os.path.getsize(path))
        dofn = _ReadArrayRecordDoFn(
            use_native_gcs_read=False,
            desired_bundle_size=1024,
            min_bundle_size=256,
            read_batch_size=13,
            with_record_index=True,
        )
        init_rest = dofn.initial_restriction(meta)
        self.assertEqual(init_rest.start, 0)
        self.assertEqual(init_rest.stop, len(records))

        # 1. Initial splitting covers all records exactly once.
        splits = list(dofn.split(meta, init_rest))
        self.assertGreater(len(splits), 1)
        collected: list[tuple[int, bytes]] = []
        for r in splits:
          self.assertGreater(dofn.restriction_size(meta, r), 0.0)
          tracker = dofn.create_tracker(r)
          collected.extend(dofn.process(meta, tracker))
          tracker.check_done()
        self.assertEqual(collected, list(enumerate(records)))

        # 2. Dynamic try_split mid-consumption at multiple fractions.
        for fraction in (0.5, 0.25, 0.0):
          tracker = dofn.create_tracker(init_rest)
          it = dofn.process(meta, tracker)
          primary = [next(it) for _ in range(13)]
          split_res = tracker.try_split(fraction)
          self.assertIsNotNone(split_res)
          _, residual_range = split_res
          primary.extend(it)
          tracker.check_done()

          res_tracker = dofn.create_tracker(residual_range)
          residual = list(dofn.process(meta, res_tracker))
          res_tracker.check_done()
          self.assertEqual(primary + residual, list(enumerate(records)))

  def test_custom_beam_filesystem_write_and_single_pass_read(self) -> None:
    fs_root = os.path.join(self.tmp_path, "mockfs_root")
    staging_dir = os.path.join(self.tmp_path, "staging")
    os.makedirs(fs_root, exist_ok=True)
    os.makedirs(staging_dir, exist_ok=True)
    _MockRemoteFileSystem.configure(fs_root)

    records = [f"remote-rec-{i:04d}-{'m' * 64}".encode() for i in range(180)]
    prefix = "mockfs://bucket/dataset/data"

    # Explicit use_native_gcs_read=True on non-gs:// must raise ValueError.
    with self.assertRaises(ValueError):
      ReadFromArrayRecord(prefix + "*", use_native_gcs_read=True)

    with TestPipeline() as p:
      _ = p | beam.Create(records) | WriteToArrayRecord(
          prefix,
          file_name_suffix=".arrayrecord",
          max_bytes_per_shard=6000,
          options="group_size:8,zstd:3",
          temp_dir=staging_dir,
      )
    self.assertEqual(os.listdir(staging_dir), [])

    shards = sorted(
        m.path
        for m in FileSystems.match([prefix + "*.arrayrecord"])[0].metadata_list
    )
    self.assertGreaterEqual(len(shards), 2)

    _MockRemoteFileSystem.open_counts.clear()
    with TestPipeline() as p:
      read_back = p | ReadFromArrayRecord(
          prefix + "*.arrayrecord",
          use_native_gcs_read=None,
          temp_dir=staging_dir,
      )
      assert_that(read_back, equal_to(records))

    # Each remote shard is opened via FileSystems.open() exactly once.
    for shard in shards:
      self.assertEqual(_MockRemoteFileSystem.open_counts.get(shard), 1)
    self.assertEqual(os.listdir(staging_dir), [])


if __name__ == "__main__":
  unittest.main()
