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

"""Unit tests for apache_beam_arrayrecord.arrayrecord."""

from __future__ import annotations

import os
import tempfile
import unittest
from unittest import mock

from apache_beam_arrayrecord.arrayrecord import (
    ArrayRecordWriter,
    is_gcs_path,
    is_local_path,
    open_array_record_reader,
    read_range,
    resolve_use_native_gcs_read,
)


class ArrayRecordBridgeTest(unittest.TestCase):

  def setUp(self) -> None:
    self._tmpdir = tempfile.TemporaryDirectory()
    self.tmp_path = self._tmpdir.name

  def tearDown(self) -> None:
    self._tmpdir.cleanup()

  def test_use_native_gcs_read_resolution(self) -> None:
    self.assertTrue(is_local_path("/tmp/foo.arrayrecord"))
    self.assertFalse(is_local_path("gs://bucket/foo.arrayrecord"))
    self.assertTrue(is_gcs_path("gs://bucket/foo.arrayrecord"))
    self.assertFalse(is_gcs_path("s3://bucket/foo.arrayrecord"))

    # Default None: False for local and non-GCS schemes.
    self.assertFalse(resolve_use_native_gcs_read("/tmp/a.ar", None))
    self.assertFalse(resolve_use_native_gcs_read("s3://bucket/a.ar", None))
    self.assertFalse(resolve_use_native_gcs_read("hdfs://cluster/a.ar", None))

    # Default None on gs:// follows GCS installation.
    with mock.patch(
        "apache_beam_arrayrecord.arrayrecord.is_gcs_installed",
        return_value=True,
    ):
      self.assertTrue(resolve_use_native_gcs_read("gs://bucket/a.ar", None))
      self.assertTrue(resolve_use_native_gcs_read("gs://bucket/a.ar", True))
      self.assertFalse(resolve_use_native_gcs_read("gs://bucket/a.ar", False))

    with mock.patch(
        "apache_beam_arrayrecord.arrayrecord.is_gcs_installed",
        return_value=False,
    ):
      self.assertFalse(resolve_use_native_gcs_read("gs://bucket/a.ar", None))
      with self.assertRaises(RuntimeError):
        resolve_use_native_gcs_read("gs://bucket/a.ar", True)

    # Explicit True on non-GCS paths must raise ValueError.
    for non_gcs in ("/tmp/a.ar", "s3://bucket/a.ar", "custom://host/a.ar"):
      with self.assertRaises(ValueError):
        resolve_use_native_gcs_read(non_gcs, True)

  def test_writer_and_reader_roundtrip_codecs(self) -> None:
    records = [f"record-{i:05d}-{'x' * (i % 73)}".encode() for i in range(250)]
    for idx, options in enumerate([
        "group_size:1,zstd:3",
        "group_size:16,zstd:1",
        "group_size:8,brotli:4",
        "group_size:32,snappy",
        "group_size:7,uncompressed",
        "group_size:16,zstd:3,transpose:true",
    ]):
      with self.subTest(options=options):
        path = os.path.join(self.tmp_path, f"test_{idx}.arrayrecord")
        with ArrayRecordWriter(path, options) as writer:
          for rec in records:
            writer.write(rec)
          self.assertEqual(writer.bytes_written, sum(len(r) for r in records))

        with open_array_record_reader(path) as reader:
          self.assertEqual(reader.num_records(), len(records))
          self.assertEqual(reader.read_all(), records)
          self.assertEqual(read_range(reader, 10, 45), records[10:45])
          self.assertEqual(read_range(reader, 5, 5), [])

  def test_empty_file_and_large_record(self) -> None:
    empty_path = os.path.join(self.tmp_path, "empty.arrayrecord")
    with ArrayRecordWriter(empty_path):
      pass
    with open_array_record_reader(empty_path) as reader:
      self.assertEqual(reader.num_records(), 0)
      self.assertEqual(read_range(reader, 0, 0), [])

    large_path = os.path.join(self.tmp_path, "large.arrayrecord")
    payload = os.urandom(3 * 1024 * 1024)
    with ArrayRecordWriter(large_path, "group_size:1,snappy") as writer:
      writer.write(memoryview(payload))
      writer.write(bytearray(b"tail"))
    with open_array_record_reader(large_path) as reader:
      self.assertEqual(reader.num_records(), 2)
      self.assertEqual(read_range(reader, 0, 2), [payload, b"tail"])

  def test_int32_fallback_and_type_validation(self) -> None:
    path = os.path.join(self.tmp_path, "fallback.arrayrecord")
    records = [b"a", b"b", b"c", b"d"]
    with ArrayRecordWriter(path) as writer:
      with self.assertRaises(TypeError):
        writer.write("not-bytes")  # type: ignore[arg-type]
      for rec in records:
        writer.write(rec)

    with open_array_record_reader(path) as reader:
      with mock.patch("apache_beam_arrayrecord.arrayrecord._INT32_MAX", 2):
        self.assertEqual(read_range(reader, 1, 4), records[1:4])

  def test_remote_write_abandon_cleans_temp_file(self) -> None:
    staging_dir = os.path.join(self.tmp_path, "staging")
    with mock.patch(
        "apache_beam_arrayrecord.arrayrecord._upload_to_beam_fs"
    ) as upload_mock:
      with self.assertRaises(RuntimeError):
        with ArrayRecordWriter(
            "gs://fake-bucket/out.arrayrecord", temp_dir=staging_dir
        ) as writer:
          writer.write(b"partial")
          raise RuntimeError("boom")
      upload_mock.assert_not_called()
    self.assertEqual(os.listdir(staging_dir), [])

  def test_coimport_with_sstable(self) -> None:
    try:
      import apache_beam_sstable
    except ImportError:
      self.skipTest("apache_beam_sstable is not installed in this environment")

    path = os.path.join(self.tmp_path, "coimport.arrayrecord")
    with ArrayRecordWriter(path) as writer:
      writer.write(b"hello")
    with open_array_record_reader(path) as reader:
      self.assertEqual(read_range(reader, 0, 1), [b"hello"])
    self.assertTrue(hasattr(apache_beam_sstable, "SSTableReader"))


if __name__ == "__main__":
  unittest.main()
