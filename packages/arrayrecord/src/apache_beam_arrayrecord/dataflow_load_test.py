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

"""Cloud Dataflow load test for Apache Beam ArrayRecord IO (~100 GB write + read & count verification)."""

from __future__ import annotations

import argparse
import logging
import time
from typing import Any, Iterator, Optional

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.testing.synthetic_pipeline import SyntheticSource
from apache_beam.testing.util import assert_that, equal_to

from apache_beam_arrayrecord.arrayrecordio import (
    ReadFromArrayRecord,
    WriteToArrayRecord,
)

_LOGGER = logging.getLogger(__name__)


class _VerifyRecordCountDoFn(beam.DoFn):
  """Logs and verifies that the actual record count matches ``expected_count``."""

  def __init__(self, expected_count: int) -> None:
    self._expected_count = expected_count

  def process(self, actual_count: int) -> Iterator[int]:
    _LOGGER.info(
        "ArrayRecord load test read count verification: actual=%d, expected=%d",
        actual_count,
        self._expected_count,
    )
    if actual_count != self._expected_count:
      raise RuntimeError(
          f"ArrayRecord record count mismatch: expected {self._expected_count}, "
          f"got {actual_count}"
      )
    yield actual_count


def _build_synthetic_source_spec(
    num_records: int,
    record_size: int,
    num_initial_bundles: int,
) -> dict[str, Any]:
  spec: dict[str, Any] = {
      "numRecords": num_records,
      "keySizeBytes": 1,
      "valueSizeBytes": record_size,
      "algorithm": "lcg",
  }
  if num_initial_bundles > 0:
    spec["forceNumInitialBundles"] = num_initial_bundles
  return spec


def _parse_tri_bool(value: str) -> Optional[bool]:
  lower = value.strip().lower()
  if lower in ("auto", "none"):
    return None
  if lower in ("true", "1", "yes"):
    return True
  if lower in ("false", "0", "no"):
    return False
  raise argparse.ArgumentTypeError(
      f"Expected auto|true|false, got {value!r}"
  )


def run_load_test(argv: list[str] | None = None) -> None:
  parser = argparse.ArgumentParser(
      description="Run Apache Beam ArrayRecord IO load test (~100 GB write + read verification)."
  )
  parser.add_argument(
      "--output_prefix",
      default="gs://clouddfe-yihu-test/arrayrecord-loadtest/data",
      help="Output ArrayRecord file path prefix (default: %(default)s).",
  )
  parser.add_argument(
      "--num_records",
      type=int,
      default=100_000_000,
      help="Total number of synthetic records to write and read (default: %(default)s, ~100 GB at 1024 B/record).",
  )
  parser.add_argument(
      "--record_size",
      type=int,
      default=1024,
      help="Record payload size in bytes (default: %(default)s).",
  )
  parser.add_argument(
      "--num_source_splits",
      type=int,
      default=0,
      help="Optional forceNumInitialBundles for SyntheticSource; 0 lets the runner split dynamically (default: %(default)s).",
  )
  parser.add_argument(
      "--writer_options",
      default="group_size:16,zstd:3",
      help="ArrayRecord writer options string (default: %(default)s).",
  )
  parser.add_argument(
      "--max_bytes_per_shard",
      type=int,
      default=512 * 1024 * 1024,
      help="Maximum raw record bytes per shard before rollover (default: 512 MiB).",
  )
  parser.add_argument(
      "--use_native_gcs_read",
      type=_parse_tri_bool,
      default=None,
      help="Native riegeli::GcsReader mode: auto (default), true, or false.",
  )
  parser.add_argument(
      "--mode",
      choices=["all", "write", "read"],
      default="all",
      help=(
          "'all' runs WriteToArrayRecord followed by ReadFromArrayRecord; "
          "'write' runs only write; 'read' runs only read (default: %(default)s)."
      ),
  )

  known_args, pipeline_args = parser.parse_known_args(argv)
  total_raw_gb = (
      known_args.num_records * known_args.record_size / (1024**3)
  )
  _LOGGER.info(
      "Starting ArrayRecord load test: mode=%s, num_records=%d (~%.2f GiB raw), "
      "output_prefix=%s.arrayrecord, writer_options=%s, use_native_gcs_read=%s",
      known_args.mode,
      known_args.num_records,
      total_raw_gb,
      known_args.output_prefix,
      known_args.writer_options,
      known_args.use_native_gcs_read,
  )

  pipeline_options = PipelineOptions(pipeline_args)
  pipeline_options.view_as(SetupOptions).save_main_session = True
  synthetic_spec = _build_synthetic_source_spec(
      num_records=known_args.num_records,
      record_size=known_args.record_size,
      num_initial_bundles=known_args.num_source_splits,
  )

  start_time = time.perf_counter()

  if known_args.mode in ("all", "write"):
    with beam.Pipeline(options=pipeline_options) as p:
      _ = (
          p
          | "ReadSyntheticSource"
          >> beam.io.Read(SyntheticSource(synthetic_spec))
          | "ExtractPayload" >> beam.Map(lambda kv: kv[1])
          | "WriteArrayRecords"
          >> WriteToArrayRecord(
              file_path_prefix=known_args.output_prefix,
              file_name_suffix=".arrayrecord",
              options=known_args.writer_options,
              max_bytes_per_shard=known_args.max_bytes_per_shard,
          )
      )

  if known_args.mode in ("all", "read"):
    file_pattern = f"{known_args.output_prefix}-*-of-*.arrayrecord"
    with beam.Pipeline(options=pipeline_options) as p:
      read_count = (
          p
          | "ReadArrayRecords"
          >> ReadFromArrayRecord(
              file_pattern=file_pattern,
              use_native_gcs_read=known_args.use_native_gcs_read,
          )
          | "CountRecords" >> beam.combiners.Count.Globally()
          | "VerifyCount"
          >> beam.ParDo(_VerifyRecordCountDoFn(known_args.num_records))
      )
      assert_that(read_count, equal_to([known_args.num_records]))

  elapsed = time.perf_counter() - start_time
  _LOGGER.info(
      "ArrayRecord load test completed successfully in %.2f seconds.", elapsed
  )


if __name__ == "__main__":
  logging.basicConfig(level=logging.INFO)
  run_load_test()
