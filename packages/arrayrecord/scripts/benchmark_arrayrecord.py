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

"""Local throughput and latency benchmarks for apache-beam-arrayrecord."""

from __future__ import annotations

from pathlib import Path
import random
import tempfile
import time

from apache_beam_arrayrecord.arrayrecord import (
    ArrayRecordWriter,
    open_array_record_reader,
    read_range,
)


def run_benchmark(num_records: int = 200_000, record_size: int = 128) -> None:
  print(f"Preparing {num_records:,} records (record_size={record_size} bytes)...")
  records = [
      (f"rec_{i:010d}_" + "x" * record_size)[:record_size].encode()
      for i in range(num_records)
  ]
  total_raw_mb = sum(len(r) for r in records) / (1024 * 1024)

  rng = random.Random(42)
  random_indices = [rng.randrange(num_records) for _ in range(10_000)]

  configs = [
      "group_size:1,zstd:3",
      "group_size:64,zstd:3",
      "group_size:64,snappy",
      "group_size:64,uncompressed",
  ]

  with tempfile.TemporaryDirectory() as tmp_dir:
    tmp_path = Path(tmp_dir)
    for idx, opts in enumerate(configs):
      ar_file = tmp_path / f"bench_{idx}.arrayrecord"

      t0 = time.perf_counter()
      with ArrayRecordWriter(str(ar_file), opts) as writer:
        for r in records:
          writer.write(r)
      t_write = time.perf_counter() - t0
      file_mb = ar_file.stat().st_size / (1024 * 1024)

      t0 = time.perf_counter()
      count = 0
      with open_array_record_reader(
          str(ar_file), "readahead_buffer_size:16M"
      ) as reader:
        for start in range(0, num_records, 16384):
          count += len(read_range(reader, start, min(start + 16384, num_records)))
      t_scan = time.perf_counter() - t0
      assert count == num_records

      t0 = time.perf_counter()
      with open_array_record_reader(
          str(ar_file), "readahead_buffer_size:0,max_parallelism:0"
      ) as reader:
        for start in range(0, len(random_indices), 1000):
          res = reader.read(random_indices[start : start + 1000])
          assert len(res) == 1000
      t_lookup = time.perf_counter() - t0

      print(
          f"[{opts}] size={file_mb:.2f} MiB | "
          f"write={num_records / t_write:,.0f} rec/s ({total_raw_mb / t_write:.1f} MiB/s) | "
          f"scan={num_records / t_scan:,.0f} rec/s ({total_raw_mb / t_scan:.1f} MiB/s) | "
          f"lookup10k={len(random_indices) / t_lookup:,.0f} rec/s ({t_lookup * 1e6 / len(random_indices):.1f} us/rec)"
      )


if __name__ == "__main__":
  run_benchmark()
