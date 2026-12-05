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

# Apache Beam Python ArrayRecord IO (`apache-beam-arrayrecord`)

High-performance Apache Beam Python SDK connector (`ReadFromArrayRecord`, `ReadAllFromArrayRecord`, `WriteToArrayRecord`) and thin Beam `FileSystems` helpers (`ArrayRecordWriter`, `open_array_record_reader`) backed by Google's official [`array-record`](https://pypi.org/project/array-record/) library.

## Features

- **100% Official Wire-Format Compatibility**: Uses PyPI `array-record` (`>=0.8.1`) directly with native `array_record` option strings (e.g., `"group_size:16,zstd:3"`, `"group_size:1,snappy"`, `"transpose:true"`).
- **Beam `FileSystems` Compatible Read Path (`ReadFromArrayRecord`, `ReadAllFromArrayRecord`)**:
  - Works across all Beam `FileSystems` (`gs://`, `s3://`, `abfs://`, `hdfs://`, custom `FileSystem`s, and local POSIX).
  - `use_native_gcs_read: Optional[bool] = None`: resolved once up front in `ReadFromArrayRecord` — automatically enables native `riegeli::GcsReader` sub-file splitting on `gs://` when GCS is installed; set `use_native_gcs_read=False` to force Beam `FileSystems.open()`, or `use_native_gcs_read=True` to require native GCS reads (raising `ValueError` on non-`gs://` paths).
  - Single-stage Splittable DoFn (`_ReadArrayRecordDoFn`) splitting `OffsetRange(0, num_records)` directly on local and native `gs://` files, and using single-pass `FileSystems.open()` staging on generic remote filesystems (zero double-downloads).
- **Resilient, Dynamically-Sharded Write Path (`WriteToArrayRecord`)**:
  - Built on Apache Beam's `FileBasedSink` (`_ArrayRecordSink`) with dynamic sharding (`num_shards=0`) or explicit `num_shards`, default bounded `max_bytes_per_shard` rollover (512 MiB on remote paths), `max_records_per_shard`, two-phase temporary directory staging, and multi-threaded batched `FileSystems.rename()` finalization.
  - Streams remote shards to Beam `FileSystems.create()` in 8 MiB chunks (inheriting Beam `GcsIO` 503 exponential backoff and Dataflow `throttling-msecs` backpressure) and cleans up local staging files immediately.

---

## Local Development & Testing (Virtualenv)

```bash
# 1. From the repository root, create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 2. Install editable package and test dependencies
pip install --upgrade pip
pip install -e "./packages/arrayrecord[test]"

# 3. Run the unit and integration test suites
pytest packages/arrayrecord
```

## Building & Verifying Distributable Wheels

From the repository root, build the pure-Python `py3-none-any` wheel and verify installation and tests inside `apache/beam_python3.11_sdk:2.77.0`:

```bash
./scripts/build_linux_wheel.sh --package arrayrecord
```

## Running the Cloud Dataflow Load Test (`dataflow_load_test.py`)

[`src/apache_beam_arrayrecord/dataflow_load_test.py`](src/apache_beam_arrayrecord/dataflow_load_test.py) runs two separate Beam pipelines:
1. **Write pipeline (`--mode=write` or `--mode=all`)**: Generates synthetic records using Beam's `SyntheticSource(algorithm="lcg")` and writes dynamically sharded ArrayRecord files via `WriteToArrayRecord`.
2. **Read & count verification pipeline (`--mode=read` or `--mode=all`)**: Reads all written ArrayRecord shards via `ReadFromArrayRecord`, counts total records via `Count.Globally()`, and verifies the count matches `--num_records`.

### Local Smoke Test (`DirectRunner`)

```bash
.venv/bin/python -m apache_beam_arrayrecord.dataflow_load_test \
  --runner=DirectRunner \
  --num_records=5000 \
  --output_prefix=/tmp/arrayrecord-smoke/data
```

### Cloud Dataflow ~100 GB Load Test (`DataflowRunner`)

```bash
./scripts/build_linux_wheel.sh --package arrayrecord
WHEEL_PATH=$(ls wheelhouse/apache_beam_arrayrecord-*-py3-none-any.whl | head -n 1)

.venv/bin/python -m apache_beam_arrayrecord.dataflow_load_test \
  --runner=DataflowRunner \
  --project=<GCP_PROJECT> \
  --region=<GCP_REGION> \
  --temp_location=gs://<BUCKET>/temp \
  --staging_location=gs://<BUCKET>/staging \
  --output_prefix=gs://<BUCKET>/arrayrecord-loadtest/data \
  --num_records=100000000 \
  --record_size=1024 \
  --writer_options=group_size:16,zstd:3 \
  --max_bytes_per_shard=536870912 \
  --machine_type=e2-standard-2 \
  --num_workers=2 \
  --max_num_workers=2 \
  --autoscaling_algorithm=NONE \
  --extra_package="${WHEEL_PATH}"
```

Fixed 2-Worker Baseline (`--num_workers=2 --max_num_workers=2 --autoscaling_algorithm=NONE`, 2 × `e2-standard-2` VMs, 4 vCPUs total, 100M × 1,024 B records = 102.4 GB raw / 95.86 GiB across 196 `zstd:3` shards, Apache Beam `2.79.0.dev0`):

| Pipeline Phase | Total Throughput (4 vCPUs) | Throughput per vCPU | Active Stage Time | Notes |
| :--- | :---: | :---: | :---: | :--- |
| **Write (`WriteToArrayRecord`)** | ~85,300 rec/s (~87.3 MB/s) | ~21,300 rec/s (~21.8 MB/s) | 19m 32s | `group_size:16,zstd:3`, 196 shards (`FinalizeWrite`: 4.1s), ~68% mean VM CPU, `5,218 vCPU-s` |
| **Read (`ReadFromArrayRecord`, native GCS)** | ~107,200 rec/s (~109.8 MB/s) | ~26,800 rec/s (~27.4 MB/s) | 15m 33s | `use_native_gcs_read=auto` (`riegeli::GcsReader`), verified 100M records, ~38% mean VM CPU, `4,310 vCPU-s` |
| **Read (`ReadFromArrayRecord`, Beam `FileSystems`)** | ~117,900 rec/s (~120.7 MB/s) | ~29,500 rec/s (~30.2 MB/s) | 14m 08s | `use_native_gcs_read=false` (Beam `GcsIO` → `/tmp` `FdReader`), verified 100M records, ~55% mean VM CPU, `3,876 vCPU-s` |
