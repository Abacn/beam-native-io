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

"""Analyzes Cloud Dataflow job autoscaling, vCPU efficiency, and phased throughput."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import re
import warnings
from typing import Any

warnings.filterwarnings("ignore", category=FutureWarning)

from google.cloud import dataflow_v1beta3
from google.cloud import monitoring_v3


def _fmt_ts(dt: datetime | None) -> str:
  if dt is None:
    return "N/A"
  return dt.astimezone(timezone.utc).strftime("%H:%M:%S")


def _to_utc_dt(ts: Any) -> datetime | None:
  if ts is None:
    return None
  if isinstance(ts, datetime):
    return ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
  return ts.ToDatetime().replace(tzinfo=timezone.utc)


def _discover_dataflow_metrics(
    mon_client: monitoring_v3.MetricServiceClient,
    project: str,
) -> dict[str, tuple[str, list[str]]]:
  """Returns {metric_type: (metric_kind, [label_keys])} for dataflow job metrics."""
  found: dict[str, tuple[str, list[str]]] = {}
  try:
    for desc in mon_client.list_metric_descriptors(
        request={
            "name": f"projects/{project}",
            "filter": 'metric.type = starts_with("dataflow.googleapis.com/job/")',
        }
    ):
      kind_name = (
          desc.metric_kind.name
          if hasattr(desc.metric_kind, "name")
          else str(desc.metric_kind)
      )
      found[desc.type] = (
          kind_name,
          [l.key for l in desc.labels],
      )
  except Exception as exc:
    print(f"  [Monitoring descriptor lookup warning: {exc}]")
  return found


def _fetch_worker_cpu_series(
    mon_client: monitoring_v3.MetricServiceClient,
    project: str,
    job_id: str,
    start_dt: datetime,
    end_dt: datetime,
) -> list[tuple[datetime, int, float]]:
  """Returns [(ts_utc, num_reporting_vms, mean_cpu_util_pct)] across job worker VMs."""
  interval = monitoring_v3.TimeInterval(
      start_time=start_dt - timedelta(minutes=1),
      end_time=end_dt + timedelta(minutes=3),
  )
  flt = (
      'metric.type = "compute.googleapis.com/instance/cpu/utilization" '
      f'AND metadata.user_labels.dataflow_job_id = "{job_id}"'
  )
  by_min: dict[datetime, list[float]] = {}
  try:
    for ts in mon_client.list_time_series(
        request={
            "name": f"projects/{project}",
            "filter": flt,
            "interval": interval,
            "aggregation": {
                "alignment_period": {"seconds": 60},
                "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_MEAN,
            },
            "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
        }
    ):
      for p in ts.points:
        t = _to_utc_dt(p.interval.end_time)
        if t is None:
          continue
        bucket = t.replace(second=0, microsecond=0)
        by_min.setdefault(bucket, []).append(p.value.double_value * 100.0)
  except Exception as exc:
    print(f"  [CPU monitoring warning: {exc}]")
    return []
  return [
      (t, len(vals), sum(vals) / len(vals))
      for t, vals in sorted(by_min.items())
  ]


def _fetch_monitoring_series(
    mon_client: monitoring_v3.MetricServiceClient,
    project: str,
    job_id: str,
    metric_type: str,
    start_dt: datetime,
    end_dt: datetime,
) -> list[tuple[dict[str, str], dict[str, str], list[tuple[datetime, float]]]]:
  interval = monitoring_v3.TimeInterval(
      start_time=start_dt - timedelta(minutes=2),
      end_time=end_dt + timedelta(minutes=5),
  )
  # Dataflow metrics attach job_id on either resource.labels or metric.labels
  # depending on the metric descriptor. Try resource.labels first, then metric.labels.
  filters = [
      f'metric.type = "{metric_type}" AND resource.labels.job_id = "{job_id}"',
      f'metric.type = "{metric_type}" AND metric.labels.job_id = "{job_id}"',
  ]
  last_err: Exception | None = None
  for flt in filters:
    results = []
    try:
      for ts in mon_client.list_time_series(
          request={
              "name": f"projects/{project}",
              "filter": flt,
              "interval": interval,
              "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
          }
      ):
        m_labels = dict(ts.metric.labels)
        r_labels = dict(ts.resource.labels)
        pts: list[tuple[datetime, float]] = []
        for p in ts.points:
          t = _to_utc_dt(p.interval.end_time)
          val_kind = p.value._pb.WhichOneof("value")
          if val_kind == "double_value":
            v = p.value.double_value
          elif val_kind == "int64_value":
            v = float(p.value.int64_value)
          else:
            continue
          if t is not None:
            pts.append((t, v))
        pts.sort(key=lambda x: x[0])
        results.append((m_labels, r_labels, pts))
      if results:
        return results
    except Exception as exc:
      last_err = exc
  if last_err is not None:
    print(f"  [Monitoring warning for {metric_type}: {last_err}]")
  return []


def _parse_vcpus(machine_type: str) -> int:
  # Standard GCP shapes like e2-standard-2, n2-highmem-8, c3-standard-4
  m = re.search(r"-(\d+)$", machine_type)
  if m:
    return int(m.group(1))
  return 2


def analyze_job(
    project: str,
    region: str,
    job_id: str,
    total_records: int,
    record_bytes: int,
    list_descriptors: bool = False,
) -> None:
  jobs_client = dataflow_v1beta3.JobsV1Beta3Client()
  metrics_client = dataflow_v1beta3.MetricsV1Beta3Client()
  messages_client = dataflow_v1beta3.MessagesV1Beta3Client()
  mon_client = monitoring_v3.MetricServiceClient()

  job = jobs_client.get_job(
      request=dataflow_v1beta3.GetJobRequest(
          project_id=project,
          location=region,
          job_id=job_id,
          view=dataflow_v1beta3.JobView.JOB_VIEW_ALL,
      )
  )

  create_dt = _to_utc_dt(job.create_time)
  end_dt = _to_utc_dt(job.current_state_time)
  machine_type = "unknown"
  if job.environment and job.environment.worker_pools:
    machine_type = job.environment.worker_pools[0].machine_type or "unknown"

  # Fetch messages first so we can detect the actual Dataflow-selected machine type
  # (e.g. "Worker configuration: e2-standard-2 in us-central1-a.").
  req = dataflow_v1beta3.ListJobMessagesRequest(
      project_id=project,
      location=region,
      job_id=job_id,
      minimum_importance=dataflow_v1beta3.JobMessageImportance.JOB_MESSAGE_DETAILED,
      page_size=500,
  )
  pager = messages_client.list_job_messages(request=req)
  as_events = []
  worker_msgs = []
  for page in pager.pages:
    for ev in page.autoscaling_events:
      as_events.append((
          _to_utc_dt(ev.time),
          ev.current_num_workers,
          ev.target_num_workers,
          ev.event_type.name,
          ev.description.message_text if ev.description else "",
      ))
    for msg in page.job_messages:
      txt = msg.message_text or ""
      m = re.search(r"Worker configuration:\s+([a-z0-9-]+)", txt)
      if m:
        machine_type = m.group(1)
      if any(k in txt for k in (
          "Worker configuration:",
          "Autoscaling:",
          "Starting ",
          "Stopping worker",
          "finished the startup",
          "Workers have started",
          "Raised the number",
          "Worker pool stopped",
      )):
        worker_msgs.append((_to_utc_dt(msg.time), txt))

  as_events.sort(key=lambda x: x[0] or datetime.min.replace(tzinfo=timezone.utc))
  worker_msgs.sort(key=lambda x: x[0] or datetime.min.replace(tzinfo=timezone.utc))
  vcpus_per_worker = _parse_vcpus(machine_type)

  print("=" * 96)
  print(f"JOB: {job.name} ({job_id})")
  print(
      f"State: {job.current_state.name} | Machine: {machine_type} ({vcpus_per_worker} vCPU/worker)"
      f" | Created: {_fmt_ts(create_dt)} | Ended: {_fmt_ts(end_dt)}"
  )
  print("=" * 96)

  # 1. Job Metrics (TotalVcpuTime, TotalMemoryUsage, throttling)
  jm = metrics_client.get_job_metrics(
      request=dataflow_v1beta3.GetJobMetricsRequest(
          project_id=project, location=region, job_id=job_id
      )
  )
  total_vcpu_s = None
  total_mem_mb_s = None
  throttling_ms = []
  for m in jm.metrics:
    name = m.name.name
    scalar = m.scalar
    if name == "TotalVcpuTime":
      total_vcpu_s = float(scalar)
    elif name == "TotalMemoryUsage":
      total_mem_mb_s = float(scalar)
    elif "throttl" in name.lower():
      throttling_ms.append((name, dict(m.name.context), scalar))

  raw_mib = total_records * record_bytes / (1024 * 1024)
  print("\n[1] Aggregate Resource & Efficiency Metrics (includes boot/scale-up/teardown):")
  if total_vcpu_s is not None:
    worker_secs = total_vcpu_s / vcpus_per_worker
    print(
        f"  TotalVcpuTime:    {total_vcpu_s:,.1f} vCPU-s "
        f"({worker_secs:,.1f} worker-s @ {vcpus_per_worker} vCPU/worker)"
    )
    print(
        f"  Avg per vCPU:     {total_records / total_vcpu_s:,.0f} rec/s/vCPU "
        f"({raw_mib / total_vcpu_s:.2f} MiB/s/vCPU)"
    )
    print(
        f"  Avg per Worker:   {total_records / worker_secs:,.0f} rec/s/worker "
        f"({raw_mib / worker_secs:.2f} MiB/s/worker)"
    )
  if total_mem_mb_s is not None:
    print(f"  TotalMemoryUsage: {total_mem_mb_s / 1024:,.1f} GiB-s ({total_mem_mb_s:,.0f} MiB-s)")
  if throttling_ms:
    print("  Throttling metrics:")
    for tname, ctx, val in throttling_ms:
      print(f"    {tname} {ctx}: {val}")
  else:
    print("  Throttling metrics: none")

  # 2. Autoscaling Events & Worker Messages
  print("\n[2] Autoscaling & Worker Lifecycle Events:")
  for t, cur, tgt, etype, desc in as_events:
    print(f"  {_fmt_ts(t)} [AUTOSCALE {etype}] cur={cur} -> target={tgt} | {desc}")
  print("  Key job messages:")
  for t, txt in worker_msgs:
    print(f"  {_fmt_ts(t)} {txt}")

  # 3. Stage Execution Progress Timeseries (normalized by stage final progress)
  print("\n[3] Stage Progress Timeseries (from Dataflow ExecutionDetails):")
  exec_details = metrics_client.get_job_execution_details(
      request=dataflow_v1beta3.GetJobExecutionDetailsRequest(
          project_id=project, location=region, job_id=job_id
      )
  )
  main_stages = []
  for stage in exec_details.stages:
    s_start = _to_utc_dt(stage.start_time)
    s_end = _to_utc_dt(stage.end_time)
    dur = (s_end - s_start).total_seconds() if (s_start and s_end) else 0.0
    if dur < 10.0:
      continue
    if stage.progress and stage.progress.data_points:
      pts = [(_to_utc_dt(dp.time), dp.value) for dp in stage.progress.data_points]
      pts.sort(key=lambda x: x[0])
      # Skip stages that sit at 0% waiting for worker boot then jump to 100% in 1 point
      nonzero_pts = [p for p in pts if p[1] > 0.0]
      if len(nonzero_pts) <= 2:
        print(f"  Stage {stage.stage_id}: {_fmt_ts(s_start)} -> {_fmt_ts(s_end)} ({dur:.1f}s) [startup/setup stage]")
        continue
      main_stages.append((stage.stage_id, s_start, s_end))
      final_val = pts[-1][1] if pts[-1][1] > 0 else 1.0
      print(
          f"  Stage {stage.stage_id}: {_fmt_ts(s_start)} -> {_fmt_ts(s_end)} ({dur:.1f}s) "
          f"[raw final progress={final_val*100:.2f}%, normalized below by / {final_val:.4f}]"
      )
      for i, (t, val) in enumerate(pts):
        norm = val / final_val
        if i == 0:
          print(f"    {_fmt_ts(t)} raw={val*100:6.2f}% norm={norm*100:6.2f}%")
        else:
          dt_s = (t - pts[i - 1][0]).total_seconds()
          dnorm = norm - (pts[i - 1][1] / final_val)
          if dt_s > 0:
            est_recs = dnorm * total_records / dt_s
            est_mibs = est_recs * record_bytes / (1024 * 1024)
            print(
                f"    {_fmt_ts(t)} raw={val*100:6.2f}% norm={norm*100:6.2f}% "
                f"(dt={dt_s:4.0f}s, dnorm={dnorm*100:5.2f}%, ~{est_recs:9,.0f} rec/s, ~{est_mibs:6.1f} MiB/s)"
            )

  # 4. Cloud Monitoring Time Series (ground-truth vCPUs, Elements/s, Bytes/s)
  if create_dt and end_dt:
    if list_descriptors:
      descs = _discover_dataflow_metrics(mon_client, project)
      print(f"\n[4a] Available dataflow.googleapis.com/job/* descriptors ({len(descs)}):")
      for mtype in sorted(descs):
        kind, lkeys = descs[mtype]
        print(f"  {mtype} ({kind}) labels={lkeys}")

    print("\n[4] Cloud Monitoring Ground-Truth Time-Series:")
    vcpu_series = _fetch_monitoring_series(
        mon_client, project, job_id,
        "dataflow.googleapis.com/job/current_num_vcpus", create_dt, end_dt,
    )
    vcpu_map: list[tuple[datetime, float]] = []
    if vcpu_series:
      print("  current_num_vcpus:")
      for _, _, pts in vcpu_series:
        vcpu_map = pts
        for t, v in pts:
          print(f"    {_fmt_ts(t)} vCPUs={v:5.0f} (workers={v / vcpus_per_worker:4.1f})")

    cpu_series = _fetch_worker_cpu_series(
        mon_client, project, job_id, create_dt, end_dt
    )
    if cpu_series:
      print("\n  worker VM CPU utilization (mean across reporting VMs):")
      for t, nvm, pct in cpu_series:
        print(f"    {_fmt_ts(t)} vms={nvm:2d}  mean_cpu={pct:5.1f}%")

    for metric_name in (
        "dataflow.googleapis.com/job/element_count",
        "dataflow.googleapis.com/job/estimated_byte_count",
    ):
      series = _fetch_monitoring_series(
          mon_client, project, job_id, metric_name, create_dt, end_dt
      )
      for m_labels, _, pts in series:
        if not pts:
          continue
        max_val = max(v for _, v in pts)
        if "byte" in metric_name and max_val < 10_000_000_000:
          continue
        if "element" in metric_name and max_val < 10_000_000:
          continue
        pcoll = m_labels.get("pcollection", str(m_labels))
        is_bytes = "byte" in metric_name
        print(f"\n  {metric_name.split('/')[-1]} [{pcoll}]:")
        for i, (t, v) in enumerate(pts):
          cur_vcpus = None
          for vt, vv in vcpu_map:
            if vt <= t + timedelta(seconds=15):
              cur_vcpus = vv
          w = (cur_vcpus / vcpus_per_worker) if (cur_vcpus and cur_vcpus > 0) else None
          w_str = f"provisioned_w={w:3.0f}" if w is not None else "provisioned_w=  ?"
          if i == 0:
            unit_str = f"{v/(1024*1024):10,.1f} MiB" if is_bytes else f"{v:13,.0f} rec"
            print(f"    {_fmt_ts(t)} total={unit_str} | {w_str}")
          else:
            dt_s = (t - pts[i - 1][0]).total_seconds()
            dv = v - pts[i - 1][1]
            if dt_s > 0:
              rate = dv / dt_s
              if is_bytes:
                rate_mib = rate / (1024 * 1024)
                print(
                    f"    {_fmt_ts(t)} total={v/(1024*1024):10,.1f} MiB | "
                    f"+{dv/(1024*1024):8,.1f} MiB in {dt_s:4.0f}s => {rate_mib:6.1f} MiB/s | {w_str}"
                )
              else:
                mib_s = rate * record_bytes / (1024 * 1024)
                print(
                    f"    {_fmt_ts(t)} total={v:13,.0f} | +{dv:11,.0f} in {dt_s:4.0f}s => "
                    f"{rate:9,.0f} rec/s ({mib_s:6.1f} MiB/s) | {w_str}"
                )


def main() -> None:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--project", required=True, help="GCP project ID.")
  parser.add_argument("--region", default="us-central1")
  parser.add_argument("--job_id", required=True, action="append", help="Dataflow job ID(s) to analyze.")
  parser.add_argument("--total_records", type=int, default=100_000_000)
  parser.add_argument("--record_bytes", type=int, default=1024)
  parser.add_argument("--list_descriptors", action="store_true")
  args = parser.parse_args()

  for idx, jid in enumerate(args.job_id):
    analyze_job(
        args.project,
        args.region,
        jid,
        args.total_records,
        args.record_bytes,
        list_descriptors=(args.list_descriptors and idx == 0),
    )


if __name__ == "__main__":
  main()
