#!/usr/bin/env python3
"""
Kubernetes GPU Observability Agent
High-fidelity metrics collection for CPU, Memory, GPU VRAM, and GPU Utilization at Pod level
"""

import os
import sys
import time
import logging
import threading
import re
from typing import Dict, Optional, List, Tuple
from dataclasses import dataclass, field
from collections import defaultdict

import pynvml
from kubernetes import client, config, watch
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.resources import Resource

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Data Classes
# ─────────────────────────────────────────────

@dataclass
class PodMetadata:
    namespace: str
    pod_name: str
    container_ids: List[str]
    pod_uid: str


@dataclass
class GpuUtilization:
    """Per-GPU utilization snapshot"""
    gpu_uuid: str
    gpu_index: int
    util_percent: int        # compute utilization 0-100
    mem_used_bytes: int      # total VRAM used on this GPU
    mem_total_bytes: int     # total VRAM capacity


# ─────────────────────────────────────────────
# Helper: UUID normalization (shared logic)
# ─────────────────────────────────────────────

def normalize_pod_uid(raw: str) -> str:
    """
    Convert any cgroup-encoded pod UID to standard UUID format.
    Handles:
      - underscores → hyphens  (systemd escaping)
      - 32-char compact hex   → 8-4-4-4-12 format
    """
    uid = raw.replace('_', '-')
    # Remove any accidental double-dashes
    uid = re.sub(r'-+', '-', uid).strip('-')
    # If compact (no dashes, 32 hex chars), reformat
    compact = uid.replace('-', '')
    if len(compact) == 32 and re.fullmatch(r'[a-f0-9]{32}', compact):
        uid = f"{compact[:8]}-{compact[8:12]}-{compact[12:16]}-{compact[16:20]}-{compact[20:]}"
    return uid


def extract_pod_uid_from_cgroup_line(line: str) -> Optional[str]:
    """Return normalized pod UID from a single /proc/<pid>/cgroup line, or None."""
    match = re.search(r'pod([a-f0-9_\-]{32,36})', line)
    if match:
        return normalize_pod_uid(match.group(1))
    return None


# ─────────────────────────────────────────────
# Pod Metadata Cache
# ─────────────────────────────────────────────

class PodMetadataCache:
    """Thread-safe cache for Pod metadata from K8s API"""

    def __init__(self, node_name: str):
        self.node_name = node_name
        self.cache: Dict[str, PodMetadata] = {}
        self.lock = threading.Lock()
        self.v1 = client.CoreV1Api()

    def start_watch(self):
        thread = threading.Thread(target=self._watch_pods, daemon=True)
        thread.start()
        logger.info(f"Started Pod metadata watcher for node: {self.node_name}")

    def _watch_pods(self):
        while True:
            try:
                w = watch.Watch()
                for event in w.stream(
                    self.v1.list_pod_for_all_namespaces,
                    field_selector=f"spec.nodeName={self.node_name}",
                    timeout_seconds=300
                ):
                    pod = event['object']
                    event_type = event['type']
                    if event_type in ['ADDED', 'MODIFIED']:
                        self._add_pod(pod)
                    elif event_type == 'DELETED':
                        self._remove_pod(pod.metadata.uid)
            except Exception as e:
                logger.error(f"Error watching pods: {e}")
                time.sleep(5)

    def _add_pod(self, pod):
        container_ids = []
        if pod.status.container_statuses:
            for cs in pod.status.container_statuses:
                if cs.container_id:
                    container_ids.append(cs.container_id.split('://')[-1])
        metadata = PodMetadata(
            namespace=pod.metadata.namespace,
            pod_name=pod.metadata.name,
            container_ids=container_ids,
            pod_uid=pod.metadata.uid
        )
        with self.lock:
            self.cache[pod.metadata.uid] = metadata
            logger.debug(f"Cached pod: {metadata.namespace}/{metadata.pod_name} uid={metadata.pod_uid}")

    def _remove_pod(self, pod_uid: str):
        with self.lock:
            self.cache.pop(pod_uid, None)

    def get(self, pod_uid: str) -> Optional[PodMetadata]:
        with self.lock:
            return self.cache.get(pod_uid)

    def get_all_uids(self) -> List[str]:
        with self.lock:
            return list(self.cache.keys())


# ─────────────────────────────────────────────
# Cgroup Collector (CPU + Memory)
# ─────────────────────────────────────────────

class CgroupCollector:
    """
    Collect CPU (usage_usec) and Memory (memory.current) from cgroup v2.
    Returns delta CPU seconds between collections to avoid double-counting.
    """

    CGROUP_ROOT = "/sys/fs/cgroup"

    def __init__(self, metadata_cache: PodMetadataCache):
        self.metadata_cache = metadata_cache
        # {pod_uid: last_cpu_usec}  – used to compute deltas
        self._prev_cpu_usec: Dict[str, int] = {}

    # ── internal helpers ──────────────────────

    def _find_pod_cgroups(self) -> Dict[str, str]:
        """
        Scan /proc/<pid>/cgroup for every running process to build
        {pod_uid -> cgroup_dir_path} mapping.
        Only returns pods that exist in the metadata cache.
        """
        pod_cgroups: Dict[str, str] = {}

        try:
            pids = [p for p in os.listdir('/proc') if p.isdigit()]
        except Exception as e:
            logger.error(f"Cannot list /proc: {e}")
            return pod_cgroups

        for pid_str in pids:
            try:
                with open(f'/proc/{pid_str}/cgroup', 'r') as f:
                    lines = f.readlines()
            except (FileNotFoundError, PermissionError):
                continue
            except Exception:
                continue

            for line in lines:
                if 'pod' not in line:
                    continue

                pod_uid = extract_pod_uid_from_cgroup_line(line)
                if pod_uid is None:
                    continue
                if pod_uid in pod_cgroups:
                    continue  # already found
                if not self.metadata_cache.get(pod_uid):
                    continue  # not our concern

                # Derive pod-level cgroup path
                # Line format (cgroup v2): 0::<relative_path>
                parts = line.strip().split('::')
                if len(parts) != 2:
                    continue
                rel_path = parts[1].strip().lstrip('/')
                fs_path = os.path.join(self.CGROUP_ROOT, rel_path)

                # Walk UP until we reach the pod slice directory
                pod_path = self._find_pod_slice_dir(fs_path, pod_uid)
                if pod_path:
                    pod_cgroups[pod_uid] = pod_path
                    logger.debug(f"Mapped pod {pod_uid} -> {pod_path}")

        return pod_cgroups

    def _find_pod_slice_dir(self, start_path: str, pod_uid: str) -> Optional[str]:
        """Walk up from a container cgroup path to find the pod-level slice dir."""
        compact_uid = pod_uid.replace('-', '')  # for matching dashless dirs
        path = start_path
        while len(path) > len(self.CGROUP_ROOT):
            dirname = os.path.basename(path)
            # Match either dashed or dashless uid in dirname
            if pod_uid in dirname or compact_uid in dirname:
                return path
            # Also match underscore-encoded variants
            if pod_uid.replace('-', '_') in dirname:
                return path
            path = os.path.dirname(path)
        return None

    def _read_cpu_usec(self, cgroup_path: str) -> Optional[int]:
        try:
            with open(os.path.join(cgroup_path, 'cpu.stat'), 'r') as f:
                for line in f:
                    if line.startswith('usage_usec'):
                        return int(line.split()[1])
        except Exception:
            pass
        return None

    def _read_memory_bytes(self, cgroup_path: str) -> Optional[int]:
        try:
            with open(os.path.join(cgroup_path, 'memory.current'), 'r') as f:
                return int(f.read().strip())
        except Exception:
            pass
        return None

    # ── public interface ──────────────────────

    def collect(self) -> Dict[str, Tuple[float, int]]:
        """
        Returns {pod_uid: (delta_cpu_seconds, memory_bytes)}

        delta_cpu_seconds: CPU seconds consumed since LAST collection interval
                           (safe to add() into an OTEL Counter each cycle)
        """
        results: Dict[str, Tuple[float, int]] = {}

        api_uids = set(self.metadata_cache.get_all_uids())
        pod_cgroups = self._find_pod_cgroups()
        cgroup_uids = set(pod_cgroups.keys())

        matched = api_uids & cgroup_uids
        unmatched = api_uids - cgroup_uids
        logger.info(
            f"Cgroup scan: {len(cgroup_uids)} found, "
            f"{len(matched)} matched API, "
            f"{len(unmatched)} API pods not found in cgroups"
        )
        if unmatched:
            logger.debug(f"Unmatched pod UIDs (sample): {list(unmatched)[:3]}")

        for pod_uid, cgroup_path in pod_cgroups.items():
            if not self.metadata_cache.get(pod_uid):
                continue

            cpu_usec = self._read_cpu_usec(cgroup_path)
            mem_bytes = self._read_memory_bytes(cgroup_path)

            if cpu_usec is None or mem_bytes is None:
                logger.debug(f"Missing cgroup files for pod {pod_uid} at {cgroup_path}")
                continue

            # Compute delta CPU seconds
            prev = self._prev_cpu_usec.get(pod_uid, cpu_usec)
            delta_usec = max(0, cpu_usec - prev)       # guard against counter reset
            delta_seconds = delta_usec / 1_000_000.0
            self._prev_cpu_usec[pod_uid] = cpu_usec

            results[pod_uid] = (delta_seconds, mem_bytes)

        # Cleanup stale entries from prev map
        gone = set(self._prev_cpu_usec.keys()) - cgroup_uids
        for uid in gone:
            self._prev_cpu_usec.pop(uid, None)

        return results


# ─────────────────────────────────────────────
# GPU Inspector (VRAM per Pod + GPU Utilization)
# ─────────────────────────────────────────────

class GPUInspector:
    """
    Collect via NVML:
      • Per-pod GPU VRAM usage   (nvmlDeviceGetComputeRunningProcesses)
      • Per-GPU compute utilization %  (nvmlDeviceGetUtilizationRates)
      • Per-GPU total VRAM capacity
    """

    def __init__(self, metadata_cache: PodMetadataCache):
        self.metadata_cache = metadata_cache
        self._pid_to_pod: Dict[int, Optional[str]] = {}  # None = known-miss
        self.initialized = False

        try:
            pynvml.nvmlInit()
            self.device_count = pynvml.nvmlDeviceGetCount()
            self.initialized = True
            logger.info(f"NVML initialized. Found {self.device_count} GPU(s)")
        except Exception as e:
            logger.warning(f"Failed to initialize NVML: {e}")
            self.device_count = 0

    # ── PID → Pod mapping ────────────────────

    def _map_pid_to_pod(self, pid: int) -> Optional[str]:
        """Map a GPU process PID to its Pod UID via /proc/<pid>/cgroup."""
        cached = self._pid_to_pod.get(pid, 'MISSING')
        if cached != 'MISSING':
            return cached  # type: ignore[return-value]

        result: Optional[str] = None
        try:
            with open(f'/proc/{pid}/cgroup', 'r') as f:
                for line in f:
                    if 'pod' not in line:
                        continue
                    pod_uid = extract_pod_uid_from_cgroup_line(line)
                    if pod_uid and self.metadata_cache.get(pod_uid):
                        result = pod_uid
                        break
        except FileNotFoundError:
            self._pid_to_pod.pop(pid, None)
        except Exception as e:
            logger.debug(f"Error mapping PID {pid}: {e}")

        self._pid_to_pod[pid] = result
        return result

    def _cleanup_pid_cache(self, live_pids: set):
        """Remove stale PIDs that no longer exist."""
        stale = set(self._pid_to_pod.keys()) - live_pids
        for pid in stale:
            self._pid_to_pod.pop(pid, None)

    # ── Collection ───────────────────────────

    def collect(self) -> Tuple[Dict[str, Dict[str, int]], List[GpuUtilization]]:
        """
        Returns:
          pod_vram   : {pod_uid: {gpu_uuid: vram_bytes}}
          gpu_utils  : [GpuUtilization] one entry per GPU
        """
        if not self.initialized:
            return {}, []

        pod_vram: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        gpu_utils: List[GpuUtilization] = []
        live_pids: set = set()

        for gpu_idx in range(self.device_count):
            try:
                handle = pynvml.nvmlDeviceGetHandleByIndex(gpu_idx)
                gpu_uuid = pynvml.nvmlDeviceGetUUID(handle)
                mem_info = pynvml.nvmlDeviceGetMemoryInfo(handle)

                # ── GPU Utilization ──────────────────────────────────────
                try:
                    util = pynvml.nvmlDeviceGetUtilizationRates(handle)
                    util_percent = util.gpu  # 0-100
                except Exception as e:
                    logger.debug(f"Cannot read utilization for GPU {gpu_idx}: {e}")
                    util_percent = 0

                gpu_utils.append(GpuUtilization(
                    gpu_uuid=gpu_uuid,
                    gpu_index=gpu_idx,
                    util_percent=util_percent,
                    mem_used_bytes=mem_info.used,
                    mem_total_bytes=mem_info.total,
                ))

                # ── Per-process VRAM ─────────────────────────────────────
                try:
                    procs = pynvml.nvmlDeviceGetComputeRunningProcesses(handle)
                except Exception as e:
                    logger.debug(f"Cannot get processes for GPU {gpu_idx}: {e}")
                    procs = []

                for proc in procs:
                    pid = proc.pid
                    live_pids.add(pid)
                    used_mem = proc.usedGpuMemory or 0

                    pod_uid = self._map_pid_to_pod(pid)
                    if pod_uid:
                        pod_vram[pod_uid][gpu_uuid] += used_mem
                    else:
                        logger.debug(
                            f"GPU {gpu_idx}: PID {pid} used {used_mem//1024//1024}MiB "
                            f"but could not be mapped to any pod"
                        )

            except Exception as e:
                logger.error(f"Error processing GPU {gpu_idx}: {e}")

        self._cleanup_pid_cache(live_pids)
        return dict(pod_vram), gpu_utils

    def cleanup(self):
        if self.initialized:
            try:
                pynvml.nvmlShutdown()
            except Exception:
                pass


# ─────────────────────────────────────────────
# Metrics Exporter (OTEL)
# ─────────────────────────────────────────────

class MetricsExporter:
    """Export all metrics via OpenTelemetry OTLP."""

    def __init__(self, node_name: str, otlp_endpoint: str = "localhost:4317"):
        self.node_name = node_name

        resource = Resource.create({
            "service.name": "k8s-gpu-agent",
            "node.name": node_name,
        })
        exporter = OTLPMetricExporter(endpoint=otlp_endpoint, insecure=True)
        reader = PeriodicExportingMetricReader(exporter, export_interval_millis=10_000)
        provider = MeterProvider(resource=resource, metric_readers=[reader])
        metrics.set_meter_provider(provider)

        self.meter = metrics.get_meter("k8s.pod.metrics")

        # ── Instruments ──────────────────────────────────────────────────

        # CPU: monotonic counter – add() delta each interval
        self.cpu_counter = self.meter.create_counter(
            name="k8s_pod_cpu_usage_seconds_total",
            unit="s",
            description="Total CPU time consumed by Pod (monotonic counter, report delta each interval)",
        )

        # Memory: observable gauge (point-in-time)
        self.memory_gauge = self.meter.create_observable_gauge(
            name="k8s_pod_memory_usage_bytes",
            unit="By",
            description="Current memory usage of Pod",
            callbacks=[self._cb_memory],
        )

        # Pod VRAM: observable gauge
        self.pod_vram_gauge = self.meter.create_observable_gauge(
            name="k8s_pod_gpu_memory_used_bytes",
            unit="By",
            description="GPU VRAM used by Pod processes",
            callbacks=[self._cb_pod_vram],
        )

        # GPU utilization %: observable gauge
        self.gpu_util_gauge = self.meter.create_observable_gauge(
            name="k8s_node_gpu_utilization_percent",
            unit="1",
            description="GPU compute utilization percentage (0-100)",
            callbacks=[self._cb_gpu_util],
        )

        # GPU total VRAM: observable gauge
        self.gpu_total_mem_gauge = self.meter.create_observable_gauge(
            name="k8s_node_gpu_memory_total_bytes",
            unit="By",
            description="Total GPU VRAM capacity",
            callbacks=[self._cb_gpu_total],
        )

        # GPU used VRAM (node level): observable gauge
        self.gpu_used_mem_gauge = self.meter.create_observable_gauge(
            name="k8s_node_gpu_memory_used_bytes",
            unit="By",
            description="GPU VRAM currently in use (all processes)",
            callbacks=[self._cb_gpu_used],
        )

        # ── State for observable callbacks ───────────────────────────────
        self._mem_state: Dict[Tuple, int] = {}
        self._pod_vram_state: Dict[Tuple, int] = {}
        self._gpu_util_state: Dict[Tuple, int] = {}
        self._gpu_total_state: Dict[Tuple, int] = {}
        self._gpu_used_state: Dict[Tuple, int] = {}

        logger.info(f"MetricsExporter ready. OTLP → {otlp_endpoint}")

    # ── Observable callbacks ──────────────────────────────────────────

    def _cb_memory(self, options):
        for labels, value in self._mem_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'namespace', 'pod'], labels
            )))

    def _cb_pod_vram(self, options):
        for labels, value in self._pod_vram_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'namespace', 'pod', 'gpu_uuid'], labels
            )))

    def _cb_gpu_util(self, options):
        for labels, value in self._gpu_util_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'gpu_uuid', 'gpu_index'], labels
            )))

    def _cb_gpu_total(self, options):
        for labels, value in self._gpu_total_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'gpu_uuid', 'gpu_index'], labels
            )))

    def _cb_gpu_used(self, options):
        for labels, value in self._gpu_used_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'gpu_uuid', 'gpu_index'], labels
            )))

    # ── Main export ───────────────────────────────────────────────────

    def export(
        self,
        metadata_cache: PodMetadataCache,
        cgroup_metrics: Dict[str, Tuple[float, int]],
        pod_vram: Dict[str, Dict[str, int]],
        gpu_utils: List[GpuUtilization],
    ):
        # Clear gauge state (re-populated below)
        self._mem_state.clear()
        self._pod_vram_state.clear()
        self._gpu_util_state.clear()
        self._gpu_total_state.clear()
        self._gpu_used_state.clear()

        # ── CPU & Memory per pod ─────────────────────────────────────────
        for pod_uid, (delta_cpu_sec, mem_bytes) in cgroup_metrics.items():
            meta = metadata_cache.get(pod_uid)
            if not meta:
                continue

            labels = {
                'node': self.node_name,
                'namespace': meta.namespace,
                'pod': meta.pod_name,
            }

            # CPU: add DELTA (not cumulative total) each interval
            if delta_cpu_sec > 0:
                self.cpu_counter.add(delta_cpu_sec, labels)

            key = (self.node_name, meta.namespace, meta.pod_name)
            self._mem_state[key] = mem_bytes

        # ── Pod VRAM ─────────────────────────────────────────────────────
        for pod_uid, gpu_data in pod_vram.items():
            meta = metadata_cache.get(pod_uid)
            if not meta:
                continue
            for gpu_uuid, vram_bytes in gpu_data.items():
                key = (self.node_name, meta.namespace, meta.pod_name, gpu_uuid)
                self._pod_vram_state[key] = vram_bytes

        # ── GPU-level metrics ────────────────────────────────────────────
        for gu in gpu_utils:
            key = (self.node_name, gu.gpu_uuid, str(gu.gpu_index))
            self._gpu_util_state[key] = gu.util_percent
            self._gpu_total_state[key] = gu.mem_total_bytes
            self._gpu_used_state[key] = gu.mem_used_bytes

        logger.info(
            f"Exported: {len(cgroup_metrics)} pods (cpu/mem), "
            f"{len(pod_vram)} pods (vram), "
            f"{len(gpu_utils)} GPUs (util)"
        )


# ─────────────────────────────────────────────
# Agent Orchestrator
# ─────────────────────────────────────────────

class ObservabilityAgent:

    def __init__(self, collection_interval: int = 10):
        self.node_name = os.getenv('NODE_NAME', 'unknown-node')
        self.collection_interval = collection_interval

        self.metadata_cache = PodMetadataCache(self.node_name)
        self.cgroup_collector = CgroupCollector(self.metadata_cache)
        self.gpu_inspector = GPUInspector(self.metadata_cache)
        self.exporter = MetricsExporter(
            self.node_name,
            otlp_endpoint=os.getenv('OTLP_ENDPOINT', 'localhost:4317'),
        )
        self.running = False

    def start(self):
        logger.info(f"Starting ObservabilityAgent on node: {self.node_name}")
        self.metadata_cache.start_watch()
        time.sleep(5)  # initial pod discovery window
        self.running = True
        self._loop()

    def stop(self):
        logger.info("Stopping ObservabilityAgent")
        self.running = False
        self.gpu_inspector.cleanup()

    def _loop(self):
        while self.running:
            t0 = time.time()
            try:
                cached_uids = self.metadata_cache.get_all_uids()
                logger.debug(f"Metadata cache: {len(cached_uids)} pods")

                cgroup_metrics = self.cgroup_collector.collect()
                pod_vram, gpu_utils = self.gpu_inspector.collect()

                self.exporter.export(
                    self.metadata_cache,
                    cgroup_metrics,
                    pod_vram,
                    gpu_utils,
                )

                if cached_uids and not cgroup_metrics:
                    logger.warning(
                        f"Cache has {len(cached_uids)} pods but cgroup scan returned 0. "
                        f"Check cgroup v2 paths and mount."
                    )

            except Exception as e:
                logger.error(f"Collection loop error: {e}", exc_info=True)

            elapsed = time.time() - t0
            sleep_time = max(0.0, self.collection_interval - elapsed)
            time.sleep(sleep_time)


# ─────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────

def main():
    try:
        config.load_incluster_config()
        logger.info("Loaded in-cluster K8s config")
    except Exception:
        try:
            config.load_kube_config()
            logger.info("Loaded kubeconfig")
        except Exception as e:
            logger.error(f"Failed to load K8s config: {e}")
            sys.exit(1)

    agent = ObservabilityAgent(collection_interval=10)
    try:
        agent.start()
    except KeyboardInterrupt:
        logger.info("Interrupted")
    finally:
        agent.stop()


if __name__ == '__main__':
    main()