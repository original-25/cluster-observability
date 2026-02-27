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
    temperature_celsius: int # GPU temperature in Celsius
    power_watts: float       # GPU power consumption in Watts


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

@dataclass
class PodCgroupMetrics:
    """Per-pod cgroup metrics snapshot"""
    delta_cpu_seconds: float
    memory_bytes: int
    memory_limit_bytes: int      # 0 if unlimited
    delta_throttled_seconds: float
    delta_oom_kill: int


class CgroupCollector:
    """
    Collect CPU (usage_usec), Memory (memory.current), CPU throttling,
    memory limits and OOM events from cgroup v2.
    Returns delta values between collections to avoid double-counting.
    """

    CGROUP_ROOT = "/sys/fs/cgroup"

    def __init__(self, metadata_cache: PodMetadataCache):
        self.metadata_cache = metadata_cache
        # {pod_uid: last_value}  – used to compute deltas
        self._prev_cpu_usec: Dict[str, int] = {}
        self._prev_throttled_usec: Dict[str, int] = {}
        self._prev_oom_kill: Dict[str, int] = {}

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

    def _read_cpu_stat(self, cgroup_path: str) -> Tuple[Optional[int], Optional[int]]:
        """Read usage_usec and throttled_usec from cpu.stat."""
        usage_usec = None
        throttled_usec = None
        try:
            with open(os.path.join(cgroup_path, 'cpu.stat'), 'r') as f:
                for line in f:
                    if line.startswith('usage_usec'):
                        usage_usec = int(line.split()[1])
                    elif line.startswith('throttled_usec'):
                        throttled_usec = int(line.split()[1])
        except Exception:
            pass
        return usage_usec, throttled_usec

    def _read_memory_bytes(self, cgroup_path: str) -> Optional[int]:
        try:
            with open(os.path.join(cgroup_path, 'memory.current'), 'r') as f:
                return int(f.read().strip())
        except Exception:
            pass
        return None

    def _read_memory_limit(self, cgroup_path: str) -> int:
        """Read memory.max, return 0 if unlimited ('max' literal)."""
        try:
            with open(os.path.join(cgroup_path, 'memory.max'), 'r') as f:
                val = f.read().strip()
                if val == 'max':
                    return 0
                return int(val)
        except Exception:
            return 0

    def _read_oom_events(self, cgroup_path: str) -> int:
        """Read oom_kill count from memory.events."""
        try:
            with open(os.path.join(cgroup_path, 'memory.events'), 'r') as f:
                for line in f:
                    if line.startswith('oom_kill'):
                        return int(line.split()[1])
        except Exception:
            pass
        return 0

    # ── public interface ──────────────────────

    def collect(self) -> Dict[str, PodCgroupMetrics]:
        """
        Returns {pod_uid: PodCgroupMetrics}

        All delta values are computed since the LAST collection interval
        (safe to add() into OTEL Counters each cycle)
        """
        results: Dict[str, PodCgroupMetrics] = {}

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

            cpu_usec, throttled_usec = self._read_cpu_stat(cgroup_path)
            mem_bytes = self._read_memory_bytes(cgroup_path)

            if cpu_usec is None or mem_bytes is None:
                logger.debug(f"Missing cgroup files for pod {pod_uid} at {cgroup_path}")
                continue

            # Compute delta CPU seconds
            prev_cpu = self._prev_cpu_usec.get(pod_uid, cpu_usec)
            delta_cpu_usec = max(0, cpu_usec - prev_cpu)
            delta_cpu_seconds = delta_cpu_usec / 1_000_000.0
            self._prev_cpu_usec[pod_uid] = cpu_usec

            # Compute delta throttled seconds
            if throttled_usec is not None:
                prev_throttled = self._prev_throttled_usec.get(pod_uid, throttled_usec)
                delta_throttled_usec = max(0, throttled_usec - prev_throttled)
                delta_throttled_seconds = delta_throttled_usec / 1_000_000.0
                self._prev_throttled_usec[pod_uid] = throttled_usec
            else:
                delta_throttled_seconds = 0.0

            # Read memory limit
            mem_limit = self._read_memory_limit(cgroup_path)

            # Compute delta OOM kills
            oom_kill = self._read_oom_events(cgroup_path)
            prev_oom = self._prev_oom_kill.get(pod_uid, oom_kill)
            delta_oom = max(0, oom_kill - prev_oom)
            self._prev_oom_kill[pod_uid] = oom_kill

            results[pod_uid] = PodCgroupMetrics(
                delta_cpu_seconds=delta_cpu_seconds,
                memory_bytes=mem_bytes,
                memory_limit_bytes=mem_limit,
                delta_throttled_seconds=delta_throttled_seconds,
                delta_oom_kill=delta_oom,
            )

        # Cleanup stale entries from prev maps
        gone = set(self._prev_cpu_usec.keys()) - cgroup_uids
        for uid in gone:
            self._prev_cpu_usec.pop(uid, None)
            self._prev_throttled_usec.pop(uid, None)
            self._prev_oom_kill.pop(uid, None)

        return results


# ─────────────────────────────────────────────
# Node Collector (Disk & Network)
# ─────────────────────────────────────────────

# Filesystem types to exclude (pseudo-filesystems, container layers, etc.)
EXCLUDED_FS_TYPES = frozenset({
    'tmpfs', 'devtmpfs', 'proc', 'sysfs', 'cgroup', 'cgroup2',
    'nsfs', 'pstore', 'securityfs', 'debugfs', 'tracefs',
    'overlay', 'squashfs', 'hugetlbfs', 'mqueue', 'configfs',
    'fusectl', 'devpts', 'binfmt_misc', 'autofs', 'efivarfs',
    'bpf', 'rpc_pipefs', 'nfsd', 'fuse.lxcfs',
})


@dataclass
class DiskMetricsEntry:
    """Per-disk/partition metrics snapshot"""
    device_name: str           # e.g., 'sda1', 'nvme0n1p1', 'dm-0'
    mount_point: str           # e.g., '/', '/data'
    total_bytes: int           # from statvfs
    used_bytes: int            # from statvfs
    free_bytes: int            # from statvfs
    delta_read_bytes: float    # I/O delta since last collection
    delta_write_bytes: float   # I/O delta since last collection


@dataclass
class NodeDiskMetrics:
    """Node disk metrics snapshot for all disks"""
    disks: List[DiskMetricsEntry] = field(default_factory=list)


@dataclass
class NodeNetworkMetrics:
    """Node network metrics snapshot"""
    delta_rx_bytes: float
    delta_tx_bytes: float


class NodeCollector:
    """
    Collect node-level metrics:
      - Disk capacity (os.statvfs) for all mounted filesystems
      - Disk I/O (/proc/diskstats) per device
      - Network I/O (/proc/net/dev)
    
    Supports multi-disk environments with proper per-device tracking,
    including LVM (dm-*) and software RAID (md*) devices.
    
    When running in a container, uses HOST_FS env var to translate
    host paths to container-accessible paths.
    """

    # Device pattern for real block devices (including LVM/RAID)
    BLOCK_DEVICE_PATTERN = re.compile(
        r'^(sd[a-z]+\d*|nvme\d+n\d+p?\d*|vd[a-z]+\d*|xvd[a-z]+\d*|dm-\d+|md\d+)$'
    )

    def __init__(self):
        # Per-device I/O tracking: {device_name: (read_bytes, write_bytes)}
        self._prev_disk_io: Dict[str, Tuple[int, int]] = {}
        self._prev_net_rx_bytes: int = 0
        self._prev_net_tx_bytes: int = 0
        self._initialized = False
        # Cache device->mount_point mapping
        self._device_to_mount: Dict[str, str] = {}
        
        # Host filesystem mount point inside container
        # When running in a container with host root mounted at /hostfs,
        # this allows translating host paths like /data -> /hostfs/data
        self._host_fs_prefix = os.getenv('HOST_FS', '/hostfs').rstrip('/')
        logger.info(f"Host filesystem prefix: {self._host_fs_prefix}")

    def _translate_to_container_path(self, host_mount_point: str) -> str:
        """
        Translate a host mount point to the container-accessible path.
        e.g., /data -> /hostfs/data (when HOST_FS=/hostfs)
        
        Special case: / -> /hostfs
        """
        if not self._host_fs_prefix:
            return host_mount_point
        
        if host_mount_point == '/':
            return self._host_fs_prefix
        
        # /data -> /hostfs/data
        return self._host_fs_prefix + host_mount_point

    def _parse_host_mounts(self) -> List[Tuple[str, str, str]]:
        """
        Parse /proc/1/mounts to get host mount namespace.
        Returns list of (device, mount_point, fs_type) tuples.
        
        Filters out pseudo-filesystems using EXCLUDED_FS_TYPES.
        Includes both block devices (/dev/*) and network/CSI mounts.
        """
        mounts = []
        
        # Try /proc/1/mounts first (host namespace with hostPID=true)
        # Fall back to /proc/mounts if unavailable
        mount_files = ['/proc/1/mounts', '/proc/mounts']
        
        for mount_file in mount_files:
            try:
                with open(mount_file, 'r') as f:
                    for line in f:
                        parts = line.strip().split()
                        if len(parts) < 3:
                            continue
                        
                        device = parts[0]
                        mount_point = parts[1]
                        fs_type = parts[2]
                        
                        # Skip pseudo-filesystems
                        if fs_type in EXCLUDED_FS_TYPES:
                            continue
                        
                        # Handle escaped characters in mount points (e.g., \040 for space)
                        mount_point = mount_point.encode('utf-8').decode('unicode_escape')
                        
                        # Accept block devices (/dev/*)
                        # Also accept network filesystems (nfs, cifs, glusterfs, ceph, etc.)
                        # and CSI volumes (which may not start with /dev/)
                        is_block_device = device.startswith('/dev/')
                        is_network_fs = fs_type in {
                            'nfs', 'nfs4', 'cifs', 'smb', 'smbfs',
                            'glusterfs', 'ceph', 'fuse.ceph',
                            'lustre', 'gpfs', 'pvfs2',
                            'fuse.sshfs', 'fuse.s3fs', 'fuse.gcsfuse',
                        }
                        is_csi_volume = device.startswith('/var/lib/kubelet/') or '/csi/' in device
                        
                        if not (is_block_device or is_network_fs or is_csi_volume):
                            continue
                        
                        mounts.append((device, mount_point, fs_type))
                    
                    if mounts:
                        logger.debug(f"Parsed {len(mounts)} mounts from {mount_file}")
                        return mounts
                        
            except (FileNotFoundError, PermissionError) as e:
                logger.debug(f"Cannot read {mount_file}: {e}")
                continue
            except Exception as e:
                logger.warning(f"Error parsing {mount_file}: {e}")
                continue
        
        return mounts

    def _get_disk_capacity(self, container_path: str) -> Tuple[int, int, int]:
        """
        Return (total_bytes, used_bytes, free_bytes) for a specific path.
        Returns (0, 0, 0) if the path is not accessible.
        
        Note: Uses f_bavail (blocks available to unprivileged users) instead of
        f_bfree for accurate free space that matches what 'df' reports.
        This accounts for reserved blocks (typically 5% on ext4).
        """
        try:
            stat = os.statvfs(container_path)
            total = stat.f_blocks * stat.f_frsize
            # f_bavail = blocks available to unprivileged users (what df shows)
            # f_bfree = total free blocks (includes reserved blocks)
            available = stat.f_bavail * stat.f_frsize
            used = total - (stat.f_bfree * stat.f_frsize)
            # Return available instead of free for user-visible free space
            return total, used, available
        except PermissionError:
            logger.debug(f"Permission denied for statvfs on {container_path}")
            return 0, 0, 0
        except OSError as e:
            logger.debug(f"OSError for statvfs on {container_path}: {e}")
            return 0, 0, 0
        except Exception as e:
            logger.error(f"Failed to get disk capacity for {container_path}: {e}")
            return 0, 0, 0

    def _extract_device_name(self, device_path: str) -> str:
        """Extract device name from full path (e.g., /dev/sda1 -> sda1)."""
        return os.path.basename(device_path)

    def _get_base_device(self, device_name: str) -> str:
        """
        Get the base block device from a partition name.
        e.g., sda1 -> sda, nvme0n1p1 -> nvme0n1, dm-0 -> dm-0
        """
        # NVMe partitions: nvme0n1p1 -> nvme0n1
        nvme_match = re.match(r'(nvme\d+n\d+)p?\d*$', device_name)
        if nvme_match:
            return nvme_match.group(1)
        
        # Standard partitions: sda1 -> sda, vda1 -> vda
        std_match = re.match(r'([a-z]+)\d*$', device_name)
        if std_match:
            return std_match.group(1)
        
        # LVM/RAID devices: dm-0 stays dm-0, md0 stays md0
        return device_name

    def _read_diskstats_all(self) -> Dict[str, Tuple[int, int]]:
        """
        Parse /proc/diskstats for all relevant block devices.
        Returns {device_name: (read_bytes, write_bytes)}.
        """
        disk_io: Dict[str, Tuple[int, int]] = {}
        
        try:
            with open('/proc/diskstats', 'r') as f:
                for line in f:
                    parts = line.split()
                    if len(parts) < 14:
                        continue
                    
                    dev_name = parts[2]
                    
                    # Only include real block devices matching our pattern
                    if not self.BLOCK_DEVICE_PATTERN.match(dev_name):
                        continue
                    
                    # Field 5 (index 5): sectors read
                    # Field 9 (index 9): sectors written
                    try:
                        sectors_read = int(parts[5])
                        sectors_written = int(parts[9])
                    except (ValueError, IndexError):
                        continue
                    
                    sector_size = 512
                    read_bytes = sectors_read * sector_size
                    write_bytes = sectors_written * sector_size
                    
                    disk_io[dev_name] = (read_bytes, write_bytes)
                    
        except Exception as e:
            logger.error(f"Failed to read /proc/diskstats: {e}")
        
        return disk_io

    def _calculate_io_delta(
        self, 
        device_name: str, 
        current_read: int, 
        current_write: int
    ) -> Tuple[float, float]:
        """
        Calculate I/O delta for a device, handling counter resets.
        Returns (delta_read_bytes, delta_write_bytes).
        """
        if not self._initialized:
            return 0.0, 0.0
        
        prev = self._prev_disk_io.get(device_name)
        if prev is None:
            # New device, no previous state
            return 0.0, 0.0
        
        prev_read, prev_write = prev
        
        # Handle counter reset (current < previous means counter wrapped or reset)
        if current_read < prev_read:
            delta_read = 0.0
            logger.debug(f"Counter reset detected for {device_name} read: {prev_read} -> {current_read}")
        else:
            delta_read = float(current_read - prev_read)
        
        if current_write < prev_write:
            delta_write = 0.0
            logger.debug(f"Counter reset detected for {device_name} write: {prev_write} -> {current_write}")
        else:
            delta_write = float(current_write - prev_write)
        
        return delta_read, delta_write

    def _read_net_dev(self) -> Tuple[int, int]:
        """
        Parse /proc/net/dev and sum RX/TX bytes across active interfaces.
        Ignores 'lo' (loopback).
        Returns (total_rx_bytes, total_tx_bytes).
        """
        total_rx = 0
        total_tx = 0
        try:
            with open('/proc/net/dev', 'r') as f:
                for line in f:
                    line = line.strip()
                    if ':' not in line:
                        continue
                    iface, stats = line.split(':', 1)
                    iface = iface.strip()
                    if iface == 'lo':
                        continue
                    parts = stats.split()
                    if len(parts) >= 9:
                        rx_bytes = int(parts[0])
                        tx_bytes = int(parts[8])
                        total_rx += rx_bytes
                        total_tx += tx_bytes
        except Exception as e:
            logger.error(f"Failed to read /proc/net/dev: {e}")
        return total_rx, total_tx

    def collect(self) -> Tuple[NodeDiskMetrics, NodeNetworkMetrics]:
        """
        Collect node-level disk and network metrics.
        Returns (disk_metrics, network_metrics) with per-device metrics.
        """
        disk_entries: List[DiskMetricsEntry] = []
        
        # Get all mounts from host namespace
        mounts = self._parse_host_mounts()
        
        # Get all disk I/O stats
        current_disk_io = self._read_diskstats_all()
        current_device_names = set(current_disk_io.keys())
        
        # Build device -> mount_point mapping (prefer partition over base device)
        # Track which mount points we've already seen to avoid duplicates
        seen_mount_points: set = set()
        # Track seen filesystem device IDs to deduplicate same underlying FS
        seen_fs_devids: set = set()
        mount_to_device: Dict[str, str] = {}
        
        for device_path, mount_point, fs_type in mounts:
            if mount_point in seen_mount_points:
                continue
            
            device_name = self._extract_device_name(device_path)
            mount_to_device[mount_point] = device_name
            seen_mount_points.add(mount_point)
        
        # Collect metrics for each unique mount point
        for host_mount_point, device_name in mount_to_device.items():
            # Translate host path to container-accessible path
            container_path = self._translate_to_container_path(host_mount_point)
            
            # Check if mount point is accessible from within the container
            if not os.path.exists(container_path):
                logger.debug(
                    f"Mount point {host_mount_point} not accessible in container "
                    f"(tried {container_path})"
                )
                continue
            
            # Get the filesystem device ID to detect duplicates
            try:
                fs_devid = os.stat(container_path).st_dev
            except (OSError, PermissionError) as e:
                logger.debug(f"Cannot stat {container_path}: {e}")
                continue
            
            # Skip if we've already seen this filesystem (same underlying device)
            if fs_devid in seen_fs_devids:
                logger.debug(
                    f"Skipping {device_name}@{host_mount_point} - same filesystem "
                    f"(devid={fs_devid}) already collected"
                )
                continue
            seen_fs_devids.add(fs_devid)
            
            # Get capacity via statvfs (using container path)
            total_bytes, used_bytes, free_bytes = self._get_disk_capacity(container_path)
            
            # Skip if we couldn't get capacity (permission denied, etc.)
            if total_bytes == 0:
                continue
            
            # Find I/O stats for this device
            # Try exact device name first, then base device
            io_device = device_name
            if device_name not in current_disk_io:
                base_device = self._get_base_device(device_name)
                if base_device in current_disk_io:
                    io_device = base_device
                else:
                    # No I/O stats available for this device
                    io_device = None
            
            # Calculate I/O deltas
            if io_device and io_device in current_disk_io:
                current_read, current_write = current_disk_io[io_device]
                delta_read, delta_write = self._calculate_io_delta(
                    io_device, current_read, current_write
                )
            else:
                delta_read, delta_write = 0.0, 0.0
            
            disk_entries.append(DiskMetricsEntry(
                device_name=device_name,
                mount_point=host_mount_point,  # Use original host path for labels
                total_bytes=total_bytes,
                used_bytes=used_bytes,
                free_bytes=free_bytes,
                delta_read_bytes=delta_read,
                delta_write_bytes=delta_write,
            ))
            
            # Log with usage percentage for verification
            usage_pct = (used_bytes / total_bytes * 100) if total_bytes > 0 else 0
            logger.debug(
                f"Disk: {device_name}@{host_mount_point} (devid={fs_devid}) "
                f"capacity={used_bytes}/{total_bytes} ({usage_pct:.1f}% used), "
                f"io=+{delta_read:.0f}r/+{delta_write:.0f}w"
            )
        
        # Update previous I/O state for all current devices
        self._prev_disk_io = current_disk_io.copy()
        
        # Cleanup stale device entries (devices that disappeared)
        # This is implicitly handled by replacing _prev_disk_io entirely
        
        # Network I/O (compute deltas)
        rx_bytes, tx_bytes = self._read_net_dev()
        if not self._initialized:
            delta_rx = 0.0
            delta_tx = 0.0
        else:
            delta_rx = float(max(0, rx_bytes - self._prev_net_rx_bytes))
            delta_tx = float(max(0, tx_bytes - self._prev_net_tx_bytes))
        self._prev_net_rx_bytes = rx_bytes
        self._prev_net_tx_bytes = tx_bytes

        self._initialized = True

        disk_metrics = NodeDiskMetrics(disks=disk_entries)

        network_metrics = NodeNetworkMetrics(
            delta_rx_bytes=delta_rx,
            delta_tx_bytes=delta_tx,
        )

        logger.debug(
            f"Node metrics: {len(disk_entries)} disks, "
            f"net=+{delta_rx:.0f}rx/+{delta_tx:.0f}tx"
        )

        return disk_metrics, network_metrics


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

                # ── GPU Temperature ──────────────────────────────────────
                try:
                    temp_celsius = pynvml.nvmlDeviceGetTemperature(
                        handle, pynvml.NVML_TEMPERATURE_GPU
                    )
                except Exception as e:
                    logger.debug(f"Cannot read temperature for GPU {gpu_idx}: {e}")
                    temp_celsius = 0

                # ── GPU Power ────────────────────────────────────────────
                try:
                    power_mw = pynvml.nvmlDeviceGetPowerUsage(handle)
                    power_watts = power_mw / 1000.0  # Convert milliwatts to watts
                except Exception as e:
                    logger.debug(f"Cannot read power for GPU {gpu_idx}: {e}")
                    power_watts = 0.0

                gpu_utils.append(GpuUtilization(
                    gpu_uuid=gpu_uuid,
                    gpu_index=gpu_idx,
                    util_percent=util_percent,
                    mem_used_bytes=mem_info.used,
                    mem_total_bytes=mem_info.total,
                    temperature_celsius=temp_celsius,
                    power_watts=power_watts,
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

        # ── Pod-level Instruments ────────────────────────────────────────

        # CPU: monotonic counter – add() delta each interval
        self.cpu_counter = self.meter.create_counter(
            name="k8s_pod_cpu_usage_seconds_total",
            unit="s",
            description="Total CPU time consumed by Pod (monotonic counter, report delta each interval)",
        )

        # CPU Throttling: monotonic counter – add() delta each interval
        self.cpu_throttled_counter = self.meter.create_counter(
            name="k8s_pod_cpu_throttled_seconds_total",
            unit="s",
            description="Total CPU time throttled for Pod (monotonic counter, report delta each interval)",
        )

        # Memory: observable gauge (point-in-time)
        self.memory_gauge = self.meter.create_observable_gauge(
            name="k8s_pod_memory_usage_bytes",
            unit="By",
            description="Current memory usage of Pod",
            callbacks=[self._cb_memory],
        )

        # Memory Limit: observable gauge
        self.memory_limit_gauge = self.meter.create_observable_gauge(
            name="k8s_pod_memory_limit_bytes",
            unit="By",
            description="Memory limit for Pod (0 if unlimited)",
            callbacks=[self._cb_memory_limit],
        )

        # OOM events: monotonic counter – add() delta each interval
        self.oom_counter = self.meter.create_counter(
            name="k8s_pod_memory_oom_total",
            unit="1",
            description="Total OOM kill events for Pod (monotonic counter, report delta each interval)",
        )

        # Pod VRAM: observable gauge
        self.pod_vram_gauge = self.meter.create_observable_gauge(
            name="k8s_pod_gpu_memory_used_bytes",
            unit="By",
            description="GPU VRAM used by Pod processes",
            callbacks=[self._cb_pod_vram],
        )

        # ── GPU-level Instruments ────────────────────────────────────────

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

        # GPU Temperature: observable gauge
        self.gpu_temp_gauge = self.meter.create_observable_gauge(
            name="k8s_node_gpu_temperature_celsius",
            unit="Cel",
            description="GPU temperature in Celsius",
            callbacks=[self._cb_gpu_temp],
        )

        # GPU Power: observable gauge
        self.gpu_power_gauge = self.meter.create_observable_gauge(
            name="k8s_node_gpu_power_watts",
            unit="W",
            description="GPU power consumption in Watts",
            callbacks=[self._cb_gpu_power],
        )

        # ── Node-level Instruments ───────────────────────────────────────

        # Disk capacity gauges
        self.disk_total_gauge = self.meter.create_observable_gauge(
            name="node_disk_total_bytes",
            unit="By",
            description="Total disk capacity in bytes",
            callbacks=[self._cb_disk_total],
        )

        self.disk_used_gauge = self.meter.create_observable_gauge(
            name="node_disk_used_bytes",
            unit="By",
            description="Used disk space in bytes",
            callbacks=[self._cb_disk_used],
        )

        self.disk_free_gauge = self.meter.create_observable_gauge(
            name="node_disk_free_bytes",
            unit="By",
            description="Free disk space in bytes",
            callbacks=[self._cb_disk_free],
        )

        # Disk I/O counters
        self.disk_read_counter = self.meter.create_counter(
            name="node_disk_read_bytes_total",
            unit="By",
            description="Total bytes read from disk (monotonic counter, report delta each interval)",
        )

        self.disk_write_counter = self.meter.create_counter(
            name="node_disk_write_bytes_total",
            unit="By",
            description="Total bytes written to disk (monotonic counter, report delta each interval)",
        )

        # Network I/O counters
        self.net_rx_counter = self.meter.create_counter(
            name="node_network_receive_bytes_total",
            unit="By",
            description="Total bytes received over network (monotonic counter, report delta each interval)",
        )

        self.net_tx_counter = self.meter.create_counter(
            name="node_network_transmit_bytes_total",
            unit="By",
            description="Total bytes transmitted over network (monotonic counter, report delta each interval)",
        )

        # ── State for observable callbacks ───────────────────────────────
        self._mem_state: Dict[Tuple, int] = {}
        self._mem_limit_state: Dict[Tuple, int] = {}
        self._pod_vram_state: Dict[Tuple, int] = {}
        self._gpu_util_state: Dict[Tuple, int] = {}
        self._gpu_total_state: Dict[Tuple, int] = {}
        self._gpu_used_state: Dict[Tuple, int] = {}
        self._gpu_temp_state: Dict[Tuple, int] = {}
        self._gpu_power_state: Dict[Tuple, float] = {}
        self._disk_total_state: Dict[Tuple, int] = {}
        self._disk_used_state: Dict[Tuple, int] = {}
        self._disk_free_state: Dict[Tuple, int] = {}

        logger.info(f"MetricsExporter ready. OTLP → {otlp_endpoint}")

    # ── Observable callbacks ──────────────────────────────────────────

    def _cb_memory(self, options):
        for labels, value in self._mem_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'namespace', 'pod'], labels
            )))

    def _cb_memory_limit(self, options):
        for labels, value in self._mem_limit_state.items():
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

    def _cb_gpu_temp(self, options):
        for labels, value in self._gpu_temp_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'gpu_uuid', 'gpu_index'], labels
            )))

    def _cb_gpu_power(self, options):
        for labels, value in self._gpu_power_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'gpu_uuid', 'gpu_index'], labels
            )))

    def _cb_disk_total(self, options):
        for labels, value in self._disk_total_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'device', 'mount_point'], labels
            )))

    def _cb_disk_used(self, options):
        for labels, value in self._disk_used_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'device', 'mount_point'], labels
            )))

    def _cb_disk_free(self, options):
        for labels, value in self._disk_free_state.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'device', 'mount_point'], labels
            )))

    # ── Main export ───────────────────────────────────────────────────

    def export(
        self,
        metadata_cache: PodMetadataCache,
        cgroup_metrics: Dict[str, PodCgroupMetrics],
        pod_vram: Dict[str, Dict[str, int]],
        gpu_utils: List[GpuUtilization],
        disk_metrics: Optional[NodeDiskMetrics] = None,
        network_metrics: Optional[NodeNetworkMetrics] = None,
    ):
        # Clear gauge state (re-populated below)
        self._mem_state.clear()
        self._mem_limit_state.clear()
        self._pod_vram_state.clear()
        self._gpu_util_state.clear()
        self._gpu_total_state.clear()
        self._gpu_used_state.clear()
        self._gpu_temp_state.clear()
        self._gpu_power_state.clear()
        self._disk_total_state.clear()
        self._disk_used_state.clear()
        self._disk_free_state.clear()

        # ── CPU, Memory, Throttling & OOM per pod ────────────────────────
        for pod_uid, pm in cgroup_metrics.items():
            meta = metadata_cache.get(pod_uid)
            if not meta:
                continue

            labels = {
                'node': self.node_name,
                'namespace': meta.namespace,
                'pod': meta.pod_name,
            }

            # CPU: add DELTA (not cumulative total) each interval
            if pm.delta_cpu_seconds > 0:
                self.cpu_counter.add(pm.delta_cpu_seconds, labels)

            # CPU Throttling: add DELTA each interval
            if pm.delta_throttled_seconds > 0:
                self.cpu_throttled_counter.add(pm.delta_throttled_seconds, labels)

            # OOM: add DELTA each interval
            if pm.delta_oom_kill > 0:
                self.oom_counter.add(pm.delta_oom_kill, labels)

            key = (self.node_name, meta.namespace, meta.pod_name)
            self._mem_state[key] = pm.memory_bytes
            self._mem_limit_state[key] = pm.memory_limit_bytes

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
            self._gpu_temp_state[key] = gu.temperature_celsius
            self._gpu_power_state[key] = gu.power_watts

        # ── Node Disk metrics ────────────────────────────────────────────
        if disk_metrics:
            for disk in disk_metrics.disks:
                # Key includes device and mount_point for multi-disk support
                disk_key = (self.node_name, disk.device_name, disk.mount_point)
                disk_labels = {
                    'node': self.node_name,
                    'device': disk.device_name,
                    'mount_point': disk.mount_point,
                }
                
                self._disk_total_state[disk_key] = disk.total_bytes
                self._disk_used_state[disk_key] = disk.used_bytes
                self._disk_free_state[disk_key] = disk.free_bytes

                if disk.delta_read_bytes > 0:
                    self.disk_read_counter.add(disk.delta_read_bytes, disk_labels)
                if disk.delta_write_bytes > 0:
                    self.disk_write_counter.add(disk.delta_write_bytes, disk_labels)

        # ── Node Network metrics ─────────────────────────────────────────
        node_labels = {'node': self.node_name}
        if network_metrics:
            if network_metrics.delta_rx_bytes > 0:
                self.net_rx_counter.add(network_metrics.delta_rx_bytes, node_labels)
            if network_metrics.delta_tx_bytes > 0:
                self.net_tx_counter.add(network_metrics.delta_tx_bytes, node_labels)

        disk_count = len(disk_metrics.disks) if disk_metrics else 0
        logger.info(
            f"Exported: {len(cgroup_metrics)} pods (cpu/mem/throttle/oom), "
            f"{len(pod_vram)} pods (vram), "
            f"{len(gpu_utils)} GPUs (util/temp/power), "
            f"{disk_count} disks, net"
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
        self.node_collector = NodeCollector()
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
                disk_metrics, network_metrics = self.node_collector.collect()

                self.exporter.export(
                    self.metadata_cache,
                    cgroup_metrics,
                    pod_vram,
                    gpu_utils,
                    disk_metrics,
                    network_metrics,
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