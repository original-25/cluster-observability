#!/usr/bin/env python3
"""
Kubernetes GPU Observability Agent
High-fidelity metrics collection for CPU, Memory, and GPU VRAM at Pod level
"""

import os
import sys
import time
import logging
import threading
import re
from typing import Dict, Optional, List, Tuple
from dataclasses import dataclass
from collections import defaultdict

import pynvml
from kubernetes import client, config, watch
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.resources import Resource

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class PodMetadata:
    """Pod metadata for enrichment"""
    namespace: str
    pod_name: str
    container_ids: List[str]
    pod_uid: str


@dataclass
class MetricData:
    """Container for collected metrics"""
    cpu_usage_seconds: float
    memory_bytes: int
    gpu_memory_bytes: int
    gpu_uuid: Optional[str]


class PodMetadataCache:
    """Thread-safe cache for Pod metadata from K8s API"""
    
    def __init__(self, node_name: str):
        self.node_name = node_name
        self.cache: Dict[str, PodMetadata] = {}
        self.lock = threading.Lock()
        self.v1 = client.CoreV1Api()
        
    def start_watch(self):
        """Start watching Pod events in background thread"""
        thread = threading.Thread(target=self._watch_pods, daemon=True)
        thread.start()
        logger.info(f"Started Pod metadata watcher for node: {self.node_name}")
        
    def _watch_pods(self):
        """Watch Pod events and update cache"""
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
        """Add or update Pod in cache"""
        container_ids = []
        if pod.status.container_statuses:
            for container in pod.status.container_statuses:
                if container.container_id:
                    # Extract container ID from format: containerd://abc123
                    cid = container.container_id.split('://')[-1]
                    container_ids.append(cid)
        
        metadata = PodMetadata(
            namespace=pod.metadata.namespace,
            pod_name=pod.metadata.name,
            container_ids=container_ids,
            pod_uid=pod.metadata.uid
        )
        
        with self.lock:
            self.cache[pod.metadata.uid] = metadata
            logger.debug(f"Added pod to cache: {pod.metadata.namespace}/{pod.metadata.name} (UID: {pod.metadata.uid})")
            
    def _remove_pod(self, pod_uid: str):
        """Remove Pod from cache"""
        with self.lock:
            self.cache.pop(pod_uid, None)
            
    def get(self, pod_uid: str) -> Optional[PodMetadata]:
        """Get Pod metadata by UID"""
        with self.lock:
            return self.cache.get(pod_uid)
            
    def get_all_uids(self) -> List[str]:
        """Get all cached Pod UIDs"""
        with self.lock:
            return list(self.cache.keys())


class CgroupCollector:
    """Collect CPU and Memory metrics from cgroup v2 - DEBUG VERSION"""
    
    CGROUP_ROOT = "/sys/fs/cgroup"
    KUBEPODS_SLICE = "kubepods.slice"
    
    def __init__(self, metadata_cache: PodMetadataCache):
        self.metadata_cache = metadata_cache
        self.previous_cpu = {}
        
    def _find_pod_cgroups_via_proc(self) -> Dict[str, str]:
        """
        Find pod cgroups by checking /proc for running processes
        FIX: Handle both dashed (standard) and dashless (systemd) UUIDs
        """
        pod_cgroups = {}
        
        try:
            # Quét nhanh các thư mục số trong /proc
            pids = [p for p in os.listdir('/proc') if p.isdigit()]
            
            for pid_str in pids: 
                try:
                    cgroup_file = f'/proc/{pid_str}/cgroup'
                    with open(cgroup_file, 'r') as f:
                        content = f.read()
                    
                    for line in content.split('\n'):
                        if 'pod' in line:
                            # Regex bắt cả trường hợp có _ hoặc - hoặc dính liền
                            match = re.search(r'pod[-_]?([a-f0-9\-_]+)', line)
                            if match:
                                raw_uid = match.group(1)
                                # 1. Xử lý dấu gạch dưới (systemd hay biến - thành _)
                                clean_uid = raw_uid.replace('_', '-')
                                
                                # 2. LOGIC FIX QUAN TRỌNG: Re-format UUID nếu bị mất dấu gạch ngang
                                # UUID chuẩn có 36 ký tự (32 hex + 4 gạch). Nếu chỉ có 32, nghĩa là mất gạch.
                                if len(clean_uid) == 32 and '-' not in clean_uid:
                                    pod_uid = f"{clean_uid[:8]}-{clean_uid[8:12]}-{clean_uid[12:16]}-{clean_uid[16:20]}-{clean_uid[20:]}"
                                else:
                                    pod_uid = clean_uid

                                # Lấy đường dẫn file path
                                parts = line.split('::')
                                if len(parts) == 2:
                                    cgroup_path = parts[1].strip()
                                    fs_path = os.path.join(self.CGROUP_ROOT, cgroup_path.lstrip('/'))
                                    
                                    # Tìm đúng thư mục cha (pod level)
                                    pod_path = fs_path
                                    # Logic lùi thư mục đến khi tìm thấy thư mục chứa chuỗi UID gốc
                                    while len(pod_path) > len(self.CGROUP_ROOT):
                                        dirname = os.path.basename(pod_path)
                                        # So sánh lỏng lẻo hơn: chỉ cần dirname chứa raw_uid
                                        if raw_uid in dirname:
                                            break
                                        if 'pod' in dirname and pod_uid in dirname: # Trường hợp dirname đã có gạch
                                            break
                                        pod_path = os.path.dirname(pod_path)
                                    
                                    # Lưu vào map nếu chưa có
                                    if pod_uid not in pod_cgroups:
                                        # Kiểm tra nhanh xem UID này có tồn tại trong K8s Cache không
                                        if self.metadata_cache.get(pod_uid):
                                            pod_cgroups[pod_uid] = pod_path
                                            # Logger debug 1 lần để xác nhận fix thành công
                                            if not hasattr(self, '_success_log_printed'):
                                                logger.info(f"FIXED UID SUCCESS: Raw '{raw_uid}' -> Formatted '{pod_uid}'")
                                                self._success_log_printed = True
                                    
                except (FileNotFoundError, PermissionError):
                    continue
                except Exception:
                    continue
                    
        except Exception as e:
            logger.error(f"Error scanning /proc: {e}")
            
        return pod_cgroups

    def collect(self) -> Dict[str, Tuple[float, int]]:
        """
        Collect CPU and Memory metrics with DEBUG LOGS
        """
        metrics = {}
        
        try:
            # 1. Lấy danh sách UID từ API (Nguồn chuẩn)
            api_uids = set(self.metadata_cache.get_all_uids())
            
            # 2. Lấy danh sách UID từ Cgroup (Nguồn thực tế trên disk)
            found_cgroups = self._find_pod_cgroups_via_proc()
            cgroup_uids = set(found_cgroups.keys())

            # --- DEBUG BLOCK: SO SÁNH 2 DANH SÁCH ---
            logger.info("="*40)
            logger.info(f"DEBUG COMPARE: API vs Cgroups")
            logger.info(f"1. API Cache ({len(api_uids)} pods): {list(api_uids)[:3]} ...") # Chỉ in 3 cái đầu
            logger.info(f"2. Cgroup Found ({len(cgroup_uids)} pods): {list(cgroup_uids)[:3]} ...") # Chỉ in 3 cái đầu
            
            # Tìm những thằng có trong Cgroup nhưng KHÔNG khớp với API
            mismatch = cgroup_uids - api_uids
            if mismatch:
                logger.warning(f"MISMATCH DETECTED! Found {len(mismatch)} pods in cgroup not in API.")
                logger.warning(f"Examples of mismatch UIDs: {list(mismatch)[:3]}")
                logger.warning("Check if underscores (_) need to be hyphens (-) or vice versa.")
            
            # Tìm những thằng khớp nhau (Match)
            matched = api_uids.intersection(cgroup_uids)
            logger.info(f"MATCHED COUNT: {len(matched)} / {len(api_uids)}")
            logger.info("="*40)
            # ----------------------------------------

            if found_cgroups:
                for pod_uid, cgroup_path in found_cgroups.items():
                    if not self.metadata_cache.get(pod_uid):
                        continue
                        
                    cpu_seconds = self._read_cpu_stat(cgroup_path)
                    memory_bytes = self._read_memory_current(cgroup_path)
                    
                    if cpu_seconds is not None and memory_bytes is not None:
                        metrics[pod_uid] = (cpu_seconds, memory_bytes)
            
        except Exception as e:
            logger.error(f"Error collecting metrics: {e}", exc_info=True)
            
        return metrics

    def _read_cpu_stat(self, cgroup_path: str) -> Optional[float]:
        try:
            # Thêm debug path nếu không đọc được file
            cpu_stat_path = os.path.join(cgroup_path, 'cpu.stat')
            with open(cpu_stat_path, 'r') as f:
                for line in f:
                    if line.startswith('usage_usec'):
                        usec = int(line.split()[1])
                        return usec / 1_000_000
        except FileNotFoundError:
            # logger.debug(f"File not found: {cpu_stat_path}") 
            pass
        except Exception:
            pass
        return None
        
    def _read_memory_current(self, cgroup_path: str) -> Optional[int]:
        try:
            mem_path = os.path.join(cgroup_path, 'memory.current')
            with open(mem_path, 'r') as f:
                return int(f.read().strip())
        except Exception:
            pass
        return None


class GPUInspector:
    """Collect GPU VRAM metrics using NVML"""
    
    def __init__(self, metadata_cache: PodMetadataCache):
        self.metadata_cache = metadata_cache
        self.pid_cache: Dict[int, str] = {}  # pid -> pod_uid
        self.initialized = False
        
        try:
            pynvml.nvmlInit()
            self.device_count = pynvml.nvmlDeviceGetCount()
            self.initialized = True
            logger.info(f"NVML initialized. Found {self.device_count} GPU(s)")
        except Exception as e:
            logger.warning(f"Failed to initialize NVML: {e}")
            self.device_count = 0
            
    def collect(self) -> Dict[str, Dict[str, int]]:
        """
        Collect GPU VRAM usage per Pod
        Returns: {pod_uid: {gpu_uuid: vram_bytes}}
        """
        if not self.initialized:
            return {}
            
        pod_gpu_metrics = defaultdict(lambda: defaultdict(int))
        
        try:
            for gpu_idx in range(self.device_count):
                handle = pynvml.nvmlDeviceGetHandleByIndex(gpu_idx)
                gpu_uuid = pynvml.nvmlDeviceGetUUID(handle)
                
                # Get running processes on this GPU
                try:
                    processes = pynvml.nvmlDeviceGetComputeRunningProcesses(handle)
                except Exception as e:
                    logger.debug(f"Error getting processes for GPU {gpu_idx}: {e}")
                    continue
                    
                for proc in processes:
                    pid = proc.pid
                    used_memory = proc.usedGpuMemory
                    
                    # Map PID to Pod UID
                    pod_uid = self._map_pid_to_pod(pid)
                    
                    if pod_uid:
                        pod_gpu_metrics[pod_uid][gpu_uuid] += used_memory
                        
        except Exception as e:
            logger.error(f"Error collecting GPU metrics: {e}")
            
        return pod_gpu_metrics
        
    def _map_pid_to_pod(self, pid: int) -> Optional[str]:
        """Map process PID to Pod UID via /proc/<pid>/cgroup"""
        
        # Check cache first
        if pid in self.pid_cache:
            return self.pid_cache[pid]
            
        try:
            cgroup_path = f"/proc/{pid}/cgroup"
            with open(cgroup_path, 'r') as f:
                content = f.read()
                
            # Parse Pod UID from cgroup content
            # Example line: 0::/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod<UID>.slice
            for line in content.split('\n'):
                if 'pod' in line:
                    match = re.search(r'pod([a-f0-9\-_]+)', line)
                    if match:
                        pod_uid = match.group(1).replace('_', '-')
                        
                        # Verify Pod exists in cache
                        if self.metadata_cache.get(pod_uid):
                            self.pid_cache[pid] = pod_uid
                            return pod_uid
                            
        except FileNotFoundError:
            # Process died, remove from cache if exists
            self.pid_cache.pop(pid, None)
        except Exception as e:
            logger.debug(f"Error mapping PID {pid} to Pod: {e}")
            
        return None
        
    def get_gpu_info(self) -> List[Dict]:
        """Get total GPU memory for each GPU"""
        if not self.initialized:
            return []
            
        gpu_info = []
        for gpu_idx in range(self.device_count):
            try:
                handle = pynvml.nvmlDeviceGetHandleByIndex(gpu_idx)
                gpu_uuid = pynvml.nvmlDeviceGetUUID(handle)
                memory_info = pynvml.nvmlDeviceGetMemoryInfo(handle)
                name = pynvml.nvmlDeviceGetName(handle)
                
                gpu_info.append({
                    'index': gpu_idx,
                    'uuid': gpu_uuid,
                    'name': name,
                    'total_memory': memory_info.total
                })
            except Exception as e:
                logger.error(f"Error getting GPU {gpu_idx} info: {e}")
                
        return gpu_info
        
    def cleanup(self):
        """Shutdown NVML"""
        if self.initialized:
            try:
                pynvml.nvmlShutdown()
            except:
                pass


class MetricsExporter:
    """Export metrics via OpenTelemetry"""
    
    def __init__(self, node_name: str, otlp_endpoint: str = "localhost:4317"):
        self.node_name = node_name
        
        # Configure OTLP exporter
        resource = Resource.create({
            "service.name": "k8s-gpu-agent",
            "node.name": node_name
        })
        
        exporter = OTLPMetricExporter(endpoint=otlp_endpoint, insecure=True)
        reader = PeriodicExportingMetricReader(exporter, export_interval_millis=10000)
        provider = MeterProvider(resource=resource, metric_readers=[reader])
        metrics.set_meter_provider(provider)
        
        self.meter = metrics.get_meter("k8s.pod.metrics")
        
        # Create metric instruments
        self.cpu_counter = self.meter.create_counter(
            name="k8s.pod.cpu.usage_seconds",
            unit="s",
            description="Total CPU time used by Pod"
        )
        
        self.memory_gauge = self.meter.create_observable_gauge(
            name="k8s.pod.memory.usage",
            unit="By",
            description="Memory usage by Pod",
            callbacks=[self._observe_memory]
        )
        
        self.gpu_memory_gauge = self.meter.create_observable_gauge(
            name="k8s.pod.gpu.memory_used",
            unit="By",
            description="GPU VRAM used by Pod",
            callbacks=[self._observe_gpu_memory]
        )
        
        self.node_gpu_total_gauge = self.meter.create_observable_gauge(
            name="k8s.node.gpu.total_memory",
            unit="By",
            description="Total GPU VRAM on node",
            callbacks=[self._observe_node_gpu_total]
        )
        
        # Data storage for observable gauges
        self.current_memory: Dict[Tuple, int] = {}
        self.current_gpu_memory: Dict[Tuple, int] = {}
        self.gpu_total_memory: Dict[str, int] = {}
        
        logger.info(f"Metrics exporter initialized. OTLP endpoint: {otlp_endpoint}")
        
    def _observe_memory(self, options):
        """Callback for memory gauge"""
        for labels, value in self.current_memory.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'namespace', 'pod'], labels
            )))
            
    def _observe_gpu_memory(self, options):
        """Callback for GPU memory gauge"""
        for labels, value in self.current_gpu_memory.items():
            yield metrics.Observation(value, dict(zip(
                ['node', 'namespace', 'pod', 'gpu_uuid'], labels
            )))
            
    def _observe_node_gpu_total(self, options):
        """Callback for node GPU total memory"""
        for gpu_uuid, total in self.gpu_total_memory.items():
            yield metrics.Observation(total, {
                'node': self.node_name,
                'gpu_uuid': gpu_uuid
            })
            
    def export_metrics(
        self,
        metadata_cache: PodMetadataCache,
        cgroup_metrics: Dict[str, Tuple[float, int]],
        gpu_metrics: Dict[str, Dict[str, int]],
        gpu_info: List[Dict]
    ):
        """Export all collected metrics"""
        
        # Clear current data
        self.current_memory.clear()
        self.current_gpu_memory.clear()
        
        # Update GPU total memory
        for gpu in gpu_info:
            self.gpu_total_memory[gpu['uuid']] = gpu['total_memory']
        
        # Export CPU and Memory metrics
        for pod_uid, (cpu_seconds, memory_bytes) in cgroup_metrics.items():
            metadata = metadata_cache.get(pod_uid)
            if not metadata:
                continue
                
            labels = {
                'node': self.node_name,
                'namespace': metadata.namespace,
                'pod': metadata.pod_name
            }
            
            # CPU counter
            self.cpu_counter.add(cpu_seconds, labels)
            
            # Memory gauge (store for observable callback)
            self.current_memory[(
                self.node_name,
                metadata.namespace,
                metadata.pod_name
            )] = memory_bytes
            
        # Export GPU metrics
        for pod_uid, gpu_data in gpu_metrics.items():
            metadata = metadata_cache.get(pod_uid)
            if not metadata:
                continue
                
            for gpu_uuid, vram_bytes in gpu_data.items():
                self.current_gpu_memory[(
                    self.node_name,
                    metadata.namespace,
                    metadata.pod_name,
                    gpu_uuid
                )] = vram_bytes


class ObservabilityAgent:
    """Main agent orchestrator"""
    
    def __init__(self, collection_interval: int = 10):
        self.node_name = os.getenv('NODE_NAME', 'unknown-node')
        self.collection_interval = collection_interval
        
        # Initialize components
        self.metadata_cache = PodMetadataCache(self.node_name)
        self.cgroup_collector = CgroupCollector(self.metadata_cache)
        self.gpu_inspector = GPUInspector(self.metadata_cache)
        self.exporter = MetricsExporter(
            self.node_name,
            otlp_endpoint=os.getenv('OTLP_ENDPOINT', 'localhost:4317')
        )
        
        self.running = False
        
    def start(self):
        """Start the agent"""
        logger.info(f"Starting Observability Agent on node: {self.node_name}")
        
        # Start metadata watcher
        self.metadata_cache.start_watch()
        
        # Wait for initial Pod discovery
        time.sleep(5)
        
        # Start collection loop
        self.running = True
        self._collection_loop()
        
    def stop(self):
        """Stop the agent"""
        logger.info("Stopping Observability Agent")
        self.running = False
        self.gpu_inspector.cleanup()
        
    def _collection_loop(self):
        """Main collection loop"""
        while self.running:
            try:
                start_time = time.time()
                
                # Log cache status
                cached_pods = self.metadata_cache.get_all_uids()
                logger.debug(f"Metadata cache has {len(cached_pods)} pods")
                
                # Collect metrics
                cgroup_metrics = self.cgroup_collector.collect()
                gpu_metrics = self.gpu_inspector.collect()
                gpu_info = self.gpu_inspector.get_gpu_info()
                
                # Export metrics
                self.exporter.export_metrics(
                    self.metadata_cache,
                    cgroup_metrics,
                    gpu_metrics,
                    gpu_info
                )
                
                # Log statistics
                logger.info(
                    f"Collected metrics: "
                    f"{len(cgroup_metrics)} Pods (CPU/Mem), "
                    f"{sum(len(v) for v in gpu_metrics.values())} GPU allocations, "
                    f"{len(gpu_info)} GPUs"
                )
                
                if len(cached_pods) > 0 and len(cgroup_metrics) == 0:
                    logger.warning(
                        f"Cache has {len(cached_pods)} pods but found 0 in cgroups. "
                        f"This may indicate a cgroup path issue."
                    )
                
                # Sleep for remaining interval
                elapsed = time.time() - start_time
                sleep_time = max(0, self.collection_interval - elapsed)
                time.sleep(sleep_time)
                
            except Exception as e:
                logger.error(f"Error in collection loop: {e}", exc_info=True)
                time.sleep(5)


def main():
    """Main entry point"""
    
    # Load K8s config
    try:
        # Try in-cluster config first
        config.load_incluster_config()
        logger.info("Loaded in-cluster Kubernetes config")
    except:
        try:
            # Fall back to kubeconfig
            config.load_kube_config()
            logger.info("Loaded kubeconfig")
        except Exception as e:
            logger.error(f"Failed to load Kubernetes config: {e}")
            sys.exit(1)
    
    # Create and start agent
    agent = ObservabilityAgent(collection_interval=10)
    
    try:
        agent.start()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    finally:
        agent.stop()


if __name__ == '__main__':
    main()