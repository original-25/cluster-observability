#!/usr/bin/env python3
"""
Debug script - chạy TRONG pod của agent để chuẩn đoán vấn đề NVML và cgroup.

Cách dùng:
  kubectl cp debug_agent.py observability/<pod-name>:/tmp/debug_agent.py
  kubectl exec -n observability <pod-name> -- python3 /tmp/debug_agent.py
"""

import os
import re
import sys
import glob

SEP = "=" * 60


# ─────────────────────────────────────────────────────────────
# 1. Tìm libnvidia-ml.so trên mọi đường dẫn khả thi
# ─────────────────────────────────────────────────────────────
def check_nvml_library():
    print(SEP)
    print("1. NVML LIBRARY SEARCH")
    print(SEP)

    search_paths = [
        "/usr/local/nvidia/lib",
        "/usr/local/nvidia/lib64",
        "/usr/lib/x86_64-linux-gnu",
        "/usr/lib/nvidia",
        "/host-nvidia-lib",
        "/usr/lib",
        "/lib",
    ]

    found = []
    for base in search_paths:
        pattern = os.path.join(base, "libnvidia-ml.so*")
        matches = glob.glob(pattern)
        if matches:
            for m in matches:
                print(f"  [FOUND] {m}")
                found.append(m)
        else:
            print(f"  [MISS]  {base}/libnvidia-ml.so*")

    print(f"\nLD_LIBRARY_PATH = {os.environ.get('LD_LIBRARY_PATH', '(not set)')}")

    if found:
        print("\n→ Library found. Trying pynvml init...")
        try:
            import pynvml
            pynvml.nvmlInit()
            count = pynvml.nvmlDeviceGetCount()
            print(f"  pynvml.nvmlInit() OK – {count} GPU(s) detected")
            for i in range(count):
                h = pynvml.nvmlDeviceGetHandleByIndex(i)
                name = pynvml.nvmlDeviceGetName(h)
                uuid = pynvml.nvmlDeviceGetUUID(h)
                mem  = pynvml.nvmlDeviceGetMemoryInfo(h)
                util = pynvml.nvmlDeviceGetUtilizationRates(h)
                print(f"  GPU {i}: {name}  uuid={uuid}")
                print(f"         mem used={mem.used//1024//1024} MiB / total={mem.total//1024//1024} MiB")
                print(f"         utilization={util.gpu}%")

                procs = pynvml.nvmlDeviceGetComputeRunningProcesses(h)
                print(f"         compute processes: {len(procs)}")
                for p in procs:
                    print(f"           pid={p.pid}  vram={p.usedGpuMemory//1024//1024} MiB")
            pynvml.nvmlShutdown()
        except Exception as e:
            print(f"  pynvml error: {e}")
    else:
        print("\n→ NO library found. Agent cannot talk to GPU without libnvidia-ml.so.1")
        print("  Fix: mount the host directory that contains it (see daemonset.yaml comments)")


# ─────────────────────────────────────────────────────────────
# 2. Kiểm tra cgroup của PID (pass PID từ nvidia-smi trên host)
# ─────────────────────────────────────────────────────────────
def check_pid_cgroup(pid: int):
    print(SEP)
    print(f"2. CGROUP FOR PID {pid}")
    print(SEP)

    try:
        with open(f"/proc/{pid}/cgroup") as f:
            content = f.read()
        print(content)
        # Try to extract pod UID
        for line in content.splitlines():
            if "pod" in line:
                m = re.search(r'pod([a-f0-9_\-]{32,36})', line)
                if m:
                    raw = m.group(1)
                    uid = raw.replace("_", "-")
                    compact = uid.replace("-", "")
                    if len(compact) == 32:
                        uid = f"{compact[:8]}-{compact[8:12]}-{compact[12:16]}-{compact[16:20]}-{compact[20:]}"
                    print(f"  → Normalized pod UID: {uid}")
    except FileNotFoundError:
        print(f"  /proc/{pid}/cgroup not found (process died or PID wrong)")
    except Exception as e:
        print(f"  Error: {e}")


# ─────────────────────────────────────────────────────────────
# 3. In ra danh sách tất cả pod-related cgroup dirs
# ─────────────────────────────────────────────────────────────
def check_cgroup_dirs():
    print(SEP)
    print("3. POD CGROUP DIRS VISIBLE FROM CONTAINER")
    print(SEP)

    CGROUP_ROOT = "/sys/fs/cgroup"
    pod_dirs = []

    for root, dirs, _ in os.walk(CGROUP_ROOT):
        for d in dirs:
            if "pod" in d:
                full = os.path.join(root, d)
                pod_dirs.append(full)

    pod_dirs.sort()
    print(f"  Found {len(pod_dirs)} pod slice dirs:\n")
    for d in pod_dirs:
        # Check if cpu.stat and memory.current exist
        has_cpu = os.path.exists(os.path.join(d, "cpu.stat"))
        has_mem = os.path.exists(os.path.join(d, "memory.current"))
        status = f"cpu={'YES' if has_cpu else 'NO '} mem={'YES' if has_mem else 'NO '}"
        print(f"  [{status}] {d}")

    if not pod_dirs:
        print("  → No pod cgroup dirs found. Is /sys/fs/cgroup mounted correctly?")


# ─────────────────────────────────────────────────────────────
# 4. Quét /proc để tìm pod UIDs
# ─────────────────────────────────────────────────────────────
def check_proc_scan():
    print(SEP)
    print("4. /proc SCAN FOR POD UIDS")
    print(SEP)

    found_uids = set()
    pids = [p for p in os.listdir('/proc') if p.isdigit()]

    for pid_str in pids:
        try:
            with open(f'/proc/{pid_str}/cgroup') as f:
                for line in f:
                    if 'pod' not in line:
                        continue
                    m = re.search(r'pod([a-f0-9_\-]{32,36})', line)
                    if m:
                        raw = m.group(1)
                        uid = raw.replace("_", "-")
                        compact = uid.replace("-", "")
                        if len(compact) == 32:
                            uid = f"{compact[:8]}-{compact[8:12]}-{compact[12:16]}-{compact[16:20]}-{compact[20:]}"
                        found_uids.add(uid)
        except Exception:
            continue

    print(f"  Found {len(found_uids)} unique pod UIDs via /proc scan:")
    for uid in sorted(found_uids):
        print(f"    {uid}")


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    check_nvml_library()

    # Nếu pass PID làm argument (lấy từ nvidia-smi trên host)
    if len(sys.argv) > 1:
        try:
            check_pid_cgroup(int(sys.argv[1]))
        except ValueError:
            print(f"Invalid PID: {sys.argv[1]}")
    else:
        print(SEP)
        print("2. CGROUP FOR SPECIFIC PID")
        print(SEP)
        print("  Tip: chạy lại với PID từ nvidia-smi:")
        print("  python3 /tmp/debug_agent.py <PID>")
        print("  Ví dụ: python3 /tmp/debug_agent.py 35526")

    check_cgroup_dirs()
    check_proc_scan()