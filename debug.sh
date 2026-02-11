#!/bin/bash

echo "=========================================="
echo "Kubernetes GPU Agent - Debug Information"
echo "=========================================="
echo ""

# 1. Check pods in observability namespace
echo "=== 1. Pods in observability namespace ==="
kubectl get pods -n observability -o wide
echo ""

# 2. Check other namespaces for pods
echo "=== 2. All pods in cluster ==="
kubectl get pods --all-namespaces | grep -v "kube-system\|calico-system\|local-path-storage"
echo ""

# 3. Check agent pod logs (last 30 lines)
echo "=== 3. Agent logs (last 30 lines) ==="
AGENT_POD=$(kubectl get pods -n observability -l app=gpu-agent -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
if [ -n "$AGENT_POD" ]; then
    echo "Agent pod: $AGENT_POD"
    kubectl logs -n observability $AGENT_POD --tail=30
else
    echo "No agent pod found!"
fi
echo ""

# 4. Check if agent can access K8s API
echo "=== 4. Test K8s API access from agent ==="
if [ -n "$AGENT_POD" ]; then
    echo "Testing kubectl get pods from inside agent pod..."
    kubectl exec -n observability $AGENT_POD -- python3 -c "
from kubernetes import client, config
try:
    config.load_incluster_config()
    v1 = client.CoreV1Api()
    pods = v1.list_pod_for_all_namespaces(limit=5)
    print(f'Found {len(pods.items)} pods')
    for pod in pods.items:
        print(f'  - {pod.metadata.namespace}/{pod.metadata.name}')
except Exception as e:
    print(f'Error: {e}')
" 2>&1
fi
echo ""

# 5. Check cgroup access
echo "=== 5. Check cgroup access ==="
if [ -n "$AGENT_POD" ]; then
    echo "Checking /sys/fs/cgroup/kubepods.slice/..."
    kubectl exec -n observability $AGENT_POD -- sh -c "
    if [ -d /sys/fs/cgroup/kubepods.slice ]; then
        echo 'kubepods.slice exists'
        ls -la /sys/fs/cgroup/kubepods.slice/ | head -20
    else
        echo 'kubepods.slice NOT FOUND'
        echo 'Checking for alternative paths...'
        ls -la /sys/fs/cgroup/ | head -20
    fi
    " 2>&1
fi
echo ""

# 6. Check GPU access
echo "=== 6. Check GPU access ==="
if [ -n "$AGENT_POD" ]; then
    echo "Testing NVML/GPU access..."
    kubectl exec -n observability $AGENT_POD -- python3 -c "
import pynvml
try:
    pynvml.nvmlInit()
    count = pynvml.nvmlDeviceGetCount()
    print(f'Found {count} GPU(s)')
    for i in range(count):
        handle = pynvml.nvmlDeviceGetHandleByIndex(i)
        name = pynvml.nvmlDeviceGetName(handle)
        uuid = pynvml.nvmlDeviceGetUUID(handle)
        print(f'  GPU {i}: {name} ({uuid})')
    pynvml.nvmlShutdown()
except Exception as e:
    print(f'GPU Error: {e}')
    print('This is OK if no GPU is available')
" 2>&1
fi
echo ""

# 7. Check Mimir connectivity
echo "=== 7. Check Mimir status ==="
kubectl exec -n observability $AGENT_POD -- sh -c "
curl -s http://mimir.observability.svc.cluster.local:8080/ready || echo 'Cannot reach Mimir'
" 2>&1
echo ""

# 8. Check if metrics are in Mimir
echo "=== 8. Query Mimir for metrics ==="
kubectl port-forward -n observability svc/mimir 8080:8080 &
PF_PID=$!
sleep 3

echo "Querying for any metrics..."
curl -s 'http://localhost:8080/prometheus/api/v1/label/__name__/values' | jq -r '.data[]' 2>/dev/null | head -20 || echo "No metrics found or jq not installed"
echo ""

echo "Querying for k8s_pod metrics..."
curl -s 'http://localhost:8080/prometheus/api/v1/query?query=k8s_pod_memory_usage' 2>/dev/null | jq . || echo "No k8s_pod_memory_usage metric"
echo ""

kill $PF_PID 2>/dev/null
wait $PF_PID 2>/dev/null

# 9. Check Alloy logs
echo "=== 9. Alloy logs (last 20 lines) ==="
ALLOY_POD=$(kubectl get pods -n observability -l app=alloy -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
if [ -n "$ALLOY_POD" ]; then
    kubectl logs -n observability $ALLOY_POD --tail=20 2>&1 | grep -i "error\|otlp\|export" || echo "No relevant logs"
else
    echo "No Alloy pod found"
fi
echo ""

# 10. Check Grafana datasource
echo "=== 10. Grafana datasource config ==="
GRAFANA_POD=$(kubectl get pods -n observability -l app=grafana -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
if [ -n "$GRAFANA_POD" ]; then
    kubectl exec -n observability $GRAFANA_POD -- cat /etc/grafana/provisioning/datasources/datasources.yaml 2>&1
else
    echo "No Grafana pod found"
fi
echo ""

# 11. Node information
echo "=== 11. Node information ==="
kubectl get nodes -o wide
echo ""
kubectl describe node | grep -A 5 "Allocated resources" || true
echo ""

# 12. Check cgroup version
echo "=== 12. Cgroup version on node ==="
if [ -n "$AGENT_POD" ]; then
    kubectl exec -n observability $AGENT_POD -- sh -c "
    if mount | grep -q 'cgroup2'; then
        echo 'Using cgroup v2'
        mount | grep cgroup2
    else
        echo 'Using cgroup v1'
        mount | grep cgroup | head -5
    fi
    " 2>&1
fi
echo ""

echo "=========================================="
echo "Debug information collection complete!"
echo "=========================================="
echo ""
echo "Please share this output for troubleshooting."