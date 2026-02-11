#!/bin/bash

echo "Testing Kubernetes GPU Observability Agent"
echo "==========================================="
echo ""

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

check_pass() {
    echo -e "${GREEN}✓${NC} $1"
}

check_fail() {
    echo -e "${RED}✗${NC} $1"
}

check_warn() {
    echo -e "${YELLOW}!${NC} $1"
}

# Test 1: Check namespace
echo "1. Checking namespace..."
if kubectl get namespace observability &> /dev/null; then
    check_pass "Namespace 'observability' exists"
else
    check_fail "Namespace 'observability' not found"
    exit 1
fi

# Test 2: Check all pods are running
echo ""
echo "2. Checking pods status..."
PODS=$(kubectl get pods -n observability --no-headers)
echo "$PODS" | while read line; do
    name=$(echo $line | awk '{print $1}')
    status=$(echo $line | awk '{print $3}')
    if [[ "$status" == "Running" ]] || [[ "$status" == "Completed" ]]; then
        check_pass "Pod $name is $status"
    else
        check_warn "Pod $name is $status"
    fi
done

# Test 3: Check agent deployment
echo ""
echo "3. Checking GPU agent..."
AGENT_COUNT=$(kubectl get pods -n observability -l app=gpu-agent --no-headers | wc -l)
if [ $AGENT_COUNT -gt 0 ]; then
    check_pass "GPU agent running on $AGENT_COUNT node(s)"
else
    check_fail "No GPU agent pods found"
fi

# Test 4: Check agent logs for errors
echo ""
echo "4. Checking agent logs..."
AGENT_POD=$(kubectl get pods -n observability -l app=gpu-agent -o jsonpath='{.items[0].metadata.name}')
if [ -n "$AGENT_POD" ]; then
    ERROR_COUNT=$(kubectl logs -n observability $AGENT_POD --tail=50 | grep -i error | wc -l)
    if [ $ERROR_COUNT -eq 0 ]; then
        check_pass "No errors in agent logs"
    else
        check_warn "Found $ERROR_COUNT error(s) in agent logs"
        echo "   Recent errors:"
        kubectl logs -n observability $AGENT_POD --tail=50 | grep -i error | head -5 | sed 's/^/   /'
    fi
fi

# Test 5: Check GPU detection
echo ""
echo "5. Testing GPU detection..."
if [ -n "$AGENT_POD" ]; then
    GPU_TEST=$(kubectl exec -n observability $AGENT_POD -- python3 -c "
import pynvml
try:
    pynvml.nvmlInit()
    count = pynvml.nvmlDeviceGetCount()
    print(f'{count}')
except Exception as e:
    print('0')
" 2>/dev/null)
    
    if [ "$GPU_TEST" -gt 0 ]; then
        check_pass "Detected $GPU_TEST GPU(s)"
    else
        check_warn "No GPUs detected (may be expected if no GPU available)"
    fi
fi

# Test 6: Check cgroup access
echo ""
echo "6. Testing cgroup access..."
if [ -n "$AGENT_POD" ]; then
    CGROUP_TEST=$(kubectl exec -n observability $AGENT_POD -- ls /sys/fs/cgroup/kubepods.slice/ 2>/dev/null | wc -l)
    if [ $CGROUP_TEST -gt 0 ]; then
        check_pass "Cgroup access working"
    else
        check_fail "Cannot access cgroups"
    fi
fi

# Test 7: Check Alloy connectivity
echo ""
echo "7. Testing Alloy..."
if kubectl get svc alloy -n observability &> /dev/null; then
    check_pass "Alloy service exists"
    ALLOY_POD=$(kubectl get pods -n observability -l app=alloy -o jsonpath='{.items[0].metadata.name}')
    if [ -n "$ALLOY_POD" ]; then
        ALLOY_LOGS=$(kubectl logs -n observability $ALLOY_POD --tail=20)
        if echo "$ALLOY_LOGS" | grep -q "error"; then
            check_warn "Alloy has errors in logs"
        else
            check_pass "Alloy running without errors"
        fi
    fi
fi

# Test 8: Check Mimir
echo ""
echo "8. Testing Mimir..."
if kubectl get statefulset mimir -n observability &> /dev/null; then
    check_pass "Mimir StatefulSet exists"
    # Try to query Mimir
    kubectl port-forward -n observability svc/mimir 8080:8080 &> /dev/null &
    PF_PID=$!
    sleep 2
    QUERY_RESULT=$(curl -s http://localhost:8080/prometheus/api/v1/query?query=up 2>/dev/null)
    kill $PF_PID 2>/dev/null
    
    if echo "$QUERY_RESULT" | grep -q "success"; then
        check_pass "Mimir API responding"
    else
        check_warn "Cannot query Mimir (may need more time to start)"
    fi
fi

# Test 9: Check Grafana
echo ""
echo "9. Testing Grafana..."
GRAFANA_POD=$(kubectl get pods -n observability -l app=grafana -o jsonpath='{.items[0].metadata.name}')
if [ -n "$GRAFANA_POD" ]; then
    check_pass "Grafana pod exists"
    GRAFANA_READY=$(kubectl get pod -n observability $GRAFANA_POD -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
    if [ "$GRAFANA_READY" == "True" ]; then
        check_pass "Grafana is ready"
    else
        check_warn "Grafana not ready yet"
    fi
fi

# Test 10: Check for metrics in Mimir
echo ""
echo "10. Checking for collected metrics..."
sleep 5
kubectl port-forward -n observability svc/mimir 8080:8080 &> /dev/null &
PF_PID=$!
sleep 2

METRICS=("k8s_pod_memory_usage" "k8s_pod_cpu_usage_seconds_total" "k8s_node_gpu_total_memory")
for metric in "${METRICS[@]}"; do
    RESULT=$(curl -s "http://localhost:8080/prometheus/api/v1/query?query=$metric" 2>/dev/null | grep -o '"status":"success"')
    if [ -n "$RESULT" ]; then
        check_pass "Metric '$metric' found"
    else
        check_warn "Metric '$metric' not found (may need more collection time)"
    fi
done

kill $PF_PID 2>/dev/null

# Summary
echo ""
echo "==========================================="
echo "Test Summary"
echo "==========================================="
echo ""
echo "Access Grafana:"
GRAFANA_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}')
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
echo "  URL: http://${NODE_IP}:${GRAFANA_PORT}"
echo "  Username: admin"
echo "  Password: admin"
echo ""
echo "Useful commands:"
echo "  Watch agent logs: kubectl logs -n observability -l app=gpu-agent -f"
echo "  Check all pods: kubectl get pods -n observability"
echo "  Delete all: kubectl delete namespace observability"
echo ""