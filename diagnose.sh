#!/bin/bash

echo "=========================================="
echo "GPU Agent Diagnostic Tool"
echo "=========================================="
echo ""

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_section() {
    echo -e "${BLUE}=== $1 ===${NC}"
}

print_pass() {
    echo -e "${GREEN}✓${NC} $1"
}

print_fail() {
    echo -e "${RED}✗${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}!${NC} $1"
}

# Check 1: Deployment order
print_section "1. Checking Deployment Order"
echo ""

AGENT_POD=$(kubectl get pods -n observability -l app=gpu-agent -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
ALLOY_POD=$(kubectl get pods -n observability -l app=alloy -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)

if [ -n "$AGENT_POD" ] && [ -n "$ALLOY_POD" ]; then
    AGENT_START=$(kubectl get pod -n observability $AGENT_POD -o jsonpath='{.status.startTime}')
    ALLOY_START=$(kubectl get pod -n observability $ALLOY_POD -o jsonpath='{.status.startTime}')
    
    echo "Agent started: $AGENT_START"
    echo "Alloy started: $ALLOY_START"
    
    if [[ "$AGENT_START" < "$ALLOY_START" ]]; then
        print_fail "Agent started BEFORE Alloy (this causes OTLP errors)"
        echo "  Solution: Deploy Alloy before Agent"
    else
        print_pass "Alloy started before Agent (correct order)"
    fi
else
    print_warn "Cannot determine pod start times"
fi

# Check 2: Alloy Service and Endpoints
print_section "2. Checking Alloy Service Configuration"
echo ""

if kubectl get svc alloy -n observability &>/dev/null; then
    print_pass "Alloy service exists"
    
    # Check port 4317
    PORT_4317=$(kubectl get svc alloy -n observability -o jsonpath='{.spec.ports[?(@.name=="otlp-grpc")].port}' 2>/dev/null)
    if [ "$PORT_4317" == "4317" ]; then
        print_pass "OTLP gRPC port 4317 configured"
    else
        print_fail "Port 4317 not found in Alloy service"
        echo "  Current ports:"
        kubectl get svc alloy -n observability -o jsonpath='{.spec.ports[*].port}' | tr ' ' '\n' | sed 's/^/    /'
    fi
    
    # Check endpoints
    ENDPOINTS=$(kubectl get endpoints alloy -n observability -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null)
    if [ -n "$ENDPOINTS" ]; then
        print_pass "Alloy has endpoints: $ENDPOINTS"
    else
        print_fail "Alloy service has NO endpoints (pod not ready)"
    fi
else
    print_fail "Alloy service does not exist"
fi

# Check 3: DNS Resolution from Agent
print_section "3. Testing DNS Resolution from Agent"
echo ""

if [ -n "$AGENT_POD" ]; then
    DNS_TEST=$(kubectl exec -n observability $AGENT_POD -- nslookup alloy.observability.svc.cluster.local 2>&1)
    if echo "$DNS_TEST" | grep -q "Address"; then
        print_pass "DNS resolution works"
        echo "$DNS_TEST" | grep "Address" | sed 's/^/  /'
    else
        print_fail "DNS resolution failed"
        echo "$DNS_TEST" | sed 's/^/  /'
    fi
else
    print_warn "No agent pod to test"
fi

# Check 4: Network connectivity
print_section "4. Testing Network Connectivity"
echo ""

if [ -n "$AGENT_POD" ]; then
    PING_TEST=$(kubectl exec -n observability $AGENT_POD -- nc -zv alloy.observability.svc.cluster.local 4317 2>&1 || echo "failed")
    if echo "$PING_TEST" | grep -q "succeeded\|open"; then
        print_pass "Port 4317 is reachable"
    else
        print_fail "Cannot connect to Alloy port 4317"
        echo "  $PING_TEST"
    fi
fi

# Check 5: Alloy logs
print_section "5. Checking Alloy Logs for Errors"
echo ""

if [ -n "$ALLOY_POD" ]; then
    ALLOY_ERRORS=$(kubectl logs -n observability $ALLOY_POD --tail=50 | grep -i "error" | wc -l)
    if [ $ALLOY_ERRORS -eq 0 ]; then
        print_pass "No errors in Alloy logs"
    else
        print_warn "Found $ALLOY_ERRORS error(s) in Alloy logs"
        kubectl logs -n observability $ALLOY_POD --tail=50 | grep -i "error" | head -3 | sed 's/^/  /'
    fi
fi

# Check 6: Agent OTLP errors
print_section "6. Checking Agent OTLP Connection Errors"
echo ""

if [ -n "$AGENT_POD" ]; then
    OTLP_ERRORS=$(kubectl logs -n observability $AGENT_POD --tail=100 | grep "UNAVAILABLE" | wc -l)
    if [ $OTLP_ERRORS -eq 0 ]; then
        print_pass "No OTLP connection errors"
    else
        print_fail "Found $OTLP_ERRORS UNAVAILABLE error(s)"
        echo "  Recent errors:"
        kubectl logs -n observability $AGENT_POD --tail=100 | grep "UNAVAILABLE" | tail -3 | sed 's/^/    /'
        echo ""
        echo "  Possible causes:"
        echo "    1. Alloy was not ready when agent started"
        echo "    2. Alloy port 4317 not exposed"
        echo "    3. Network policy blocking traffic"
        echo ""
        echo "  Solutions:"
        echo "    - Restart agent: kubectl rollout restart daemonset/gpu-agent -n observability"
        echo "    - Or redeploy in correct order using deploy-fixed.sh"
    fi
fi

# Check 7: GPU Detection
print_section "7. Checking GPU Detection"
echo ""

if [ -n "$AGENT_POD" ]; then
    # Check if container has GPU access
    GPU_LIMITS=$(kubectl get pod -n observability $AGENT_POD -o jsonpath='{.spec.containers[0].resources.limits.nvidia\.com/gpu}' 2>/dev/null)
    
    if [ -n "$GPU_LIMITS" ]; then
        print_pass "GPU resource limit configured: $GPU_LIMITS"
    else
        print_warn "No GPU resource limit in pod spec"
        echo "  The pod might not have access to GPU devices"
    fi
    
    # Try to detect GPU
    echo ""
    echo "Attempting GPU detection in container..."
    GPU_TEST=$(kubectl exec -n observability $AGENT_POD -- python3 -c "
import pynvml
try:
    pynvml.nvmlInit()
    count = pynvml.nvmlDeviceGetCount()
    if count > 0:
        print(f'SUCCESS: Detected {count} GPU(s)')
        for i in range(count):
            handle = pynvml.nvmlDeviceGetHandleByIndex(i)
            name = pynvml.nvmlDeviceGetName(handle)
            print(f'  GPU {i}: {name}')
    else:
        print('WARN: NVML initialized but no GPUs found')
except Exception as e:
    print(f'ERROR: {str(e)}')
" 2>&1)
    
    echo "$GPU_TEST"
    
    if echo "$GPU_TEST" | grep -q "SUCCESS"; then
        print_pass "GPU detection successful"
    elif echo "$GPU_TEST" | grep -q "WARN"; then
        print_warn "NVML works but no GPU detected (may be expected)"
    else
        print_fail "GPU detection failed"
        echo ""
        echo "  Common causes:"
        echo "    1. No NVIDIA GPU on node"
        echo "    2. NVIDIA device plugin not installed"
        echo "    3. Container runtime not configured for GPU"
        echo "    4. Missing nvidia.com/gpu resource request"
        echo ""
        echo "  To check node GPU:"
        echo "    kubectl get nodes -o yaml | grep -i nvidia"
    fi
else
    print_warn "No agent pod to test GPU"
fi

# Check 8: Node GPU availability
print_section "8. Checking Node GPU Resources"
echo ""

GPU_NODES=$(kubectl get nodes -o json | jq -r '.items[] | select(.status.capacity["nvidia.com/gpu"] != null) | .metadata.name' 2>/dev/null)

if [ -n "$GPU_NODES" ]; then
    print_pass "GPU-enabled nodes found:"
    echo "$GPU_NODES" | sed 's/^/  /'
    
    for node in $GPU_NODES; do
        CAPACITY=$(kubectl get node $node -o jsonpath='{.status.capacity.nvidia\.com/gpu}')
        ALLOCATABLE=$(kubectl get node $node -o jsonpath='{.status.allocatable.nvidia\.com/gpu}')
        echo "  $node: capacity=$CAPACITY, allocatable=$ALLOCATABLE"
    done
else
    print_warn "No GPU-enabled nodes found in cluster"
    echo "  This is expected if running without GPU hardware"
    echo "  The agent will still collect CPU/memory metrics"
fi

# Summary
print_section "Summary and Recommendations"
echo ""

ISSUES_FOUND=0

# OTLP connectivity
if [ -n "$AGENT_POD" ]; then
    OTLP_CHECK=$(kubectl logs -n observability $AGENT_POD --tail=50 | grep "UNAVAILABLE" | wc -l)
    if [ $OTLP_CHECK -gt 0 ]; then
        echo "❌ ISSUE: OTLP connectivity problems detected"
        echo "   Fix: kubectl rollout restart daemonset/gpu-agent -n observability"
        echo "   Or: Use deploy-fixed.sh to redeploy in correct order"
        echo ""
        ISSUES_FOUND=$((ISSUES_FOUND + 1))
    fi
fi

# GPU detection
if [ -n "$AGENT_POD" ]; then
    GPU_CHECK=$(kubectl exec -n observability $AGENT_POD -- python3 -c "import pynvml; pynvml.nvmlInit(); print(pynvml.nvmlDeviceGetCount())" 2>/dev/null || echo "0")
    if [ "$GPU_CHECK" == "0" ]; then
        echo "⚠️  INFO: No GPU detected"
        echo "   This is normal if:"
        echo "   - Running on CPU-only hardware"
        echo "   - Testing the monitoring stack without GPU"
        echo "   The agent will still collect CPU/memory metrics"
        echo ""
    fi
fi

if [ $ISSUES_FOUND -eq 0 ]; then
    echo -e "${GREEN}✓ No critical issues found${NC}"
else
    echo -e "${YELLOW}Found $ISSUES_FOUND issue(s) that need attention${NC}"
fi

echo ""
echo "Run './test.sh' for full functionality tests"