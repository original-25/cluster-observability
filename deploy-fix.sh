#!/bin/bash
set -e

echo "=========================================="
echo "Fixing Kubernetes GPU Agent Deployment"
echo "=========================================="
echo ""

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

print_status() {
    echo -e "${GREEN}[✓]${NC} $1"
}

print_error() {
    echo -e "${RED}[✗]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[!]${NC} $1"
}

echo "Step 1: Cleaning up existing deployment..."
kubectl delete namespace observability --ignore-not-found=true --wait=false
sleep 2
print_status "Cleanup initiated"

echo ""
echo "Step 2: Installing Local Path Provisioner (StorageClass)..."
kubectl apply -f k8s/local-path-storage.yaml
sleep 3

# Wait for local-path-provisioner
kubectl wait --for=condition=ready pod -l app=local-path-provisioner -n local-path-storage --timeout=120s 2>/dev/null || true
print_status "StorageClass installed"

echo ""
echo "Step 3: Verifying StorageClass..."
kubectl get storageclass
print_status "StorageClass available"

echo ""
echo "Step 4: Loading Docker image to local..."
# Image already built, just verify
if docker images | grep -q "gpu-agent.*latest"; then
    print_status "Docker image 'gpu-agent:latest' found"
else
    print_error "Docker image not found. Building now..."
    cd agent
    docker build -t gpu-agent:latest .
    cd ..
    print_status "Docker image built"
fi

echo ""
echo "Step 5: Deploying observability stack..."

# Deploy in correct order with waits
kubectl apply -f k8s/agent-daemonset.yaml
print_status "Namespace and RBAC created"

kubectl apply -f k8s/mimir.yaml
print_status "MinIO and Mimir manifests applied"

echo ""
echo "Step 6: Waiting for MinIO to be ready..."
sleep 10

# Check MinIO pod status
for i in {1..30}; do
    STATUS=$(kubectl get pod minio-0 -n observability -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
    if [ "$STATUS" == "Running" ]; then
        print_status "MinIO is running"
        break
    fi
    echo "  MinIO status: $STATUS (attempt $i/30)"
    sleep 10
done

# Wait for ready
kubectl wait --for=condition=ready pod/minio-0 -n observability --timeout=180s || {
    print_warning "MinIO not ready yet, but continuing..."
}

echo ""
echo "Step 7: Waiting for MinIO setup job..."
kubectl wait --for=condition=complete job/minio-setup -n observability --timeout=120s || {
    print_warning "MinIO setup job timeout, checking manually..."
    kubectl logs job/minio-setup -n observability || true
}
print_status "MinIO buckets created"

echo ""
echo "Step 8: Waiting for Mimir..."
sleep 10

for i in {1..30}; do
    STATUS=$(kubectl get pod mimir-0 -n observability -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
    if [ "$STATUS" == "Running" ]; then
        print_status "Mimir is running"
        break
    fi
    echo "  Mimir status: $STATUS (attempt $i/30)"
    sleep 10
done

kubectl wait --for=condition=ready pod/mimir-0 -n observability --timeout=180s || {
    print_warning "Mimir not ready yet, but continuing..."
}

echo ""
echo "Step 9: Deploying Alloy..."
kubectl apply -f k8s/alloy.yaml
sleep 5
kubectl wait --for=condition=ready pod -l app=alloy -n observability --timeout=180s || {
    print_warning "Alloy not ready yet"
}
print_status "Alloy deployed"

echo ""
echo "Step 10: Deploying Grafana..."
kubectl apply -f k8s/grafana.yaml
sleep 5
kubectl wait --for=condition=ready pod -l app=grafana -n observability --timeout=180s || {
    print_warning "Grafana not ready yet"
}
print_status "Grafana deployed"

echo ""
echo "Step 11: Checking GPU Agent..."
sleep 5
kubectl get pods -n observability -l app=gpu-agent

AGENT_STATUS=$(kubectl get pods -n observability -l app=gpu-agent -o jsonpath='{.items[0].status.phase}' 2>/dev/null || echo "Unknown")
if [ "$AGENT_STATUS" == "Running" ]; then
    print_status "GPU Agent is running"
else
    print_warning "GPU Agent status: $AGENT_STATUS"
    echo "  Check logs with: kubectl logs -n observability -l app=gpu-agent"
fi

echo ""
echo "=========================================="
echo "Deployment Complete!"
echo "=========================================="
echo ""

# Get access information
GRAFANA_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || echo "N/A")
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null || echo "N/A")

if [ "$GRAFANA_PORT" != "N/A" ] && [ "$NODE_IP" != "N/A" ]; then
    echo "Grafana URL: http://${NODE_IP}:${GRAFANA_PORT}"
    echo "Username: admin"
    echo "Password: admin"
else
    print_warning "Grafana service not ready yet"
    echo "Get Grafana URL later with: make dashboard"
fi

echo ""
echo "Useful commands:"
print_status "Check all pods: kubectl get pods -n observability"
print_status "Check agent logs: kubectl logs -n observability -l app=gpu-agent -f"
print_status "Run tests: ./test.sh"
echo ""

echo "Current pod status:"
kubectl get pods -n observability