#!/bin/bash
set -e

echo "=========================================="
echo "Kubernetes GPU Observability Agent Setup"
echo "=========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[✓]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[!]${NC} $1"
}

print_error() {
    echo -e "${RED}[✗]${NC} $1"
}

# Check if kubectl is available
if ! command -v kubectl &> /dev/null; then
    print_error "kubectl not found. Please install kubectl first."
    exit 1
fi

print_status "kubectl found"

# Check cluster connectivity
if ! kubectl cluster-info &> /dev/null; then
    print_error "Cannot connect to Kubernetes cluster"
    exit 1
fi

print_status "Connected to Kubernetes cluster"

# Step 1: Build Docker image
echo ""
echo "Step 1: Building Docker image..."
cd agent
docker build -t gpu-agent:latest .
if [ $? -eq 0 ]; then
    print_status "Docker image built successfully"
else
    print_error "Failed to build Docker image"
    exit 1
fi
cd ..

# Step 2: Create namespace and deploy infrastructure
echo ""
echo "Step 2: Deploying observability infrastructure..."

kubectl apply -f k8s/agent-daemonset.yaml
print_status "Agent DaemonSet deployed"

kubectl apply -f k8s/mimir.yaml
print_status "Mimir and MinIO deployed"

# Wait for MinIO to be ready
echo "Waiting for MinIO to be ready..."
kubectl wait --for=condition=ready pod -l app=minio -n observability --timeout=300s

# Wait for MinIO setup job to complete
kubectl wait --for=condition=complete job/minio-setup -n observability --timeout=120s
print_status "MinIO buckets created"

# Wait for Mimir to be ready
echo "Waiting for Mimir to be ready..."
kubectl wait --for=condition=ready pod -l app=mimir -n observability --timeout=300s
print_status "Mimir is ready"

kubectl apply -f k8s/alloy.yaml
print_status "Grafana Alloy deployed"

# Wait for Alloy to be ready
echo "Waiting for Alloy to be ready..."
kubectl wait --for=condition=ready pod -l app=alloy -n observability --timeout=180s
print_status "Alloy is ready"

kubectl apply -f k8s/grafana.yaml
print_status "Grafana deployed"

# Wait for Grafana to be ready
echo "Waiting for Grafana to be ready..."
kubectl wait --for=condition=ready pod -l app=grafana -n observability --timeout=180s
print_status "Grafana is ready"

# Step 3: Check agent status
echo ""
echo "Step 3: Checking agent status..."
sleep 5
kubectl get pods -n observability -l app=gpu-agent

# Get Grafana URL
echo ""
echo "=========================================="
echo "Deployment Complete!"
echo "=========================================="
echo ""

GRAFANA_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}')
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')

echo "Grafana URL: http://${NODE_IP}:${GRAFANA_PORT}"
echo "Username: admin"
echo "Password: admin"
echo ""
echo "MinIO Console: http://$(kubectl get svc minio -n observability -o jsonpath='{.spec.clusterIP}'):9001"
echo "Username: minio"
echo "Password: minio123"
echo ""
print_status "Check agent logs with: kubectl logs -n observability -l app=gpu-agent -f"
print_status "Check all pods: kubectl get pods -n observability"
echo ""