#!/bin/bash
set -e

echo "=========================================="
echo "Final Fixed Deployment - Correct Order"
echo "=========================================="
echo ""

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

print_status() { echo -e "${GREEN}[✓]${NC} $1"; }
print_warning() { echo -e "${YELLOW}[!]${NC} $1"; }
print_error() { echo -e "${RED}[✗]${NC} $1"; }

# Step 1: Cleanup
echo "Step 1: Cleaning up..."
kubectl delete namespace observability --ignore-not-found=true --wait=false 2>/dev/null || true
sleep 3
print_status "Cleanup done"

# Step 2: StorageClass
echo ""
echo "Step 2: Installing StorageClass..."
kubectl apply -f k8s/local-path-storage.yaml
kubectl wait --for=condition=ready pod -l app=local-path-provisioner -n local-path-storage --timeout=120s 2>/dev/null || true
print_status "StorageClass ready"

# Step 3: Build and load image
echo ""
echo "Step 3: Building and loading agent image..."
cd agent && docker build -t gpu-agent:latest . && cd ..
docker save gpu-agent:latest -o /tmp/gpu-agent.tar
sudo ctr -n k8s.io images import /tmp/gpu-agent.tar
rm /tmp/gpu-agent.tar
print_status "Image ready"

# Step 4: Create namespace and RBAC only
echo ""
echo "Step 4: Creating namespace and RBAC..."
kubectl create namespace observability
kubectl apply -f - <<EOF
apiVersion: v1
kind: ServiceAccount
metadata:
  name: gpu-agent
  namespace: observability
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: gpu-agent
rules:
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["nodes"]
  verbs: ["get", "list"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: gpu-agent
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: gpu-agent
subjects:
- kind: ServiceAccount
  name: gpu-agent
  namespace: observability
EOF
print_status "Namespace and RBAC created"

# Step 5: Deploy storage (MinIO + Mimir)
echo ""
echo "Step 5: Deploying MinIO and Mimir..."
kubectl apply -f k8s/mimir.yaml
sleep 15

for i in {1..30}; do
    MINIO_STATUS=$(kubectl get pod minio-0 -n observability -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
    [ "$MINIO_STATUS" == "Running" ] && break
    echo "  MinIO: $MINIO_STATUS (attempt $i/30)"
    sleep 5
done

kubectl wait --for=condition=ready pod/minio-0 -n observability --timeout=120s || print_warning "MinIO timeout"
kubectl wait --for=condition=complete job/minio-setup -n observability --timeout=60s || print_warning "Setup job timeout"
print_status "MinIO ready"

sleep 10
for i in {1..30}; do
    MIMIR_STATUS=$(kubectl get pod mimir-0 -n observability -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
    [ "$MIMIR_STATUS" == "Running" ] && break
    echo "  Mimir: $MIMIR_STATUS (attempt $i/30)"
    sleep 5
done

kubectl wait --for=condition=ready pod/mimir-0 -n observability --timeout=120s || print_warning "Mimir timeout"
print_status "Mimir ready"

# Step 6: Deploy Alloy (BEFORE agent!)
echo ""
echo "Step 6: Deploying Alloy (gateway)..."
kubectl apply -f k8s/alloy.yaml
sleep 10

kubectl wait --for=condition=ready pod -l app=alloy -n observability --timeout=120s || {
    print_error "Alloy failed to start!"
    kubectl logs -n observability -l app=alloy --tail=20
    exit 1
}

# Verify Alloy service has endpoints
ALLOY_IP=$(kubectl get endpoints alloy -n observability -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null)
if [ -z "$ALLOY_IP" ]; then
    print_error "Alloy has no endpoints!"
    kubectl describe svc alloy -n observability
    exit 1
fi

print_status "Alloy ready at $ALLOY_IP:4317"

# Step 7: NOW deploy agent
echo ""
echo "Step 7: Deploying GPU Agent (AFTER Alloy is ready)..."
kubectl apply -f k8s/agent-daemonset.yaml
sleep 10

kubectl wait --for=condition=ready pod -l app=gpu-agent -n observability --timeout=120s || print_warning "Agent not ready yet"

# Check for UNAVAILABLE errors
sleep 5
AGENT_LOGS=$(kubectl logs -n observability -l app=gpu-agent --tail=20 2>/dev/null || echo "")
if echo "$AGENT_LOGS" | grep -q "UNAVAILABLE"; then
    print_warning "Agent still has UNAVAILABLE errors - may need more time"
else
    print_status "No connection errors detected"
fi

# Step 8: Deploy Grafana
echo ""
echo "Step 8: Deploying Grafana..."
kubectl apply -f k8s/grafana.yaml
kubectl wait --for=condition=ready pod -l app=grafana -n observability --timeout=120s || print_warning "Grafana timeout"
print_status "Grafana ready"

# Summary
echo ""
echo "=========================================="
echo "Deployment Complete!"
echo "=========================================="
echo ""

kubectl get pods -n observability

GRAFANA_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null)
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null)

echo ""
echo "Grafana: http://${NODE_IP}:${GRAFANA_PORT}"
echo "Username: admin"
echo "Password: admin"
echo ""
print_status "Check agent logs: kubectl logs -n observability -l app=gpu-agent -f"
print_status "Wait 1-2 minutes for metrics to appear in Grafana"