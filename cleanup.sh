#!/bin/bash

echo "Cleaning up Kubernetes GPU Observability Agent"
echo "=============================================="
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

print_status() {
    echo -e "${GREEN}[✓]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[!]${NC} $1"
}

# Confirm deletion
read -p "Are you sure you want to delete all observability resources? (y/N) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "Cleanup cancelled"
    exit 0
fi

echo ""
echo "Deleting resources..."

# Delete test workloads if they exist
if kubectl get namespace gpu-test &> /dev/null; then
    print_status "Deleting test workloads..."
    kubectl delete namespace gpu-test
fi

# Delete observability namespace (this deletes all resources in it)
if kubectl get namespace observability &> /dev/null; then
    print_status "Deleting observability namespace..."
    kubectl delete namespace observability
fi

# Delete cluster role and binding
kubectl delete clusterrole gpu-agent 2>/dev/null
kubectl delete clusterrolebinding gpu-agent 2>/dev/null

echo ""
print_status "Cleanup complete!"
echo ""
echo "To verify deletion:"
echo "  kubectl get all -n observability"
echo "  kubectl get namespace observability"
echo ""