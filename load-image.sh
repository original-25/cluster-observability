#!/bin/bash
set -e

echo "=========================================="
echo "Loading Docker Image to Containerd"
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

# Check if image exists in Docker
if ! docker images | grep -q "gpu-agent.*latest"; then
    print_error "Docker image 'gpu-agent:latest' not found"
    echo "Building image..."
    cd agent
    docker build -t gpu-agent:latest .
    cd ..
    print_status "Image built"
fi

print_status "Docker image 'gpu-agent:latest' found"

# Method 1: Save and load to containerd (most reliable)
echo ""
echo "Step 1: Saving Docker image to tar..."
docker save gpu-agent:latest -o /tmp/gpu-agent.tar
print_status "Image saved to /tmp/gpu-agent.tar"

echo ""
echo "Step 2: Importing to containerd..."

# Try ctr first (containerd CLI)
if command -v ctr &> /dev/null; then
    sudo ctr -n k8s.io images import /tmp/gpu-agent.tar
    print_status "Image imported to containerd via ctr"
# Try crictl (CRI CLI)
elif command -v crictl &> /dev/null; then
    sudo crictl pull docker.io/library/gpu-agent:latest 2>/dev/null || true
    # Load from tar
    sudo ctr -n k8s.io images import /tmp/gpu-agent.tar 2>/dev/null || \
    print_warning "Could not import via crictl, trying alternative method..."
else
    print_error "Neither ctr nor crictl found"
    echo "You may need to manually import the image"
fi

# Verify image in containerd
echo ""
echo "Step 3: Verifying image in containerd..."
if sudo ctr -n k8s.io images list | grep -q "gpu-agent"; then
    print_status "Image found in containerd:"
    sudo ctr -n k8s.io images list | grep gpu-agent
else
    print_error "Image NOT found in containerd"
    echo ""
    echo "Manual steps required:"
    echo "1. Save image: docker save gpu-agent:latest -o gpu-agent.tar"
    echo "2. Import: sudo ctr -n k8s.io images import gpu-agent.tar"
    exit 1
fi

# Clean up tar file
rm -f /tmp/gpu-agent.tar
print_status "Cleanup complete"

echo ""
echo "Step 4: Restarting GPU agent pods..."
kubectl delete pods -n observability -l app=gpu-agent 2>/dev/null || true
sleep 3

echo ""
echo "Step 5: Checking pod status..."
sleep 5
kubectl get pods -n observability -l app=gpu-agent

echo ""
print_status "Done! Check pod logs with: kubectl logs -n observability -l app=gpu-agent"