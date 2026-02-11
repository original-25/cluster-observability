.PHONY: help build deploy test clean logs dashboard workload

# Default target
help:
	@echo "Kubernetes GPU Observability Agent - Makefile"
	@echo ""
	@echo "Available targets:"
	@echo "  make build      - Build the Docker image"
	@echo "  make deploy     - Deploy the complete stack"
	@echo "  make test       - Run verification tests"
	@echo "  make logs       - Stream agent logs"
	@echo "  make dashboard  - Open Grafana dashboard"
	@echo "  make workload   - Deploy example GPU workloads"
	@echo "  make clean      - Remove all resources"
	@echo ""

# Build Docker image
build:
	@echo "Building Docker image..."
	cd agent && docker build -t gpu-agent:latest .
	@echo "Build complete!"

# Deploy everything
deploy:
	@./deploy.sh

# Run tests
test:
	@./test.sh

# Show agent logs
logs:
	@echo "Streaming agent logs (Ctrl+C to stop)..."
	@kubectl logs -n observability -l app=gpu-agent -f

# Get Grafana URL
dashboard:
	@echo "Grafana Dashboard Access:"
	@echo ""
	@GRAFANA_PORT=$$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null); \
	NODE_IP=$$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null); \
	if [ -n "$$GRAFANA_PORT" ] && [ -n "$$NODE_IP" ]; then \
		echo "  URL: http://$$NODE_IP:$$GRAFANA_PORT"; \
		echo "  Username: admin"; \
		echo "  Password: admin"; \
	else \
		echo "  Error: Grafana service not found. Is it deployed?"; \
	fi
	@echo ""

# Deploy example workloads
workload:
	@echo "Deploying example GPU workloads..."
	@kubectl apply -f k8s/example-workload.yaml
	@echo "Workloads deployed!"
	@echo ""
	@echo "Check status with: kubectl get pods -n gpu-test"

# Clean up everything
clean:
	@./cleanup.sh

# Status check
status:
	@echo "Observability Stack Status:"
	@echo ""
	@kubectl get pods -n observability 2>/dev/null || echo "No pods found in observability namespace"
	@echo ""
	@echo "Test Workloads Status:"
	@echo ""
	@kubectl get pods -n gpu-test 2>/dev/null || echo "No test workloads deployed"

# Port forward Grafana
forward-grafana:
	@echo "Port forwarding Grafana to localhost:3000..."
	@kubectl port-forward -n observability svc/grafana 3000:3000

# Port forward Mimir
forward-mimir:
	@echo "Port forwarding Mimir to localhost:8080..."
	@kubectl port-forward -n observability svc/mimir 8080:8080

# Port forward MinIO console
forward-minio:
	@echo "Port forwarding MinIO console to localhost:9001..."
	@kubectl port-forward -n observability svc/minio 9001:9001

# Restart agent
restart-agent:
	@echo "Restarting GPU agent..."
	@kubectl rollout restart daemonset/gpu-observability-agent -n observability
	@echo "Agent restarted. Check status with: kubectl get pods -n observability"

# Quick check
check:
	@echo "Quick Health Check:"
	@echo ""
	@kubectl get pods -n observability --no-headers 2>/dev/null | awk '{print "  " $$1 ": " $$3}'
	@echo ""
	@AGENT_COUNT=$$(kubectl get pods -n observability -l app=gpu-agent --no-headers 2>/dev/null | wc -l); \
	echo "  Agent pods running: $$AGENT_COUNT"