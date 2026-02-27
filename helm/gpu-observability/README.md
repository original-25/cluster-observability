# GPU Observability Helm Chart

A Helm chart for deploying a complete GPU observability stack on Kubernetes, including GPU metrics collection, storage, and visualization.

## Components

- **GPU Agent (DaemonSet)**: Collects GPU metrics from NVIDIA GPUs using pynvml and exports via OTLP
- **Grafana Alloy**: OTLP receiver and metrics pipeline that forwards to Mimir
- **Grafana Mimir**: Scalable, long-term metrics storage backend
- **MinIO**: S3-compatible object storage for Mimir
- **Grafana**: Visualization and dashboarding

## Prerequisites

- Kubernetes 1.19+
- Helm 3.0+
- NVIDIA GPU nodes with drivers installed
- NVIDIA RuntimeClass configured (for GPU agent)
- StorageClass available (default: `local-path`)

## Installation

### Quick Install

```bash
helm upgrade --install gpu-observability ./helm/gpu-observability -n observability --create-namespace
```

### Access Grafana After Install

```bash
# Get Grafana URL (NodePort)
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
NODE_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}')
echo "Grafana URL: http://$NODE_IP:$NODE_PORT"
echo "Credentials: admin / admin"
```

Or use port-forward:
```bash
kubectl port-forward svc/grafana -n observability 3000:3000 &
echo "Grafana URL: http://localhost:3000"
```

### Custom Values

```bash
helm install gpu-observability ./helm/gpu-observability \
  -n observability \
  --create-namespace \
  -f custom-values.yaml
```

### Upgrade

```bash
helm upgrade gpu-observability ./helm/gpu-observability -n observability
```

### Uninstall

```bash
helm uninstall gpu-observability -n observability
```

## Configuration

### Key Configuration Options

| Parameter | Description | Default |
|-----------|-------------|---------|
| `namespace.name` | Namespace for all resources | `observability` |
| `namespace.create` | Create the namespace | `true` |
| `agent.enabled` | Deploy GPU agent DaemonSet | `true` |
| `agent.image.repository` | GPU agent image | `gpu-agent` |
| `agent.image.tag` | GPU agent image tag | `latest` |
| `agent.runtimeClassName` | NVIDIA RuntimeClass name | `nvidia` |
| `alloy.enabled` | Deploy Grafana Alloy | `true` |
| `mimir.enabled` | Deploy Grafana Mimir | `true` |
| `mimir.storage.size` | Mimir data volume size | `10Gi` |
| `minio.enabled` | Deploy MinIO | `true` |
| `minio.storage.size` | MinIO data volume size | `10Gi` |
| `grafana.enabled` | Deploy Grafana | `true` |
| `grafana.adminUser` | Grafana admin username | `admin` |
| `grafana.adminPassword` | Grafana admin password | `admin` |
| `grafana.service.type` | Grafana service type | `NodePort` |

### Example Custom Values

```yaml
# Production configuration
namespace:
  name: gpu-monitoring

agent:
  resources:
    requests:
      cpu: 200m
      memory: 512Mi
    limits:
      cpu: 1000m
      memory: 1Gi

mimir:
  storage:
    size: 50Gi
    storageClassName: fast-ssd

grafana:
  adminPassword: "secure-password-here"
  service:
    type: LoadBalancer
```

## Architecture

```
┌─────────────────┐     ┌─────────────┐     ┌─────────────┐
│   GPU Agent     │────▶│   Alloy     │────▶│   Mimir     │
│   (DaemonSet)   │OTLP │  (Collector)│     │  (Storage)  │
└─────────────────┘     └─────────────┘     └──────┬──────┘
                                                   │
                                            ┌──────▼──────┐
                                            │   MinIO     │
                                            │ (S3 Backend)│
                                            └─────────────┘
                                                   │
┌─────────────────┐                         ┌──────▼──────┐
│    Dashboard    │◀────────────────────────│   Grafana   │
│                 │     Prometheus Query    │  (Viz UI)   │
└─────────────────┘                         └─────────────┘
```

## Accessing Grafana

After installation, access Grafana using one of these methods:

### Method 1: NodePort (Default)
```bash
# Get the full Grafana URL
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
NODE_PORT=$(kubectl get svc grafana -n observability -o jsonpath='{.spec.ports[0].nodePort}')
echo "Open: http://$NODE_IP:$NODE_PORT"
```

### Method 2: Port Forward
```bash
kubectl port-forward svc/grafana -n observability 3000:3000
# Then open: http://localhost:3000
```

### Default Credentials
- **Username:** admin
- **Password:** admin

## Dashboards

The chart includes a pre-configured "Unified Cluster Dashboard" with:

- GPU VRAM usage treemap
- GPU utilization and temperature graphs
- GPU power consumption
- Pod CPU throttling
- Memory usage and OOM events
- Network throughput

## Troubleshooting

### Check Pod Status

```bash
kubectl get pods -n observability
```

### View Logs

```bash
# GPU Agent
kubectl logs -l app=gpu-agent -n observability

# Alloy
kubectl logs -l app=alloy -n observability

# Mimir
kubectl logs -l app=mimir -n observability

# Grafana
kubectl logs -l app=grafana -n observability
```

### Verify Metrics Flow

1. Check GPU agent is collecting metrics
2. Verify Alloy is receiving OTLP data
3. Confirm Mimir is storing metrics
4. Query metrics in Grafana

## License

See the project LICENSE file.
