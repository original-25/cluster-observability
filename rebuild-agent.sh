#!/bin/bash
set -e

echo "Quick rebuild and restart..."

cd agent
docker build -t gpu-agent:latest . -q
cd ..

docker save gpu-agent:latest -o /tmp/gpu-agent.tar
sudo ctr -n k8s.io images rm docker.io/library/gpu-agent:latest 2>/dev/null || true
sudo ctr -n k8s.io images import /tmp/gpu-agent.tar
rm /tmp/gpu-agent.tar

kubectl delete pods -n observability -l app=gpu-agent

echo "Waiting for new pod..."
sleep 10

AGENT_POD=$(kubectl get pods -n observability -l app=gpu-agent -o jsonpath='{.items[0].metadata.name}')
echo "New pod: $AGENT_POD"
echo ""
echo "Logs:"
kubectl logs -n observability $AGENT_POD -f