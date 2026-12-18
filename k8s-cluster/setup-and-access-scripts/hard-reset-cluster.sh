#!/bin/bash

# Enforce strict blocking: exit immediately if any command returns a non-zero status
set -e

echo "1. Rollout restart of the FastApi Pods..."
sudo k3s kubectl rollout restart deployment fastapi-leaderboard -n fastapi-leaderboard

echo "2. Deleting existing Redis Cluster..."
sudo k3s kubectl delete rediscluster redis-master -n redis-cluster --ignore-not-found

echo "3. Deleting existing stale Persistent Volume Claims (PVCs)..."
sudo k3s kubectl delete pvc --all -n redis-cluster --ignore-not-found

echo "4. Applying redis-external-config.yaml..."
sudo k3s kubectl apply -f /home/itpadm/BAC-Johann-Hipolito/k8s-cluster/configmap/redis-external-config.yaml

echo "5. Applying redis-deployment.yaml..."
sudo k3s kubectl apply -f /home/itpadm/BAC-Johann-Hipolito/k8s-cluster/redis-cluster/redis-deployment.yaml

echo "Waiting for all 6 Redis pods to become Ready..."
until [ "$(sudo k3s kubectl get pods -n redis-cluster -l cluster=redis-master --no-headers 2>/dev/null | grep -c '2/2 *Running')" -eq 6 ]; do
  sleep 5
done

echo "Waiting for Redis Cluster slots and gossip to converge..."
until sudo k3s kubectl exec redis-master-leader-0 -n redis-cluster -c redis-master-leader -- redis-cli cluster info 2>/dev/null \
  | tr -d '\r' \
  | awk -F: '
      $1=="cluster_state"       && $2=="ok"    { ok=1 }
      $1=="cluster_known_nodes" && $2=="6"     { nodes=1 }
      $1=="cluster_slots_ok"    && $2=="16384" { slots=1 }
      END { exit !(ok && nodes && slots) }
    '; do
  sleep 5
done

echo "6. Restarting FastAPI pods now that Redis Cluster is ready..."
sudo k3s kubectl rollout restart deployment fastapi-leaderboard -n fastapi-leaderboard
sudo k3s kubectl rollout status deployment fastapi-leaderboard -n fastapi-leaderboard