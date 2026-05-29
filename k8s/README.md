# Kubernetes Deployment

## Tổng quan chiến lược scale

| Service | Kind | Scale strategy | Trigger |
|---|---|---|---|
| chatbot-service | Deployment | HPA tự động | CPU > 60% |
| worker | Deployment | KEDA ScaledObject | Temporal queue depth > 5/worker |
| worker-sync-chat | **StatefulSet** | Manual (= shardCount) | Cố định 8 replicas |
| centrifugo | Deployment | HPA custom metric | WebSocket connections/pod > 10k |

## Tại sao worker-sync-chat dùng StatefulSet?

```
StatefulSet replicas=8 tạo ra:
  worker-sync-chat-0  →  hostname "worker-sync-chat-0"  →  shard 0
  worker-sync-chat-1  →  hostname "worker-sync-chat-1"  →  shard 1
  ...
  worker-sync-chat-7  →  hostname "worker-sync-chat-7"  →  shard 7
```

`resolveShardID()` trong code đọc trailing digit của HOSTNAME → tự map vào shard đúng.
Không cần env `SHARD_ID`. Không cần config tay.

**Ràng buộc:** `replicas` phải bằng `shardCount` (= 8 trong `internal/llm/activity.go`).
Nếu muốn đổi số shard, sửa const `shardCount` và `replicas` cùng lúc.

## Cách deploy

```bash
# 1. Tạo secrets
kubectl create secret generic chatbot-secrets \
  --from-literal=gemini-api-key=YOUR_KEY \
  --from-literal=centrifugo-hmac-secret=jwtsecret \
  --from-literal=centrifugo-api-key=apikey \
  --from-literal=clickhouse-dsn=clickhouse://default:clickhouse@clickhouse:9000/chatbot

# 2. Apply tất cả manifest
kubectl apply -f k8s/

# 3. Kiểm tra StatefulSet
kubectl get pods -l app=worker-sync-chat
# worker-sync-chat-0   1/1   Running
# worker-sync-chat-1   1/1   Running
# ...
# worker-sync-chat-7   1/1   Running

# 4. Xem log ordering check
kubectl logs worker-sync-chat-3 | grep -E "ORDER_VIOLATION|nats_latency"
```

## Dependencies cần cài riêng (Helm)

```bash
# NATS cluster (3 node JetStream)
helm install nats nats/nats --set cluster.enabled=true,cluster.replicas=3

# Temporal cluster
helm install temporal temporalio/temporal

# Redis (cho Centrifugo cluster)
helm install redis bitnami/redis

# KEDA (để ScaledObject của worker hoạt động)
helm install keda kedacore/keda
```
