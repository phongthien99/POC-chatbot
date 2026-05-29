# Chatbot POC

POC kiến trúc chatbot streaming real-time sử dụng Temporal, NATS, Centrifugo, Gemini và ClickHouse.

## Kiến trúc

```
Client ──────────────────────────────────────────────────────────────────┐
  │  send/receive chat                                                    │
  ▼                                                              push UI updates
ChatbotService                                             Centrifugo ◄──┤
  │  create + start workflow                                    ▲         │
  ▼                                                    realtime events   │
Temporal ──── dispatch LLM task ────► Worker                  │         │
                                        │  stream tokens ──► NATS ──────┘
                                        │
                                        └──► LLM Provider (Gemini)

ChatbotService ──── write chat metadata ────► ClickHouse
WorkerSyncChat ──── pull events + persist ─── NATS
WorkerSyncChat ──── batch write history ────► ClickHouse
```

## Thành phần

| Service | Mô tả | Port |
|---|---|---|
| **chatbot-service** | REST API, tạo workflow Temporal, phát JWT Centrifugo | 3001 |
| **worker** | Temporal worker, gọi Gemini stream, publish token vào NATS | — |
| **worker-sync-chat** | Subscribe NATS, forward sang Centrifugo, lưu history vào ClickHouse | — |
| **ui** | React + centrifuge.js, nhận token stream qua WebSocket | 5173 |
| NATS | Message broker cho token stream | 4222 |
| Centrifugo | Realtime server, đẩy update xuống client qua WebSocket | 8001 |
| Temporal | Workflow engine, quản lý trạng thái LLM task | 7233 |
| ClickHouse | Lưu lịch sử chat | 8123 |
| PostgreSQL | Backend storage cho Temporal | — |

## Cấu trúc thư mục

```
.
├── cmd/
│   ├── chatbot-service/    # REST API (Gin)
│   ├── worker/             # Temporal worker
│   └── worker-sync-chat/   # NATS → Centrifugo + ClickHouse
├── internal/
│   ├── llm/                # StreamLLMActivity (Gemini streaming)
│   ├── types/              # Shared types (TokenEvent)
│   └── workflow/           # ChatWorkflow definition
├── configs/
│   ├── centrifugo.json
│   └── clickhouse-init.sql
├── ui/                     # React + Vite frontend
├── docker-compose.yaml
└── go.mod
```

## Luồng xử lý

1. **Client** gửi `POST /api/chats` với nội dung tin nhắn
2. **chatbot-service** ghi user message vào ClickHouse, khởi động `ChatWorkflow` trên Temporal, trả về `chat_id` + Centrifugo JWT
3. **Client** kết nối Centrifugo WebSocket bằng JWT, subscribe vào channel `chat:{chat_id}`
4. **Temporal** dispatch activity `StreamLLMActivity` xuống **worker**
5. **worker** gọi Gemini API ở chế độ streaming, từng token được publish vào NATS subject `chat.tokens.{chat_id}`
6. **worker-sync-chat** subscribe NATS, forward mỗi token lên Centrifugo HTTP API → client nhận được real-time
7. Khi done, **worker-sync-chat** batch toàn bộ nội dung response vào ClickHouse

## Cài đặt và chạy

### Yêu cầu

- Docker & Docker Compose
- Gemini API key — lấy tại [Google AI Studio](https://aistudio.google.com/app/apikey)

### Chạy

```bash
# 1. Copy file env và điền API key
cp .env.example .env
# Sửa .env → GEMINI_API_KEY=your-key-here

# 2. Build và khởi động toàn bộ stack
docker compose up --build

# Hoặc dùng Makefile
make up
```

### Truy cập

| Địa chỉ | Mô tả |
|---|---|
| http://localhost:5173 | Chatbot UI |
| http://localhost:8080 | Temporal UI (theo dõi workflow) |
| http://localhost:3001 | chatbot-service API |
| http://localhost:8001 | Centrifugo (admin: http://localhost:8001/admin) |
| http://localhost:8123 | ClickHouse HTTP interface |

### Dừng

```bash
docker compose down -v   # xóa cả volumes
# hoặc
make down
```

## API

### `GET /api/chats`

Lấy danh sách session chat (dùng cho sidebar).

**Response**
```json
{
  "sessions": [
    {
      "chat_id": "550e8400-...",
      "preview": "Giải thích về kiến trúc microservices",
      "last_updated": "2026-05-29T10:00:00Z"
    }
  ]
}
```

---

### `GET /api/chats/:id/messages`

Lấy toàn bộ tin nhắn của một session.

**Response**
```json
{
  "messages": [
    { "role": "user",      "content": "Hello", "created_at": "..." },
    { "role": "assistant", "content": "Hi!",   "created_at": "..." }
  ]
}
```

---

### `POST /api/chats`

Tạo chat mới và khởi động workflow.

**Request**
```json
{ "message": "Giải thích về kiến trúc microservices" }
```

**Response**
```json
{
  "chat_id": "550e8400-e29b-41d4-a716-446655440000",
  "channel": "chat:550e8400-e29b-41d4-a716-446655440000",
  "centrifugo_token": "<jwt>"
}
```

Client dùng `centrifugo_token` để kết nối WebSocket và subscribe channel. Mỗi publication có dạng:

```json
{ "chat_id": "...", "token": "Hello", "done": false }
{ "chat_id": "...", "token": "",      "done": true  }
```

## Biến môi trường

| Biến | Service | Mô tả |
|---|---|---|
| `GEMINI_API_KEY` | worker | Google Gemini API key |
| `GEMINI_MODEL` | worker | Model name (default: `gemini-2.0-flash`) |
| `TEMPORAL_ADDRESS` | chatbot-service, worker | Địa chỉ Temporal gRPC |
| `NATS_URL` | worker, worker-sync-chat | NATS connection URL |
| `CENTRIFUGO_API_URL` | worker-sync-chat | Centrifugo HTTP API endpoint |
| `CENTRIFUGO_API_KEY` | worker-sync-chat | Centrifugo API key |
| `CENTRIFUGO_TOKEN_HMAC_SECRET` | chatbot-service | Secret ký JWT Centrifugo |
| `CLICKHOUSE_DSN` | chatbot-service, worker-sync-chat | ClickHouse DSN |

## Ghi chú

- Mô hình Gemini mặc định là `gemini-1.5-flash`. Có thể đổi sang `gemini-1.5-pro` trong [internal/llm/activity.go](internal/llm/activity.go).
- Temporal UI tại `localhost:8080` cho phép theo dõi trạng thái từng workflow, xem lịch sử activity và retry nếu cần.
- ClickHouse lưu toàn bộ lịch sử hội thoại (bảng `chatbot.chat_messages`). Query nhanh bằng `curl http://localhost:8123/?query=SELECT+*+FROM+chatbot.chat_messages+LIMIT+10`.
