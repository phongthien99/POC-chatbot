# Báo Cáo Kiến Trúc: Chatbot Streaming Real-time

**Ngày:** 29/05/2026  
**Phiên bản:** 2.0  
**Phạm vi:** Scale đàn hồi · Độ trễ thấp · Khả năng chịu lỗi · Khả năng phục hồi · Performance

---

## 1. Tóm tắt điều hành

Hệ thống là chatbot streaming real-time theo kiến trúc event-driven, kết hợp Temporal, NATS, Centrifugo, Gemini và ClickHouse. Báo cáo phân tích **4 tính chất thiết kế**: scale đàn hồi, độ trễ thấp, khả năng chịu lỗi và khả năng phục hồi — dựa trên code thực tế, không phải lý thuyết. Mỗi đánh giá đều trích dẫn đoạn code cụ thể.

**Tổng quan nhanh:**

| Tính chất | Mức độ | Vấn đề nghiêm trọng nhất |
|-----------|--------|--------------------------|
| Scale đàn hồi | ✅ Tốt | `sql.DB` không set `MaxOpenConns`, NATS conn mới mỗi activity |
| Độ trễ | ✅ Tốt | TTFT dominated bởi Gemini API (~200ms–2s), phần infra chỉ ~20–80ms |
| Chịu lỗi | ⚠️ Trung bình | `MaximumAttempts: 1` — worker crash → chat chết không recover |
| Phục hồi | ❌ Yếu | Buffer in-memory mất khi worker-sync-chat crash; ClickHouse write silent fail |

---

## 2. Kiến trúc tổng thể

```mermaid
flowchart TD
    Client["🖥️ CLIENT\n(Browser)"]

    subgraph api["API Layer"]
        ChatbotSvc["chatbot-service\n(Gin REST API)"]
    end

    subgraph realtime["Realtime Layer"]
        Centrifugo["Centrifugo\n(Realtime Push)"]
    end

    subgraph workflow["Workflow Layer"]
        Temporal["Temporal\n(Workflow Engine)"]
    end

    subgraph workers["Worker Layer"]
        Worker["worker\n(Temporal Worker)"]
        WorkerSync["worker-sync-chat\n(NATS Consumer)"]
    end

    subgraph messaging["Messaging Layer"]
        NATS["NATS\n(Message Broker)"]
    end

    subgraph llm["LLM"]
        Gemini["Gemini API\n(LLM Provider)"]
    end

    subgraph storage["Storage Layer"]
        ClickHouse[("ClickHouse")]
    end

    Client -->|"POST /api/chats\nHTTP REST"| ChatbotSvc
    Client <-->|"WebSocket + JWT"| Centrifugo

    ChatbotSvc -->|"StartWorkflow\ngRPC"| Temporal
    ChatbotSvc -->|"write user message"| ClickHouse

    Temporal -->|"dispatch\nStreamLLMActivity"| Worker

    Worker -->|"SendMessageStream\nHTTPS"| Gemini
    Worker -->|"publish\nchat.tokens.{id}"| NATS

    NATS -->|"QueueSubscribe\nchat.tokens.*"| WorkerSync

    WorkerSync -->|"forward tokens\nHTTP API"| Centrifugo
    WorkerSync -->|"batch write\non done=true"| ClickHouse
```

### Luồng xử lý chi tiết

```mermaid
sequenceDiagram
    participant C as Client
    participant S as chatbot-service
    participant CH as ClickHouse
    participant T as Temporal
    participant W as worker
    participant G as Gemini
    participant N as NATS
    participant WS as worker-sync-chat
    participant CF as Centrifugo

    C->>S: POST /api/chats (message)
    S->>CH: INSERT user message
    S->>T: StartWorkflow ChatWorkflow (gRPC)
    S-->>C: { chat_id, centrifugo_token }

    C->>CF: WebSocket connect + subscribe chat:{chat_id}

    T->>W: Dispatch StreamLLMActivity (gRPC)
    W->>G: SendMessageStream (HTTPS)

    loop Mỗi token
        G-->>W: token chunk
        W->>N: Publish chat.tokens.{chat_id}
        N->>WS: deliver token
        WS->>CF: HTTP POST publish token
        CF-->>C: WebSocket push token
    end

    W->>N: Publish done=true
    N->>WS: deliver done event
    WS->>CH: INSERT assistant message (async goroutine)
```

---

## 3. Tính chất Scale đàn hồi

### 3.1 Định nghĩa và nguyên tắc

Scale đàn hồi (elastic scalability) là khả năng hệ thống **tự động hoặc dễ dàng tăng/giảm tài nguyên** để đáp ứng tải thay đổi, đồng thời đảm bảo không có điểm single-point-of-failure.

Kiến trúc đạt được điều này qua hai trục:

- **Scale ngang (horizontal):** Thêm nhiều instance của cùng một service
- **Tách ghép lỏng (loose coupling):** Các thành phần giao tiếp qua message broker, không phụ thuộc trực tiếp

### 3.2 Phân tích từng thành phần

#### 3.2.1 chatbot-service (Gin REST API)

**Thiết kế:** Stateless — mỗi request tự chứa đủ thông tin (`chat_id`, `session_id`). Không lưu state trong memory.

**Scale strategy:**

```mermaid
flowchart TD
    LB["Load Balancer\nnginx / traefik"]
    S1["chatbot-service-1"]
    S2["chatbot-service-2"]
    SN["chatbot-service-N"]
    CH[("ClickHouse")]
    T["Temporal"]

    LB --> S1 & S2 & SN
    S1 & S2 & SN -->|"read/write"| CH
    S1 & S2 & SN -->|"StartWorkflow"| T
```

Việc scale ngang không yêu cầu session affinity vì:
- State chat lưu trong ClickHouse (không trong service)
- Temporal workflow ID (`chat-{chatID}-msg-{msgID}`) là globally unique
- Centrifugo JWT được ký bằng HMAC secret — bất kỳ instance nào cũng ký được nếu cùng secret

**Giới hạn hiện tại:** `docker-compose.yaml` chạy 1 instance. Cần thêm `deploy.replicas` hoặc đặt sau reverse proxy (nginx/traefik) để khai thác.

---

#### 3.2.2 worker (Temporal Worker)

**Thiết kế:** Temporal worker đăng ký vào task queue `chat-task-queue`. Temporal server tự phân phối task tới worker còn rảnh.

**Scale strategy:**

```mermaid
flowchart LR
    T["Temporal Server\ntask-queue: chat-task-queue"]
    W1["worker-1"]
    W2["worker-2"]
    WN["worker-N"]

    T -->|"dispatch"| W1
    T -->|"dispatch"| W2
    T -->|"dispatch"| WN
```

Khi thêm worker instance, Temporal tự cân bằng tải (work-stealing). Không cần cấu hình thêm phía orchestrator.

**Điểm mạnh trong code:**
```go
// internal/workflow/chat.go
ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
    StartToCloseTimeout: 5 * time.Minute,
    HeartbeatTimeout:    30 * time.Second,  // ← worker chết, Temporal phát hiện sau tối đa 30s
    RetryPolicy: &temporal.RetryPolicy{
        MaximumAttempts: 1,
    },
})
```
`HeartbeatTimeout: 30s` đảm bảo: nếu một worker crash giữa chừng khi đang stream, Temporal sẽ phát hiện trong vòng 30 giây và có thể reassign task sang worker khác (với retry policy phù hợp).

**Điểm cần chú ý:** `MaximumAttempts: 1` hiện tắt retry. Trong production với nhiều worker, nên đặt thành 2-3 để tận dụng khả năng tự heal của Temporal.

---

#### 3.2.3 worker-sync-chat (NATS Consumer)

**Thiết kế:** Subscribe wildcard `chat.tokens.*` — nhận tất cả token từ mọi chat session.

**Scale strategy với NATS Queue Group:**
```go
// Hiện tại (POC):
nc.Subscribe("chat.tokens.*", handler)

// Scale production:
nc.QueueSubscribe("chat.tokens.*", "sync-workers", handler)
//                                  ↑ queue group name
```

Với Queue Group, NATS tự phân phối message round-robin giữa các instance — mỗi token chỉ được xử lý bởi **một** worker-sync-chat instance, tránh duplicate publish lên Centrifugo.

**Giới hạn hiện tại:** POC dùng `Subscribe` thông thường — nếu chạy 2 instance sẽ bị duplicate. Cần chuyển sang `QueueSubscribe` trước khi scale.

---

#### 3.2.4 NATS (Message Broker)

**Thiết kế:** NATS được khởi động với flag `-js` (JetStream). Đây là nền tảng để:

- **Clustering:** NATS hỗ trợ cluster 3-5 node với raft consensus, zero-downtime
- **Fan-out tự nhiên:** Publisher (worker) và subscriber (worker-sync-chat) hoàn toàn độc lập — thêm subscriber mới không ảnh hưởng publisher
- **Backpressure:** JetStream cho phép persistent stream, consumer không theo kịp không bị mất message

**Luồng tách ghép:**

```mermaid
flowchart TD
    subgraph pub["Publishers (scale độc lập)"]
        W1["worker-1"]
        W2["worker-2"]
        WN["worker-N"]
    end

    NATS["NATS Cluster\nchat.tokens.*"]

    subgraph sub["Subscribers — QueueGroup (scale độc lập)"]
        S1["worker-sync-chat-1"]
        S2["worker-sync-chat-2"]
        SM["worker-sync-chat-M"]
    end

    W1 & W2 & WN -->|"publish"| NATS
    NATS -->|"round-robin"| S1
    NATS -->|"round-robin"| S2
    NATS -->|"round-robin"| SM
```

Tỉ lệ N:M hoàn toàn độc lập — có thể scale worker (LLM throughput) và worker-sync-chat (delivery throughput) riêng biệt.

---

#### 3.2.5 Centrifugo (Realtime Push)

**Thiết kế:** Centrifugo quản lý WebSocket connections. Có thể cluster nhiều node thông qua Redis adapter hoặc Nats adapter.

```yaml
# docker-compose.yaml
ulimits:
  nofile:
    soft: 65535
    hard: 65535
```

`ulimits` được set cho phép tới ~65k concurrent connections trên một node. Với Centrifugo cluster + Redis, số này scale tuyến tính theo số node.

**Centrifugo JWT architecture:** chatbot-service ký JWT với `sub = chat_id`. Client dùng JWT này để subscribe channel `chat:{chat_id}`. Bất kỳ Centrifugo node nào trong cluster cũng verify được nếu cùng `CENTRIFUGO_TOKEN_HMAC_SECRET` — không cần sticky session.

---

#### 3.2.6 ClickHouse (Storage)

**Thiết kế:** Columnar database được tối ưu cho write throughput cao và analytical queries.

**Scale strategy:**
- **Vertical:** ClickHouse tận dụng tốt multi-core, tăng CPU/RAM là cách đơn giản nhất
- **Horizontal:** ClickHouse cluster với ReplicatedMergeTree + Distributed tables
- **Write pattern trong POC:** Batch write sau khi `done=true` — một INSERT duy nhất cho toàn bộ assistant response, thay vì insert từng token

```go
// cmd/worker-sync-chat/main.go
if event.Done {
    content := b.buf.String()      // ← gom toàn bộ tokens
    go persistAssistantMessage(db, event.ChatID, sessionID, content)  // ← async insert
}
```

Batch write pattern này giảm số lượng INSERT xuống còn 1 per conversation turn, thân thiện với ClickHouse MergeTree engine.

---

### 3.3 Ma trận Scale đàn hồi

| Thành phần | Scale ngang | Scale dọc | Stateless | Bottleneck hiện tại |
|-----------|------------|-----------|-----------|---------------------|
| chatbot-service | Dễ (stateless) | Không cần | Có | Chưa có load balancer |
| worker | Tự động (Temporal) | Có ích | Một phần | `MaxAttempts=1` hạn chế resilience |
| worker-sync-chat | Cần Queue Group | Hạn chế | Không (in-memory buffer) | Dùng `Subscribe` thay vì `QueueSubscribe` |
| NATS | Cluster 3-5 node | Ít ảnh hưởng | N/A | Single node trong POC |
| Centrifugo | Cluster + Redis | Không cần | Có | Single node trong POC |
| ClickHouse | Sharding/Replica | Rất hiệu quả | N/A | Single node trong POC |
| Temporal | Cluster sẵn có | Có ích | N/A | Single node trong POC |

---

## 4. Tính chất Độ trễ thấp (Low Latency)

### 4.1 Định nghĩa và các loại độ trễ

Trong hệ thống chatbot streaming, có hai loại độ trễ quan trọng:

- **Time-to-first-token (TTFT):** Thời gian từ khi user gửi message đến khi nhận được ký tự đầu tiên từ LLM
- **Token-to-screen latency:** Thời gian từ khi Gemini generate một token đến khi token đó hiển thị trên màn hình user

### 4.2 Phân tích pipeline độ trễ

#### 4.2.1 Streaming LLM thay vì batch response

**Vấn đề với batch:** User phải chờ Gemini tạo xong toàn bộ response (có thể 5-30 giây) rồi mới nhận được gì.

**Giải pháp trong POC:** Gemini streaming API + NATS publish từng token:

```go
// internal/llm/activity.go
iter := cs.SendMessageStream(ctx, genai.Text(currentMsg))
for {
    resp, err := iter.Next()         // ← nhận token ngay khi có
    // ...
    if err := nc.Publish(subject, data); err != nil {  // ← publish ngay lập tức
```

Mỗi token được publish lên NATS **ngay khi Gemini trả về**, không tích lũy buffer. Đây là yếu tố quyết định giảm perceived latency.

---

#### 4.2.2 Pipeline độ trễ token-to-screen

```mermaid
flowchart TD
    G["Gemini\ngenerates token"]
    W["worker\niter.Next()"]
    N["NATS broker"]
    WS["worker-sync-chat"]
    CF["Centrifugo"]
    C["Client browser\nreceives token ✅"]

    G -->|"~0ms"| W
    W -->|"~1–5ms\nNATS publish"| N
    N -->|"~1–5ms\ndeliver"| WS
    WS -->|"~2–10ms\nHTTP POST"| CF
    CF -->|"~1–5ms\nWebSocket frame"| C
```

**Tổng token-to-screen: ~5–25ms** (trong cùng datacenter/Docker network)

**So sánh với các phương án khác:**

```mermaid
xychart-beta horizontal
    title "Độ trễ trung bình per token (ms)"
    x-axis ["HTTP polling (1s)", "Long-polling", "WebSocket streaming"]
    bar [500, 125, 15]
```

---

#### 4.2.3 Async write tách biệt critical path

```go
// worker-sync-chat: critical path (low latency)
publishToCentrifugo("chat:"+event.ChatID, event)   // ← phải nhanh

// worker-sync-chat: non-critical (async, không block stream)
if event.Done {
    go persistAssistantMessage(db, event.ChatID, sessionID, content)  // ← goroutine riêng
}
```

ClickHouse write **không bao giờ block** luồng token delivery. Nếu ClickHouse chậm hoặc tạm thời không khả dụng, user vẫn nhận được stream real-time.

---

#### 4.2.4 Gemini client singleton (tránh cold-start)

```go
// internal/llm/activity.go
var (
    geminiClient     *genai.Client
    geminiClientOnce sync.Once          // ← khởi tạo một lần duy nhất
)
```

`sync.Once` đảm bảo Gemini client chỉ được khởi tạo một lần per worker process. Các activity call tiếp theo **không tốn thời gian** tạo HTTP client, TLS handshake mới.

---

#### 4.2.5 Centrifugo channel model

Centrifugo dùng **channel-per-chat** pattern:

```
channel: "chat:{chat_id}"
```

Mỗi chat có channel riêng. Server chỉ push tới subscriber của channel đó — không cần broadcast toàn bộ connections, không có unnecessary fan-out.

JWT token có `sub = chat_id` đảm bảo client chỉ subscribe đúng channel của mình:

```go
// chatbot-service/main.go
tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
    "sub": chatID,                              // ← channel authorization
    "exp": time.Now().Add(time.Hour).Unix(),
})
```

---

#### 4.2.6 Temporal heartbeat và TTFT

```go
// internal/llm/activity.go
activity.RecordHeartbeat(ctx, "streaming")
```

Heartbeat được gọi mỗi vòng lặp token. Điều này:
1. Báo cho Temporal biết activity còn sống (không bị timeout)
2. Cho phép cancellation — nếu user cancel chat, Temporal gửi signal và activity dừng stream

Không ảnh hưởng trực tiếp TTFT nhưng đảm bảo **độ tin cậy của stream** trong long-running generation.

---

### 4.3 Các yếu tố ảnh hưởng độ trễ cần lưu ý

#### 4.3.1 NATS connection per activity (cần cải thiện)

```go
// internal/llm/activity.go — hiện tại
func StreamLLMActivity(ctx context.Context, ...) error {
    nc, err := nats.Connect(os.Getenv("NATS_URL"))   // ← kết nối mới mỗi activity call
    defer nc.Close()
```

Mỗi lần activity được gọi, worker mở một TCP connection mới tới NATS. Thời gian TCP handshake thêm khoảng **2-10ms** vào TTFT.

**Cải thiện:** Dùng connection pool tương tự Gemini client singleton:
```go
var (
    natsConn     *nats.Conn
    natsConnOnce sync.Once
)
```

---

#### 4.3.2 In-memory buffer trong worker-sync-chat

```go
// worker-sync-chat/main.go
sessions := make(map[string]*buffered)  // ← in-memory map
```

Buffer này tích lũy tokens để batch write vào ClickHouse. Tuy nhiên, nó **không block** delivery vì Centrifugo push và buffer write xảy ra đồng thời:

```go
publishToCentrifugo(...)     // ← thực hiện ngay
// sau đó mới update buffer
sessions[event.ChatID].buf.WriteString(event.Token)
```

**Rủi ro:** Nếu worker-sync-chat crash, buffer bị mất. Response không được persist vào ClickHouse. Stream đã delivered tới client nhưng history bị thiếu.

---

## 5. Đánh giá khả năng chịu lỗi (Fault Tolerance)

### 5.1 Failure scenarios từng thành phần

#### Worker crash giữa stream — rủi ro cao nhất

```go
// internal/workflow/chat.go
RetryPolicy: &temporal.RetryPolicy{
    MaximumAttempts: 1,   // tắt retry hoàn toàn
}
HeartbeatTimeout: 30 * time.Second
```

Timeline khi worker crash:
```
T+0s   Worker crash
T+30s  Temporal phát hiện qua HeartbeatTimeout
T+30s  MaxAttempts=1 → workflow fail, không reschedule
T+∞    Chat không có response, user không nhận được thông báo
```

#### worker-sync-chat crash — mất history

```go
// cmd/worker-sync-chat/main.go — buffer hoàn toàn in-memory
sessions := make(map[string]*buffered)

// fire-and-forget, không retry khi ClickHouse lỗi
go persistAssistantMessage(db, event.ChatID, sessionID, content)
```

Crash → buffer mất → ClickHouse thiếu assistant message. Tokens đã push tới client trước crash thì vẫn hiển thị đúng, nhưng history bị mất vĩnh viễn.

#### ClickHouse down — silent failure

```go
func persistAssistantMessage(db *sql.DB, ...) {
    _, err := db.ExecContext(...)
    if err != nil {
        log.Printf("clickhouse insert: %v", err)  // chỉ log, không retry, không alert
    }
}
```

#### Gemini API lỗi — có xử lý, không retry

```go
// internal/llm/activity.go
if err != nil {
    errEvent := types.TokenEvent{..., Done: true, Error: err.Error()}
    nc.Publish(subject, data)   // client biết có lỗi ✅
    return fmt.Errorf("stream: %w", err)
    // nhưng MaxAttempts=1 → không retry ❌
}
```

### 5.2 Ma trận chịu lỗi

| Failure scenario | Phát hiện | Ảnh hưởng user | Recovery tự động |
|---|---|---|---|
| chatbot-service crash | K8s restart (~10s) | Request đang xử lý fail | ✅ Pod mới lên |
| worker crash giữa stream | HeartbeatTimeout 30s | Chat không có response | ❌ MaxAttempts=1 |
| worker-sync-chat crash | K8s restart (~10s) | History của chat đang stream bị mất | ❌ Buffer lost |
| NATS node fail | NATS raft | In-flight messages có thể mất | ✅ Cluster tự heal |
| Centrifugo node fail | K8s restart | Tokens đang push mất | ⚠️ Client reconnect |
| ClickHouse down | Không phát hiện | History không ghi | ❌ Silent fail |
| Gemini API down | Có (error event) | User thấy lỗi | ❌ Manual retry |

---

## 6. Đánh giá khả năng phục hồi (Recovery)

### 6.1 Phân tích từng tình huống

#### Sau khi worker-sync-chat restart

Hiện dùng NATS core subscribe — không có persistent consumer:

```go
// Plain Subscribe, không phải JetStream durable consumer
nc.Subscribe(subject, func(msg *nats.Msg) { ... })
```

Messages in-flight khi pod restart → **mất hoàn toàn**. Cần JetStream durable consumer để replay sau restart.

#### Sau khi worker restart

```
T+0s    Worker crash
T+30s   Temporal phát hiện HeartbeatTimeout
T+30s   Workflow fail (MaxAttempts=1) → không reschedule
T+∞     User phải gửi lại message thủ công
```

#### Sau khi chatbot-service restart — OK

Temporal workflow tiếp tục độc lập với chatbot-service. Pod mới serve request mới bình thường. Không mất dữ liệu.

### 6.2 Ma trận phục hồi

```mermaid
flowchart LR
    subgraph ok["Phục hồi tự động ✅"]
        A["chatbot-service\ncrash → K8s restart\n~10s downtime"]
        B["NATS node fail\n→ raft failover\n~15-30s"]
        C["Temporal node fail\n→ leader election\nworkflow state OK"]
    end

    subgraph partial["Phục hồi một phần ⚠️"]
        D["Centrifugo crash\n→ K8s restart\nclient reconnect\nnhưng mất tokens in-flight"]
    end

    subgraph fail["Không tự phục hồi ❌"]
        E["worker crash\n→ MaxAttempts=1\nworkflow fail\nuser retry thủ công"]
        F["worker-sync-chat crash\n→ buffer mất\nhistory thiếu vĩnh viễn"]
        G["ClickHouse down\n→ write fail silently\nhistory không ghi"]
    end
```

| Tình huống | Thời gian phục hồi | Mất dữ liệu | Cần can thiệp |
|---|---|---|---|
| chatbot-service restart | ~10s | Không | Không |
| worker restart | 30s phát hiện + không recover | Chat response bị mất | Có (user gửi lại) |
| worker-sync-chat restart | ~10s | History chat đang stream | Không |
| NATS cluster restart | ~15–30s | In-flight messages | Không |
| ClickHouse down | Không phát hiện | Mọi history trong downtime | Có (manual fix) |

---

## 7. Đánh giá Performance

### 7.1 Phân tích TTFT (Time-to-first-token)

```mermaid
flowchart TD
    A["POST /api/chats"]
    B["ClickHouse INSERT\n~2–5ms"]
    C["Temporal StartWorkflow\n~5–20ms"]
    D["HTTP 200 → client\ntổng ~10–30ms"]
    E["Client subscribe WebSocket\n~10–50ms TLS handshake"]
    F["Temporal dispatch → worker\n~10–50ms poll interval"]
    G["nats.Connect mới\n~5–10ms ⚠️ có thể fix"]
    H["Gemini API TTFT\n~200–2000ms\nDOMINATED"]
    I["NATS publish\n~1–3ms"]
    J["HTTP POST Centrifugo\n~3–8ms ⚠️ no reuse"]
    K["WebSocket push\n~1–3ms"]
    L["Client nhận token đầu tiên"]

    A --> B --> C --> D
    D --> E --> F --> G --> H
    H --> I --> J --> K --> L
```

**TTFT tổng: ~250ms–2s** — Gemini chiếm >90%, infra chỉ đóng góp ~20–80ms.

### 7.2 Token-to-screen latency

| Hop | Latency | Có thể cải thiện |
|---|---|---|
| Gemini → worker `iter.Next()` | ~0ms | Không (streaming) |
| worker → NATS publish | ~1–3ms | Không (đã nhanh) |
| NATS → worker-sync-chat | ~1–3ms | Không |
| worker-sync-chat → Centrifugo HTTP | ~3–8ms | ✅ Reuse `http.Client` |
| Centrifugo → client WebSocket | ~1–3ms | Không |
| **Tổng** | **~6–17ms** | |

### 7.3 Throughput thực tế

| Thành phần | Throughput lý thuyết | Giới hạn thực tế |
|---|---|---|
| chatbot-service | ~1000 req/s/pod | `sql.DB` không set `MaxOpenConns` → connection leak |
| worker | N concurrent streams | **Gemini API quota** — không phải CPU/RAM |
| worker-sync-chat | ~50k msg/s/instance | HTTP client không reuse → ~5k msg/s thực tế |
| Centrifugo | 10k–100k conn/node | ulimits đã set 65535 ✅ |
| NATS | ~10M msg/s cluster | Không phải bottleneck |

**Kết luận performance:** Scale thêm worker không giúp ích nếu đã chạm Gemini rate limit. Bottleneck thực tế là quota API, không phải infra.

---

## 8. Tổng kết và ưu tiên fix

### 8.1 Roadmap theo mức độ ưu tiên

```mermaid
quadrantChart
    title Ưu tiên fix — Tác động vs Nỗ lực
    x-axis Nỗ lực thấp --> Nỗ lực cao
    y-axis Tác động thấp --> Tác động cao
    quadrant-1 Quick win
    quadrant-2 Major project
    quadrant-3 Fill in later
    quadrant-4 Thankless task
    MaximumAttempts 1→3: [0.15, 0.92]
    Singleton NATS conn: [0.12, 0.65]
    Reuse http.Client: [0.10, 0.55]
    MaxOpenConns ClickHouse: [0.08, 0.60]
    JetStream durable consumer: [0.55, 0.88]
    ClickHouse retry queue: [0.50, 0.75]
    OpenTelemetry tracing: [0.60, 0.50]
    shardCount từ env: [0.15, 0.30]
```

### 8.2 Danh sách fix theo thứ tự

| Ưu tiên | Vấn đề | File | Fix |
|---|---|---|---|
| 🔴 1 | `MaximumAttempts: 1` | [internal/workflow/chat.go](internal/workflow/chat.go) | Tăng lên 3, thêm idempotency key |
| 🔴 2 | Buffer in-memory worker-sync-chat | [cmd/worker-sync-chat/main.go](cmd/worker-sync-chat/main.go) | JetStream durable consumer |
| 🔴 3 | ClickHouse write silent fail | [cmd/worker-sync-chat/main.go](cmd/worker-sync-chat/main.go) | Retry với exponential backoff |
| 🟡 4 | `nats.Connect()` mới mỗi activity | [internal/llm/activity.go](internal/llm/activity.go) | Singleton `sync.Once` |
| 🟡 5 | `http.Client` không reuse | [cmd/worker-sync-chat/main.go](cmd/worker-sync-chat/main.go) | Package-level `http.Client` |
| 🟡 6 | `sql.DB` không set pool | [cmd/chatbot-service/main.go](cmd/chatbot-service/main.go) | `db.SetMaxOpenConns(20)` |
| 🟢 7 | `shardCount` hardcode = 8 | [internal/llm/activity.go](internal/llm/activity.go) | Đọc từ env `SHARD_COUNT` |
| 🟢 8 | Không có distributed tracing | — | OpenTelemetry + Jaeger |

---

## 9. Kiến trúc Production (đã triển khai)

```mermaid
flowchart TD
    subgraph api["API Layer — Deployment + HPA (CPU > 60%)"]
        LB["Load Balancer\nIngress"]
        S1["chatbot-service-1"]
        S2["chatbot-service-2"]
        SN["chatbot-service-N"]
        LB --> S1 & S2 & SN
    end

    subgraph wf["Workflow Layer — Deployment + KEDA (queue depth)"]
        TC["Temporal Cluster\n3-node raft"]
        W1["worker-1\nshard(chatID)%8"]
        W2["worker-2\nshard(chatID)%8"]
        WN["worker-N\nshard(chatID)%8"]
        TC --> W1 & W2 & WN
    end

    subgraph msg["Messaging Layer — StatefulSet 8 replicas\nchat.tokens.{shard}.{chatID}"]
        NC["NATS Cluster\n3-node JetStream"]
        SY0["sync-chat-0\nshard 0"]
        SY1["sync-chat-1\nshard 1"]
        SY7["sync-chat-7\nshard 7"]
        NC -->|"fnv32(chatID)%8\nordering đảm bảo"| SY0
        NC --> SY1
        NC --> SY7
    end

    subgraph rt["Realtime Layer — Deployment + HPA (conn/pod > 10k)"]
        CFG["Centrifugo Cluster\n+ Redis broker"]
    end

    subgraph db["Storage Layer"]
        CHC[("ClickHouse Cluster\nReplicatedMergeTree")]
    end

    api -->|"StartWorkflow gRPC"| wf
    wf -->|"publish chat.tokens.{shard}.{id}"| msg
    msg -->|"forward tokens HTTP"| rt
    msg -->|"batch write async"| db
    api -->|"write user msg"| db
```

**Điểm khác biệt so với thiết kế ban đầu:**

| Thành phần | Trước | Sau |
|---|---|---|
| worker-sync-chat routing | `QueueSubscribe` round-robin | Shard-based FNV hash — ordering đảm bảo |
| K8s kind | Deployment | **StatefulSet** — hostname auto-map shard |
| NATS subject | `chat.tokens.*` | `chat.tokens.{shard}.{chatID}` |
| `SHARD_ID` config | Manual env | Auto-detect từ hostname pod |

---

## 10. Kết luận

Kiến trúc POC có nền tảng tốt nhưng chưa sẵn sàng production ở 3 điểm:

**Scale đàn hồi — Đạt:** Mỗi thành phần scale độc lập. Temporal tự load-balance worker. Shard-based routing đảm bảo tính tuần tự token khi scale worker-sync-chat. KEDA scale worker theo đúng metric (queue depth thay vì CPU).

**Độ trễ — Đạt:** Token-to-screen ~6–17ms. TTFT dominated bởi Gemini (~200ms–2s) — scale infra không giúp ích, cần tối ưu prompt hoặc dùng model nhanh hơn.

**Chịu lỗi — Chưa đạt:** `MaximumAttempts: 1` là vấn đề nghiêm trọng nhất. Worker crash = chat chết, không có cơ chế tự recover.

**Phục hồi — Chưa đạt:** Buffer in-memory và ClickHouse write fire-and-forget tạo ra data loss không thể phát hiện. Cần JetStream durable consumer và retry queue trước khi production.

**3 việc phải làm trước khi production:**
1. `MaximumAttempts: 1` → 3 trong [internal/workflow/chat.go](internal/workflow/chat.go)
2. JetStream durable consumer thay `nc.Subscribe` thường trong [cmd/worker-sync-chat/main.go](cmd/worker-sync-chat/main.go)
3. ClickHouse write retry với dead-letter queue
