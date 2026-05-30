# Kiến Trúc Event-Driven cho Real-Time LLM Streaming Chatbot

> **Tóm tắt:** Bài viết trình bày thiết kế và triển khai một hệ thống chatbot streaming real-time dựa trên kiến trúc event-driven, kết hợp Temporal workflow engine, NATS JetStream, Centrifugo WebSocket server và ClickHouse. Chúng tôi phân tích các vấn đề cốt lõi của bài toán streaming LLM tới trình duyệt, đề xuất giải pháp phân tầng trách nhiệm, và đánh giá các tính chất quan trọng: độ trễ, khả năng chịu lỗi, khả năng mở rộng và tính nhất quán dữ liệu.

---

## 1. Đặt Vấn Đề

### 1.1 Bài toán streaming LLM

Các Large Language Model (LLM) hiện đại như Gemini, GPT-4 hay Claude đều hỗ trợ **streaming API** — trả về từng token ngay khi model sinh ra thay vì chờ hoàn tất toàn bộ response. Đặc điểm này tạo ra trải nghiệm người dùng vượt trội so với mô hình request-response truyền thống: người dùng nhận được phản hồi gần như ngay lập tức, perceived latency giảm đáng kể dù total generation time không đổi.

Tuy nhiên, việc truyền tải luồng token từ LLM backend tới hàng nghìn trình duyệt đồng thời đặt ra một tập hợp các vấn đề kỹ thuật không tầm thường:

**Vấn đề 1 — Tight coupling giữa generation và delivery.**
Trong kiến trúc naive, API server vừa gọi LLM API vừa duy trì kết nối HTTP/WebSocket tới client. Nếu client tạm thời mất kết nối, quá trình generation bị ngắt. Nếu server restart, toàn bộ các stream đang xử lý bị hủy không thể phục hồi.

**Vấn đề 2 — Thiếu durable execution.**
LLM generation là long-running operation, có thể kéo dài 30–120 giây. Trong khoảng thời gian đó, worker process có thể crash vì lý do tùy ý (OOM, hardware failure, deployment rollout). Không có cơ chế checkpoint và resume, toàn bộ computation phải thực hiện lại từ đầu — hoặc tệ hơn, bị mất hoàn toàn.

**Vấn đề 3 — Token ordering khi scale ngang.**
Khi hệ thống chạy nhiều worker instance song song, các token của cùng một conversation có thể đến delivery layer theo thứ tự bất định nếu không có cơ chế ordering explicit. Điều này vi phạm tính nhất quán ngữ nghĩa của response.

**Vấn đề 4 — Data persistence không đảm bảo.**
Lịch sử hội thoại là yêu cầu nghiệp vụ quan trọng. Với pattern fire-and-forget phổ biến, failure trong quá trình ghi database dẫn đến data loss âm thầm — không có retry, không có alerting, không có khả năng reconciliation.

### 1.2 Phân tích các giải pháp hiện có

Phần lớn open-source chatbot framework (Dify, Open WebUI, LibreChat) giải quyết bài toán streaming theo hướng đơn giản nhất: **Server-Sent Events (SSE) trực tiếp từ API server**.

```mermaid
flowchart LR
    Client["Browser"] -->|"POST /chat"| API["API Server"]
    API -->|"Streaming API"| LLM["LLM Provider"]
    LLM -->|"token chunks"| API
    API -->|"SSE / chunked HTTP"| Client
```

Kiến trúc này có ưu điểm rõ ràng: đơn giản, ít component, dễ debug. Tuy nhiên, nó không giải quyết được các vấn đề đã nêu ở mục 1.1, đặc biệt là durable execution và horizontal scaling với ordering guarantee.

---

## 2. Kiến Trúc Đề Xuất

### 2.1 Nguyên tắc thiết kế

Kiến trúc đề xuất được xây dựng trên ba nguyên tắc cốt lõi:

1. **Separation of Concerns**: Mỗi thành phần chịu trách nhiệm duy nhất cho một mối quan tâm kỹ thuật cụ thể.
2. **Loose Coupling qua Message Passing**: Các thành phần giao tiếp qua message broker, không phụ thuộc trực tiếp vào nhau.
3. **Durable State Externalization**: Trạng thái hệ thống được lưu trữ bên ngoài process, đảm bảo khả năng phục hồi sau failure.

### 2.2 Tổng quan kiến trúc

```mermaid
flowchart TD
    Client["🖥️ Browser\n(React)"]

    subgraph api_layer["API Layer"]
        ChatbotSvc["chatbot-service\nGin REST API · Stateless"]
    end

    subgraph workflow_layer["Workflow Layer"]
        Temporal["Temporal\nDurable Workflow Engine\n· PostgreSQL backend\n· Raft consensus"]
    end

    subgraph worker_layer["Worker Layer"]
        Worker["worker\nTemporal Activity Worker\n· LLM streaming\n· Heartbeat"]
        WorkerSync["worker-sync-chat\nNATS Consumer\n· Token delivery\n· Persistence"]
    end

    subgraph messaging_layer["Messaging Layer"]
        NATS["NATS JetStream\nMessage Broker\n· Shard routing\n· Durable consumer"]
    end

    subgraph realtime_layer["Realtime Layer"]
        Centrifugo["Centrifugo\nWebSocket Server\n· Channel-per-chat\n· JWT authorization"]
    end

    subgraph llm_layer["LLM Layer"]
        Gemini["Gemini API\nStreaming inference"]
    end

    subgraph storage_layer["Storage Layer"]
        ClickHouse[("ClickHouse\nColumnar Analytics DB")]
    end

    Client -->|"POST /api/chats\nHTTP REST"| ChatbotSvc
    Client <-->|"WebSocket + JWT"| Centrifugo

    ChatbotSvc -->|"StartWorkflow\ngRPC"| Temporal
    ChatbotSvc -->|"INSERT user message"| ClickHouse

    Temporal -->|"Dispatch StreamLLMActivity"| Worker

    Worker -->|"SendMessageStream\nHTTPS"| Gemini
    Worker -->|"Publish chat.tokens.{shard}.{id}"| NATS

    NATS -->|"Deliver\nFNV hash routing"| WorkerSync

    WorkerSync -->|"HTTP Publish\nchat:{chatID}"| Centrifugo
    WorkerSync -->|"Batch INSERT\non completion"| ClickHouse
```

### 2.3 Luồng xử lý end-to-end

```mermaid
sequenceDiagram
    autonumber
    participant C as Browser
    participant S as chatbot-service
    participant CH as ClickHouse
    participant T as Temporal
    participant W as worker
    participant G as Gemini API
    participant N as NATS
    participant WS as worker-sync-chat
    participant CF as Centrifugo

    C->>S: POST /api/chats { message }
    S->>CH: INSERT user_message
    S->>T: StartWorkflow(chat_id, messages)
    S-->>C: 200 OK { chat_id, centrifugo_token }

    C->>CF: WebSocket handshake + JWT
    CF-->>C: Connected, subscribe "chat:{chat_id}"

    T->>W: Dispatch StreamLLMActivity
    W->>G: SendMessageStream(messages)

    loop Token stream
        G-->>W: token chunk
        W->>W: RecordHeartbeat(ctx)
        W->>N: Publish chat.tokens.{shard}.{chat_id}
        N->>WS: Deliver (FNV hash routing)
        WS->>CF: HTTP POST publish token
        CF-->>C: WebSocket push token
        WS->>WS: Buffer token in memory
    end

    G-->>W: stream EOF
    W->>N: Publish { done: true }
    N->>WS: Deliver done event
    WS->>CH: Batch INSERT assistant_message
    W-->>T: Activity complete
```

---

## 3. Nhiệm Vụ Từng Thành Phần

### 3.1 chatbot-service — API Gateway

`chatbot-service` là điểm vào duy nhất của hệ thống, được xây dựng trên Gin framework (Go). Theo nguyên tắc single responsibility, service này chỉ thực hiện ba nhiệm vụ:

- **Xác thực và định tuyến request** từ client
- **Ghi nhận user message** vào ClickHouse (synchronous, trên critical path)
- **Khởi động Temporal workflow** với workflow ID deterministc `chat-{chatID}-msg-{msgID}`

Service được thiết kế **stateless hoàn toàn**: không lưu session, không giữ connection tới client sau response. Điều này cho phép scale ngang không giới hạn phía sau load balancer mà không yêu cầu session affinity.

JWT Centrifugo được ký với claim `sub = chatID`, đảm bảo mỗi client chỉ có thể subscribe đúng channel của mình:

```mermaid
flowchart LR
    LB["Load Balancer\nnginx / Traefik"]
    S1["chatbot-service-1"]
    S2["chatbot-service-2"]
    SN["chatbot-service-N"]
    T["Temporal\ngRPC"]
    CH[("ClickHouse")]

    LB --> S1 & S2 & SN
    S1 & S2 & SN -->|"StartWorkflow"| T
    S1 & S2 & SN -->|"INSERT"| CH
```

### 3.2 Temporal — Durable Workflow Engine

Temporal là thành phần quan trọng nhất trong kiến trúc, giải quyết trực tiếp vấn đề durable execution. Temporal lưu trạng thái workflow vào PostgreSQL thông qua event sourcing — mỗi bước thực thi được ghi lại dưới dạng event, cho phép replay và resume sau failure.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Started : StartWorkflow
    Started --> Running : Activity dispatched
    Running --> HeartbeatTimeout : No heartbeat 30s
    HeartbeatTimeout --> Retrying : MaxAttempts > current
    Retrying --> Running : Redispatch to healthy worker
    Running --> Completed : Activity success
    Running --> Failed : MaxAttempts exhausted
    Completed --> [*]
    Failed --> [*]
```

**HeartbeatTimeout: 30 giây** là cơ chế phát hiện worker failure. Worker phải gọi `RecordHeartbeat()` trong mỗi vòng lặp token. Nếu Temporal không nhận được heartbeat trong 30 giây, nó kết luận worker đã chết và redispatch activity sang worker khác còn sống.

Temporal scale ngang thông qua **work-stealing**: các worker instance đăng ký vào cùng task queue `chat-task-queue`, Temporal tự động phân phối activity đến worker còn rảnh mà không cần cấu hình thêm.

```mermaid
flowchart LR
    T["Temporal Server\ntask-queue: chat-task-queue"]
    W1["worker-1\n(idle)"]
    W2["worker-2\n(busy)"]
    W3["worker-3\n(idle)"]

    T -->|"dispatch"| W1
    T -.->|"skip — busy"| W2
    T -->|"dispatch"| W3
```

### 3.3 worker — LLM Activity Executor

Worker thực thi `StreamLLMActivity`, chịu trách nhiệm duy nhất: **nhận token từ Gemini và publish lên NATS**. Worker không biết client là ai, không duy trì WebSocket, không quan tâm đến delivery logic.

Hai kỹ thuật tối ưu quan trọng:

**Singleton Gemini client** sử dụng `sync.Once` — tránh TCP handshake và TLS negotiation tốn kém cho mỗi activity call:

**Zero-buffer publishing** — mỗi token được publish lên NATS ngay khi `iter.Next()` trả về, không tích lũy batch. Điều này đảm bảo token-to-screen latency tối thiểu.

```mermaid
flowchart TD
    Start(["Activity invoked"])
    Connect["Gemini client\n(singleton, sync.Once)"]
    Stream["SendMessageStream()"]
    Loop{{"iter.Next()"}}
    Heartbeat["RecordHeartbeat(ctx)"]
    Publish["nc.Publish(chat.tokens.shard.chatID)"]
    Done["Publish done=true"]
    End(["Activity complete"])

    Start --> Connect --> Stream --> Loop
    Loop -->|"token"| Heartbeat --> Publish --> Loop
    Loop -->|"EOF / error"| Done --> End
```

### 3.4 NATS JetStream — Message Routing Layer

NATS đóng vai trò **decoupling layer** giữa generation và delivery. Điều này cho phép hai tốc độ hoạt động độc lập: nếu delivery layer chậm tạm thời, generation không bị block.

**Shard-based routing** là cơ chế đảm bảo token ordering khi scale ngang. Mỗi `chatID` được hash bằng FNV-32 và mod theo `shardCount`:

```
shard = fnv32(chatID) % shardCount
subject = "chat.tokens." + shard + "." + chatID
```

Tất cả token của cùng một conversation luôn đi qua **cùng một subject prefix**, và được consume bởi **cùng một worker-sync-chat instance** — ordering được đảm bảo tuyệt đối.

```mermaid
flowchart TD
    subgraph pub["Publishers — scale độc lập"]
        W1["worker-1\nchat A, C"]
        W2["worker-2\nchat B, D"]
    end

    subgraph nats["NATS JetStream"]
        S0["chat.tokens.shard0.*\nchat A, C"]
        S1["chat.tokens.shard1.*\nchat B, D"]
    end

    subgraph sub["Consumers — scale độc lập"]
        SY0["worker-sync-chat-0\nshard 0"]
        SY1["worker-sync-chat-1\nshard 1"]
    end

    W1 -->|"chatA → shard0"| S0
    W1 -->|"chatC → shard0"| S0
    W2 -->|"chatB → shard1"| S1
    W2 -->|"chatD → shard1"| S1
    S0 --> SY0
    S1 --> SY1
```

### 3.5 worker-sync-chat — Delivery và Persistence Bridge

`worker-sync-chat` là bridge giữa messaging layer và hai đầu ra: Centrifugo (real-time delivery) và ClickHouse (persistence). Nó tách critical path (delivery) khỏi non-critical path (persistence) một cách tường minh:

```mermaid
flowchart TD
    Receive["Nhận message từ NATS"]
    Buffer["Buffer token\n(in-memory map)"]
    Publish["Publish lên Centrifugo\nHTTP POST /api"]
    Check{{"event.Done?"}}
    Persist["go persistAssistantMessage()\n(goroutine riêng)"]

    Receive --> Buffer --> Publish --> Check
    Check -->|"false"| Receive
    Check -->|"true"| Persist
```

**Async persistence** sử dụng goroutine riêng đảm bảo ClickHouse write không bao giờ block luồng token delivery. Nếu database chậm hay tạm thời không khả dụng, user vẫn nhận được stream real-time không bị ảnh hưởng.

**Batch write pattern**: thay vì insert từng token (200–500 INSERT per response), toàn bộ response được buffer trong memory và ghi một lần duy nhất khi stream kết thúc. Pattern này thân thiện với ClickHouse MergeTree engine, giảm write amplification đáng kể.

### 3.6 Centrifugo — WebSocket Management

Centrifugo là dedicated WebSocket server, chịu trách nhiệm quản lý toàn bộ persistent connections từ browser. Việc tách WebSocket management ra khỏi application server mang lại lợi ích quan trọng: application server có thể restart bất kỳ lúc nào mà không ảnh hưởng đến WebSocket connections đang mở.

**Channel-per-chat model**: mỗi conversation có channel riêng `chat:{chatID}`. Server chỉ push đến subscriber của channel đó, không có unnecessary broadcast.

**JWT authorization flow**:

```mermaid
sequenceDiagram
    participant C as Browser
    participant S as chatbot-service
    participant CF as Centrifugo

    C->>S: POST /api/chats
    S->>S: Sign JWT { sub: chatID, exp: +1h }
    S-->>C: { chat_id, token: "eyJ..." }

    C->>CF: WebSocket connect\nAuthorization: Bearer eyJ...
    CF->>CF: Verify HMAC signature
    CF->>CF: Extract sub → chatID
    CF-->>C: Connected\nSubscribed "chat:{chatID}"
```

Centrifugo cluster với Redis/NATS adapter cho phép scale ngang không giới hạn — bất kỳ Centrifugo node nào cũng nhận được publish từ worker-sync-chat và forward đến subscriber đúng, bất kể subscriber đang kết nối vào node nào.

### 3.7 ClickHouse — Analytics Storage

ClickHouse là columnar OLAP database, được chọn vì hai lý do:

1. **Write throughput cao** — phù hợp với pattern append-only của chat messages
2. **Analytical queries** — hỗ trợ aggregation, full-text search trên lịch sử hội thoại với hiệu năng vượt trội so với row-oriented database

Hai loại data với hai write pattern khác nhau:

| Data | Writer | Timing | Pattern |
|------|--------|--------|---------|
| User message | chatbot-service | Synchronous, trước khi start workflow | Single INSERT per request |
| Assistant message | worker-sync-chat | Async, sau khi stream hoàn tất | Single INSERT per conversation turn |

---

## 4. Phân Tích Các Tính Chất Hệ Thống

### 4.1 Độ trễ (Latency)

Hệ thống có hai chỉ số độ trễ quan trọng:

**Time-to-First-Token (TTFT)** — thời gian từ khi user gửi message đến khi nhận được ký tự đầu tiên:

```mermaid
flowchart LR
    A["User POST\n~0ms"]
    B["ClickHouse write\n~2–5ms"]
    C["Temporal dispatch\n~10–50ms"]
    D["NATS connect\n~5–10ms"]
    E["Gemini TTFT\n~200–2000ms\n⬅ DOMINATED"]
    F["NATS publish\n~1–3ms"]
    G["Centrifugo push\n~3–8ms"]
    H["Browser render\n~1ms"]

    A --> B --> C --> D --> E --> F --> G --> H
```

**Token-to-screen latency** — thời gian từ khi Gemini generate một token đến khi hiện trên browser:

| Hop | Latency | Ghi chú |
|-----|---------|---------|
| Gemini → worker `iter.Next()` | ~0ms | Streaming, không buffer |
| NATS publish | ~1–3ms | In-datacenter |
| NATS → worker-sync-chat | ~1–3ms | Queue delivery |
| worker-sync-chat → Centrifugo | ~3–8ms | HTTP POST |
| Centrifugo → Browser WebSocket | ~1–3ms | Push |
| **Tổng** | **~6–17ms** | |

Nhận xét quan trọng: TTFT bị dominated bởi Gemini API (~90% tổng latency). Scale thêm infra không cải thiện TTFT — bottleneck thực sự là LLM inference latency.

### 4.2 Khả năng mở rộng (Scalability)

```mermaid
flowchart TD
    subgraph stateless["Scale tự do — Stateless"]
        CS["chatbot-service\nHPA: CPU > 60%"]
        W["worker\nKEDA: Temporal queue depth"]
    end

    subgraph shard["Scale có ràng buộc — Shard-based"]
        WS["worker-sync-chat\nStatefulSet: hostname → shard ID\nMax: shardCount instances"]
    end

    subgraph infra["Scale infrastructure"]
        NT["NATS\nCluster 3 node\nJetStream replication"]
        CF["Centrifugo\nCluster + Redis adapter"]
        CH["ClickHouse\nReplicatedMergeTree\nDistributed tables"]
        TM["Temporal\n3-node raft cluster"]
    end
```

`worker-sync-chat` là thành phần duy nhất có ràng buộc scaling: số instance tối đa bằng `shardCount`. Trên Kubernetes, dùng StatefulSet để hostname pod tự động map vào shard ID — pod-0 nhận shard 0, pod-1 nhận shard 1, v.v.

### 4.3 Khả năng chịu lỗi (Fault Tolerance)

```mermaid
flowchart TD
    subgraph auto_recover["Tự phục hồi ✅"]
        A["chatbot-service crash\n→ K8s restart ~10s\n→ Không mất dữ liệu"]
        B["NATS node fail\n→ Raft failover ~15-30s\n→ JetStream replay"]
        C["Temporal node fail\n→ Leader election\n→ Workflow state intact"]
    end

    subgraph partial["Phục hồi một phần ⚠️"]
        D["Centrifugo crash\n→ K8s restart\n→ Client reconnect\n→ Mất tokens in-flight"]
    end

    subgraph manual["Cần can thiệp ❌"]
        E["worker crash\n→ MaxAttempts=1\n→ Workflow fail\n→ User retry thủ công"]
        F["worker-sync-chat crash\n→ In-memory buffer mất\n→ History thiếu vĩnh viễn"]
        G["ClickHouse down\n→ Write fail silently\n→ Không phát hiện"]
    end
```

Timeline failure khi worker crash với cấu hình hiện tại (`MaximumAttempts: 1`):

```mermaid
gantt
    title Timeline Worker Crash — MaxAttempts=1
    dateFormat ss
    axisFormat T+%Ss

    section Normal operation
    Worker streaming tokens     :done, 00, 10s

    section Failure
    Worker process crash        :crit, crash, 10, 1s
    Temporal awaiting heartbeat :active, wait, 11, 30s

    section Outcome
    Temporal detects timeout    :milestone, detect, 41, 0s
    MaxAttempts exhausted       :crit, fail, 41, 5s
    Workflow permanently failed :crit, dead, 46, 10s
```

### 4.4 Ma trận đánh giá tổng hợp

| Tính chất | Mức độ | Vấn đề nghiêm trọng nhất |
|-----------|--------|--------------------------|
| Scale đàn hồi | ✅ Tốt | `worker-sync-chat` cần `QueueSubscribe` trước khi scale |
| Độ trễ | ✅ Tốt | TTFT dominated bởi Gemini, infra chỉ ~20–80ms |
| Chịu lỗi | ⚠️ Trung bình | `MaximumAttempts: 1` — worker crash không có recovery |
| Phục hồi | ❌ Yếu | Buffer in-memory + ClickHouse write silent fail |

---

## 5. Các Vấn Đề Cần Khắc Phục Trước Production

### 5.1 Phân loại theo mức độ ưu tiên

```mermaid
quadrantChart
    title Ưu tiên fix — Tác động vs Nỗ lực triển khai
    x-axis Nỗ lực thấp --> Nỗ lực cao
    y-axis Tác động thấp --> Tác động cao
    quadrant-1 Quick wins
    quadrant-2 Major projects
    quadrant-3 Fill in later
    quadrant-4 Thankless tasks
    MaximumAttempts 1→3: [0.15, 0.92]
    NATS singleton conn: [0.12, 0.65]
    MaxOpenConns ClickHouse: [0.08, 0.60]
    Reuse http.Client: [0.10, 0.55]
    JetStream durable consumer: [0.55, 0.88]
    ClickHouse retry queue: [0.50, 0.75]
    OpenTelemetry tracing: [0.60, 0.50]
    shardCount từ env: [0.15, 0.30]
```

### 5.2 Roadmap theo thứ tự

| Ưu tiên | Vấn đề | Vị trí | Giải pháp |
|---------|--------|--------|-----------|
| 🔴 P0 | `MaximumAttempts: 1` — tắt retry | `internal/workflow/chat.go` | Tăng lên 3, thêm idempotency |
| 🔴 P0 | Buffer in-memory `worker-sync-chat` | `cmd/worker-sync-chat/main.go` | JetStream durable consumer |
| 🔴 P0 | ClickHouse write silent fail | `cmd/worker-sync-chat/main.go` | Retry với exponential backoff |
| 🟡 P1 | `nats.Connect()` mới mỗi activity | `internal/llm/activity.go` | Singleton `sync.Once` |
| 🟡 P1 | `http.Client` không reuse | `cmd/worker-sync-chat/main.go` | Package-level client |
| 🟡 P1 | `sql.DB` không set pool | `cmd/chatbot-service/main.go` | `SetMaxOpenConns(20)` |
| 🟢 P2 | `shardCount` hardcode = 8 | `internal/llm/activity.go` | Đọc từ env `SHARD_COUNT` |
| 🟢 P2 | Không có distributed tracing | — | OpenTelemetry + Jaeger |

### 5.3 Tác động trước và sau khi áp dụng fix P0

```mermaid
flowchart LR
    subgraph before["Trước fix"]
        direction TB
        B1["MaxAttempts=1\nWorker crash = chat chết vĩnh viễn"]
        B2["nc.Subscribe thường\nCrash = in-flight messages mất"]
        B3["Fire-and-forget goroutine\nClickHouse down = silent data loss"]
    end

    subgraph after["Sau fix P0"]
        direction TB
        A1["MaxAttempts=3\nTemporal tự retry\nsang worker instance khác"]
        A2["JetStream durable consumer\nReplay từ offset sau restart"]
        A3["Retry + dead-letter queue\nData loss có thể phát hiện và reconcile"]
    end

    B1 -->|"fix #1"| A1
    B2 -->|"fix #2"| A2
    B3 -->|"fix #3"| A3

    style before fill:#fff0f0,stroke:#cc0000
    style after fill:#f0fff0,stroke:#00aa00
```

---

## 6. Sizing — Tài Nguyên Cho 1000 Concurrent Users

### 6.1 Giả định tải

| Thông số | Giá trị |
|----------|---------|
| Concurrent users | 1,000 |
| Active chat generations tại một thời điểm | ~300–400 (30–40% đang chờ LLM) |
| Token rate (Gemini ~20 token/s × 400 streams) | ~6,000–8,000 events/s |
| Requests/s tới chatbot-service | ~17 req/s |
| Thời gian mỗi response | 30–60s |

> **Lưu ý:** Bottleneck thực sự không phải infrastructure mà là **Gemini API concurrent request quota** (thường 100–500 tùy tier). Cần confirm quota trước khi scale tới 400 concurrent generations.

### 6.2 Tối ưu bắt buộc trước khi scale

Ba thay đổi nhỏ có tác động lớn nhất đến chi phí vận hành:

**① `MaxConcurrentActivityExecutionSize`: 5 → 20** — `cmd/worker/main.go`

Mỗi worker pod xử lý được 20 Gemini streams đồng thời thay vì 5. Giảm số pod cần thiết từ 80 xuống 20 cho 400 concurrent generations.

**② Package-level `http.Client` với connection pool** — `cmd/worker-sync-chat/main.go`

```go
var centrifugoHTTPClient = &http.Client{
    Transport: &http.Transport{MaxIdleConnsPerHost: 32},
    Timeout:   5 * time.Second,
}
```

Tại 8,000 publish/s, dùng `http.DefaultClient` không pool sẽ exhaust file descriptors. Connection pool tái sử dụng TCP connections đến Centrifugo, giảm overhead đáng kể.

**③ ClickHouse connection pool** — `cmd/chatbot-service/main.go`

```go
db.SetMaxOpenConns(20)
db.SetMaxIdleConns(10)
db.SetConnMaxLifetime(30 * time.Minute)
```

Tránh connection leak khi scale chatbot-service lên nhiều replicas.

### 6.3 So sánh tài nguyên trước và sau tối ưu

| Service | Trước tối ưu | Sau tối ưu |
|---------|-------------|-----------|
| worker | 80 pods / 24 CPU / 20Gi | **20 pods / 10 CPU / 10Gi** |
| worker-sync-chat | 8 pods / 4 CPU / 4Gi | 8 pods / 3.2 CPU / 4Gi |
| chatbot-service | 2 pods / 0.4 CPU / 256Mi | 2 pods / 0.4 CPU / 256Mi |
| Centrifugo | 2 pods / 2 CPU / 1Gi | 2 pods / 2 CPU / 1Gi |
| NATS | 3 pods / 3 CPU / 3Gi | 3 pods / 3 CPU / 3Gi |
| Temporal | 3 pods / 6 CPU / 12Gi | 3 pods / 6 CPU / 12Gi |
| PostgreSQL | 1 pod / 2 CPU / 4Gi | 1 pod / 2 CPU / 4Gi |
| ClickHouse | 1 pod / 2 CPU / 4Gi | 1 pod / 2 CPU / 4Gi |
| **Tổng** | **100 pods / ~43 CPU / ~48Gi** | **40 pods / ~28.6 CPU / ~38.5Gi** |

### 6.4 Khuyến nghị cluster Kubernetes

```
3 worker nodes × (16 vCPU / 32Gi RAM)
= 48 vCPU / 96Gi RAM
→ headroom ~40% cho burst và system overhead
```

```mermaid
pie title Phân bổ CPU sau tối ưu (~29 vCPU)
    "worker (LLM)" : 10
    "Temporal" : 6
    "NATS" : 3
    "worker-sync-chat" : 3.2
    "Centrifugo" : 2
    "PostgreSQL" : 2
    "ClickHouse" : 2
    "chatbot-service" : 0.4
```

### 6.5 Tùy chọn giảm chi phí thêm

**Dùng Temporal Cloud (managed):** Loại bỏ hoàn toàn 3 Temporal pods + 1 PostgreSQL pod (18 CPU / 16Gi). App layer còn lại chỉ cần ~11 CPU / 22Gi — có thể chạy trên **2 nodes × 8 vCPU / 16Gi**.

**Tăng `MaxConcurrentActivityExecutionSize` lên 40:** Nếu Gemini API không giới hạn, mỗi worker pod xử lý 40 streams → chỉ cần **10 pods** cho tầng worker.

---

## 7. So Sánh Với Các Giải Pháp Open Source

| Tiêu chí | Kiến trúc này | Dify | Open WebUI | LibreChat |
|----------|--------------|------|------------|-----------|
| Workflow engine | **Temporal** | Custom BPMN | Không có | Không có |
| Message broker | **NATS JetStream** | Redis pub/sub | Không có | Không có |
| Real-time transport | **Centrifugo WebSocket** | SSE | SSE | SSE |
| Storage | **ClickHouse** | PostgreSQL + Redis | SQLite/PG | MongoDB |
| Token ordering guarantee | **Shard-based FNV hash** | Không | Không | Không |
| Durable execution | **Temporal event sourcing** | Không | Không | Không |
| Độ phức tạp triển khai | Cao (7 service) | Trung bình | Thấp | Trung bình |

**Nhận xét:** Không có open-source chatbot framework nào kết hợp đủ bốn thành phần (Temporal + NATS JetStream + Centrifugo + ClickHouse) cho LLM streaming. Kiến trúc này giải quyết một tập vấn đề production mà các giải pháp đơn giản hơn bỏ qua, với đánh đổi là độ phức tạp triển khai cao hơn.

---

## 8. Kiến Trúc Production

```mermaid
flowchart TD
    subgraph api["API Layer\nDeployment + HPA (CPU > 60%)"]
        LB["Ingress / Load Balancer"]
        CS1["chatbot-service-1"]
        CS2["chatbot-service-2"]
        CSN["chatbot-service-N"]
        LB --> CS1 & CS2 & CSN
    end

    subgraph workflow["Workflow Layer\nDeployment + KEDA (queue depth)"]
        TC["Temporal Cluster\n3-node Raft + PostgreSQL"]
        W1["worker-1"]
        W2["worker-2"]
        WN["worker-N"]
        TC --> W1 & W2 & WN
    end

    subgraph messaging["Messaging Layer\nStatefulSet — 8 replicas"]
        NC["NATS Cluster\n3-node JetStream"]
        SY0["sync-chat-0\nshard 0"]
        SY1["sync-chat-1\nshard 1"]
        SY7["sync-chat-7\nshard 7"]
        NC -->|"fnv32(chatID) % 8"| SY0
        NC --> SY1
        NC --> SY7
    end

    subgraph realtime["Realtime Layer\nDeployment + HPA (conn/pod > 10k)"]
        CFG["Centrifugo Cluster\n+ Redis broker adapter"]
    end

    subgraph storage["Storage Layer"]
        CHC[("ClickHouse Cluster\nReplicatedMergeTree")]
    end

    api -->|"StartWorkflow gRPC"| workflow
    workflow -->|"Publish chat.tokens.{shard}.{id}"| messaging
    messaging -->|"HTTP Publish token"| realtime
    messaging -->|"Batch INSERT"| storage
    api -->|"INSERT user message"| storage
```

---

## 9. Kết Luận

Bài viết đã trình bày một kiến trúc event-driven cho bài toán streaming LLM chatbot, tập trung vào bốn tính chất: scale đàn hồi, độ trễ thấp, khả năng chịu lỗi và khả năng phục hồi.

**Đóng góp kỹ thuật chính** của kiến trúc là sự kết hợp của:

1. **Temporal** giải quyết durable execution — workflow không bao giờ bị mất dù worker crash bất kỳ lúc nào
2. **NATS shard-based routing** đảm bảo token ordering khi scale ngang worker-sync-chat
3. **Tách critical path khỏi non-critical path** — ClickHouse write không bao giờ block token delivery
4. **Centrifugo** tách WebSocket management khỏi application logic

**Giới hạn và hướng phát triển:** Ba vấn đề P0 cần giải quyết trước khi production là `MaximumAttempts: 1`, in-memory buffer, và ClickHouse write silent failure. Sau khi khắc phục, hệ thống có nền tảng kỹ thuật phù hợp cho quy mô hàng nghìn concurrent sessions.

**Đánh đổi cần cân nhắc:** Stack bảy service có chi phí vận hành cao hơn các giải pháp đơn giản như SSE trực tiếp. Với workload dưới vài trăm concurrent users, kiến trúc đơn giản hơn (Dify, Open WebUI) là lựa chọn hợp lý hơn về mặt kinh tế kỹ thuật.

---

*Stack: Go · Temporal · NATS JetStream · Centrifugo · Gemini API · ClickHouse · React/Vite*

*Phiên bản: 1.0 — 2026-05-30*
