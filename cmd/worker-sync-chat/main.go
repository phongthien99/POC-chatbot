package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
	"unicode"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"github.com/poc/chatbot/internal/types"
)

var centrifugoHTTPClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConnsPerHost: 32,
	},
	Timeout: 5 * time.Second,
}

func main() {
	nc, err := connectNATS()
	if err != nil {
		log.Fatalf("nats: %v", err)
	}
	defer nc.Close()

	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("jetstream context: %v", err)
	}
	if err := ensureStream(js); err != nil {
		log.Fatalf("ensure stream: %v", err)
	}

	db, err := connectClickHouse()
	if err != nil {
		log.Fatalf("clickhouse: %v", err)
	}

	// resolveShardID ưu tiên: SHARD_ID env → suffix số trong HOSTNAME → "" (catch-all).
	// "" nghĩa là single-instance mode: subscribe toàn bộ shard.
	shardID := resolveShardID()
	subject := "chat.tokens.>"
	if shardID != "" {
		subject = fmt.Sprintf("chat.tokens.%s.>", shardID)
	}

	// Durable consumer name — duy nhất theo shard để resume đúng cursor sau restart.
	consumerName := "sync-catchall"
	if shardID != "" {
		consumerName = "sync-shard-" + shardID
	}
	log.Printf("subscribing subject=%s consumer=%s", subject, consumerName)

	var mu sync.Mutex
	type buffered struct {
		buf       *bytes.Buffer
		sessionID string
		lastSeq   int
	}
	sessions := make(map[string]*buffered)

	handler := func(msg *nats.Msg) {
		receivedAt := time.Now().UnixNano()

		var event types.TokenEvent
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			log.Printf("unmarshal error, terminating message: %v", err)
			// Term() báo NATS không redeliver — tránh poison pill vòng lặp vô tận.
			_ = msg.Term()
			return
		}

		if event.PublishedAt > 0 {
			latencyMs := float64(receivedAt-event.PublishedAt) / 1e6
			log.Printf("nats_latency chat=%s seq=%d %.2fms", event.ChatID, event.Seq, latencyMs)
		}

		event.NatsReceivedAt = receivedAt
		event.CentrifugoPublishedAt = time.Now().UnixNano()
		publishToCentrifugo("chat:"+event.ChatID, event)

		mu.Lock()
		defer mu.Unlock()

		if event.Done {
			b, ok := sessions[event.ChatID]
			if !ok || b.buf.Len() == 0 {
				// Buffer trống: có thể là replay sau crash khi tất cả token đã ACK
				// nhưng done chưa kịp ACK. Log để theo dõi nhưng không block.
				log.Printf("warn: done event with no buffer chat=%s — possible replay, skipping persist", event.ChatID)
				_ = msg.Ack()
				return
			}
			content := b.buf.String()
			sessionID := b.sessionID
			delete(sessions, event.ChatID)

			// Ghi ClickHouse đồng bộ với retry trước khi ACK.
			// Nếu tất cả retry thất bại, vẫn ACK để tránh loop — log để alert.
			if err := persistWithRetry(db, event.ChatID, sessionID, content); err != nil {
				log.Printf("CRITICAL: clickhouse persist failed after retries chat=%s: %v", event.ChatID, err)
			}
			_ = msg.Ack()
			return
		}

		if sessions[event.ChatID] == nil {
			sessions[event.ChatID] = &buffered{buf: &bytes.Buffer{}, sessionID: event.SessionID}
		}
		b := sessions[event.ChatID]

		if event.Seq > 0 && event.Seq != b.lastSeq+1 {
			log.Printf("ORDER VIOLATION chat=%s: expected seq %d, got %d",
				event.ChatID, b.lastSeq+1, event.Seq)
		}
		b.lastSeq = event.Seq
		b.buf.WriteString(event.Token)

		// ACK sau khi đã deliver lên Centrifugo và cập nhật buffer.
		// Nếu crash xảy ra trước dòng này, NATS sẽ redeliver token đó sau khi restart.
		_ = msg.Ack()
	}

	// Durable push consumer với explicit ACK.
	// - Durable(consumerName): consumer tồn tại trên NATS server sau khi client disconnect.
	//   Khi restart, client bind lại consumer này và resume từ sequence chưa ACK.
	// - AckExplicit: NATS giữ message cho đến khi nhận msg.Ack() / msg.Nak() / msg.Term().
	// - AckWait(30s): nếu không nhận ACK trong 30s, NATS redeliver.
	// - MaxDeliver(5): sau 5 lần redeliver thất bại, message bị drop (tránh poison pill).
	// - DeliverNew: consumer mới chỉ nhận message từ thời điểm tạo trở đi.
	//   Consumer đã tồn tại (restart) tự động resume từ cursor cuối cùng — DeliverNew bị bỏ qua.
	_, err = js.Subscribe(
		subject,
		handler,
		nats.Durable(consumerName),
		nats.AckExplicit(),
		nats.AckWait(30*time.Second),
		nats.MaxDeliver(5),
		nats.DeliverNew(),
		nats.BindStream("CHAT_TOKENS"),
	)
	if err != nil {
		log.Fatalf("jetstream subscribe: %v", err)
	}

	log.Println("worker-sync-chat started, waiting for messages...")
	select {}
}

func ensureStream(js nats.JetStreamContext) error {
	cfg := &nats.StreamConfig{
		Name:     "CHAT_TOKENS",
		Subjects: []string{"chat.tokens.>"},
		MaxAge:   24 * time.Hour,
		Storage:  nats.FileStorage,
		Replicas: 1,
	}
	_, err := js.AddStream(cfg)
	if err == nil {
		return nil
	}
	if _, infoErr := js.StreamInfo("CHAT_TOKENS"); infoErr == nil {
		return nil
	}
	return fmt.Errorf("add stream: %w", err)
}

func persistWithRetry(db *sql.DB, chatID, sessionID, content string) error {
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		_, err := db.ExecContext(context.Background(),
			"INSERT INTO chatbot.chat_messages (chat_id, message_id, session_id, role, content, created_at) VALUES (?, ?, ?, 'assistant', ?, ?)",
			chatID, uuid.New().String(), sessionID, content, time.Now(),
		)
		if err == nil {
			return nil
		}
		log.Printf("clickhouse insert attempt %d/%d chat=%s: %v", attempt, maxAttempts, chatID, err)
		if attempt < maxAttempts {
			time.Sleep(time.Duration(attempt*2) * time.Second)
		}
	}
	return fmt.Errorf("all %d attempts failed", maxAttempts)
}

func publishToCentrifugo(channel string, data interface{}) {
	payload := map[string]interface{}{
		"method": "publish",
		"params": map[string]interface{}{
			"channel": channel,
			"data":    data,
		},
	}
	body, _ := json.Marshal(payload)

	req, err := http.NewRequest("POST", os.Getenv("CENTRIFUGO_API_URL"), bytes.NewReader(body))
	if err != nil {
		log.Printf("centrifugo request: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", os.Getenv("CENTRIFUGO_API_KEY"))

	resp, err := centrifugoHTTPClient.Do(req)
	if err != nil {
		log.Printf("centrifugo publish: %v", err)
		return
	}
	resp.Body.Close()
}

func connectNATS() (*nats.Conn, error) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	var nc *nats.Conn
	var err error
	for i := 0; i < 20; i++ {
		nc, err = nats.Connect(url)
		if err == nil {
			return nc, nil
		}
		log.Printf("nats not ready, retrying (%d/20)...", i+1)
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("nats connect: %w", err)
}

func connectClickHouse() (*sql.DB, error) {
	dsn := os.Getenv("CLICKHOUSE_DSN")
	var lastErr error
	for i := 0; i < 20; i++ {
		db, err := sql.Open("clickhouse", dsn)
		if err != nil {
			lastErr = err
		} else if pingErr := db.Ping(); pingErr != nil {
			db.Close()
			lastErr = pingErr
		} else {
			return db, nil
		}
		log.Printf("clickhouse not ready, retrying (%d/20): %v", i+1, lastErr)
		time.Sleep(3 * time.Second)
	}
	return nil, fmt.Errorf("clickhouse connect: %w", lastErr)
}

// resolveShardID trả về shard ID instance này phụ trách.
// Ưu tiên: SHARD_ID env → trailing digits của HOSTNAME → "" (catch-all).
//
// Ví dụ hostname "worker-sync-chat-3" → "3".
// Catch-all ("") = single-instance mode, subscribe toàn bộ 8 shard.
func resolveShardID() string {
	if id := os.Getenv("SHARD_ID"); id != "" {
		return id
	}
	hostname, _ := os.Hostname()
	// lấy chuỗi số ở cuối hostname
	i := len(hostname)
	for i > 0 && unicode.IsDigit(rune(hostname[i-1])) {
		i--
	}
	if i == len(hostname) {
		return "" // không có số cuối → catch-all
	}
	suffix := hostname[i:]
	n := 0
	for _, c := range suffix {
		n = n*10 + int(c-'0')
	}
	if n < 8 { // shardCount = 8, chỉ chấp nhận 0-7
		return suffix
	}
	return ""
}
