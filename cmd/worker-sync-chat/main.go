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

func main() {
	nc, err := connectNATS()
	if err != nil {
		log.Fatalf("nats: %v", err)
	}
	defer nc.Close()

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
	log.Printf("subscribing to subject: %s", subject)

	var mu sync.Mutex

	type buffered struct {
		buf       *bytes.Buffer
		sessionID string
		lastSeq   int
	}
	sessions := make(map[string]*buffered)

	// Plain Subscribe — không cần QueueSubscribe vì routing đã deterministic theo shard.
	// Mỗi chat_id luôn map vào cùng một shard subject → cùng một instance nhận.
	_, err = nc.Subscribe(subject, func(msg *nats.Msg) {
		receivedAt := time.Now().UnixNano()

		var event types.TokenEvent
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			log.Printf("unmarshal: %v", err)
			return
		}

		// đo latency NATS publish → consumer nhận
		if event.PublishedAt > 0 {
			latencyMs := float64(receivedAt-event.PublishedAt) / 1e6
			log.Printf("nats_latency chat=%s seq=%d %.2fms", event.ChatID, event.Seq, latencyMs)
		}

		publishToCentrifugo("chat:"+event.ChatID, event)

		mu.Lock()
		defer mu.Unlock()

		if event.Done {
			if b, ok := sessions[event.ChatID]; ok {
				content := b.buf.String()
				sessionID := b.sessionID
				delete(sessions, event.ChatID)
				go persistAssistantMessage(db, event.ChatID, sessionID, content)
			}
			return
		}

		if sessions[event.ChatID] == nil {
			sessions[event.ChatID] = &buffered{buf: &bytes.Buffer{}, sessionID: event.SessionID}
		}
		b := sessions[event.ChatID]

		// phát hiện đảo thứ tự token
		if event.Seq > 0 && event.Seq != b.lastSeq+1 {
			log.Printf("ORDER VIOLATION chat=%s: expected seq %d, got %d",
				event.ChatID, b.lastSeq+1, event.Seq)
		}
		b.lastSeq = event.Seq
		b.buf.WriteString(event.Token)
	})
	if err != nil {
		log.Fatalf("nats subscribe: %v", err)
	}

	log.Println("worker-sync-chat started, waiting for messages...")
	select {}
}

func persistAssistantMessage(db *sql.DB, chatID, sessionID, content string) {
	_, err := db.ExecContext(context.Background(),
		"INSERT INTO chatbot.chat_messages (chat_id, message_id, session_id, role, content, created_at) VALUES (?, ?, ?, 'assistant', ?, ?)",
		chatID, uuid.New().String(), sessionID, content, time.Now(),
	)
	if err != nil {
		log.Printf("clickhouse insert: %v", err)
	}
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

	resp, err := http.DefaultClient.Do(req)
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
