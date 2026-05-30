package types

type TokenEvent struct {
	ChatID      string `json:"chat_id"`
	SessionID   string `json:"session_id"`
	Token       string `json:"token"`
	Seq         int    `json:"seq"`          // thứ tự token trong một chat turn, bắt đầu từ 1
	PublishedAt int64  `json:"published_at"` // unix nanoseconds khi worker publish lên NATS
	Done        bool   `json:"done"`
	Error       string `json:"error,omitempty"`

	// Latency tracking: timestamps theo hành trình token từ LLM → browser
	ActivityStartedAt     int64 `json:"activity_started_at,omitempty"`     // unix ns khi StreamLLMActivity bắt đầu (chỉ set trên seq=1)
	NatsReceivedAt        int64 `json:"nats_received_at,omitempty"`        // unix ns khi worker-sync nhận từ NATS
	CentrifugoPublishedAt int64 `json:"centrifugo_published_at,omitempty"` // unix ns khi worker-sync publish lên Centrifugo
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
