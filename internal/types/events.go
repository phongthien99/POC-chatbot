package types

type TokenEvent struct {
	ChatID      string `json:"chat_id"`
	SessionID   string `json:"session_id"`
	Token       string `json:"token"`
	Seq         int    `json:"seq"`          // thứ tự token trong một chat turn, bắt đầu từ 1
	PublishedAt int64  `json:"published_at"` // unix nanoseconds khi worker publish lên NATS
	Done        bool   `json:"done"`
	Error       string `json:"error,omitempty"`
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
