package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"sync"
	"time"

	"github.com/google/generative-ai-go/genai"
	nats "github.com/nats-io/nats.go"
	"go.temporal.io/sdk/activity"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/poc/chatbot/internal/types"
)

const (
	shardCount     = 8
	StreamName     = "CHAT_TOKENS"
	StreamSubjects = "chat.tokens.>"
)

// chatShard maps a chatID to a fixed shard [0, shardCount) using FNV-32a.
// Tất cả token của cùng một chat luôn đi vào cùng một NATS subject,
// đảm bảo worker-sync-chat instance tương ứng nhận đúng thứ tự.
func chatShard(chatID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(chatID))
	return h.Sum32() % shardCount
}

// EnsureStream tạo JetStream stream nếu chưa tồn tại, idempotent.
// Gọi ở cả publisher (worker) và consumer (worker-sync-chat) để đảm bảo
// stream luôn tồn tại bất kể thứ tự khởi động.
func EnsureStream(js nats.JetStreamContext) error {
	cfg := &nats.StreamConfig{
		Name:     StreamName,
		Subjects: []string{StreamSubjects},
		MaxAge:   24 * time.Hour, // replay window: 24 giờ
		Storage:  nats.FileStorage,
		Replicas: 1, // tăng lên 3 khi dùng NATS cluster
	}
	_, err := js.AddStream(cfg)
	if err == nil {
		return nil
	}
	// Stream đã tồn tại — kiểm tra bằng cách lấy info.
	if _, infoErr := js.StreamInfo(StreamName); infoErr == nil {
		return nil
	}
	return fmt.Errorf("add stream: %w", err)
}

var (
	geminiClient     *genai.Client
	geminiClientOnce sync.Once
)

func getGeminiClient(ctx context.Context) (*genai.Client, error) {
	var initErr error
	geminiClientOnce.Do(func() {
		geminiClient, initErr = genai.NewClient(ctx, option.WithAPIKey(os.Getenv("GEMINI_API_KEY")))
	})
	if initErr != nil {
		return nil, initErr
	}
	return geminiClient, nil
}

// Activity giữ JetStream context được inject từ worker/main.go.
// Tránh tạo NATS connection mới cho mỗi activity call.
type Activity struct {
	JS nats.JetStreamContext
}

func (a *Activity) StreamLLMActivity(ctx context.Context, chatID, sessionID string, messages []types.Message) error {
	activityStartedAt := time.Now().UnixNano() // unix ns khi activity bắt đầu
	logger := activity.GetLogger(ctx)

	subject := fmt.Sprintf("chat.tokens.%d.%s", chatShard(chatID), chatID)
	seq := 0

	publish := func(event types.TokenEvent) {
		data, _ := json.Marshal(event)
		if _, err := a.JS.Publish(subject, data); err != nil {
			logger.Error("nats jetstream publish error", "error", err)
		}
	}

	publishError := func(err error) {
		seq++
		publish(types.TokenEvent{
			ChatID: chatID, SessionID: sessionID,
			Seq: seq, PublishedAt: time.Now().UnixNano(),
			Done: true, Error: err.Error(),
		})
	}

	if len(messages) == 0 {
		err := fmt.Errorf("messages cannot be empty")
		publishError(err)
		return err
	}

	client, err := getGeminiClient(ctx)
	if err != nil {
		wrappedErr := fmt.Errorf("gemini client: %w", err)
		publishError(wrappedErr)
		return wrappedErr
	}

	modelName := os.Getenv("GEMINI_MODEL")
	if modelName == "" {
		modelName = "gemini-2.0-flash"
	}
	model := client.GenerativeModel(modelName)

	history := make([]*genai.Content, 0, len(messages)-1)
	for _, m := range messages[:len(messages)-1] {
		role := m.Role
		if role == "assistant" {
			role = "model"
		}
		history = append(history, &genai.Content{
			Role:  role,
			Parts: []genai.Part{genai.Text(m.Content)},
		})
	}

	cs := model.StartChat()
	cs.History = history

	currentMsg := messages[len(messages)-1].Content

	iter := cs.SendMessageStream(ctx, genai.Text(currentMsg))
	for {
		activity.RecordHeartbeat(ctx, "streaming")

		resp, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			seq++
			publish(types.TokenEvent{
				ChatID: chatID, SessionID: sessionID,
				Seq: seq, PublishedAt: time.Now().UnixNano(),
				Done: true, Error: err.Error(),
			})
			return fmt.Errorf("stream: %w", err)
		}

		for _, cand := range resp.Candidates {
			if cand.Content == nil {
				continue
			}
			for _, part := range cand.Content.Parts {
				if text, ok := part.(genai.Text); ok {
					seq++
					evt := types.TokenEvent{
						ChatID: chatID, SessionID: sessionID,
						Token: string(text), Seq: seq,
						PublishedAt: time.Now().UnixNano(),
					}
					if seq == 1 {
						evt.ActivityStartedAt = activityStartedAt
					}
					publish(evt)
				}
			}
		}
	}

	seq++
	publish(types.TokenEvent{
		ChatID: chatID, SessionID: sessionID,
		Seq: seq, PublishedAt: time.Now().UnixNano(),
		Done: true,
	})
	return nil
}
