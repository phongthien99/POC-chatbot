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

const shardCount = 8

// chatShard maps a chatID to a fixed shard [0, shardCount) using FNV-32a.
// Tất cả token của cùng một chat luôn đi vào cùng một NATS subject,
// đảm bảo worker-sync-chat instance tương ứng nhận đúng thứ tự.
func chatShard(chatID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(chatID))
	return h.Sum32() % shardCount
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

func StreamLLMActivity(ctx context.Context, chatID, sessionID string, messages []types.Message) error {
	logger := activity.GetLogger(ctx)

	if len(messages) == 0 {
		return fmt.Errorf("messages cannot be empty")
	}

	nc, err := nats.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		return fmt.Errorf("nats connect: %w", err)
	}
	defer nc.Close()

	client, err := getGeminiClient(ctx)
	if err != nil {
		return fmt.Errorf("gemini client: %w", err)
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
	subject := fmt.Sprintf("chat.tokens.%d.%s", chatShard(chatID), chatID)

	seq := 0
	iter := cs.SendMessageStream(ctx, genai.Text(currentMsg))
	for {
		activity.RecordHeartbeat(ctx, "streaming")

		resp, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			seq++
			errEvent := types.TokenEvent{ChatID: chatID, SessionID: sessionID, Seq: seq, PublishedAt: time.Now().UnixNano(), Done: true, Error: err.Error()}
			data, _ := json.Marshal(errEvent)
			_ = nc.Publish(subject, data)
			return fmt.Errorf("stream: %w", err)
		}

		for _, cand := range resp.Candidates {
			if cand.Content == nil {
				continue
			}
			for _, part := range cand.Content.Parts {
				if text, ok := part.(genai.Text); ok {
					seq++
					event := types.TokenEvent{ChatID: chatID, SessionID: sessionID, Token: string(text), Seq: seq, PublishedAt: time.Now().UnixNano(), Done: false}
					data, _ := json.Marshal(event)
					if err := nc.Publish(subject, data); err != nil {
						logger.Error("nats publish error", "error", err)
					}
				}
			}
		}
	}

	seq++
	done := types.TokenEvent{ChatID: chatID, SessionID: sessionID, Seq: seq, PublishedAt: time.Now().UnixNano(), Done: true}
	data, _ := json.Marshal(done)
	if err := nc.Publish(subject, data); err != nil {
		logger.Error("nats publish done error", "error", err)
	}

	return nil
}
