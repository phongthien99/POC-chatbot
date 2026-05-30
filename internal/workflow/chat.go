package workflow

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/poc/chatbot/internal/llm"
	"github.com/poc/chatbot/internal/types"
)

const TaskQueue = "chat-task-queue"

type ChatInput struct {
	ChatID    string
	SessionID string
	Messages  []types.Message
}

func ChatWorkflow(ctx workflow.Context, input ChatInput) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		HeartbeatTimeout:    30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	// nil pointer để tham chiếu method — Temporal dùng reflection lấy tên hàm,
	// không gọi thật trên con trỏ này.
	var act *llm.Activity
	return workflow.ExecuteActivity(ctx, act.StreamLLMActivity, input.ChatID, input.SessionID, input.Messages).Get(ctx, nil)
}
