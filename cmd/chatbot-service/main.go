package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"go.temporal.io/sdk/client"

	"github.com/poc/chatbot/internal/types"
	"github.com/poc/chatbot/internal/workflow"
)

var (
	temporalClient client.Client
	db             *sql.DB
)

func main() {
	var err error

	temporalClient, err = dialTemporal()
	if err != nil {
		log.Fatalf("temporal: %v", err)
	}
	defer temporalClient.Close()

	db, err = openClickHouse()
	if err != nil {
		log.Fatalf("clickhouse: %v", err)
	}

	r := gin.Default()
	r.Use(cors())
	r.POST("/api/chats", createChat)
	r.POST("/api/chats/:id/messages", sendMessage)
	r.DELETE("/api/chats/:id", deleteChat)
	r.GET("/api/chats", listChats)
	r.GET("/api/sessions", listChats) // alias: lấy danh sách chat theo session_id
	r.GET("/api/chats/:id/messages", getChatMessages)
	r.GET("/api/chats/:id/status", getChatStatus)

	port := os.Getenv("PORT")
	if port == "" {
		port = "3001"
	}
	log.Printf("chatbot-service listening on :%s", port)
	r.Run(":" + port)
}

func cors() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Content-Type")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	}
}

func centrifugoToken(chatID string) (string, error) {
	secret := os.Getenv("CENTRIFUGO_TOKEN_HMAC_SECRET")
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": chatID,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	return tok.SignedString([]byte(secret))
}

func fetchHistory(ctx context.Context, chatID string) ([]types.Message, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT role, content FROM chatbot.chat_messages WHERE chat_id = ? ORDER BY created_at ASC",
		chatID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []types.Message
	for rows.Next() {
		var m types.Message
		if err := rows.Scan(&m.Role, &m.Content); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return msgs, nil
}

func startWorkflow(ctx context.Context, chatID, sessionID string, messages []types.Message) error {
	msgID := uuid.New().String()
	_, err := temporalClient.ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			ID:        "chat-" + chatID + "-msg-" + msgID,
			TaskQueue: workflow.TaskQueue,
		},
		workflow.ChatWorkflow,
		workflow.ChatInput{ChatID: chatID, SessionID: sessionID, Messages: messages},
	)
	return err
}

type createChatReq struct {
	SessionID string `json:"session_id"`
	Message   string `json:"message" binding:"required"`
}

// createChat creates a new chat conversation within a session.
func createChat(c *gin.Context) {
	var req createChatReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}

	if req.SessionID == "" {
		req.SessionID = uuid.New().String()
	}

	chatID := uuid.New().String()

	_, _ = db.ExecContext(c.Request.Context(),
		"INSERT INTO chatbot.chat_messages (chat_id, message_id, session_id, role, content, created_at) VALUES (?, ?, ?, 'user', ?, ?)",
		chatID, uuid.New().String(), req.SessionID, req.Message, time.Now(),
	)

	messages := []types.Message{{Role: "user", Content: req.Message}}
	workflowStartedAt := time.Now().UnixNano()
	if err := startWorkflow(context.Background(), chatID, req.SessionID, messages); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	tokenStr, err := centrifugoToken(chatID)
	if err != nil {
		c.JSON(500, gin.H{"error": "token sign"})
		return
	}

	c.JSON(200, gin.H{
		"chat_id":              chatID,
		"session_id":           req.SessionID,
		"channel":              "chat:" + chatID,
		"centrifugo_token":     tokenStr,
		"workflow_started_at":  workflowStartedAt,
	})
}

type sendMessageReq struct {
	Message string `json:"message" binding:"required"`
}

// sendMessage sends a subsequent message in an existing chat conversation.
func sendMessage(c *gin.Context) {
	chatID := c.Param("id")
	var req sendMessageReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}

	// Fetch history and session_id before saving new message.
	history, sessionID, err := fetchHistoryWithSession(c.Request.Context(), chatID)
	if err != nil || sessionID == "" {
		c.JSON(404, gin.H{"error": "chat not found"})
		return
	}

	_, _ = db.ExecContext(c.Request.Context(),
		"INSERT INTO chatbot.chat_messages (chat_id, message_id, session_id, role, content, created_at) VALUES (?, ?, ?, 'user', ?, ?)",
		chatID, uuid.New().String(), sessionID, req.Message, time.Now(),
	)

	messages := append(history, types.Message{Role: "user", Content: req.Message})
	workflowStartedAt := time.Now().UnixNano()
	if err := startWorkflow(context.Background(), chatID, sessionID, messages); err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{"status": "ok", "workflow_started_at": workflowStartedAt})
}

func fetchHistoryWithSession(ctx context.Context, chatID string) ([]types.Message, string, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT role, content, session_id FROM chatbot.chat_messages WHERE chat_id = ? ORDER BY created_at ASC",
		chatID,
	)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()

	var msgs []types.Message
	var sessionID string
	for rows.Next() {
		var m types.Message
		if err := rows.Scan(&m.Role, &m.Content, &sessionID); err != nil {
			return nil, "", err
		}
		msgs = append(msgs, m)
	}
	return msgs, sessionID, nil
}

type chatSession struct {
	ChatID      string    `json:"chat_id"`
	Preview     string    `json:"preview"`
	LastUpdated time.Time `json:"last_updated"`
}

// listChats returns all chat conversations for a given session_id.
func listChats(c *gin.Context) {
	sessionID := c.Query("session_id")
	if sessionID == "" {
		c.JSON(400, gin.H{"error": "session_id is required"})
		return
	}

	rows, err := db.QueryContext(c.Request.Context(), `
		SELECT chat_id, argMin(content, created_at), max(created_at)
		FROM chatbot.chat_messages
		WHERE role = 'user' AND session_id = ?
		GROUP BY chat_id
		ORDER BY max(created_at) DESC
		LIMIT 50
	`, sessionID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	defer rows.Close()

	sessions := []chatSession{}
	for rows.Next() {
		var s chatSession
		if err := rows.Scan(&s.ChatID, &s.Preview, &s.LastUpdated); err == nil {
			sessions = append(sessions, s)
		}
	}
	c.JSON(200, gin.H{"sessions": sessions})
}

type chatMessage struct {
	Role      string    `json:"role"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

func deleteChat(c *gin.Context) {
	chatID := c.Param("id")
	_, err := db.ExecContext(c.Request.Context(),
		"ALTER TABLE chatbot.chat_messages DELETE WHERE chat_id = ?",
		chatID,
	)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"status": "deleted"})
}

func getChatMessages(c *gin.Context) {
	rows, err := db.QueryContext(c.Request.Context(), `
		SELECT role, content, created_at
		FROM chatbot.chat_messages
		WHERE chat_id = ?
		ORDER BY created_at ASC
	`, c.Param("id"))
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	defer rows.Close()

	msgs := []chatMessage{}
	for rows.Next() {
		var m chatMessage
		if err := rows.Scan(&m.Role, &m.Content, &m.CreatedAt); err == nil {
			msgs = append(msgs, m)
		}
	}
	c.JSON(200, gin.H{"messages": msgs})
}

// getChatStatus checks whether the assistant response for the latest user
// message is still being generated. Since worker-sync-chat only writes the
// assistant message to ClickHouse on the "done" event, the last persisted
// message being "user" is a reliable signal that the workflow is running.
func getChatStatus(c *gin.Context) {
	chatID := c.Param("id")

	var lastRole string
	err := db.QueryRowContext(c.Request.Context(),
		"SELECT role FROM chatbot.chat_messages WHERE chat_id = ? ORDER BY created_at DESC LIMIT 1",
		chatID,
	).Scan(&lastRole)

	if err != nil || lastRole == "assistant" {
		c.JSON(200, gin.H{"running": false})
		return
	}

	// Last message is "user" — assistant hasn't been persisted yet → workflow running.
	tok, err := centrifugoToken(chatID)
	if err != nil {
		c.JSON(500, gin.H{"error": "token sign"})
		return
	}

	c.JSON(200, gin.H{
		"running":          true,
		"channel":          "chat:" + chatID,
		"centrifugo_token": tok,
	})
}

func dialTemporal() (client.Client, error) {
	addr := os.Getenv("TEMPORAL_ADDRESS")
	if addr == "" {
		addr = "localhost:7233"
	}
	var c client.Client
	var err error
	for i := 0; i < 30; i++ {
		c, err = client.Dial(client.Options{HostPort: addr})
		if err == nil {
			return c, nil
		}
		log.Printf("temporal not ready, retrying (%d/30)...", i+1)
		time.Sleep(3 * time.Second)
	}
	return nil, err
}

func openClickHouse() (*sql.DB, error) {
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
			db.SetMaxOpenConns(20)
			db.SetMaxIdleConns(10)
			db.SetConnMaxLifetime(30 * time.Minute)
			return db, nil
		}
		log.Printf("clickhouse not ready, retrying (%d/20): %v", i+1, lastErr)
		time.Sleep(3 * time.Second)
	}
	return nil, lastErr
}
