package main

import (
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/poc/chatbot/internal/llm"
	"github.com/poc/chatbot/internal/workflow"
)

func main() {
	addr := os.Getenv("TEMPORAL_ADDRESS")
	if addr == "" {
		addr = "localhost:7233"
	}

	var c client.Client
	var err error
	for i := 0; i < 30; i++ {
		c, err = client.Dial(client.Options{HostPort: addr})
		if err == nil {
			break
		}
		log.Printf("temporal not ready, retrying (%d/30)...", i+1)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("temporal dial: %v", err)
	}
	defer c.Close()

	maxConcurrent := 5
	w := worker.New(c, workflow.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize: maxConcurrent,
	})
	w.RegisterWorkflow(workflow.ChatWorkflow)
	w.RegisterActivity(llm.StreamLLMActivity)

	log.Println("worker started, polling for tasks...")
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker run: %v", err)
	}
}
