package main

import (
	"log"
	"os"
	"time"

	nats "github.com/nats-io/nats.go"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/poc/chatbot/internal/llm"
	"github.com/poc/chatbot/internal/workflow"
)

func main() {
	js := connectJetStream()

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

	maxConcurrent := 20
	w := worker.New(c, workflow.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize: maxConcurrent,
	})
	w.RegisterWorkflow(workflow.ChatWorkflow)

	// Inject JetStream context — một connection dùng chung cho tất cả activity call.
	act := &llm.Activity{JS: js}
	w.RegisterActivity(act.StreamLLMActivity)

	log.Println("worker started, polling for tasks...")
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker run: %v", err)
	}
}

func connectJetStream() nats.JetStreamContext {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}

	var nc *nats.Conn
	var err error
	for i := 0; i < 20; i++ {
		nc, err = nats.Connect(url,
			nats.ReconnectWait(2*time.Second),
			nats.MaxReconnects(-1),
		)
		if err == nil {
			break
		}
		log.Printf("nats not ready, retrying (%d/20)...", i+1)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("nats connect: %v", err)
	}

	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("jetstream context: %v", err)
	}
	if err := llm.EnsureStream(js); err != nil {
		log.Fatalf("ensure stream: %v", err)
	}
	log.Printf("jetstream ready, stream %q ensured", llm.StreamName)
	return js
}
