import { useState } from 'react'
import {
  Conversation,
  ConversationContent,
  ConversationEmptyState,
  ConversationScrollButton,
} from '@/components/ai-elements/conversation'
import {
  Message,
  MessageContent,
  MessageResponse,
} from '@/components/ai-elements/message'
import {
  PromptInput,
  PromptInputBody,
  PromptInputFooter,
  PromptInputSubmit,
  PromptInputTextarea,
  PromptInputTools,
  type PromptInputMessage,
} from '@/components/ai-elements/prompt-input'
import { LatencyPanel } from '@/components/LatencyPanel'
import { type ChatMessage, type ChatStatus, type LatencyLog, type PhaseTimings } from '@/hooks/useChatStream'
import { MessageSquareIcon, ActivityIcon } from 'lucide-react'
import type { FormEvent } from 'react'

interface ChatAreaProps {
  messages: ChatMessage[]
  status: ChatStatus
  onSend: (text: string) => void
  latencyLogs: LatencyLog[]
  phaseTimings: PhaseTimings | null
  onClearLatency: () => void
}

export function ChatArea({ messages, status, onSend, latencyLogs, phaseTimings, onClearLatency }: ChatAreaProps) {
  const [showLatency, setShowLatency] = useState(false)

  function handleSubmit(msg: PromptInputMessage, _e: FormEvent<HTMLFormElement>) {
    if (msg.text.trim()) onSend(msg.text.trim())
  }

  return (
    <div className="flex min-w-0 flex-1 flex-col">
      <header className="shrink-0 border-b border-border bg-card px-6 py-3.5">
        <div className="flex items-center justify-between">
          <div>
            <h1 className="text-[15px] font-semibold text-primary">Chatbot POC</h1>
            <p className="mt-0.5 text-[11px] tracking-wide text-muted-foreground/50">
              Temporal · NATS · Centrifugo · Gemini · ClickHouse
            </p>
          </div>
          <button
            onClick={() => setShowLatency(v => !v)}
            title="Xem log latency token"
            className={`flex items-center gap-1.5 rounded-md border px-2.5 py-1 text-[11px] font-medium transition-colors ${
              showLatency
                ? 'border-primary/40 bg-primary/10 text-primary'
                : 'border-border text-muted-foreground hover:border-border/80 hover:text-foreground'
            }`}
          >
            <ActivityIcon className="size-3.5" />
            Latency
            {latencyLogs.length > 0 && (
              <span className="ml-0.5 rounded-full bg-primary/20 px-1.5 py-0 text-[10px] text-primary">
                {latencyLogs.length}
              </span>
            )}
          </button>
        </div>
      </header>

      <Conversation className="flex-1">
        <ConversationContent className="mx-auto w-full max-w-3xl space-y-4 px-4 py-6">
          {messages.length === 0 && (
            <ConversationEmptyState
              icon={<MessageSquareIcon className="size-8 text-muted-foreground/30" />}
              title="Gửi tin nhắn để bắt đầu"
              description="Trợ lý AI được xây dựng trên Temporal + Gemini"
            />
          )}

          {messages.map((msg, i) => (
            <Message key={i} from={msg.role}>
              <MessageContent>
                {msg.streaming && !msg.content ? (
                  <span className="inline-flex items-center gap-1 text-sm text-muted-foreground">
                    <span className="animate-pulse">●</span>
                    <span className="animate-pulse delay-100">●</span>
                    <span className="animate-pulse delay-200">●</span>
                  </span>
                ) : (
                  <MessageResponse>{msg.content}</MessageResponse>
                )}
              </MessageContent>
            </Message>
          ))}
        </ConversationContent>

        <ConversationScrollButton className="absolute bottom-28 right-6" />
      </Conversation>

      {showLatency && (
        <LatencyPanel
          logs={latencyLogs}
          phaseTimings={phaseTimings}
          onClear={onClearLatency}
          onClose={() => setShowLatency(false)}
        />
      )}

      <div className="shrink-0 border-t border-border p-4">
        <div className="mx-auto max-w-3xl">
          <PromptInput onSubmit={handleSubmit}>
            <PromptInputBody>
              <PromptInputTextarea
                placeholder="Nhập tin nhắn… (Enter để gửi, Shift+Enter xuống dòng)"
                disabled={status === 'submitted' || status === 'streaming'}
              />
            </PromptInputBody>
            <PromptInputFooter>
              <PromptInputTools />
              <PromptInputSubmit status={status} />
            </PromptInputFooter>
          </PromptInput>
        </div>
      </div>
    </div>
  )
}
