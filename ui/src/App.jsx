import { useRef } from 'react'
import { getOrCreateSessionId } from './domain/session'
import { useSessions } from './hooks/useSessions'
import { useChatStream } from './hooks/useChatStream'
import { Sidebar } from './components/Sidebar'
import { ChatArea } from './components/ChatArea'
import { BgNotifications } from './components/BgNotifications'

export default function App() {
  const sessionId = useRef(getOrCreateSessionId()).current
  const { sessions, refresh, removeSession } = useSessions(sessionId)
  const {
    messages, activeChatId, status,
    sendMessage, loadSession, newChat,
    latencyLogs, clearLatencyLogs, phaseTimings,
    bgNotifications, dismissNotification,
  } = useChatStream(sessionId, refresh)

  function handleDelete(chatId) {
    removeSession(chatId)
    if (activeChatId === chatId) newChat()
  }

  return (
    <div className="flex h-dvh w-full overflow-hidden bg-background">
      <Sidebar
        sessions={sessions}
        activeChatId={activeChatId}
        onSelectSession={loadSession}
        onNewChat={newChat}
        onDeleteSession={handleDelete}
      />
      <ChatArea
        messages={messages}
        status={status}
        onSend={sendMessage}
        latencyLogs={latencyLogs}
        phaseTimings={phaseTimings}
        onClearLatency={clearLatencyLogs}
      />
      <BgNotifications
        notifications={bgNotifications}
        sessions={sessions}
        onDismiss={dismissNotification}
        onGoToChat={loadSession}
      />
    </div>
  )
}
