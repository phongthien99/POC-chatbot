import { useCallback, useEffect, useRef, useState } from 'react'
import { createChat, fetchChatStatus, fetchMessages, postMessage } from '@/infrastructure/api'
import { connectStream, type CentrifugoConnection, type TokenLatency } from '@/infrastructure/centrifugo'
import { getActiveChatId, saveActiveChatId } from '@/domain/session'

export interface ChatMessage {
  role: 'user' | 'assistant'
  content: string
  streaming?: boolean
  error?: boolean
}

export type ChatStatus = 'idle' | 'submitted' | 'streaming' | 'error'

export interface LatencyLog {
  seq: number
  token: string
  natsQueueMs: number
  centrifugoMs: number
  totalMs: number
}

export interface PhaseTimings {
  userSentAt: number
  apiRespondedAt: number
  workflowStartedAt: number
  activityStartedAt: number
  firstTokenAt: number
}

export interface BgNotification {
  chatId: string
  error?: boolean
}

interface ActiveChat {
  chatId: string
  channel: string
  token: string
}

export function useChatStream(sessionId: string, onSessionCreated: () => void) {
  const [messages, setMessages] = useState<ChatMessage[]>([])
  const [activeChatId, setActiveChatId] = useState<string | null>(null)
  const [status, setStatus] = useState<ChatStatus>('idle')
  const [latencyLogs, setLatencyLogs] = useState<LatencyLog[]>([])
  const [phaseTimings, setPhaseTimings] = useState<PhaseTimings | null>(null)
  const [bgNotifications, setBgNotifications] = useState<BgNotification[]>([])

  const connectionRef = useRef<CentrifugoConnection | null>(null)
  // Background connections: chatId → connection (kept alive after session switch)
  const bgConnectionsRef = useRef<Map<string, CentrifugoConnection>>(new Map())
  const activeChatRef = useRef<ActiveChat | null>(null)
  const phaseTimingsRef = useRef<PhaseTimings | null>(null)

  // Restore last active chat on page reload
  useEffect(() => {
    const saved = getActiveChatId()
    if (saved) loadSession(saved)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // Persist active chat whenever it changes
  useEffect(() => {
    saveActiveChatId(activeChatId)
  }, [activeChatId])

  const disconnect = useCallback(() => {
    connectionRef.current?.disconnect()
    connectionRef.current = null
  }, [])

  const clearLatencyLogs = useCallback(() => {
    setLatencyLogs([])
    setPhaseTimings(null)
    phaseTimingsRef.current = null
  }, [])

  const dismissNotification = useCallback((chatId: string) => {
    setBgNotifications(prev => prev.filter(n => n.chatId !== chatId))
  }, [])

  const appendToken = useCallback((token: string, latency?: TokenLatency) => {
    setMessages(prev => {
      const next = [...prev]
      const last = next[next.length - 1]
      if (last?.role === 'assistant') {
        next[next.length - 1] = { ...last, content: last.content + token }
      }
      return next
    })

    if (latency && latency.publishedAt > 0) {
      const publishedMs = latency.publishedAt / 1e6
      const natsReceivedMs = latency.natsReceivedAt > 0 ? latency.natsReceivedAt / 1e6 : 0
      const centrifugoPublishedMs = latency.centrifugoPublishedAt > 0 ? latency.centrifugoPublishedAt / 1e6 : 0

      setLatencyLogs(prev => [
        ...prev,
        {
          seq: latency.seq,
          token: latency.token,
          natsQueueMs: natsReceivedMs > 0 ? natsReceivedMs - publishedMs : 0,
          centrifugoMs: centrifugoPublishedMs > 0 ? latency.browserReceivedAt - centrifugoPublishedMs : 0,
          totalMs: latency.browserReceivedAt - publishedMs,
        },
      ])

      if (latency.seq === 1 && phaseTimingsRef.current) {
        const updated: PhaseTimings = {
          ...phaseTimingsRef.current,
          firstTokenAt: publishedMs,
          activityStartedAt: latency.activityStartedAt > 0 ? latency.activityStartedAt / 1e6 : 0,
        }
        phaseTimingsRef.current = updated
        setPhaseTimings(updated)
      }
    }
  }, [])

  const finishStreaming = useCallback((errorMsg?: string) => {
    setMessages(prev => {
      const next = [...prev]
      const last = next[next.length - 1]
      if (last?.role === 'assistant') {
        next[next.length - 1] = errorMsg
          ? { ...last, content: `⚠️ ${errorMsg}`, streaming: false, error: true }
          : { ...last, streaming: false }
      }
      return next
    })
    setStatus(errorMsg ? 'error' : 'idle')
    onSessionCreated()
  }, [onSessionCreated])

  const startStream = useCallback(
    (channel: string, token: string) => {
      disconnect()
      connectionRef.current = connectStream(channel, token, {
        onToken: appendToken,
        onDone: () => finishStreaming(),
        onError: (msg) => finishStreaming(msg),
      })
    },
    [disconnect, appendToken, finishStreaming],
  )

  const sendMessage = useCallback(
    async (text: string) => {
      if (!text.trim() || status === 'submitted' || status === 'streaming') return

      const userSentAt = Date.now()
      setStatus('submitted')
      setLatencyLogs([])
      setPhaseTimings(null)
      phaseTimingsRef.current = null
      setMessages(prev => [
        ...prev,
        { role: 'user', content: text },
        { role: 'assistant', content: '', streaming: true },
      ])

      try {
        if (activeChatRef.current) {
          const { channel, token } = activeChatRef.current
          startStream(channel, token)
          const res = await postMessage(activeChatRef.current.chatId, text)
          const apiRespondedAt = Date.now()
          const timings: PhaseTimings = {
            userSentAt,
            apiRespondedAt,
            workflowStartedAt: res.workflow_started_at > 0 ? res.workflow_started_at / 1e6 : 0,
            activityStartedAt: 0,
            firstTokenAt: 0,
          }
          phaseTimingsRef.current = timings
          setPhaseTimings(timings)
          setStatus('streaming')
        } else {
          const res = await createChat(text, sessionId)
          const apiRespondedAt = Date.now()
          activeChatRef.current = { chatId: res.chat_id, channel: res.channel, token: res.centrifugo_token }
          setActiveChatId(res.chat_id)
          onSessionCreated()
          const timings: PhaseTimings = {
            userSentAt,
            apiRespondedAt,
            workflowStartedAt: res.workflow_started_at > 0 ? res.workflow_started_at / 1e6 : 0,
            activityStartedAt: 0,
            firstTokenAt: 0,
          }
          phaseTimingsRef.current = timings
          setPhaseTimings(timings)
          startStream(res.channel, res.centrifugo_token)
          setStatus('streaming')
        }
      } catch (err: any) {
        setMessages(prev => {
          const next = [...prev]
          const last = next[next.length - 1]
          if (last?.role === 'assistant') {
            next[next.length - 1] = {
              ...last,
              content: `⚠️ ${err.message}`,
              streaming: false,
              error: true,
            }
          }
          return next
        })
        setStatus('error')
      }
    },
    [status, sessionId, onSessionCreated, startStream],
  )

  const loadSession = useCallback(
    async (chatId: string) => {
      // If switching away while streaming → keep connection alive in background
      if (
        (status === 'streaming' || status === 'submitted') &&
        activeChatRef.current &&
        connectionRef.current
      ) {
        const bgChatId = activeChatRef.current.chatId
        const bgConn = connectionRef.current
        bgConnectionsRef.current.set(bgChatId, bgConn)

        // Disconnect any orphaned bg connection for the same chatId to prevent
        // duplicate notifications when the user switches to/from a running chat
        // multiple times.
        const existingBg = bgConnectionsRef.current.get(bgChatId)
        if (existingBg && existingBg !== bgConn) existingBg.disconnect()

        // Guard against Centrifugo firing both onDone and a subsequent
        // connection-close error for the same stream.
        let notified = false
        bgConn.setHandlers({
          onToken: () => {}, // tokens already persisted by worker-sync-chat
          onDone: () => {
            if (notified) return
            notified = true
            bgConnectionsRef.current.delete(bgChatId)
            setBgNotifications(prev =>
              prev.some(n => n.chatId === bgChatId) ? prev : [...prev, { chatId: bgChatId }],
            )
            onSessionCreated()
          },
          onError: () => {
            if (notified) return
            notified = true
            bgConnectionsRef.current.delete(bgChatId)
            setBgNotifications(prev =>
              prev.some(n => n.chatId === bgChatId) ? prev : [...prev, { chatId: bgChatId, error: true }],
            )
          },
        })

        // Finalise the message bubble we were showing
        setMessages(prev => {
          const next = [...prev]
          const last = next[next.length - 1]
          if (last?.role === 'assistant' && last.streaming) {
            next[next.length - 1] = { ...last, streaming: false }
          }
          return next
        })

        connectionRef.current = null
      } else {
        disconnect()
      }

      activeChatRef.current = null
      setActiveChatId(chatId)
      setStatus('idle')
      setMessages([])
      setLatencyLogs([])
      setPhaseTimings(null)
      phaseTimingsRef.current = null

      try {
        const [msgs, chatStatus] = await Promise.all([
          fetchMessages(chatId),
          fetchChatStatus(chatId),
        ])

        if (chatStatus.running && chatStatus.channel && chatStatus.centrifugo_token) {
          // Workflow still in progress — append a streaming bubble and reconnect.
          // The worker hasn't written the assistant message to DB yet, so msgs
          // contains only the user turn(s). Tokens from Centrifugo will append
          // to this empty bubble just like a live send.
          setMessages([...msgs, { role: 'assistant', content: '', streaming: true }])
          activeChatRef.current = { chatId, channel: chatStatus.channel, token: chatStatus.centrifugo_token }

          // Reuse an existing background connection for this chatId if available
          // to avoid spawning a duplicate WebSocket subscription.
          const existingBgConn = bgConnectionsRef.current.get(chatId)
          if (existingBgConn) {
            bgConnectionsRef.current.delete(chatId)
            existingBgConn.setHandlers({
              onToken: appendToken,
              onDone: () => finishStreaming(),
              onError: (msg) => finishStreaming(msg),
            })
            connectionRef.current = existingBgConn
          } else {
            startStream(chatStatus.channel, chatStatus.centrifugo_token)
          }

          setStatus('streaming')
        } else {
          setMessages(msgs)
          activeChatRef.current = { chatId, channel: '', token: '' }
        }
      } catch (err) {
        console.error('loadSession:', err)
      }
    },
    [status, disconnect, onSessionCreated, startStream],
  )

  const newChat = useCallback(() => {
    disconnect()
    activeChatRef.current = null
    setActiveChatId(null)
    setMessages([])
    setLatencyLogs([])
    setPhaseTimings(null)
    phaseTimingsRef.current = null
    setStatus('idle')
  }, [disconnect])

  return {
    messages, activeChatId, status,
    sendMessage, loadSession, newChat,
    latencyLogs, clearLatencyLogs, phaseTimings,
    bgNotifications, dismissNotification,
  }
}
