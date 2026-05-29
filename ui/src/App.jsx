import React, { useState, useRef, useEffect, useCallback } from 'react'
import { Centrifuge } from 'centrifuge'

const API_BASE = 'http://localhost:3001'
const CENTRIFUGO_WS = 'ws://localhost:8001/connection/websocket'
const SESSION_KEY = 'chatbot_session_id'

function getOrCreateSessionId() {
  let id = localStorage.getItem(SESSION_KEY)
  if (!id) {
    id = crypto.randomUUID()
    localStorage.setItem(SESSION_KEY, id)
  }
  return id
}

export default function App() {
  const [sessions, setSessions] = useState([])
  const [activeChatId, setActiveChatId] = useState(null)
  const [messages, setMessages] = useState([])
  const [input, setInput] = useState('')
  const [loading, setLoading] = useState(false)
  const bottomRef = useRef(null)
  const cfRef = useRef(null)
  const activeChatRef = useRef(null) // { chatId, channel, token }
  const sessionId = useRef(getOrCreateSessionId())

  const loadSessions = useCallback(async () => {
    try {
      const res = await fetch(`${API_BASE}/api/sessions?session_id=${sessionId.current}`)
      const { sessions } = await res.json()
      setSessions(sessions || [])
    } catch (err) {
      console.error('load sessions:', err)
    }
  }, [])

  useEffect(() => { loadSessions() }, [loadSessions])

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [messages])

  const disconnectChat = () => {
    cfRef.current?.disconnect()
    cfRef.current = null
    activeChatRef.current = null
  }

  const loadSession = async (chatId) => {
    disconnectChat()
    setActiveChatId(chatId)
    setLoading(false)
    setMessages([])
    try {
      const res = await fetch(`${API_BASE}/api/chats/${chatId}/messages`)
      const { messages: msgs } = await res.json()
      setMessages(msgs.map(m => ({ role: m.role, content: m.content })))
    } catch (err) {
      console.error('load session:', err)
    }
  }

  const newChat = () => {
    disconnectChat()
    setActiveChatId(null)
    setMessages([])
    setInput('')
    setLoading(false)
  }

  const appendToken = (token) => {
    setMessages(prev => {
      const next = [...prev]
      const last = next[next.length - 1]
      if (last?.role === 'assistant') {
        next[next.length - 1] = { ...last, content: last.content + token }
      }
      return next
    })
  }

  const finishStreaming = (errorMsg) => {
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
    setLoading(false)
    // Giữ kết nối Centrifugo để dùng cho message tiếp theo trong cùng chat
    loadSessions()
  }

  const connectCentrifugo = (channel, token) => {
    cfRef.current?.disconnect()
    const cf = new Centrifuge(CENTRIFUGO_WS, { token })
    cfRef.current = cf
    const sub = cf.newSubscription(channel)
    sub.on('publication', ({ data }) => {
      if (data.error) finishStreaming(data.error)
      else if (data.done) finishStreaming()
      else appendToken(data.token)
    })
    sub.on('error', ({ message }) => finishStreaming(message || 'Subscription error'))
    cf.on('error', ({ message }) => finishStreaming(message || 'Connection error'))
    sub.subscribe()
    cf.connect()
  }

  const sendMessage = async () => {
    const text = input.trim()
    if (!text || loading) return
    setInput('')
    setLoading(true)

    setMessages(prev => [
      ...prev,
      { role: 'user', content: text },
      { role: 'assistant', content: '', streaming: true },
    ])

    try {
      if (activeChatId && activeChatRef.current) {
        // Gửi message tiếp theo — reconnect Centrifugo vì đã close sau message trước
        const { channel, token } = activeChatRef.current
        connectCentrifugo(channel, token)
        await fetch(`${API_BASE}/api/chats/${activeChatId}/messages`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ message: text }),
        })
      } else {
        // Tạo chat mới
        const res = await fetch(`${API_BASE}/api/chats`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ message: text, session_id: sessionId.current }),
        })
        if (!res.ok) throw new Error(await res.text())
        const { chat_id, channel, centrifugo_token } = await res.json()
        activeChatRef.current = { channel, token: centrifugo_token }
        setActiveChatId(chat_id)
        loadSessions()
        connectCentrifugo(channel, centrifugo_token)
      }
    } catch (err) {
      setMessages(prev => {
        const next = [...prev]
        const last = next[next.length - 1]
        if (last?.role === 'assistant') {
          next[next.length - 1] = { ...last, content: `⚠️ ${err.message}`, streaming: false, error: true }
        }
        return next
      })
      setLoading(false)
    }
  }

  const onKeyDown = (e) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault()
      sendMessage()
    }
  }

  const timeAgo = (ts) => {
    const diff = Date.now() - new Date(ts)
    const m = Math.floor(diff / 60000)
    if (m < 1) return 'vừa xong'
    if (m < 60) return `${m} phút trước`
    const h = Math.floor(m / 60)
    if (h < 24) return `${h} giờ trước`
    return new Date(ts).toLocaleDateString('vi-VN')
  }

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="sidebar-header">
          <button className="new-chat-btn" onClick={newChat}>+ New Chat</button>
        </div>
        <div className="sessions">
          {sessions.length === 0 && (
            <p className="no-sessions">Chưa có lịch sử</p>
          )}
          {sessions.map(s => (
            <button
              key={s.chat_id}
              className={`session-item${activeChatId === s.chat_id ? ' active' : ''}`}
              onClick={() => loadSession(s.chat_id)}
            >
              <span className="session-preview">{s.preview}</span>
              <span className="session-time">{timeAgo(s.last_updated)}</span>
            </button>
          ))}
        </div>
      </aside>

      <div className="chat-area">
        <header>
          <h1>Chatbot POC</h1>
          <span className="stack">Temporal · NATS · Centrifugo · Gemini · ClickHouse</span>
        </header>

        <div className="messages">
          {messages.length === 0 && (
            <p className="empty">Gửi tin nhắn để bắt đầu.</p>
          )}
          {messages.map((msg, i) => (
            <div key={i} className={`msg ${msg.role}`}>
              <div className={`bubble${msg.error ? ' error-bubble' : ''}`}>
                {msg.content}
                {msg.streaming && <span className="cursor" />}
              </div>
            </div>
          ))}
          <div ref={bottomRef} />
        </div>

        <div className="input-row">
          <textarea
            value={input}
            onChange={e => setInput(e.target.value)}
            onKeyDown={onKeyDown}
            placeholder="Nhập tin nhắn… (Enter để gửi, Shift+Enter xuống dòng)"
            disabled={loading}
            rows={2}
          />
          <button onClick={sendMessage} disabled={loading || !input.trim()}>
            {loading ? '…' : 'Gửi'}
          </button>
        </div>
      </div>
    </div>
  )
}
