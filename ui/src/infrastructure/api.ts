const API_BASE = (import.meta as any).env?.VITE_API_BASE ?? 'http://localhost:3001'

export interface Session {
  chat_id: string
  preview: string
  last_updated: string
}

export interface ChatMessage {
  role: 'user' | 'assistant'
  content: string
}

export interface CreateChatResponse {
  chat_id: string
  channel: string
  centrifugo_token: string
  workflow_started_at: number // Unix ns — khi API trigger Temporal workflow
}

export interface PostMessageResponse {
  status: string
  workflow_started_at: number // Unix ns
}

export async function fetchSessions(sessionId: string): Promise<Session[]> {
  const res = await fetch(`${API_BASE}/api/sessions?session_id=${sessionId}`)
  if (!res.ok) throw new Error(`fetchSessions: ${res.status}`)
  const { sessions } = await res.json()
  return sessions ?? []
}

export async function fetchMessages(chatId: string): Promise<ChatMessage[]> {
  const res = await fetch(`${API_BASE}/api/chats/${chatId}/messages`)
  if (!res.ok) throw new Error(`fetchMessages: ${res.status}`)
  const { messages } = await res.json()
  return (messages ?? []).map((m: ChatMessage) => ({ role: m.role, content: m.content }))
}

export async function createChat(
  message: string,
  sessionId: string,
): Promise<CreateChatResponse> {
  const res = await fetch(`${API_BASE}/api/chats`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ message, session_id: sessionId }),
  })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function deleteChat(chatId: string): Promise<void> {
  const res = await fetch(`${API_BASE}/api/chats/${chatId}`, { method: 'DELETE' })
  if (!res.ok) throw new Error(`deleteChat: ${res.status}`)
}

export interface ChatStatusResponse {
  running: boolean
  channel?: string
  centrifugo_token?: string
}

export async function fetchChatStatus(chatId: string): Promise<ChatStatusResponse> {
  const res = await fetch(`${API_BASE}/api/chats/${chatId}/status`)
  if (!res.ok) throw new Error(`fetchChatStatus: ${res.status}`)
  return res.json()
}

export async function postMessage(chatId: string, message: string): Promise<PostMessageResponse> {
  const res = await fetch(`${API_BASE}/api/chats/${chatId}/messages`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ message }),
  })
  if (!res.ok) throw new Error(`postMessage: ${res.status}`)
  return res.json()
}
