const SESSION_KEY = 'chatbot_session_id'

export function getOrCreateSessionId(): string {
  let id = localStorage.getItem(SESSION_KEY)
  if (!id) {
    id = crypto.randomUUID()
    localStorage.setItem(SESSION_KEY, id)
  }
  return id
}

const ACTIVE_CHAT_KEY = 'chatbot_active_chat_id'

export function saveActiveChatId(id: string | null): void {
  if (id) localStorage.setItem(ACTIVE_CHAT_KEY, id)
  else localStorage.removeItem(ACTIVE_CHAT_KEY)
}

export function getActiveChatId(): string | null {
  return localStorage.getItem(ACTIVE_CHAT_KEY)
}

export function formatTimeAgo(ts: string): string {
  const diff = Date.now() - new Date(ts).getTime()
  const m = Math.floor(diff / 60_000)
  if (m < 1) return 'vừa xong'
  if (m < 60) return `${m} phút trước`
  const h = Math.floor(m / 60)
  if (h < 24) return `${h} giờ trước`
  return new Date(ts).toLocaleDateString('vi-VN')
}
