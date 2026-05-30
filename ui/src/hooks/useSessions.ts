import { useCallback, useEffect, useState } from 'react'
import { deleteChat, fetchSessions, type Session } from '@/infrastructure/api'

export function useSessions(sessionId: string) {
  const [sessions, setSessions] = useState<Session[]>([])

  const refresh = useCallback(async () => {
    try {
      const data = await fetchSessions(sessionId)
      setSessions(data)
    } catch (err) {
      console.error('useSessions:', err)
    }
  }, [sessionId])

  useEffect(() => { refresh() }, [refresh])

  const removeSession = useCallback(async (chatId: string) => {
    await deleteChat(chatId)
    setSessions(prev => prev.filter(s => s.chat_id !== chatId))
  }, [])

  return { sessions, refresh, removeSession }
}
