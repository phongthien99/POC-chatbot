import { cn } from '@/lib/utils'
import { type Session } from '@/infrastructure/api'
import { formatTimeAgo } from '@/domain/session'
import { PlusIcon, Trash2Icon } from 'lucide-react'

interface SidebarProps {
  sessions: Session[]
  activeChatId: string | null
  onSelectSession: (chatId: string) => void
  onNewChat: () => void
  onDeleteSession: (chatId: string) => void
}

export function Sidebar({
  sessions,
  activeChatId,
  onSelectSession,
  onNewChat,
  onDeleteSession,
}: SidebarProps) {
  function handleDelete(e: React.MouseEvent, chatId: string) {
    e.stopPropagation()
    if (confirm('Xóa cuộc trò chuyện này?')) onDeleteSession(chatId)
  }

  return (
    <aside className="flex h-full w-60 shrink-0 flex-col border-r border-border bg-card">
      <div className="border-b border-border p-3">
        <button
          onClick={onNewChat}
          className="flex w-full items-center gap-2 rounded-lg border border-border px-3 py-2 text-sm text-muted-foreground transition-colors hover:border-primary hover:text-foreground"
        >
          <PlusIcon className="size-4" />
          New Chat
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-1.5 [scrollbar-width:thin]">
        {sessions.length === 0 && (
          <p className="px-3 py-6 text-center text-xs text-muted-foreground/40">
            Chưa có lịch sử
          </p>
        )}
        {sessions.map(s => (
          <div
            key={s.chat_id}
            className={cn(
              'group relative flex w-full items-center rounded-lg transition-colors hover:bg-accent',
              activeChatId === s.chat_id && 'bg-accent',
            )}
          >
            <button
              onClick={() => onSelectSession(s.chat_id)}
              className="flex min-w-0 flex-1 flex-col gap-1 px-2.5 py-2 text-left"
            >
              <span
                className={cn(
                  'truncate text-sm text-muted-foreground',
                  activeChatId === s.chat_id && 'text-foreground',
                )}
              >
                {s.preview}
              </span>
              <span className="text-[11px] text-muted-foreground/40">
                {formatTimeAgo(s.last_updated)}
              </span>
            </button>

            <button
              onClick={e => handleDelete(e, s.chat_id)}
              className="mr-1.5 shrink-0 rounded p-1 text-muted-foreground/0 transition-colors hover:bg-destructive/10 hover:text-destructive group-hover:text-muted-foreground/50"
              title="Xóa chat"
            >
              <Trash2Icon className="size-3.5" />
            </button>
          </div>
        ))}
      </div>
    </aside>
  )
}
