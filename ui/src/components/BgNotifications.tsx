import { cn } from '@/lib/utils'
import { type BgNotification } from '@/hooks/useChatStream'
import { type Session } from '@/infrastructure/api'
import { CheckCircle2Icon, XCircleIcon, XIcon } from 'lucide-react'

interface Props {
  notifications: BgNotification[]
  sessions: Session[]
  onDismiss: (chatId: string) => void
  onGoToChat: (chatId: string) => void
}

export function BgNotifications({ notifications, sessions, onDismiss, onGoToChat }: Props) {
  if (notifications.length === 0) return null

  function previewOf(chatId: string): string {
    const s = sessions.find(s => s.chat_id === chatId)
    return s?.preview ? `"${s.preview.slice(0, 32)}${s.preview.length > 32 ? '…' : ''}"` : chatId.slice(0, 8)
  }

  return (
    <div className="fixed bottom-4 right-4 z-50 flex flex-col gap-2">
      {notifications.map(n => (
        <div
          key={n.chatId}
          className={cn(
            'flex w-80 items-start gap-3 rounded-xl border bg-card px-4 py-3 shadow-lg',
            n.error ? 'border-destructive/30' : 'border-primary/20',
          )}
        >
          {n.error
            ? <XCircleIcon className="mt-0.5 size-4 shrink-0 text-destructive" />
            : <CheckCircle2Icon className="mt-0.5 size-4 shrink-0 text-primary" />
          }

          <div className="min-w-0 flex-1">
            <p className="text-sm font-medium text-foreground">
              {n.error ? 'Phản hồi thất bại' : 'Phản hồi hoàn tất'}
            </p>
            <p className="mt-0.5 truncate text-xs text-muted-foreground">
              {previewOf(n.chatId)}
            </p>
            {!n.error && (
              <button
                onClick={() => { onGoToChat(n.chatId); onDismiss(n.chatId) }}
                className="mt-1.5 text-xs font-medium text-primary hover:underline"
              >
                Xem trả lời →
              </button>
            )}
          </div>

          <button
            onClick={() => onDismiss(n.chatId)}
            className="ml-1 shrink-0 text-muted-foreground/50 hover:text-muted-foreground"
          >
            <XIcon className="size-3.5" />
          </button>
        </div>
      ))}
    </div>
  )
}
