import { useEffect, useRef } from 'react'
import { XIcon, Trash2Icon, ActivityIcon, ArrowRightIcon } from 'lucide-react'
import type { LatencyLog, PhaseTimings } from '@/hooks/useChatStream'

interface LatencyPanelProps {
  logs: LatencyLog[]
  phaseTimings: PhaseTimings | null
  onClear: () => void
  onClose: () => void
}

function fmt(ms: number) {
  if (ms <= 0) return '—'
  return ms < 1 ? '<1ms' : `${ms.toFixed(1)}ms`
}

function avg(logs: LatencyLog[], key: keyof Pick<LatencyLog, 'natsQueueMs' | 'centrifugoMs' | 'totalMs'>) {
  const valid = logs.filter(l => l[key] > 0)
  if (!valid.length) return 0
  return valid.reduce((s, l) => s + l[key], 0) / valid.length
}

function maxOf(logs: LatencyLog[], key: keyof Pick<LatencyLog, 'natsQueueMs' | 'centrifugoMs' | 'totalMs'>) {
  if (!logs.length) return 0
  return Math.max(...logs.map(l => l[key]))
}

function PhaseRow({ label, ms, dim }: { label: string; ms: number; dim?: boolean }) {
  const color = ms <= 0
    ? 'text-muted-foreground/40'
    : ms > 300 ? 'text-red-500'
    : ms > 100 ? 'text-amber-500'
    : 'text-emerald-600'

  return (
    <div className={`flex items-center justify-between ${dim ? 'opacity-50' : ''}`}>
      <span className="text-muted-foreground">{label}</span>
      <span className={`font-mono font-semibold ${color}`}>{fmt(ms)}</span>
    </div>
  )
}

export function LatencyPanel({ logs, phaseTimings: pt, onClear, onClose }: LatencyPanelProps) {
  const bodyRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    if (bodyRef.current) bodyRef.current.scrollTop = bodyRef.current.scrollHeight
  }, [logs.length])

  const avgTotal = avg(logs, 'totalMs')
  const maxTotal = maxOf(logs, 'totalMs')
  const avgNats = avg(logs, 'natsQueueMs')
  const avgCentrifugo = avg(logs, 'centrifugoMs')

  // Phase latencies (ms)
  const apiLatencyMs = pt ? pt.apiRespondedAt - pt.userSentAt : 0
  const temporalQueueMs = pt && pt.activityStartedAt > 0 && pt.workflowStartedAt > 0
    ? pt.activityStartedAt - pt.workflowStartedAt : 0
  const llmFirstTokenMs = pt && pt.firstTokenAt > 0 && pt.activityStartedAt > 0
    ? pt.firstTokenAt - pt.activityStartedAt : 0
  const totalToFirstTokenMs = pt && pt.firstTokenAt > 0
    ? pt.firstTokenAt - pt.userSentAt : 0

  return (
    <div className="flex h-72 flex-col border-t border-border bg-card text-xs">
      {/* Header */}
      <div className="flex shrink-0 items-center gap-2 border-b border-border px-3 py-1.5">
        <ActivityIcon className="size-3.5 text-muted-foreground" />
        <span className="font-semibold text-foreground">Token Latency Log</span>
        <span className="ml-1 text-muted-foreground">{logs.length} token</span>
        <div className="ml-auto flex items-center gap-2">
          {logs.length > 0 && (
            <button
              onClick={onClear}
              className="rounded p-0.5 text-muted-foreground hover:text-foreground"
              title="Xoá log"
            >
              <Trash2Icon className="size-3.5" />
            </button>
          )}
          <button
            onClick={onClose}
            className="rounded p-0.5 text-muted-foreground hover:text-foreground"
            title="Đóng panel"
          >
            <XIcon className="size-3.5" />
          </button>
        </div>
      </div>

      <div className="flex flex-1 overflow-hidden">
        {/* Left: Phase Journey */}
        <div className="flex w-64 shrink-0 flex-col gap-1 border-r border-border p-3">
          <p className="mb-1 font-semibold text-foreground/70">Hành trình message</p>

          {/* Visual journey */}
          <div className="mb-2 flex items-center gap-1 text-[10px] text-muted-foreground">
            <span className="rounded bg-muted px-1 py-0.5">User</span>
            <ArrowRightIcon className="size-2.5 shrink-0" />
            <span className="rounded bg-muted px-1 py-0.5">API</span>
            <ArrowRightIcon className="size-2.5 shrink-0" />
            <span className="rounded bg-muted px-1 py-0.5">Worker</span>
            <ArrowRightIcon className="size-2.5 shrink-0" />
            <span className="rounded bg-muted px-1 py-0.5">LLM</span>
            <ArrowRightIcon className="size-2.5 shrink-0" />
            <span className="rounded bg-muted px-1 py-0.5">Browser</span>
          </div>

          <PhaseRow label="User → API respond" ms={apiLatencyMs} />
          <PhaseRow label="API → Worker start" ms={temporalQueueMs} dim={temporalQueueMs === 0} />
          <PhaseRow label="Worker → LLM 1st token" ms={llmFirstTokenMs} dim={llmFirstTokenMs === 0} />
          <PhaseRow label="NATS (avg/token)" ms={avgNats} dim={avgNats === 0} />
          <PhaseRow label="Centrifugo (avg/token)" ms={avgCentrifugo} dim={avgCentrifugo === 0} />

          <div className="my-1 border-t border-border/60" />
          <div className="flex items-center justify-between">
            <span className="font-semibold text-foreground/70">→ 1st token total</span>
            <span className={`font-mono font-bold ${totalToFirstTokenMs > 500 ? 'text-red-500' : totalToFirstTokenMs > 200 ? 'text-amber-500' : totalToFirstTokenMs > 0 ? 'text-emerald-600' : 'text-muted-foreground/40'}`}>
              {fmt(totalToFirstTokenMs)}
            </span>
          </div>
          <div className="flex items-center justify-between">
            <span className="text-muted-foreground">NATS max/token</span>
            <span className="font-mono text-muted-foreground">{fmt(maxTotal)}</span>
          </div>
        </div>

        {/* Right: Per-token table */}
        <div className="flex flex-1 flex-col overflow-hidden">
          {/* Table header */}
          <div className="grid shrink-0 grid-cols-[3rem_1fr_6rem_6rem_6rem] gap-2 border-b border-border bg-muted/40 px-3 py-1 font-semibold text-muted-foreground">
            <span>Seq</span>
            <span>Token</span>
            <span className="text-right">NATS</span>
            <span className="text-right">Centrifugo</span>
            <span className="text-right">Total</span>
          </div>

          <div ref={bodyRef} className="flex-1 overflow-y-auto">
            {logs.length === 0 ? (
              <div className="flex h-full items-center justify-center text-muted-foreground/50">
                Gửi tin nhắn để xem latency từng token
              </div>
            ) : (
              logs.map((log) => (
                <div
                  key={log.seq}
                  className="grid grid-cols-[3rem_1fr_6rem_6rem_6rem] gap-2 border-b border-border/40 px-3 py-0.5 hover:bg-muted/30"
                >
                  <span className="text-muted-foreground">{log.seq}</span>
                  <span className="truncate font-mono text-foreground/80">
                    {log.token.replace(/\n/g, '↵') || '(empty)'}
                  </span>
                  <span className={`text-right ${log.natsQueueMs > 50 ? 'text-amber-500' : 'text-emerald-600'}`}>
                    {fmt(log.natsQueueMs)}
                  </span>
                  <span className={`text-right ${log.centrifugoMs > 50 ? 'text-amber-500' : 'text-emerald-600'}`}>
                    {fmt(log.centrifugoMs)}
                  </span>
                  <span className={`text-right font-medium ${log.totalMs > 100 ? 'text-red-500' : log.totalMs > 50 ? 'text-amber-500' : 'text-emerald-600'}`}>
                    {fmt(log.totalMs)}
                  </span>
                </div>
              ))
            )}
          </div>
        </div>
      </div>
    </div>
  )
}
