import { Centrifuge } from 'centrifuge'

const CENTRIFUGO_WS =
  (import.meta as any).env?.VITE_CENTRIFUGO_WS ?? 'ws://localhost:8001/connection/websocket'

export interface TokenLatency {
  seq: number
  token: string
  publishedAt: number           // Unix ns — khi worker publish lên NATS
  activityStartedAt: number     // Unix ns — khi StreamLLMActivity bắt đầu (chỉ có ở seq=1)
  natsReceivedAt: number        // Unix ns — khi worker-sync nhận từ NATS
  centrifugoPublishedAt: number // Unix ns — khi worker-sync publish lên Centrifugo
  browserReceivedAt: number     // Unix ms — khi browser nhận (Date.now())
}

export interface StreamHandlers {
  onToken: (token: string, latency?: TokenLatency) => void
  onDone: () => void
  onError: (message: string) => void
}

export interface CentrifugoConnection {
  disconnect: () => void
  /** Swap event handlers without dropping the WebSocket connection */
  setHandlers: (handlers: StreamHandlers) => void
}

export function connectStream(
  channel: string,
  token: string,
  initialHandlers: StreamHandlers,
): CentrifugoConnection {
  // Mutable so setHandlers() can swap without reconnecting
  let h = initialHandlers

  const cf = new Centrifuge(CENTRIFUGO_WS, { token })
  const sub = cf.newSubscription(channel)

  sub.on('publication', ({ data }) => {
    const browserReceivedAt = Date.now()
    if (data.error) h.onError(data.error)
    else if (data.done) h.onDone()
    else {
      const latency: TokenLatency | undefined =
        data.published_at
          ? {
              seq: data.seq ?? 0,
              token: data.token ?? '',
              publishedAt: data.published_at,
              activityStartedAt: data.activity_started_at ?? 0,
              natsReceivedAt: data.nats_received_at ?? 0,
              centrifugoPublishedAt: data.centrifugo_published_at ?? 0,
              browserReceivedAt,
            }
          : undefined
      h.onToken(data.token, latency)
    }
  })

  sub.on('error', ({ message }: { message: string }) =>
    h.onError(message ?? 'Subscription error'),
  )

  cf.on('error', ({ message }: { message: string }) =>
    h.onError(message ?? 'Connection error'),
  )

  sub.subscribe()
  cf.connect()

  return {
    disconnect: () => cf.disconnect(),
    setHandlers: (newHandlers) => { h = newHandlers },
  }
}
