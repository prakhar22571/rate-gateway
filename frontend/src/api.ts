const GATEWAY_URL = import.meta.env.VITE_GATEWAY_URL as string
const LLMMOCK_URL = 'http://localhost:8081'
const DEMO_API_KEY = 'demo-key'

export interface Model {
  id: string
  name: string
  context_length: number
}

export interface Budget {
  remaining: number
  limit: number
}

export class RateLimitError extends Error {}

export class CircuitOpenError extends Error {}

export class BudgetExceededError extends Error {
  retryAfter: string

  constructor(retryAfter: string) {
    super('budget exhausted')
    this.retryAfter = retryAfter
  }
}

interface StreamHandlers {
  onDelta: (text: string) => void
  onReasoning: (text: string) => void
  onBudget: (b: Budget) => void
  signal?: AbortSignal
}

// streamMessage opens an SSE stream through the gateway. The pre-stream
// failures (rate limit, budget exhausted, circuit open, model error) all come
// back as a normal response before any event; once bytes flow, `delta` events
// carry the reply and a final `budget_remaining` event closes it.
export async function streamMessage(message: string, model: string, h: StreamHandlers): Promise<void> {
  const res = await fetch(`${GATEWAY_URL}/llm`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream',
      'X-API-Key': DEMO_API_KEY,
    },
    body: JSON.stringify({ message, model }),
    signal: h.signal,
  })

  if (res.status === 429) {
    if ((res.headers.get('Content-Type') ?? '').includes('application/json')) {
      const body: { retry_after: string } = await res.json()
      throw new BudgetExceededError(body.retry_after)
    }
    throw new RateLimitError()
  }
  if (res.status === 503) throw new CircuitOpenError()
  if (!res.ok) {
    const detail = (await res.text()).trim()
    throw new Error(detail || `gateway request failed: ${res.status}`)
  }

  const reader = res.body!.getReader()
  const decoder = new TextDecoder()
  let buffer = ''

  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    buffer += decoder.decode(value, { stream: true })

    let sep: number
    while ((sep = buffer.indexOf('\n\n')) !== -1) {
      const line = buffer
        .slice(0, sep)
        .split('\n')
        .find((l) => l.startsWith('data:'))
      buffer = buffer.slice(sep + 2)
      if (!line) continue

      const event = JSON.parse(line.slice(5).trim())
      if (typeof event.delta === 'string') h.onDelta(event.delta)
      else if (typeof event.reasoning === 'string') h.onReasoning(event.reasoning)
      else if (typeof event.budget_remaining === 'number')
        h.onBudget({ remaining: event.budget_remaining, limit: event.budget_limit })
      else if (event.error) throw new Error(event.error)
    }
  }
}

export async function fetchModels(): Promise<{ models: Model[]; default: string }> {
  const res = await fetch(`${LLMMOCK_URL}/v1/models`)
  if (!res.ok) throw new Error(`could not load models: ${res.status}`)
  return res.json()
}

export async function setFailureRate(rate: number): Promise<void> {
  await fetch(`${LLMMOCK_URL}/v1/dev/failure-rate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ failure_rate: rate }),
  })
}
