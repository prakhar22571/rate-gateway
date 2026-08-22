const GATEWAY_URL = import.meta.env.VITE_GATEWAY_URL as string
const LLMMOCK_URL = 'http://localhost:8081'
const DEMO_API_KEY = 'demo-key'

export interface ChatReply {
  reply: string
  tokens_used: number
  budgetRemaining: number | null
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

export async function sendMessage(message: string): Promise<ChatReply> {
  const res = await fetch(`${GATEWAY_URL}/llm`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-API-Key': DEMO_API_KEY,
    },
    body: JSON.stringify({ message }),
  })

  // Both denials return 429; the budget one is distinguished by its JSON
  // body (the rate limiter's is plain text from http.Error).
  if (res.status === 429) {
    if ((res.headers.get('Content-Type') ?? '').includes('application/json')) {
      const body: { retry_after: string } = await res.json()
      throw new BudgetExceededError(body.retry_after)
    }
    throw new RateLimitError()
  }

  if (res.status === 503) {
    throw new CircuitOpenError()
  }

  if (!res.ok) {
    throw new Error(`gateway request failed: ${res.status}`)
  }

  const budgetHeader = res.headers.get('X-Budget-Remaining')
  const data = await res.json()
  return { ...data, budgetRemaining: budgetHeader === null ? null : Number(budgetHeader) }
}

export async function setFailureRate(rate: number): Promise<void> {
  await fetch(`${LLMMOCK_URL}/v1/dev/failure-rate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ failure_rate: rate }),
  })
}
