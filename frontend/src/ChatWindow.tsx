import { useEffect, useMemo, useRef, useState } from 'react'
import { marked } from 'marked'
import DOMPurify from 'dompurify'
import {
  streamMessage,
  fetchModels,
  RateLimitError,
  BudgetExceededError,
  CircuitOpenError,
  type Model,
  type Budget,
} from './api'

interface Message {
  id: string
  role: 'user' | 'assistant'
  content: string
  reasoning?: string
  pending?: boolean
  error?: boolean
}

const newId = () => Math.random().toString(36).slice(2)

function Markdown({ text }: { text: string }) {
  const html = useMemo(
    () => DOMPurify.sanitize(marked.parse(text, { async: false, breaks: true }) as string),
    [text],
  )
  return <div className="md" dangerouslySetInnerHTML={{ __html: html }} />
}

export default function ChatWindow() {
  const [messages, setMessages] = useState<Message[]>([])
  const [input, setInput] = useState('')
  const [sending, setSending] = useState(false)
  const [budget, setBudget] = useState<Budget | null>(null)
  const [models, setModels] = useState<Model[]>([])
  const [model, setModel] = useState('')

  const scrollRef = useRef<HTMLDivElement>(null)
  const stickToBottom = useRef(true)
  const abortRef = useRef<AbortController | null>(null)
  const textareaRef = useRef<HTMLTextAreaElement>(null)

  useEffect(() => {
    fetchModels()
      .then(({ models, default: preferred }) => {
        setModels(models)
        setModel(preferred)
      })
      .catch(() => setModels([]))
  }, [])

  useEffect(() => {
    if (stickToBottom.current) {
      scrollRef.current?.scrollTo({ top: scrollRef.current.scrollHeight, behavior: 'smooth' })
    }
  }, [messages])

  const onScroll = () => {
    const el = scrollRef.current
    if (!el) return
    stickToBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80
  }

  const resizeTextarea = () => {
    const el = textareaRef.current
    if (!el) return
    el.style.height = 'auto'
    el.style.height = `${Math.min(el.scrollHeight, 200)}px`
    el.style.overflowY = el.scrollHeight > 200 ? 'auto' : 'hidden'
  }
  useEffect(resizeTextarea, [input])

  const handleStop = () => abortRef.current?.abort()

  const handleSend = async () => {
    const text = input.trim()
    if (!text || sending) return

    const assistantId = newId()
    setMessages((prev) => [
      ...prev,
      { id: newId(), role: 'user', content: text },
      { id: assistantId, role: 'assistant', content: '', pending: true },
    ])
    setInput('')
    setSending(true)
    stickToBottom.current = true

    const controller = new AbortController()
    abortRef.current = controller

    const patch = (fn: (m: Message) => Message) =>
      setMessages((prev) => prev.map((m) => (m.id === assistantId ? fn(m) : m)))

    try {
      await streamMessage(text, model, {
        signal: controller.signal,
        onDelta: (delta) => patch((m) => ({ ...m, content: m.content + delta, pending: false })),
        onReasoning: (r) => patch((m) => ({ ...m, reasoning: (m.reasoning ?? '') + r, pending: false })),
        onBudget: setBudget,
      })
      patch((m) => (m.content || m.reasoning ? m : { ...m, content: '(no response)', pending: false }))
    } catch (err) {
      let content: string
      if (controller.signal.aborted) content = '(stopped)'
      else if (err instanceof BudgetExceededError) content = `Token budget used up — resets in ${err.retryAfter}.`
      else if (err instanceof RateLimitError) content = 'Sending too fast — wait a few seconds and try again.'
      else if (err instanceof CircuitOpenError) content = 'Upstream is unavailable (circuit breaker open). Try again shortly.'
      else content = err instanceof Error ? err.message : 'Something went wrong.'
      patch((m) => ({ ...m, content, pending: false, error: true }))
    } finally {
      abortRef.current = null
      setSending(false)
    }
  }

  const budgetPct = budget ? Math.max(0, Math.min(100, (budget.remaining / budget.limit) * 100)) : 0

  return (
    <div className="chat">
      <div className="chat-toolbar">
        {models.length > 0 && (
          <label className="model-picker">
            <span>Model</span>
            <select value={model} onChange={(e) => setModel(e.target.value)} disabled={sending}>
              {models.map((m) => (
                <option key={m.id} value={m.id}>
                  {m.name || m.id}
                  {m.context_length ? ` · ${Math.round(m.context_length / 1000)}K` : ''}
                </option>
              ))}
            </select>
          </label>
        )}
        {messages.length > 0 && !sending && (
          <button className="ghost-btn" onClick={() => setMessages([])}>
            Clear
          </button>
        )}
      </div>

      <div className="messages" ref={scrollRef} onScroll={onScroll}>
        {messages.length === 0 ? (
          <div className="empty-state">
            <p>Start a conversation</p>
            <span>Responses stream through the rate-limiting gateway.</span>
          </div>
        ) : (
          messages.map((m) => (
            <div key={m.id} className={`row row-${m.role}`}>
              <div className={`bubble${m.error ? ' bubble-error' : ''}`}>
                {m.reasoning && (
                  <details className="reasoning" open={!m.content}>
                    <summary>{m.content ? 'Thought process' : 'Thinking…'}</summary>
                    <div className="reasoning-body">{m.reasoning}</div>
                  </details>
                )}
                {m.pending ? (
                  <div className="typing">
                    <span />
                    <span />
                    <span />
                  </div>
                ) : m.role === 'assistant' && !m.error ? (
                  <>
                    <Markdown text={m.content} />
                    {sending && (m.content || m.reasoning) && <span className="cursor" />}
                  </>
                ) : (
                  m.content
                )}
              </div>
            </div>
          ))
        )}
      </div>

      {budget && (
        <div className="budget">
          <div className="budget-bar">
            <div
              className={`budget-fill${budgetPct < 15 ? ' low' : ''}`}
              style={{ width: `${budgetPct}%` }}
            />
          </div>
          <span>
            {budget.remaining.toLocaleString()} / {budget.limit.toLocaleString()} tokens
          </span>
        </div>
      )}

      <div className="composer">
        <textarea
          ref={textareaRef}
          value={input}
          rows={1}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
              e.preventDefault()
              handleSend()
            }
          }}
          placeholder="Message the model…"
        />
        {sending ? (
          <button className="send-btn stop" onClick={handleStop} aria-label="Stop">
            ■
          </button>
        ) : (
          <button className="send-btn" onClick={handleSend} disabled={!input.trim()} aria-label="Send">
            ↑
          </button>
        )}
      </div>
    </div>
  )
}
