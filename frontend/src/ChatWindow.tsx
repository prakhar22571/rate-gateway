import { useState } from 'react'
import { sendMessage, RateLimitError, BudgetExceededError, CircuitOpenError } from './api'

interface Message {
  role: 'user' | 'assistant'
  content: string
}

export default function ChatWindow() {
  const [messages, setMessages] = useState<Message[]>([])
  const [input, setInput] = useState('')
  const [sending, setSending] = useState(false)
  const [budgetRemaining, setBudgetRemaining] = useState<number | null>(null)

  const handleSend = async () => {
    const text = input.trim()
    if (!text || sending) return

    setMessages((prev) => [...prev, { role: 'user', content: text }])
    setInput('')
    setSending(true)

    try {
      const { reply, budgetRemaining } = await sendMessage(text)
      setMessages((prev) => [...prev, { role: 'assistant', content: reply }])
      if (budgetRemaining !== null) setBudgetRemaining(budgetRemaining)
    } catch (err) {
      let content: string
      if (err instanceof BudgetExceededError) {
        content = `budget used up, resets in ${err.retryAfter}`
      } else if (err instanceof RateLimitError) {
        content = 'sending too fast, wait a moment'
      } else if (err instanceof CircuitOpenError) {
        content = 'service temporarily unavailable'
      } else {
        content = `Error: ${err instanceof Error ? err.message : 'unknown error'}`
      }
      setMessages((prev) => [...prev, { role: 'assistant', content }])
    } finally {
      setSending(false)
    }
  }

  return (
    <div className="chat-window">
      <div className="message-list">
        {messages.map((message, i) => (
          <div key={i} className={`message message-${message.role}`}>
            {message.content}
          </div>
        ))}
      </div>
      {budgetRemaining !== null && (
        <div className="budget-counter">Budget remaining: {budgetRemaining}</div>
      )}
      <div className="input-row">
        <input
          type="text"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter') handleSend()
          }}
          placeholder="Type a message..."
          disabled={sending}
        />
        <button onClick={handleSend} disabled={sending}>
          Send
        </button>
      </div>
    </div>
  )
}
