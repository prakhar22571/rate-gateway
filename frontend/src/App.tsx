import { useState } from 'react'
import ChatWindow from './ChatWindow'
import { setFailureRate } from './api'
import './App.css'

const DEV_TOOLS_ENABLED = import.meta.env.VITE_DEV_TOOLS === 'true'

function App() {
  const [failing, setFailing] = useState(false)

  const toggleFailureRate = async () => {
    const next = !failing
    await setFailureRate(next ? 100 : 0)
    setFailing(next)
  }

  return (
    <div className="app">
      <header className="app-header">
        <div className="app-title">
          <span className="dot" />
          rate-gateway
        </div>
        {DEV_TOOLS_ENABLED && (
          <button className={`dev-toggle${failing ? ' on' : ''}`} onClick={toggleFailureRate}>
            {failing ? 'Upstream failing' : 'Simulate failure'}
          </button>
        )}
      </header>
      <ChatWindow />
    </div>
  )
}

export default App
