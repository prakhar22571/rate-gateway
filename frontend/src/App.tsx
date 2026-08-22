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
      <h1>rate-gateway chat demo</h1>
      {DEV_TOOLS_ENABLED && (
        <button className="dev-tools-toggle" onClick={toggleFailureRate}>
          {failing ? 'Disable' : 'Enable'} upstream failures
        </button>
      )}
      <ChatWindow />
    </div>
  )
}

export default App
