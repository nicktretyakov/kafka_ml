import { type UserEvent, eventQueue } from "./event-queue"

class EventProducer {
  private isRunning = false
  private intervalId: NodeJS.Timeout | null = null

  generateEvent(userId: number): UserEvent {
    const actions: UserEvent["action"][] = ["login", "purchase", "view_page", "logout"]
    const devices: UserEvent["metadata"]["device"][] = ["mobile", "desktop", "tablet"]

    return {
      user_id: userId,
      action: actions[Math.floor(Math.random() * actions.length)],
      timestamp: new Date().toISOString(),
      metadata: {
        device: devices[Math.floor(Math.random() * devices.length)],
        location: {
          lat: Math.random() * 180 - 90,
          lon: Math.random() * 360 - 180,
        },
        session_duration: Math.floor(Math.random() * 3590) + 10,
      },
    }
  }

  sendEvent(event: UserEvent) {
    eventQueue.enqueue(event)
    console.log(`[Producer] Event sent: User ${event.user_id} - ${event.action}`)
  }

  startSimulation(numUsers: number, intervalMs = 1000) {
    if (this.isRunning) {
      console.log("[Producer] Simulation already running")
      return
    }

    this.isRunning = true
    console.log(`[Producer] Starting simulation with ${numUsers} users`)

    this.intervalId = setInterval(() => {
      const userId = Math.floor(Math.random() * numUsers) + 1
      const event = this.generateEvent(userId)
      this.sendEvent(event)
    }, intervalMs)
  }

  stopSimulation() {
    if (this.intervalId) {
      clearInterval(this.intervalId)
      this.intervalId = null
    }
    this.isRunning = false
    console.log("[Producer] Simulation stopped")
  }

  getStatus() {
    return {
      isRunning: this.isRunning,
      queueSize: eventQueue.size(),
    }
  }
}

// Singleton instance
const eventProducer = new EventProducer()

export { eventProducer }
