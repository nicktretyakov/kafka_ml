// In-memory event queue to simulate Kafka
type UserEvent = {
  user_id: number
  action: "login" | "purchase" | "view_page" | "logout"
  timestamp: string
  metadata: {
    device: "mobile" | "desktop" | "tablet"
    location: {
      lat: number
      lon: number
    }
    session_duration: number
  }
}

class EventQueue {
  private queue: UserEvent[] = []
  private maxSize = 10000
  private subscribers: ((event: UserEvent) => void)[] = []

  enqueue(event: UserEvent) {
    this.queue.push(event)
    if (this.queue.length > this.maxSize) {
      this.queue.shift()
    }
    // Notify subscribers
    this.subscribers.forEach((callback) => callback(event))
  }

  dequeue(): UserEvent | undefined {
    return this.queue.shift()
  }

  peek(): UserEvent | undefined {
    return this.queue[0]
  }

  getAll(): UserEvent[] {
    return [...this.queue]
  }

  getRecent(count: number): UserEvent[] {
    return this.queue.slice(-count)
  }

  size(): number {
    return this.queue.length
  }

  subscribe(callback: (event: UserEvent) => void) {
    this.subscribers.push(callback)
  }

  clear() {
    this.queue = []
  }
}

// Singleton instance
const eventQueue = new EventQueue()

export { eventQueue, type UserEvent }
