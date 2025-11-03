import { eventQueue, type UserEvent } from "./event-queue"
import { mlModel } from "./ml-model"
import { notificationService, type NotificationChannel } from "./notification-service"

class EventConsumer {
  private isRunning = false
  private processedCount = 0
  private notificationsSent = 0

  start() {
    if (this.isRunning) {
      console.log("[Consumer] Already running")
      return
    }

    this.isRunning = true
    console.log("[Consumer] Starting event consumer")

    // Subscribe to new events
    eventQueue.subscribe((event) => {
      this.processEvent(event)
    })
  }

  private async processEvent(event: UserEvent) {
    this.processedCount++

    // Make prediction
    const prediction = mlModel.predict(event)
    const probability = mlModel.predictProbability(event)

    console.log(
      `[Consumer] Processed event for user ${event.user_id}: prediction=${prediction}, probability=${probability.toFixed(2)}`,
    )

    // Send notification if prediction is positive
    if (prediction === 1) {
      const message = `New notification: ${event.action} at ${event.timestamp}`
      const channels: NotificationChannel[] = ["email", "sms", "push"]
      const channel = channels[Math.floor(Math.random() * channels.length)]

      await notificationService.send(event.user_id, message, channel)
      this.notificationsSent++
    }
  }

  stop() {
    this.isRunning = false
    console.log("[Consumer] Stopped")
  }

  getStats() {
    return {
      isRunning: this.isRunning,
      processedCount: this.processedCount,
      notificationsSent: this.notificationsSent,
      queueSize: eventQueue.size(),
    }
  }

  reset() {
    this.processedCount = 0
    this.notificationsSent = 0
  }
}

// Singleton instance
const eventConsumer = new EventConsumer()

export { eventConsumer }
