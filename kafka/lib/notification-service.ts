type NotificationChannel = "email" | "sms" | "push"

type Notification = {
  user_id: number
  message: string
  channel: NotificationChannel
  timestamp: string
  status: "pending" | "sent" | "failed"
}

class NotificationService {
  private notifications: Notification[] = []
  private maxHistory = 1000

  async sendEmail(userId: number, message: string): Promise<boolean> {
    console.log(`[Email] Sending to user ${userId}: ${message}`)

    // Simulate email sending (in production, use AWS SNS, SendGrid, etc.)
    await this.delay(100)

    this.addToHistory({
      user_id: userId,
      message,
      channel: "email",
      timestamp: new Date().toISOString(),
      status: "sent",
    })

    return true
  }

  async sendSMS(userId: number, message: string): Promise<boolean> {
    console.log(`[SMS] Sending to user ${userId}: ${message}`)

    // Simulate SMS sending (in production, use Twilio)
    await this.delay(100)

    this.addToHistory({
      user_id: userId,
      message,
      channel: "sms",
      timestamp: new Date().toISOString(),
      status: "sent",
    })

    return true
  }

  async sendPush(userId: number, message: string): Promise<boolean> {
    console.log(`[Push] Sending to user ${userId}: ${message}`)

    // Simulate push notification (in production, use FCM)
    await this.delay(100)

    this.addToHistory({
      user_id: userId,
      message,
      channel: "push",
      timestamp: new Date().toISOString(),
      status: "sent",
    })

    return true
  }

  async send(userId: number, message: string, channel: NotificationChannel): Promise<boolean> {
    try {
      switch (channel) {
        case "email":
          return await this.sendEmail(userId, message)
        case "sms":
          return await this.sendSMS(userId, message)
        case "push":
          return await this.sendPush(userId, message)
        default:
          return false
      }
    } catch (error) {
      console.error(`Error sending ${channel} notification:`, error)
      this.addToHistory({
        user_id: userId,
        message,
        channel,
        timestamp: new Date().toISOString(),
        status: "failed",
      })
      return false
    }
  }

  private addToHistory(notification: Notification) {
    this.notifications.push(notification)
    if (this.notifications.length > this.maxHistory) {
      this.notifications.shift()
    }
  }

  getHistory(limit?: number): Notification[] {
    if (limit) {
      return this.notifications.slice(-limit)
    }
    return [...this.notifications]
  }

  getStats() {
    const total = this.notifications.length
    const sent = this.notifications.filter((n) => n.status === "sent").length
    const failed = this.notifications.filter((n) => n.status === "failed").length

    const byChannel = {
      email: this.notifications.filter((n) => n.channel === "email").length,
      sms: this.notifications.filter((n) => n.channel === "sms").length,
      push: this.notifications.filter((n) => n.channel === "push").length,
    }

    return { total, sent, failed, byChannel }
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms))
  }
}

// Singleton instance
const notificationService = new NotificationService()

export { notificationService, type Notification, type NotificationChannel }
