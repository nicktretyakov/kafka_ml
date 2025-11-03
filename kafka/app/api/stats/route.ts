import { NextResponse } from "next/server"
import { eventQueue } from "@/lib/event-queue"
import { eventProducer } from "@/lib/event-producer"
import { eventConsumer } from "@/lib/event-consumer"
import { notificationService } from "@/lib/notification-service"
import { mlModel } from "@/lib/ml-model"

export async function GET() {
  const producerStatus = eventProducer.getStatus()
  const consumerStats = eventConsumer.getStats()
  const notificationStats = notificationService.getStats()
  const mlStatus = {
    trained: mlModel.isTrained(),
    accuracy: mlModel.isTrained() ? mlModel.getAccuracy() : 0,
  }

  return NextResponse.json({
    producer: producerStatus,
    consumer: consumerStats,
    notifications: notificationStats,
    ml: mlStatus,
    queue: {
      size: eventQueue.size(),
    },
  })
}
