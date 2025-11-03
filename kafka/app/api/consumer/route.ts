import { NextResponse } from "next/server"
import { eventConsumer } from "@/lib/event-consumer"

export async function POST(request: Request) {
  try {
    const body = await request.json()
    const { action } = body

    if (action === "start") {
      eventConsumer.start()
      return NextResponse.json({ success: true, message: "Consumer started" })
    } else if (action === "stop") {
      eventConsumer.stop()
      return NextResponse.json({ success: true, message: "Consumer stopped" })
    } else if (action === "reset") {
      eventConsumer.reset()
      return NextResponse.json({ success: true, message: "Consumer reset" })
    }

    return NextResponse.json({ error: "Invalid action" }, { status: 400 })
  } catch (error) {
    return NextResponse.json({ error: "Failed to control consumer" }, { status: 500 })
  }
}

export async function GET() {
  const stats = eventConsumer.getStats()
  return NextResponse.json(stats)
}
