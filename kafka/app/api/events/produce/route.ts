import { NextResponse } from "next/server"
import { eventProducer } from "@/lib/event-producer"

export async function POST(request: Request) {
  try {
    const body = await request.json()
    const { userId, count = 1 } = body

    if (userId !== undefined) {
      // Generate single event for specific user
      const event = eventProducer.generateEvent(userId)
      eventProducer.sendEvent(event)
      return NextResponse.json({ success: true, event })
    }

    // Generate multiple random events
    const events = []
    for (let i = 0; i < count; i++) {
      const randomUserId = Math.floor(Math.random() * 100) + 1
      const event = eventProducer.generateEvent(randomUserId)
      eventProducer.sendEvent(event)
      events.push(event)
    }

    return NextResponse.json({ success: true, count: events.length, events })
  } catch (error) {
    return NextResponse.json({ error: "Failed to produce events" }, { status: 500 })
  }
}

export async function GET() {
  const status = eventProducer.getStatus()
  return NextResponse.json(status)
}
