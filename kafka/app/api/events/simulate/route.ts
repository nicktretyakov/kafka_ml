import { NextResponse } from "next/server"
import { eventProducer } from "@/lib/event-producer"

export async function POST(request: Request) {
  try {
    const body = await request.json()
    const { action, numUsers = 100, intervalMs = 1000 } = body

    if (action === "start") {
      eventProducer.startSimulation(numUsers, intervalMs)
      return NextResponse.json({ success: true, message: "Simulation started" })
    } else if (action === "stop") {
      eventProducer.stopSimulation()
      return NextResponse.json({ success: true, message: "Simulation stopped" })
    }

    return NextResponse.json({ error: "Invalid action" }, { status: 400 })
  } catch (error) {
    return NextResponse.json({ error: "Failed to control simulation" }, { status: 500 })
  }
}
