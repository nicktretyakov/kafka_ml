import { NextResponse } from "next/server"
import { notificationService } from "@/lib/notification-service"

export async function GET(request: Request) {
  const { searchParams } = new URL(request.url)
  const limit = Number.parseInt(searchParams.get("limit") || "50")

  const history = notificationService.getHistory(limit)
  const stats = notificationService.getStats()

  return NextResponse.json({ history, stats })
}

export async function POST(request: Request) {
  try {
    const body = await request.json()
    const { userId, message, channel } = body

    if (!userId || !message || !channel) {
      return NextResponse.json({ error: "Missing required fields" }, { status: 400 })
    }

    const success = await notificationService.send(userId, message, channel)

    return NextResponse.json({ success })
  } catch (error) {
    return NextResponse.json({ error: "Failed to send notification" }, { status: 500 })
  }
}
