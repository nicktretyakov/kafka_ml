import { NextResponse } from "next/server"
import { eventQueue } from "@/lib/event-queue"

export async function GET(request: Request) {
  const { searchParams } = new URL(request.url)
  const limit = Number.parseInt(searchParams.get("limit") || "50")

  const events = eventQueue.getRecent(limit)
  const total = eventQueue.size()

  return NextResponse.json({ events, total, limit })
}
