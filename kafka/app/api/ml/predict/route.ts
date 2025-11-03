import { NextResponse } from "next/server"
import { mlModel } from "@/lib/ml-model"
import type { UserEvent } from "@/lib/event-queue"

export async function POST(request: Request) {
  try {
    const event: UserEvent = await request.json()

    const prediction = mlModel.predict(event)
    const probability = mlModel.predictProbability(event)

    return NextResponse.json({
      prediction,
      probability,
      willOpen: prediction === 1,
    })
  } catch (error) {
    return NextResponse.json({ error: "Failed to make prediction" }, { status: 500 })
  }
}
