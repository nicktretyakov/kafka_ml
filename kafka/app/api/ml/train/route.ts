import { NextResponse } from "next/server"
import { mlModel } from "@/lib/ml-model"

export async function POST(request: Request) {
  try {
    const body = await request.json()
    const { samples = 10000 } = body

    mlModel.generateSyntheticData(samples)
    mlModel.train()

    const accuracy = mlModel.getAccuracy()

    return NextResponse.json({
      success: true,
      message: "Model trained successfully",
      accuracy,
      samples,
    })
  } catch (error) {
    return NextResponse.json({ error: "Failed to train model" }, { status: 500 })
  }
}

export async function GET() {
  const trained = mlModel.isTrained()
  const accuracy = trained ? mlModel.getAccuracy() : 0

  return NextResponse.json({ trained, accuracy })
}
