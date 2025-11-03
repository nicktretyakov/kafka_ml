import type { UserEvent } from "./event-queue"

// Simple feature extraction and prediction model
type Features = {
  session_duration: number
  action_login: number
  action_purchase: number
  action_view_page: number
  action_logout: number
  device_mobile: number
  device_desktop: number
  device_tablet: number
  lat: number
  lon: number
}

type TrainingData = {
  features: Features
  label: number // 0 or 1 (will open notification)
}

class MLModel {
  private trainingData: TrainingData[] = []
  private weights: { [key: string]: number } = {}
  private trained = false

  // Extract features from event
  extractFeatures(event: UserEvent): Features {
    return {
      session_duration: event.metadata.session_duration,
      action_login: event.action === "login" ? 1 : 0,
      action_purchase: event.action === "purchase" ? 1 : 0,
      action_view_page: event.action === "view_page" ? 1 : 0,
      action_logout: event.action === "logout" ? 1 : 0,
      device_mobile: event.metadata.device === "mobile" ? 1 : 0,
      device_desktop: event.metadata.device === "desktop" ? 1 : 0,
      device_tablet: event.metadata.device === "tablet" ? 1 : 0,
      lat: event.metadata.location.lat,
      lon: event.metadata.location.lon,
    }
  }

  // Generate synthetic training data
  generateSyntheticData(samples: number) {
    this.trainingData = []
    for (let i = 0; i < samples; i++) {
      const sessionDuration = Math.floor(Math.random() * 3590) + 10
      const action = ["login", "purchase", "view_page", "logout"][Math.floor(Math.random() * 4)] as UserEvent["action"]
      const device = ["mobile", "desktop", "tablet"][Math.floor(Math.random() * 3)] as UserEvent["metadata"]["device"]

      const event: UserEvent = {
        user_id: i,
        action,
        timestamp: new Date().toISOString(),
        metadata: {
          device,
          location: {
            lat: Math.random() * 180 - 90,
            lon: Math.random() * 360 - 180,
          },
          session_duration: sessionDuration,
        },
      }

      const features = this.extractFeatures(event)

      // Simple heuristic for label: higher chance if purchase/long session
      const score =
        (action === "purchase" ? 0.5 : 0) + (sessionDuration > 1800 ? 0.3 : 0) + (device === "mobile" ? 0.2 : 0)
      const label = Math.random() < score ? 1 : 0

      this.trainingData.push({ features, label })
    }
  }

  // Simple logistic regression-style training
  train() {
    if (this.trainingData.length === 0) {
      this.generateSyntheticData(10000)
    }

    // Initialize weights
    const featureKeys = Object.keys(this.trainingData[0].features)
    featureKeys.forEach((key) => {
      this.weights[key] = Math.random() * 0.1 - 0.05
    })

    // Simple gradient descent
    const learningRate = 0.01
    const epochs = 100

    for (let epoch = 0; epoch < epochs; epoch++) {
      for (const data of this.trainingData) {
        const prediction = this.sigmoid(this.computeScore(data.features))
        const error = data.label - prediction

        // Update weights
        for (const key of featureKeys) {
          this.weights[key] += learningRate * error * (data.features as any)[key]
        }
      }
    }

    this.trained = true
  }

  private computeScore(features: Features): number {
    let score = 0
    for (const [key, value] of Object.entries(features)) {
      score += (this.weights[key] || 0) * value
    }
    return score
  }

  private sigmoid(x: number): number {
    return 1 / (1 + Math.exp(-x))
  }

  // Predict if user will open notification (0 or 1)
  predict(event: UserEvent): number {
    if (!this.trained) {
      this.train()
    }

    const features = this.extractFeatures(event)
    const score = this.computeScore(features)
    const probability = this.sigmoid(score)

    return probability > 0.5 ? 1 : 0
  }

  // Get prediction probability
  predictProbability(event: UserEvent): number {
    if (!this.trained) {
      this.train()
    }

    const features = this.extractFeatures(event)
    const score = this.computeScore(features)
    return this.sigmoid(score)
  }

  getAccuracy(): number {
    if (this.trainingData.length === 0) return 0

    let correct = 0
    for (const data of this.trainingData) {
      const prediction = this.sigmoid(this.computeScore(data.features)) > 0.5 ? 1 : 0
      if (prediction === data.label) correct++
    }

    return correct / this.trainingData.length
  }

  isTrained(): boolean {
    return this.trained
  }
}

// Singleton instance
const mlModel = new MLModel()

export { mlModel, type Features }
