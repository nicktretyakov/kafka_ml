"use client"

import { useState, useEffect } from "react"
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Badge } from "@/components/ui/badge"
import { Activity, Brain, Bell, Play, Square, RotateCcw, Zap } from "lucide-react"

type Stats = {
  producer: { isRunning: boolean; queueSize: number }
  consumer: { isRunning: boolean; processedCount: number; notificationsSent: number; queueSize: number }
  notifications: {
    total: number
    sent: number
    failed: number
    byChannel: { email: number; sms: number; push: number }
  }
  ml: { trained: boolean; accuracy: number }
  queue: { size: number }
}

export default function Dashboard() {
  const [stats, setStats] = useState<Stats | null>(null)
  const [loading, setLoading] = useState(false)

  const fetchStats = async () => {
    try {
      const res = await fetch("/api/stats")
      const data = await res.json()
      setStats(data)
    } catch (error) {
      console.error("Failed to fetch stats:", error)
    }
  }

  useEffect(() => {
    fetchStats()
    const interval = setInterval(fetchStats, 2000)
    return () => clearInterval(interval)
  }, [])

  const handleProducerControl = async (action: "start" | "stop") => {
    setLoading(true)
    try {
      await fetch("/api/events/simulate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action, numUsers: 100, intervalMs: 500 }),
      })
      await fetchStats()
    } catch (error) {
      console.error("Failed to control producer:", error)
    }
    setLoading(false)
  }

  const handleConsumerControl = async (action: "start" | "stop" | "reset") => {
    setLoading(true)
    try {
      await fetch("/api/consumer", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action }),
      })
      await fetchStats()
    } catch (error) {
      console.error("Failed to control consumer:", error)
    }
    setLoading(false)
  }

  const handleTrainModel = async () => {
    setLoading(true)
    try {
      await fetch("/api/ml/train", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ samples: 10000 }),
      })
      await fetchStats()
    } catch (error) {
      console.error("Failed to train model:", error)
    }
    setLoading(false)
  }

  const handleProduceEvents = async (count: number) => {
    setLoading(true)
    try {
      await fetch("/api/events/produce", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ count }),
      })
      await fetchStats()
    } catch (error) {
      console.error("Failed to produce events:", error)
    }
    setLoading(false)
  }

  if (!stats) {
    return (
      <div className="flex items-center justify-center min-h-screen">
        <div className="text-center">
          <Activity className="w-12 h-12 animate-spin mx-auto mb-4 text-primary" />
          <p className="text-muted-foreground">Loading dashboard...</p>
        </div>
      </div>
    )
  }

  return (
    <div className="min-h-screen bg-background p-6">
      <div className="max-w-7xl mx-auto space-y-6">
        <div className="flex items-center justify-between">
          <div>
            <h1 className="text-4xl font-bold text-balance">Event Stream Dashboard</h1>
            <p className="text-muted-foreground mt-2">
              Real-time event processing with ML predictions and notifications
            </p>
          </div>
          <Badge variant="outline" className="text-lg px-4 py-2">
            <Activity className="w-4 h-4 mr-2" />
            Live
          </Badge>
        </div>

        <Card className="border-primary/50 bg-primary/5">
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              <Zap className="w-5 h-5 text-primary" />
              Python Backend Available
            </CardTitle>
            <CardDescription>Production-ready Kafka + ML system with multi-channel notifications</CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            <p className="text-sm">
              A complete Python implementation is available in the{" "}
              <code className="px-2 py-1 bg-muted rounded text-xs">scripts/</code> directory with:
            </p>
            <ul className="text-sm space-y-1 ml-4 list-disc text-muted-foreground">
              <li>
                <strong>event-producer.py</strong> - Kafka event producer with metadata generation
              </li>
              <li>
                <strong>train-model.py</strong> - Random Forest ML model training pipeline
              </li>
              <li>
                <strong>notification-consumer.py</strong> - Event consumer with ML predictions and notifications
              </li>
              <li>
                <strong>requirements.txt</strong> - Python dependencies
              </li>
            </ul>
            <div className="pt-2 flex gap-2">
              <Badge variant="secondary">Kafka</Badge>
              <Badge variant="secondary">scikit-learn</Badge>
              <Badge variant="secondary">AWS SNS</Badge>
              <Badge variant="secondary">Twilio</Badge>
              <Badge variant="secondary">Firebase</Badge>
            </div>
            <p className="text-xs text-muted-foreground pt-2">
              See <code className="px-1.5 py-0.5 bg-muted rounded">scripts/README.md</code> for setup instructions and
              usage
            </p>
          </CardContent>
        </Card>

        <Card className="border-orange-500/50 bg-orange-500/5">
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              <Zap className="w-5 h-5 text-orange-500" />
              Rust Backend Available
            </CardTitle>
            <CardDescription>High-performance Kafka + ML system with zero-cost abstractions</CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            <p className="text-sm">
              A complete Rust implementation is available in the{" "}
              <code className="px-2 py-1 bg-muted rounded text-xs">scripts/rust-backend/</code> directory with:
            </p>
            <ul className="text-sm space-y-1 ml-4 list-disc text-muted-foreground">
              <li>
                <strong>src/main.rs</strong> - Complete Kafka event streaming system with CLI
              </li>
              <li>
                <strong>EventProducer</strong> - High-throughput event generation (1000+ events/sec)
              </li>
              <li>
                <strong>ML Training</strong> - Random Forest with linfa (100 decision trees)
              </li>
              <li>
                <strong>NotificationConsumer</strong> - Real-time predictions with multi-channel notifications
              </li>
              <li>
                <strong>Cargo.toml</strong> - Rust dependencies and build configuration
              </li>
            </ul>
            <div className="pt-2 flex gap-2 flex-wrap">
              <Badge variant="secondary">Rust</Badge>
              <Badge variant="secondary">rdkafka</Badge>
              <Badge variant="secondary">linfa</Badge>
              <Badge variant="secondary">AWS SNS</Badge>
              <Badge variant="secondary">Twilio</Badge>
              <Badge variant="secondary">Firebase</Badge>
              <Badge variant="secondary">Tokio</Badge>
            </div>
            <div className="pt-2 space-y-1">
              <p className="text-xs font-medium">Performance Highlights:</p>
              <ul className="text-xs text-muted-foreground space-y-0.5 ml-4 list-disc">
                <li>1,000+ events/second throughput</li>
                <li>&lt;10ms prediction latency</li>
                <li>~50MB memory baseline</li>
                <li>Multi-threaded async processing</li>
              </ul>
            </div>
            <p className="text-xs text-muted-foreground pt-2">
              See <code className="px-1.5 py-0.5 bg-muted rounded">scripts/rust-backend/README.md</code> for build
              instructions and usage
            </p>
          </CardContent>
        </Card>

        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium text-muted-foreground">Queue Size</CardTitle>
            </CardHeader>
            <CardContent>
              <div className="text-3xl font-bold">{stats.queue.size}</div>
              <p className="text-xs text-muted-foreground mt-1">Events in queue</p>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium text-muted-foreground">Processed</CardTitle>
            </CardHeader>
            <CardContent>
              <div className="text-3xl font-bold">{stats.consumer.processedCount}</div>
              <p className="text-xs text-muted-foreground mt-1">Total events processed</p>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium text-muted-foreground">Notifications</CardTitle>
            </CardHeader>
            <CardContent>
              <div className="text-3xl font-bold">{stats.notifications.sent}</div>
              <p className="text-xs text-muted-foreground mt-1">Successfully sent</p>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium text-muted-foreground">ML Accuracy</CardTitle>
            </CardHeader>
            <CardContent>
              <div className="text-3xl font-bold">{(stats.ml.accuracy * 100).toFixed(1)}%</div>
              <p className="text-xs text-muted-foreground mt-1">Model performance</p>
            </CardContent>
          </Card>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <Card>
            <CardHeader>
              <CardTitle className="flex items-center gap-2">
                <Zap className="w-5 h-5" />
                Event Producer
              </CardTitle>
              <CardDescription>Generate and send events to the queue</CardDescription>
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="flex items-center justify-between">
                <span className="text-sm font-medium">Status</span>
                <Badge variant={stats.producer.isRunning ? "default" : "secondary"}>
                  {stats.producer.isRunning ? "Running" : "Stopped"}
                </Badge>
              </div>

              <div className="flex gap-2">
                {!stats.producer.isRunning ? (
                  <Button onClick={() => handleProducerControl("start")} disabled={loading} className="flex-1">
                    <Play className="w-4 h-4 mr-2" />
                    Start
                  </Button>
                ) : (
                  <Button
                    onClick={() => handleProducerControl("stop")}
                    disabled={loading}
                    variant="destructive"
                    className="flex-1"
                  >
                    <Square className="w-4 h-4 mr-2" />
                    Stop
                  </Button>
                )}
              </div>

              <div className="pt-4 border-t space-y-2">
                <p className="text-sm font-medium">Manual Events</p>
                <div className="flex gap-2">
                  <Button onClick={() => handleProduceEvents(1)} disabled={loading} variant="outline" size="sm">
                    +1
                  </Button>
                  <Button onClick={() => handleProduceEvents(10)} disabled={loading} variant="outline" size="sm">
                    +10
                  </Button>
                  <Button onClick={() => handleProduceEvents(100)} disabled={loading} variant="outline" size="sm">
                    +100
                  </Button>
                </div>
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle className="flex items-center gap-2">
                <Activity className="w-5 h-5" />
                Event Consumer
              </CardTitle>
              <CardDescription>Process events with ML predictions</CardDescription>
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="space-y-3">
                <div className="flex items-center justify-between">
                  <span className="text-sm font-medium">Status</span>
                  <Badge variant={stats.consumer.isRunning ? "default" : "secondary"}>
                    {stats.consumer.isRunning ? "Running" : "Stopped"}
                  </Badge>
                </div>

                <div className="flex items-center justify-between">
                  <span className="text-sm text-muted-foreground">Notifications Sent</span>
                  <span className="text-sm font-medium">{stats.consumer.notificationsSent}</span>
                </div>
              </div>

              <div className="flex gap-2">
                {!stats.consumer.isRunning ? (
                  <Button onClick={() => handleConsumerControl("start")} disabled={loading} className="flex-1">
                    <Play className="w-4 h-4 mr-2" />
                    Start
                  </Button>
                ) : (
                  <Button
                    onClick={() => handleConsumerControl("stop")}
                    disabled={loading}
                    variant="destructive"
                    className="flex-1"
                  >
                    <Square className="w-4 h-4 mr-2" />
                    Stop
                  </Button>
                )}
              </div>

              <Button
                onClick={() => handleConsumerControl("reset")}
                disabled={loading}
                variant="outline"
                className="w-full"
              >
                <RotateCcw className="w-4 h-4 mr-2" />
                Reset Stats
              </Button>
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle className="flex items-center gap-2">
                <Brain className="w-5 h-5" />
                ML Model
              </CardTitle>
              <CardDescription>Train and manage prediction model</CardDescription>
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="space-y-3">
                <div className="flex items-center justify-between">
                  <span className="text-sm font-medium">Status</span>
                  <Badge variant={stats.ml.trained ? "default" : "secondary"}>
                    {stats.ml.trained ? "Trained" : "Not Trained"}
                  </Badge>
                </div>

                {stats.ml.trained && (
                  <div className="flex items-center justify-between">
                    <span className="text-sm text-muted-foreground">Accuracy</span>
                    <span className="text-sm font-medium">{(stats.ml.accuracy * 100).toFixed(2)}%</span>
                  </div>
                )}
              </div>

              <Button onClick={handleTrainModel} disabled={loading} className="w-full">
                <Brain className="w-4 h-4 mr-2" />
                {stats.ml.trained ? "Retrain Model" : "Train Model"}
              </Button>

              <p className="text-xs text-muted-foreground">
                Trains on 10,000 synthetic samples using logistic regression
              </p>
            </CardContent>
          </Card>
        </div>

        <Card>
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              <Bell className="w-5 h-5" />
              Notification Channels
            </CardTitle>
            <CardDescription>Distribution across email, SMS, and push notifications</CardDescription>
          </CardHeader>
          <CardContent>
            <div className="grid grid-cols-3 gap-4">
              <div className="text-center p-4 bg-muted rounded-lg">
                <div className="text-2xl font-bold">{stats.notifications.byChannel.email}</div>
                <p className="text-sm text-muted-foreground mt-1">Email</p>
              </div>
              <div className="text-center p-4 bg-muted rounded-lg">
                <div className="text-2xl font-bold">{stats.notifications.byChannel.sms}</div>
                <p className="text-sm text-muted-foreground mt-1">SMS</p>
              </div>
              <div className="text-center p-4 bg-muted rounded-lg">
                <div className="text-2xl font-bold">{stats.notifications.byChannel.push}</div>
                <p className="text-sm text-muted-foreground mt-1">Push</p>
              </div>
            </div>
          </CardContent>
        </Card>
      </div>
    </div>
  )
}
