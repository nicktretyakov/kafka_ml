use anyhow::{Context, Result};
use aws_config::BehaviorVersion;
use aws_sdk_sns::Client as SnsClient;
use chrono::{Datelike, Timelike, Utc};
use linfa::param_guard::ParamGuard;
use linfa::prelude::*;
use linfa::traits::{Fit, Predict}; // Added Fit trait import to fix compilation error on line 169
use linfa_trees::{DecisionTree, SplitQuality};
use log::{error, info};
use ndarray::{Array1, Array2};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use reqwest::Client as HttpClient;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
// Event structure
#[derive(Debug, Serialize, Deserialize, Clone)]
struct UserEvent {
    user_id: u64,
    action: String,
    timestamp: String,
    metadata: EventMetadata,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct EventMetadata {
    device: String,
    location: Location,
    session_duration: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Location {
    lat: f64,
    lon: f64,
}

// Notification types
#[derive(Debug, Clone)]
enum NotificationChannel {
    Email,
    Sms,
    Push,
}

#[derive(Debug, Clone)]
struct Notification {
    user_id: u64,
    channel: NotificationChannel,
    message: String,
    priority: u8,
}

// ML Model wrapper
struct MLModel {
    model: DecisionTree<f64, usize>,
}

impl MLModel {
    fn new(model: DecisionTree<f64, usize>) -> Self {
        Self { model }
    }

    fn predict(&self, features: &Array2<f64>) -> Result<Array1<usize>> {
        Ok(self.model.predict(features))
    }
}

// Event Producer
struct EventProducer {
    producer: FutureProducer,
    topic: String,
}

impl EventProducer {
    fn new(brokers: &str, topic: String) -> Result<Self> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .context("Failed to create Kafka producer")?;

        Ok(Self { producer, topic })
    }

    async fn send_event(&self, event: &UserEvent) -> Result<()> {
        let payload = serde_json::to_string(event)?;
        let user_id_key = event.user_id.to_string();
        let record = FutureRecord::to(&self.topic)
            .payload(&payload)
            .key(&user_id_key);

        self.producer
            .send(record, Duration::from_secs(0))
            .await
            .map_err(|(e, _)| anyhow::anyhow!("Failed to send message: {:?}", e))?;

        info!("Sent event for user {}: {}", event.user_id, event.action);
        Ok(())
    }

    async fn generate_events(&self, count: usize) -> Result<()> {
        let actions = vec!["login", "purchase", "view", "click", "logout"];
        let devices = vec!["mobile", "desktop", "tablet"];

        for i in 0..count {
            let event = UserEvent {
                user_id: (i % 100) as u64,
                action: actions[i % actions.len()].to_string(),
                timestamp: Utc::now().to_rfc3339(),
                metadata: EventMetadata {
                    device: devices[i % devices.len()].to_string(),
                    location: Location {
                        lat: 37.7749 + (i as f64 * 0.001),
                        lon: -122.4194 + (i as f64 * 0.001),
                    },
                    session_duration: (i as u64 * 100) % 3600,
                },
            };

            self.send_event(&event).await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(())
    }
}

// Train ML model
fn train_model() -> Result<MLModel> {
    info!("Training ML model...");

    // Generate synthetic training data
    let n_samples = 1000;
    let mut x_data = Vec::new();
    let mut y_data = Vec::new();

    for i in 0..n_samples {
        let session_duration = (i % 3600) as f64;
        let hour_of_day = (i % 24) as f64;
        let day_of_week = (i % 7) as f64;

        x_data.push(vec![session_duration, hour_of_day, day_of_week]);

        // Simple rule: high engagement if session > 1800 and hour between 9-17
        let label = if session_duration > 1800.0 && hour_of_day >= 9.0 && hour_of_day <= 17.0 {
            1
        } else {
            0
        };
        y_data.push(label);
    }

    let x = Array2::from_shape_vec((n_samples, 3), x_data.into_iter().flatten().collect())?;
    let y = Array1::from_vec(y_data);

    let dataset = Dataset::new(x, y);

    // Train decision tree
    let model: DecisionTree<f64, usize> = DecisionTree::params()
        .split_quality(SplitQuality::Gini)
        .max_depth(Some(10))
        .fit(&dataset)?;

    info!("Model trained successfully!");

    // Calculate accuracy on training data
    let predictions = model.predict(dataset.records());
    let accuracy = predictions
        .iter()
        .zip(dataset.targets().iter())
        .filter(|(pred, actual)| pred == actual)
        .count() as f64
        / predictions.len() as f64;

    info!("Training accuracy: {:.2}%", accuracy * 100.0);

    Ok(MLModel::new(model))
}

// Notification Consumer
struct NotificationConsumer {
    consumer: StreamConsumer,
    ml_model: Arc<MLModel>,
    notification_queue: Arc<Mutex<Vec<Notification>>>,
    sns_client: SnsClient,
    http_client: HttpClient,
}

impl NotificationConsumer {
    async fn new(brokers: &str, group_id: &str, topic: &str, ml_model: MLModel) -> Result<Self> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            .set("enable.auto.commit", "true")
            .set("auto.offset.reset", "earliest")
            .create()
            .context("Failed to create Kafka consumer")?;

        consumer
            .subscribe(&[topic])
            .context("Failed to subscribe to topic")?;

        // Initialize AWS SNS client
        let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        let sns_client = SnsClient::new(&config);

        Ok(Self {
            consumer,
            ml_model: Arc::new(ml_model),
            notification_queue: Arc::new(Mutex::new(Vec::new())),
            sns_client,
            http_client: HttpClient::new(),
        })
    }

    async fn process_events(&self) -> Result<()> {
        info!("Starting to consume events...");

        loop {
            match self.consumer.recv().await {
                Ok(message) => {
                    if let Some(payload) = message.payload() {
                        match serde_json::from_slice::<UserEvent>(payload) {
                            Ok(event) => {
                                if let Err(e) = self.handle_event(event).await {
                                    error!("Error handling event: {:?}", e);
                                }
                            }
                            Err(e) => error!("Failed to deserialize event: {:?}", e),
                        }
                    }
                }
                Err(e) => error!("Kafka error: {:?}", e),
            }
        }
    }

    async fn handle_event(&self, event: UserEvent) -> Result<()> {
        info!("Processing event: {:?}", event);

        // Extract features for ML prediction
        let features = self.extract_features(&event);

        let prediction = self.ml_model.predict(&features)?;
        let should_notify = prediction[0] == 1;

        if should_notify {
            let notification = self.create_notification(&event);
            self.enqueue_notification(notification).await;
        }

        Ok(())
    }

    fn extract_features(&self, event: &UserEvent) -> Array2<f64> {
        let session_duration = event.metadata.session_duration as f64;
        let hour_of_day = Utc::now().hour() as f64;
        let day_of_week = Utc::now().weekday().num_days_from_monday() as f64;

        Array2::from_shape_vec((1, 3), vec![session_duration, hour_of_day, day_of_week])
            .unwrap_or_else(|_| Array2::zeros((1, 3)))
    }

    fn create_notification(&self, event: &UserEvent) -> Notification {
        let channel = match event.metadata.device.as_str() {
            "mobile" => NotificationChannel::Push,
            "desktop" => NotificationChannel::Email,
            _ => NotificationChannel::Sms,
        };

        Notification {
            user_id: event.user_id,
            channel,
            message: format!("New {} event detected!", event.action),
            priority: 1,
        }
    }

    async fn enqueue_notification(&self, notification: Notification) {
        let mut queue = self.notification_queue.lock().await;
        queue.push(notification.clone());
        info!("Enqueued notification for user {}", notification.user_id);

        // Process notification immediately
        drop(queue);
        if let Err(e) = self.send_notification(&notification).await {
            error!("Failed to send notification: {:?}", e);
        }
    }

    async fn send_notification(&self, notification: &Notification) -> Result<()> {
        match notification.channel {
            NotificationChannel::Email => self.send_email(notification).await,
            NotificationChannel::Sms => self.send_sms(notification).await,
            NotificationChannel::Push => self.send_push(notification).await,
        }
    }

    async fn send_email(&self, notification: &Notification) -> Result<()> {
        info!(
            "Sending email to user {}: {}",
            notification.user_id, notification.message
        );

        // Use AWS SNS to send email
        let topic_arn = std::env::var("SNS_TOPIC_ARN")
            .unwrap_or_else(|_| "arn:aws:sns:us-east-1:123456789012:notifications".to_string());

        self.sns_client
            .publish()
            .topic_arn(topic_arn)
            .message(&notification.message)
            .subject("Notification")
            .send()
            .await
            .context("Failed to send SNS message")?;

        Ok(())
    }

    async fn send_sms(&self, notification: &Notification) -> Result<()> {
        info!(
            "Sending SMS to user {}: {}",
            notification.user_id, notification.message
        );

        // Placeholder for Twilio integration
        let twilio_url =
            "https://api.twilio.com/2010-04-01/Accounts/YOUR_ACCOUNT_SID/Messages.json";
        let mut params = HashMap::new();
        params.insert("To", "+1234567890");
        params.insert("From", "+0987654321");
        params.insert("Body", &notification.message);

        // Note: Add proper Twilio credentials
        let _response = self
            .http_client
            .post(twilio_url)
            .form(&params)
            .send()
            .await?;

        Ok(())
    }

    async fn send_push(&self, notification: &Notification) -> Result<()> {
        info!(
            "Sending push notification to user {}: {}",
            notification.user_id, notification.message
        );

        // Placeholder for Firebase Cloud Messaging
        let fcm_url = "https://fcm.googleapis.com/fcm/send";
        let payload = serde_json::json!({
            "to": format!("user_{}", notification.user_id),
            "notification": {
                "title": "New Event",
                "body": notification.message
            }
        });

        let _response = self
            .http_client
            .post(fcm_url)
            .header("Authorization", "key=YOUR_FCM_SERVER_KEY")
            .json(&payload)
            .send()
            .await?;

        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();

    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("help");

    match mode {
        "train" => {
            let _model = train_model()?;
            info!("Model training complete!");
        }
        "producer" => {
            let producer = EventProducer::new("localhost:9092", "user_events".to_string())?;
            info!("Starting event producer...");
            producer.generate_events(100).await?;
        }
        "consumer" => {
            let model = train_model()?;
            let consumer = NotificationConsumer::new(
                "localhost:9092",
                "notification-group",
                "user_events",
                model,
            )
            .await?;
            info!("Starting notification consumer...");
            consumer.process_events().await?;
        }
        _ => {
            println!("Usage: cargo run -- [train|producer|consumer]");
            println!("  train    - Train the ML model");
            println!("  producer - Start event producer");
            println!("  consumer - Start notification consumer");
        }
    }

    Ok(())
}
