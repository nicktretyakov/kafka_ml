# Python Backend Scripts

This directory contains Python scripts for the Kafka-based event streaming system with ML predictions and multi-channel notifications.

## Prerequisites

1. **Install Python dependencies:**
   \`\`\`bash
   pip install -r requirements.txt
   \`\`\`

2. **Install and start Kafka:**
   \`\`\`bash
   # Download Kafka
   wget https://downloads.apache.org/kafka/3.6.1/kafka_2.13-3.6.1.tgz
   tar -xzf kafka_2.13-3.6.1.tgz
   cd kafka_2.13-3.6.1

   # Start Zookeeper
   bin/zookeeper-server-start.sh config/zookeeper.properties

   # Start Kafka (in a new terminal)
   bin/kafka-server-start.sh config/server.properties

   # Create topic (in a new terminal)
   bin/kafka-topics.sh --create --topic user_events --bootstrap-server localhost:9092
   \`\`\`

3. **Configure notification services:**
   - **AWS SNS (Email):** Set up AWS credentials and update the SNS topic ARN in `notification-consumer.py`
   - **Twilio (SMS):** Add your Twilio Account SID and Auth Token
   - **Firebase (Push):** Add your FCM server key

## Usage

### 1. Train the ML Model

First, train the Random Forest model on synthetic data:

\`\`\`bash
python scripts/train-model.py
\`\`\`

This will:
- Generate 10,000 synthetic training samples
- Train a Random Forest classifier
- Save the model to `notification_model.pkl`
- Display model accuracy and feature importance

### 2. Start the Event Producer

Generate and send events to Kafka:

\`\`\`bash
python scripts/event-producer.py
\`\`\`

This will:
- Generate synthetic user events (login, purchase, view_page, logout)
- Add metadata (device type, location, session duration)
- Send events to Kafka with retry logic
- Run continuously for 1 hour

### 3. Start the Notification Consumer

Process events and send notifications:

\`\`\`bash
python scripts/notification-consumer.py
\`\`\`

This will:
- Consume events from Kafka
- Use the ML model to predict notification relevance
- Send notifications via email, SMS, or push (if prediction > 0.6)
- Log all activity with detailed metrics

## Architecture

\`\`\`
┌─────────────────┐
│ Event Producer  │ → Generates events with metadata
└────────┬────────┘
         │
         ↓
┌─────────────────┐
│     Kafka       │ → Distributed event streaming
└────────┬────────┘
         │
         ↓
┌─────────────────┐
│   ML Model      │ → Predicts notification relevance
└────────┬────────┘
         │
         ↓
┌─────────────────┐
│  Notification   │ → Sends via email/SMS/push
│    Consumer     │
└─────────────────┘
\`\`\`

## Key Features

- **Scalability:** Kafka enables distributed event processing
- **ML Predictions:** Random Forest model predicts user engagement
- **Multi-Channel:** Email (AWS SNS), SMS (Twilio), Push (FCM)
- **Reliability:** Retry logic, manual offset commits, error handling
- **Monitoring:** Comprehensive logging and metrics

## Configuration

Edit the following in the scripts:

- **Kafka broker:** `bootstrap_servers='localhost:9092'`
- **Topic name:** `topic='user_events'`
- **Consumer group:** `group_id='notification_group'`
- **Prediction threshold:** `if prediction > 0.6`
- **Notification credentials:** AWS, Twilio, FCM keys

## Monitoring

The consumer logs provide real-time insights:

\`\`\`
2024-01-15 10:30:45 - INFO - Event processed: user_id=42, action=purchase, prediction=0.75
2024-01-15 10:30:45 - INFO - → Notification queued: channel=email, user_id=42
2024-01-15 10:30:45 - INFO - ✓ Email sent to user 42
2024-01-15 10:30:50 - INFO - Progress: 100 events processed, 32 notifications sent
\`\`\`

## Production Considerations

1. **Security:**
   - Enable Kafka SSL/TLS encryption
   - Use proper authentication (SASL)
   - Store credentials in environment variables

2. **Scalability:**
   - Run multiple consumer instances with the same `group_id`
   - Increase Kafka partitions for higher throughput
   - Use a distributed queue (Redis, RabbitMQ) for notifications

3. **Monitoring:**
   - Add metrics collection (Prometheus, Grafana)
   - Set up alerting for failures
   - Track notification delivery rates

4. **ML Model:**
   - Retrain periodically with real data
   - A/B test different models
   - Monitor prediction accuracy over time
