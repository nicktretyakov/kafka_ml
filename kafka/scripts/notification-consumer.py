"""
Notification Consumer - Process events with ML predictions and send notifications
Потребитель уведомлений - обработка событий с ML-предсказаниями и отправка уведомлений

This script consumes events from Kafka, uses the trained ML model to predict notification
relevance, and sends notifications through multiple channels (email, SMS, push).
"""

from kafka import KafkaConsumer
import json
import joblib
import pandas as pd
import boto3
from twilio.rest import Client
import requests
import threading
import logging
from queue import Queue
import random

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

class NotificationConsumer:
    def __init__(
        self,
        bootstrap_servers='localhost:9092',
        topic='user_events',
        group_id='notification_group'
    ):
        """
        Initialize Kafka consumer with ML model and notification clients
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic to consume from
            group_id: Consumer group ID for load balancing
        """
        print("Initializing Notification Consumer...")
        
        # Kafka consumer setup
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual commit for reliability
            max_poll_records=100
        )
        
        # Load trained ML model
        try:
            self.model = joblib.load('notification_model.pkl')
            print("✓ ML model loaded successfully")
        except FileNotFoundError:
            print("✗ Model not found. Please run train-model.py first!")
            raise
        
        # Notification queue for async processing
        self.notification_queue = Queue()
        
        # Initialize notification clients
        self._init_notification_clients()
        
        print("✓ Consumer initialized and ready")

    def _init_notification_clients(self):
        """Initialize clients for email, SMS, and push notifications"""
        # AWS SNS for email
        self.sns_client = boto3.client('sns', region_name='us-east-1')
        
        # Twilio for SMS
        self.twilio_client = Client(
            'TWILIO_ACCOUNT_SID',
            'TWILIO_AUTH_TOKEN'
        )
        
        # Firebase Cloud Messaging for push notifications
        self.push_endpoint = 'https://fcm.googleapis.com/fcm/send'
        self.push_headers = {
            'Authorization': 'key=YOUR_FCM_SERVER_KEY',
            'Content-Type': 'application/json'
        }

    def preprocess_event(self, event):
        """
        Preprocess event data to match ML model's expected features
        
        Args:
            event: Raw event from Kafka
            
        Returns:
            DataFrame: Preprocessed features ready for prediction
        """
        metadata = event['metadata']
        
        # Create feature DataFrame
        df = pd.DataFrame([{
            'session_duration': metadata['session_duration'],
            'action_type': event['action'],
            'device_type': metadata['device'],
            'lat': metadata['location']['lat'],
            'lon': metadata['location']['lon']
        }])
        
        # Apply one-hot encoding
        df = pd.get_dummies(df, columns=['action_type', 'device_type'])
        
        # Ensure all expected columns are present
        expected_columns = self.model.feature_names_in_
        for col in expected_columns:
            if col not in df.columns:
                df[col] = 0
        
        return df[expected_columns]

    def send_email(self, user_id, message):
        """Send email notification via AWS SNS"""
        try:
            self.sns_client.publish(
                TopicArn='arn:aws:sns:us-east-1:ACCOUNT_ID:notification-topic',
                Message=message,
                Subject='Notification',
                MessageAttributes={
                    'user_id': {
                        'DataType': 'String',
                        'StringValue': str(user_id)
                    }
                }
            )
            logging.info(f"✓ Email sent to user {user_id}")
        except Exception as e:
            logging.error(f"✗ Email error: {e}")

    def send_sms(self, user_id, message):
        """Send SMS notification via Twilio"""
        try:
            self.twilio_client.messages.create(
                body=message,
                from_='+1234567890',
                to=f'+1{user_id}'
            )
            logging.info(f"✓ SMS sent to user {user_id}")
        except Exception as e:
            logging.error(f"✗ SMS error: {e}")

    def send_push(self, user_id, message):
        """Send push notification via Firebase Cloud Messaging"""
        payload = {
            'to': f'/topics/user_{user_id}',
            'notification': {
                'title': 'Notification',
                'body': message
            }
        }
        try:
            response = requests.post(
                self.push_endpoint,
                json=payload,
                headers=self.push_headers
            )
            response.raise_for_status()
            logging.info(f"✓ Push notification sent to user {user_id}")
        except Exception as e:
            logging.error(f"✗ Push notification error: {e}")

    def process_notification(self):
        """
        Background worker to process notification queue
        Runs in a separate thread for async notification delivery
        """
        while True:
            event = self.notification_queue.get()
            user_id, message, channel = event
            
            if channel == 'email':
                self.send_email(user_id, message)
            elif channel == 'sms':
                self.send_sms(user_id, message)
            elif channel == 'push':
                self.send_push(user_id, message)
            
            self.notification_queue.task_done()

    def run(self):
        """
        Main consumer loop - process events with ML predictions
        """
        print("\n" + "=" * 60)
        print("Starting Notification Consumer")
        print("=" * 60)
        
        # Start notification worker thread
        threading.Thread(
            target=self.process_notification,
            daemon=True
        ).start()
        
        processed_count = 0
        notification_count = 0
        
        try:
            for message in self.consumer:
                event = message.value
                
                try:
                    # Preprocess event for ML model
                    features = self.preprocess_event(event)
                    
                    # Get prediction probability
                    prediction = self.model.predict_proba(features)[0][1]
                    
                    logging.info(
                        f"Event processed: user_id={event['user_id']}, "
                        f"action={event['action']}, "
                        f"prediction={prediction:.2f}"
                    )
                    
                    processed_count += 1
                    
                    # Send notification if prediction exceeds threshold
                    if prediction > 0.6:
                        user_id = event['user_id']
                        message_text = (
                            f"New notification: {event['action']} "
                            f"at {event['timestamp']}"
                        )
                        channel = random.choice(['email', 'sms', 'push'])
                        
                        self.notification_queue.put((user_id, message_text, channel))
                        notification_count += 1
                        
                        logging.info(
                            f"→ Notification queued: channel={channel}, "
                            f"user_id={user_id}"
                        )
                    
                    # Commit offset after successful processing
                    self.consumer.commit()
                    
                    # Log progress every 100 events
                    if processed_count % 100 == 0:
                        logging.info(
                            f"Progress: {processed_count} events processed, "
                            f"{notification_count} notifications sent"
                        )
                
                except Exception as e:
                    logging.error(f"✗ Error processing event: {e}")
        
        except KeyboardInterrupt:
            print("\n\nShutting down consumer...")
            print(f"Final stats: {processed_count} events processed, "
                  f"{notification_count} notifications sent")

if __name__ == "__main__":
    consumer = NotificationConsumer()
    consumer.run()
