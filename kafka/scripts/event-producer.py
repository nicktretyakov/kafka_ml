"""
Event Producer - Generates and sends events to Kafka
Производитель событий - генерирует и отправляет события в Kafka

This script generates complex events with metadata (device, geolocation, session duration)
and sends them to Kafka with random partitioning and retry logic for reliability.
"""

from kafka import KafkaProducer
import json
import time
import random
import threading
from datetime import datetime

class EventProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='user_events'):
        """
        Initialize Kafka producer with reliability settings
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic name for events
        """
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Wait for acknowledgment from all replicas
            retries=3,   # Retry on failures
            partitioner=lambda key, all_parts, avail_parts: random.choice(avail_parts)  # Random partitioning
        )
        self.topic = topic

    def generate_event(self, user_id):
        """
        Generate a synthetic user event with metadata
        
        Returns:
            dict: Event with user_id, action, timestamp, and metadata
        """
        return {
            'user_id': user_id,
            'action': random.choice(['login', 'purchase', 'view_page', 'logout']),
            'timestamp': datetime.utcnow().isoformat(),
            'metadata': {
                'device': random.choice(['mobile', 'desktop', 'tablet']),
                'location': {
                    'lat': random.uniform(-90, 90),
                    'lon': random.uniform(-180, 180)
                },
                'session_duration': random.randint(10, 3600)
            }
        }

    def send_event(self, event):
        """
        Send event to Kafka with error handling
        
        Args:
            event: Event dictionary to send
        """
        try:
            future = self.producer.send(
                self.topic,
                event,
                key=str(event['user_id']).encode('utf-8')
            )
            future.get(timeout=10)  # Block until acknowledgment
            print(f"✓ Event sent: user_id={event['user_id']}, action={event['action']}")
        except Exception as e:
            print(f"✗ Error sending event: {e}")

    def simulate_events(self, num_users=100):
        """
        Continuously generate and send events to simulate real traffic
        
        Args:
            num_users: Number of unique users to simulate
        """
        print(f"Starting event producer for {num_users} users...")
        while True:
            user_id = random.randint(1, num_users)
            event = self.generate_event(user_id)
            self.send_event(event)
            time.sleep(random.uniform(0.1, 1.0))  # Simulate real traffic

if __name__ == "__main__":
    producer = EventProducer()
    # Run in background thread
    threading.Thread(target=producer.simulate_events, daemon=True).start()
    # Keep running for 1 hour
    time.sleep(3600)
