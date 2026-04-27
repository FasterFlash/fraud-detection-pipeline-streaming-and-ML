import json
import random
import time
from datetime import datetime
from uuid import uuid4
from loguru import logger
from confluent_kafka import Producer
from faker import Faker
from pydantic import BaseModel

# 1. Define the Schema (Industry Standard)
class Transaction(BaseModel):
    tx_id: str
    user_id: str
    timestamp: str
    amount: float
    merchant: str
    category: str
    ip_address: str
    is_fraud: int

# 2. Setup Logger
logger.add("logs/producer_{time}.log", rotation="10 MB", format="{time} {level} {message}", level="INFO")

# 3. Configuration
KAFKA_CONFIG = {'bootstrap.servers': 'localhost:19092'}
TOPIC_NAME = 'raw_transactions'
fake = Faker()

# Kafka Callback for Observability
def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

producer = Producer(KAFKA_CONFIG)

def generate_transaction():
    """Generates synthetic transactions with injected fraud patterns."""
    user_id = f"user_{random.randint(100, 150)}" # Narrow range to ensure velocity
    
    # 1% chance of fraud
    is_fraud = random.random() < 0.01 
    
    if is_fraud:
        # Fraud Pattern: High amount + Electronics
        amount = round(random.uniform(800, 2500), 2)
        category = "Electronics"
        merchant = "HighEnd_Tech_Store"
    else:
        # Legit Pattern: Small amount + Grocery/Coffee
        amount = round(random.uniform(5, 150), 2)
        category = random.choice(["Grocery", "Coffee", "Transport", "Subscription"])
        merchant = fake.company()

    tx = Transaction(
        tx_id=str(uuid4()),
        user_id=user_id,
        timestamp=datetime.now().isoformat(),
        amount=amount,
        merchant=merchant,
        category=category,
        ip_address=fake.ipv4(),
        is_fraud=int(is_fraud)
    )
    return tx

# 4. Main Execution Loop
if __name__ == "__main__":
    logger.info("Starting Transaction Producer...")
    try:
        while True:
            tx_data = generate_transaction()
            
            # Send to Kafka
            producer.produce(
                TOPIC_NAME, 
                key=tx_data.user_id, 
                value=tx_data.model_dump_json(),
                callback=delivery_report
            )
            
            producer.flush() # Ensure it's sent
            
            # Sleep to mimic real-world traffic
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")