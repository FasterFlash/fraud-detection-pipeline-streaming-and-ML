import io
import pandas as pd
import json
from loguru import logger
from confluent_kafka import Consumer, KafkaException
from boto3 import client
from botocore.config import Config
from datetime import datetime
from dotenv import load_dotenv
import os

load_dotenv()

# 1. Setup S3/MinIO Client
# 1. Setup S3/MinIO Client
s3_client = client(
    's3',
    endpoint_url=f"http://{os.getenv('MINIO_ENDPOINT')}",
    aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
    aws_secret_access_key=os.getenv('MINIO_SECRET_KEY'), # Fixed this line
    config=Config(signature_version='s3v4'),
    region_name='us-east-1'
)

# 2. Kafka Config
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:19092',
    'group.id': 'bronze_consumer_group',
    'auto.offset.reset': 'earliest'
}

def upload_to_minio(df, bucket):
    """Saves a DataFrame as Parquet to MinIO."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_name = f"transactions_{timestamp}.parquet"
    
    # Convert DF to Parquet in memory
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)
    
    try:
        s3_client.put_object(Bucket=bucket, Key=file_name, Body=buffer.getvalue())
        logger.success(f"Archived {len(df)} records to {bucket}/{file_name}")
    except Exception as e:
        logger.error(f"MinIO Upload Error: {e}")

def run_consumer():
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['raw_transactions'])
    
    batch = []
    batch_size = 50 # Small for testing; industry usually uses 1000s
    
    logger.info("Bronze Consumer started. Monitoring Kafka...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                logger.error(f"Kafka Error: {msg.error()}")
                continue

            # Add to batch
            data = json.loads(msg.value().decode('utf-8'))
            batch.append(data)

            if len(batch) >= batch_size:
                df = pd.DataFrame(batch)
                upload_to_minio(df, os.getenv('BUCKET_NAME'))
                batch = [] # Reset batch
                
    except KeyboardInterrupt:
        logger.info("Consumer stopped.")
    finally:
        consumer.close()

if __name__ == "__main__":
    # Ensure bucket exists
    try:
        s3_client.create_bucket(Bucket=os.getenv('BUCKET_NAME'))
    except s3_client.exceptions.BucketAlreadyOwnedByYou:
        pass
        
    run_consumer()