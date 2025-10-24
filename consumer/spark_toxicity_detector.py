import os, json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from transformers import pipeline
from pathlib import Path
from kafka import KafkaConsumer
import threading

# Simple approach: Use Kafka consumer directly with Spark batch processing
def setup_spark():
    os.environ["HADOOP_HOME"] = "C:/hadoop"
    os.environ["hadoop.home.dir"] = "C:/hadoop"
    
    return SparkSession.builder \
        .appName("ToxicChatFilter") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

# Create directories
Path("logs/safe").mkdir(parents=True, exist_ok=True)
Path("logs/toxic").mkdir(parents=True, exist_ok=True)

classifier = pipeline("text-classification", model="unitary/toxic-bert", device=-1)

def process_message(message, batch_id):
    try:
        data = json.loads(message.value.decode('utf-8'))
        user = data.get('user', 'unknown')
        text = data.get('text', '')
        
        result = classifier(text[:512])[0]
        is_toxic = result['label'] == 'toxic' and result['score'] > 0.7
        filename = f"{'toxic' if is_toxic else 'safe'}_{batch_id}_{user}.json"
        folder = "logs/toxic" if is_toxic else "logs/safe"
        
        with open(os.path.join(folder, filename), 'w') as f:
            json.dump({"user": user, "text": text, "score": result['score']}, f)
        
        print(f"{'!!!:( TOXIC' if is_toxic else ':) Safe'}: {text}")
        
    except Exception as e:
        print(f"Error processing message: {e}")

def main():
    print("Starting Kafka consumer...")
    
    consumer = KafkaConsumer(
        'chat-messages',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='latest',
        value_deserializer=lambda x: x
    )
    
    batch_id = 0
    print(":) Consumer started! Waiting for messages...")
    
    try:
        for message in consumer:
            batch_id += 1
            process_message(message, batch_id)
            
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()