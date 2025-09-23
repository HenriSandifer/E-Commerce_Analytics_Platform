# src/data_generation/event_generator.py

import psycopg2
from kafka import KafkaProducer
import json
import time
import random

# --- Database & Kafka Configuration ---
DB_NAME = "ecommerce"
DB_USER = "admin"
DB_PASSWORD = "password"
DB_HOST = "localhost"
DB_PORT = "5432"

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'ecommerce_events'

def get_db_connection():
    """Establishes a connection to the PostgreSQL database."""
    return psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT
    )

def fetch_ids_from_db(conn):
    """Fetches all user and product IDs from the database."""
    with conn.cursor() as cur:
        cur.execute("SELECT user_id FROM users;")
        user_ids = [row[0] for row in cur.fetchall()]
        
        cur.execute("SELECT product_id FROM products;")
        product_ids = [row[0] for row in cur.fetchall()]
        
    return user_ids, product_ids

def create_kafka_producer():
    """Creates a Kafka producer instance."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Kafka Producer connected successfully!")
        return producer
    except Exception as e:
        print(f"❌ Failed to connect to Kafka: {e}")
        return None

def generate_event(user_ids, product_ids):
    """Generates a single, random e-commerce event."""
    user_id = random.choice(user_ids)
    product_id = random.choice(product_ids)
    
    event_type = random.choice(['page_view', 'add_to_cart', 'purchase'])
    
    event = {
        'event_id': f'evt_{int(time.time() * 1000)}_{random.randint(100,999)}',
        'event_timestamp': time.strftime('%Y-%m-%d %H:%M:%S'),
        'event_type': event_type,
        'user_id': user_id,
        'product_id': product_id
    }
    
    # Add extra fields for certain events
    if event_type == 'add_to_cart':
        event['quantity'] = random.randint(1, 5)
    elif event_type == 'purchase':
        event['quantity'] = random.randint(1, 3)
        event['price'] = round(random.uniform(5.0, 500.0), 2)
        
    return event

def main():
    """Main function to run the event generator."""
    # 1. Connect to Database and get IDs
    try:
        conn = get_db_connection()
        user_ids, product_ids = fetch_ids_from_db(conn)
        conn.close()
        print(f"Fetched {len(user_ids)} user IDs and {len(product_ids)} product IDs.")
    except Exception as e:
        print(f"❌ Failed to fetch data from DB: {e}")
        return

    # 2. Connect to Kafka
    producer = create_kafka_producer()
    if not producer:
        return

    # 3. Start generating and sending events
    print("\n🚀 Starting event generation... Press Ctrl+C to stop.")
    try:
        while True:
            event_data = generate_event(user_ids, product_ids)
            
            # Send the event to Kafka
            producer.send(KAFKA_TOPIC, value=event_data)
            print(f"Sent event: {event_data['event_type']} for user {event_data['user_id']}")
            
            # Flush to make sure it's sent immediately (for demo purposes)
            producer.flush()
            
            # Wait for a random interval before the next event
            time.sleep(random.uniform(0.2, 1.5))
            
    except KeyboardInterrupt:
        print("\n🛑 Stopping event generator.")
    finally:
        if producer:
            producer.close()
            print("🔌 Kafka producer closed.")


if __name__ == "__main__":
    main()