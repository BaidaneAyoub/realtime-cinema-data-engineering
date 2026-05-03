from confluent_kafka import Consumer, KafkaError
import psycopg2
from psycopg2.extras import execute_values
import json

# ==========================================
# 1. PostgreSQL Configuration
# ==========================================
DB_CONFIG = {
    'dbname': 'cineworld_db',
    'user': 'admin',
    'password': 'adminpassword',
    'host': 'localhost',
    'port': '5432'
}

# ==========================================
# 2. Kafka Consumer Configuration
# ==========================================
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'bronze_ingestion_group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    
    # --- CONSUMER TIMEOUT FIXES ---
    # 1. Session timeout: How long Kafka waits for a heartbeat (set to 45s)
    'session.timeout.ms': 45000,
    
    # 2. Heartbeat interval: How often the consumer sends "I'm alive" signals (1/3 of session timeout)
    'heartbeat.interval.ms': 15000,
    
    # 3. Max poll interval: Max time between database inserts and the next Kafka poll
    # Set to 5 minutes to safely handle inserting up to 100k records per batch without crashing
    'max.poll.interval.ms': 300000 
}

def run_bronze_consumer():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(['ticket_events_topic'])
    
    # Connect to PostgreSQL
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    
    batch_size = 10000
    batch_data = []
    total_inserted = 0

    print("Consumer is running... waiting for Kafka messages to ingest into the Bronze layer (Ctrl+C to stop)")

    try:
        while True:
            msg = consumer.poll(1.0) # Wait for a message for 1 second
            
            if msg is None:
                continue
            if msg.error():
                print(f"Kafka Error: {msg.error()}")
                continue
                
            # Extract data payload
            raw_payload = msg.value().decode('utf-8')
            event_dict = json.loads(raw_payload)
            transaction_id = event_dict.get('transaction_id')
            
            # Prepare for Bulk Insert (Tuple: transaction_id, raw_payload)
            batch_data.append((transaction_id, raw_payload))
            
            # Once we hit the batch limit (10k), insert them all into Postgres at once
            if len(batch_data) >= batch_size:
                insert_query = """
                    INSERT INTO bronze.bronze_transactions (transaction_id, raw_payload)
                    VALUES %s
                    ON CONFLICT (transaction_id) DO NOTHING; -- Prevents crashing if a message is duplicated
                """
                
                # The secret to high-speed bulk inserts in Postgres: execute_values
                execute_values(cursor, insert_query, batch_data)
                conn.commit() # Commit transaction to the database
                
                # Notify Kafka that the batch was successfully processed
                consumer.commit()
                
                total_inserted += len(batch_data)
                print(f"Inserted {len(batch_data)} records into Bronze. Total: {total_inserted}")
                
                # Empty the batch list to collect the next 10k
                batch_data = []

    except KeyboardInterrupt:
        print("\nConsumer stopped manually!")
        
    finally:
        # Insert any remaining records (less than 10k) before shutting down
        if batch_data:
            insert_query = """
                INSERT INTO bronze.bronze_transactions (transaction_id, raw_payload)
                VALUES %s
                ON CONFLICT (transaction_id) DO NOTHING;
            """
            execute_values(cursor, insert_query, batch_data)
            conn.commit()
            consumer.commit()
            print(f"Inserted the remaining {len(batch_data)} records. Final Total: {total_inserted + len(batch_data)}")
            
        cursor.close()
        conn.close()
        consumer.close()

if __name__ == "__main__":
    run_bronze_consumer()