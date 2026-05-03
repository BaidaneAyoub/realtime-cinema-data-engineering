from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
import json
import random
import time
import uuid
import sys
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

# ==========================================
# 1. KAFKA ADMIN (Topic Creation)
# ==========================================
def create_topic_if_not_exists(broker, topic_name):
    admin_client = AdminClient({'bootstrap.servers': broker})
    existing_topics = admin_client.list_topics().topics
    
    if topic_name not in existing_topics:
        print(f"Topic '{topic_name}' does not exist. Creating it now...")
        topic_config = {
            'retention.ms': '300000', # Kafka will delete data older than 5 minutes
            'cleanup.policy': 'delete'
        }
        new_topic = NewTopic(
            topic_name, 
            num_partitions=3, # 3 partitions for faster throughput
            replication_factor=1,
            config=topic_config
        )
        admin_client.create_topics([new_topic])
        time.sleep(2)
        print("Topic successfully created and ready!")
    else:
        print(f"Topic '{topic_name}' already exists.")

# ==========================================
# 2. DATA GENERATION LOGIC
# ==========================================
def generate_new_customers(num_customers=1000):
    new_customers = []
    domains = ["gmail.com", "hotmail.com", "yahoo.com", "outlook.com"]
    for _ in range(num_customers):
        first_name = fake.first_name()
        last_name = fake.last_name()
        clean_first = first_name.lower().replace(" ", "").replace("'", "")
        clean_last = last_name.lower().replace(" ", "").replace("'", "")
        
        new_customers.append({
            "id": f"CUST_{uuid.uuid4().hex[:6].upper()}",
            "first": first_name,
            "last": last_name,
            "email": f"{clean_first}.{clean_last}@{random.choice(domains)}"
        })
    return new_customers

def create_static_lookups(num_movies=50, num_cinemas=15):
    movies = []
    formats = ["IMAX 3D", "Standard 2D", "4DX", "Dolby Cinema"]
    for _ in range(num_movies):
        movies.append({
            "id": f"MOV_{uuid.uuid4().hex[:4].upper()}",
            "title": fake.catch_phrase().title(), 
            "format": random.choice(formats)
        })
        
    cinemas = []
    brands = ["Megarama", "CineAtlas", "Pathé", "Vox Cinemas", "IMAX Morocco"]
    moroccan_cities = ["Casablanca", "Rabat", "Marrakech", "Tangier", "Tetouan", "Agadir", "Fez", "Oujda", "Kenitra"]
    for i in range(num_cinemas):
        city = random.choice(moroccan_cities)
        num_screens = random.randint(2, 7)
        screens = [f"SCR_{uuid.uuid4().hex[:4].upper()}" for _ in range(num_screens)]
        cinemas.append({
            "id": f"CIN_{str(i+1).zfill(3)}",
            "name": random.choice(brands),
            "city": city,
            "screens": screens
        })

    categories = [
        {"id": "CAT_VIP", "name": "VIP", "price": 120.00},
        {"id": "CAT_STD", "name": "Standard", "price": 60.00},
        {"id": "CAT_STU", "name": "Student", "price": 40.00},
        {"id": "CAT_4DX", "name": "4DX Motion", "price": 150.00}
    ]
    return movies, cinemas, categories

def generate_transaction_event(customers_pool, movies_pool, cinemas_pool, categories_pool):
    customer = random.choice(customers_pool)
    cinema = random.choice(cinemas_pool)
    movie = random.choice(movies_pool)
    screen = random.choice(cinema["screens"])
    
    num_tickets = random.randint(1, 6)
    tickets = []
    total_price = 0.0

    for _ in range(num_tickets):
        category = random.choice(categories_pool)
        total_price += category["price"]
        tickets.append({
            "ticket_id": f"TKT_{uuid.uuid4().hex[:8].upper()}",
            "category_id": category["id"],
            "category_name": category["name"],
            "seat_number": f"{random.choice('ABCDEFGH')}{random.randint(1, 30)}",
            "price": category["price"]
        })

    event_time = datetime.utcnow()
    return {
        "event_type": "ticket_transaction",
        "transaction_id": f"TXN_{uuid.uuid4().hex[:10].upper()}",
        "timestamp": event_time.isoformat() + "Z",
        "total_price": round(total_price, 2),
        "customer": customer,
        "cinema_details": {
            "cinema_id": cinema["id"],
            "cinema_name": cinema["name"],
            "city": cinema["city"],
            "screen_id": screen,
        },
        "movie_details": {
            "movie_id": movie["id"],
            "title": movie["title"],
            "format": movie["format"],
            "showtime_id": f"SHOW_{random.randint(100, 999)}",
        },
        "tickets": tickets
    }

# ==========================================
# 3. KAFKA PRODUCER (Streaming & Throttling)
# ==========================================
def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")

def run_kafka_producer():
    broker_url = 'localhost:9092'
    topic_name = 'ticket_events_topic'
    
    # 1. Check/Create Topic
    create_topic_if_not_exists(broker_url, topic_name)
    
    # 2. Producer Configuration for High Performance
    conf = {
        'bootstrap.servers': broker_url, 
        'client.id': 'cinema-producer',
        'queue.buffering.max.messages': 200000, 
        'linger.ms': 10, 
        'compression.type': 'snappy' # Faster network transmission
    }
    producer = Producer(conf)

    print("\nPreparing Lookups (Cinemas, Movies, Users)...")
    movies_pool, cinemas_pool, categories_pool = create_static_lookups()
    customers_pool = generate_new_customers(1000)
    
    total_produced = 0
    batch_size = 10000 # 10k messages per second
    LIMIT = 1000000    # The hard stop limit (1 Million)

    print(f"Producer ready! Sending {batch_size} msgs/sec to '{topic_name}'.")
    print(f"Will automatically stop when reaching {LIMIT} rows.\n")
    time.sleep(2)

    try:
        while True:
            start_time = time.time()
            
            # Master switch (Exit when hitting the 1 Million limit)
            if total_produced >= LIMIT:
                print(f"\nReached {LIMIT} transactions! Stopping the Producer...")
                break
            
            for i in range(batch_size):
                # Organic Growth: Add 1000 new users every 50,000 rows
                if total_produced > 0 and total_produced % 50000 == 0:
                    print(f"\n[Growth] Reached {total_produced}. Adding 1000 new users...")
                    customers_pool.extend(generate_new_customers(1000))
                    print(f"The Pool now contains: {len(customers_pool)} users.")

                event = generate_transaction_event(customers_pool, movies_pool, cinemas_pool, categories_pool)
                json_bytes = json.dumps(event, ensure_ascii=False).encode('utf-8')
                
                try:
                    producer.produce(topic_name, value=json_bytes, callback=delivery_report)
                except BufferError:
                    producer.poll(0.1) 
                    producer.produce(topic_name, value=json_bytes, callback=delivery_report)
                
                total_produced += 1
                
                # Failsafe brake inside the batch loop to prevent exceeding 1M
                if total_produced >= LIMIT:
                    break
                
                if i % 1000 == 0:
                    producer.poll(0)

            producer.poll(0) 

            # Throttling: If it finishes too fast, sleep to maintain 10k/sec
            elapsed_time = time.time() - start_time
            if elapsed_time < 1.0:
                time.sleep(1.0 - elapsed_time)
                
            print(f"Events sent. Total: {total_produced} / {LIMIT}")

    except KeyboardInterrupt:
        print("\n\nManually stopped the script!")
    
    finally:
        print("Waiting for Kafka to send remaining messages in the Buffer (Flush)...")
        producer.flush() 
        print(f"All done! Final total sent: {total_produced} transactions.")
        sys.exit(0)

if __name__ == "__main__":
    run_kafka_producer()