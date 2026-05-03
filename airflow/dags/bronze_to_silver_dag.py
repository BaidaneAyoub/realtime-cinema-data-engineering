from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2

# Config dyal Database f Docker (Airflow kiy-chouf Postgres b smiyt 'postgres')
DB_CONFIG = {
    'dbname': 'cineworld_db',
    'user': 'admin',
    'password': 'adminpassword',
    'host': 'postgres', 
    'port': '5432'
}

def scoop_and_transform():
    print("🔄 Kan-connectaw l-Postgres...")
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    
    # 1. N-choufou chhal kayn f Bronze
    cursor.execute("SELECT COUNT(*) FROM bronze.bronze_transactions;")
    count = cursor.fetchone()[0]
    
    if count == 0:
        print("📭 Bronze Layer khawya. Makayn may-dar.")
        cursor.close()
        conn.close()
        return

    # L-Mghorfa ghat-hez 50,000 f dda9a (Tqder t-kberha mn be3d)
    batch_size = 50000 
    print(f"📦 Lqina {count} rows f Bronze. Kan-diro l-Extraction dyal Batch d {batch_size}...")

    # 2. THE MEGA SQL (Atomic Scoop & ELT)
    mega_sql = f"""
    WITH batch AS (
        -- A. Kan-3zlou 50k rows
        SELECT id, raw_payload 
        FROM bronze.bronze_transactions 
        ORDER BY id ASC LIMIT {batch_size}
    ),
    deleted_batch AS (
        -- B. Kan-ms7ouhoum mn l-Bronze w kan-kheliwhoum f l-Mémoire (RETURNING)
        DELETE FROM bronze.bronze_transactions
        WHERE id IN (SELECT id FROM batch)
        RETURNING raw_payload
    ),
    ins_customers AS (
        -- C. N-jbdo Customers
        INSERT INTO silver.Customers (customer_id, first_name, last_name, email)
        SELECT DISTINCT
            raw_payload->'customer'->>'id',
            raw_payload->'customer'->>'first',
            raw_payload->'customer'->>'last',
            raw_payload->'customer'->>'email'
        FROM deleted_batch
        ON CONFLICT (customer_id) DO NOTHING
    ),
    ins_cinemas AS (
        -- D. N-jbdo Cinemas
        INSERT INTO silver.Cinemas (cinema_id, name, city)
        SELECT DISTINCT
            raw_payload->'cinema_details'->>'cinema_id',
            raw_payload->'cinema_details'->>'cinema_name',
            raw_payload->'cinema_details'->>'city'
        FROM deleted_batch
        ON CONFLICT (cinema_id) DO NOTHING
    ),
    ins_movies AS (
        -- E. N-jbdo Movies
        INSERT INTO silver.Movies (movie_id, title, format)
        SELECT DISTINCT
            raw_payload->'movie_details'->>'movie_id',
            raw_payload->'movie_details'->>'title',
            raw_payload->'movie_details'->>'format'
        FROM deleted_batch
        ON CONFLICT (movie_id) DO NOTHING
    ),
    ins_screens AS (
        -- F. N-jbdo Screens
        INSERT INTO silver.Screens (screen_id, cinema_id, name)
        SELECT DISTINCT
            raw_payload->'cinema_details'->>'screen_id',
            raw_payload->'cinema_details'->>'cinema_id',
            'Screen ' || (raw_payload->'cinema_details'->>'screen_id')
        FROM deleted_batch
        ON CONFLICT (screen_id) DO NOTHING
    ),
    ins_showtimes AS (
        -- G. N-jbdo Showtimes
        INSERT INTO silver.Showtimes (showtime_id, movie_id, screen_id, start_time)
        SELECT DISTINCT
            raw_payload->'movie_details'->>'showtime_id',
            raw_payload->'movie_details'->>'movie_id',
            raw_payload->'cinema_details'->>'screen_id',
            (raw_payload->>'timestamp')::TIMESTAMP
        FROM deleted_batch
        ON CONFLICT (showtime_id) DO NOTHING
    ),
    ins_transactions AS (
        -- H. N-jbdo Transactions
        INSERT INTO silver.Transactions (transaction_id, timestamp, customer_id, total_price)
        SELECT DISTINCT
            raw_payload->>'transaction_id',
            (raw_payload->>'timestamp')::TIMESTAMP,
            raw_payload->'customer'->>'id',
            (raw_payload->>'total_price')::DECIMAL
        FROM deleted_batch
        ON CONFLICT (transaction_id) DO NOTHING
    ),
    tickets_flattened AS (
        -- I. Had l-blassa k-t-fre9 l-Array dyal tickets bach i-weli rows
        SELECT
            raw_payload->>'transaction_id' AS transaction_id,
            raw_payload->'movie_details'->>'showtime_id' AS showtime_id,
            jsonb_array_elements(raw_payload->'tickets') AS ticket
        FROM deleted_batch
    ),
    ins_categories AS (
        -- J. N-jbdo Categories
        INSERT INTO silver.Ticket_Categories (category_id, name)
        SELECT DISTINCT
            ticket->>'category_id',
            ticket->>'category_name'
        FROM tickets_flattened
        ON CONFLICT (category_id) DO NOTHING
    ),
    ins_showtime_prices AS (
        -- K. N-jbdo Prices
        INSERT INTO silver.Showtime_Prices (showtime_id, category_id, price)
        SELECT DISTINCT
            showtime_id,
            ticket->>'category_id',
            (ticket->>'price')::DECIMAL
        FROM tickets_flattened
        ON CONFLICT (showtime_id, category_id) DO NOTHING
    )
    -- L. N-jbdo w N-ktbo L-Tickets f l-kher!
    INSERT INTO silver.Tickets (ticket_id, transaction_id, showtime_id, category_id, seat_number)
    SELECT
        ticket->>'ticket_id',
        transaction_id,
        showtime_id,
        ticket->>'category_id',
        ticket->>'seat_number'
    FROM tickets_flattened
    ON CONFLICT (ticket_id) DO NOTHING;
    """

    cursor.execute(mega_sql)
    conn.commit()
    
    cursor.close()
    conn.close()
    print("✅ ELT Daz b-naja7! L-Mghorfa t-ms7at mn Bronze w dkhlat l-Silver m-ferga3!")

# 3. Airflow DAG Configuration
default_args = {
    'owner': 'mickey',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 24),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'bronze_to_silver_elt',
    default_args=default_args,
    description='Kiy-jbed mn Bronze, kiy-fereq JSON, w kiy-lo7 f Silver',
    schedule_interval='*/2 * * * *', # Kiy-khdem bohdo kol 2 d9aye9!
    catchup=False,
    tags=['cineworld'],
) as dag:

    run_elt_task = PythonOperator(
        task_id='scoop_and_transform_task',
        python_callable=scoop_and_transform,
    )