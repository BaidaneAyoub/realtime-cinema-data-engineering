\c cineworld_db;

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.bronze_transactions (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50) UNIQUE,
    raw_payload JSONB,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_bronze_transaction_id ON bronze.bronze_transactions(transaction_id);

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.Customers (
    customer_id VARCHAR PRIMARY KEY,
    first_name VARCHAR,
    last_name VARCHAR,
    email VARCHAR
);

CREATE TABLE IF NOT EXISTS silver.Cinemas (
    cinema_id VARCHAR PRIMARY KEY,
    name VARCHAR,
    city VARCHAR
);

CREATE TABLE IF NOT EXISTS silver.Movies (
    movie_id VARCHAR PRIMARY KEY,
    title VARCHAR,
    format VARCHAR
);

CREATE TABLE IF NOT EXISTS silver.Ticket_Categories (
    category_id VARCHAR PRIMARY KEY,
    name VARCHAR
);

CREATE TABLE IF NOT EXISTS silver.Screens (
    screen_id VARCHAR PRIMARY KEY,
    cinema_id VARCHAR REFERENCES silver.Cinemas(cinema_id),
    name VARCHAR
);

CREATE TABLE IF NOT EXISTS silver.Showtimes (
    showtime_id VARCHAR PRIMARY KEY,
    movie_id VARCHAR REFERENCES silver.Movies(movie_id),
    screen_id VARCHAR REFERENCES silver.Screens(screen_id),
    start_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.Showtime_Prices (
    showtime_id VARCHAR REFERENCES silver.Showtimes(showtime_id),
    category_id VARCHAR REFERENCES silver.Ticket_Categories(category_id),
    price DECIMAL(10, 2),
    PRIMARY KEY (showtime_id, category_id) 
);

CREATE TABLE IF NOT EXISTS silver.Transactions (
    transaction_id VARCHAR PRIMARY KEY,
    timestamp TIMESTAMP,
    customer_id VARCHAR REFERENCES silver.Customers(customer_id),
    total_price DECIMAL(10, 2)
);

CREATE TABLE IF NOT EXISTS silver.Tickets (
    ticket_id VARCHAR PRIMARY KEY,
    transaction_id VARCHAR REFERENCES silver.Transactions(transaction_id),
    showtime_id VARCHAR REFERENCES silver.Showtimes(showtime_id),
    category_id VARCHAR REFERENCES silver.Ticket_Categories(category_id),
    seat_number VARCHAR
);

CREATE MATERIALIZED VIEW IF NOT EXISTS gold_business_intelligence AS
WITH daily_stats AS (
    SELECT 
        c.name AS cinema_name,
        c.city AS cinema_city,
        m.title AS movie_title,
        m.format AS movie_format,
        DATE(t.timestamp) AS sales_date,
        COUNT(tk.ticket_id) AS tickets_sold,
        SUM(tr.price) AS revenue,
        SUM(SUM(tr.price)) OVER(PARTITION BY c.name, DATE(t.timestamp)) AS total_cinema_daily_revenue
    FROM 
        Tickets tk
    JOIN Transactions t ON tk.transaction_id = t.transaction_id
    JOIN Showtimes s ON tk.showtime_id = s.showtime_id
    JOIN Cinemas c ON s.screen_id IN (SELECT screen_id FROM Screens WHERE cinema_id = c.cinema_id)
    JOIN Movies m ON s.movie_id = m.movie_id
    JOIN Showtime_Prices tr ON s.showtime_id = tr.showtime_id AND tk.category_id = tr.category_id
    GROUP BY 1, 2, 3, 4, 5
)
SELECT 
    *,
    ROUND((revenue / total_cinema_daily_revenue) * 100, 2) AS movie_market_share_pct,
    RANK() OVER(PARTITION BY cinema_name, sales_date ORDER BY revenue DESC) AS movie_rank
FROM daily_stats;