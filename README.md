# 🎬 CinéWorld - Real-Time Data Engineering Pipeline

## 📌 Project Overview
This project is an end-to-end Data Engineering pipeline for a fictional cinema chain called "CinéWorld". It simulates real-time ticket sales, streams the data using Apache Kafka, ingests it into a PostgreSQL Data Warehouse, and uses Apache Airflow for ELT (Extract, Load, Transform) operations utilizing a Medallion Architecture (Bronze, Silver, Gold). Finally, the data is visualized on a live Streamlit Executive Dashboard.

## 🏗️ Architecture & Technologies
*   **Data Generation:** Python (Faker)
*   **Message Broker:** Apache Kafka (KRaft mode)
*   **Data Warehouse:** PostgreSQL 
    *   *Bronze Layer:* Raw JSON payload ingestion.
    *   *Silver Layer:* Normalized 3NF tables (Customers, Movies, Showtimes, etc.).
    *   *Gold Layer:* Materialized View for business intelligence and analytics.
*   **Orchestration:** Apache Airflow
*   **Data Visualization:** Streamlit & Plotly

---

## 🚀 How to Run the Project

### Step 1: Start the Infrastructure
First, spin up the Docker containers (Kafka, Zookeeper, PostgreSQL, and Airflow).
```bash
docker-compose up -d
⏳ Important Note: Apache Airflow takes about 2 to 3 minutes to fully initialize its webserver and scheduler. Please be patient and wait before moving to the next steps.

Step 2: Set Up Python Environment
Activate your virtual environment and install the required libraries.

Bash
# On Linux/WSL
source myenv/bin/activate 

# Install dependencies
pip install -r requirements.txt
Step 3: Run the Kafka Producer (Data Generator)
Start generating fake real-time ticket sales. Open a terminal, activate your environment, and run:

Bash
python producer/main_producer.py
Expected Output: You will see JSON payloads being sent to the Kafka topic continuously.

Step 4: Run the Kafka Consumer (Data Ingestion)
Open a new terminal window, activate your environment, and start the consumer to read from Kafka and dump the raw data into the Bronze layer of PostgreSQL.

Bash
python consumer/main_consumer.py
Expected Output: You will see logs confirming that messages are being inserted into the bronze_transactions table.

Step 5: Trigger the ELT Pipeline in Airflow
Once Airflow is fully loaded, open your browser and go to: http://localhost:8080

Login: admin / Password: admin (or the credentials defined in your docker-compose).

Find the DAG named bronze_to_silver_and_gold_elt.

Turn the toggle switch ON (unpause the DAG).

You can wait for the scheduled run, or manually click the "Play" (Trigger DAG) button.
What happens here: Airflow will scoop 50,000 rows from the Bronze layer, transform/normalize them into the Silver layer, and refresh the Materialized View in the Gold layer.

Step 6: Launch the Executive Dashboard
Open another terminal, activate your environment, and run the Streamlit app to view the live analytics:

Bash
streamlit run dashboard/app.py
The dashboard will automatically open in your browser at http://localhost:8501.

Expected Output: A 2x2 grid featuring a Treemap, Bar charts, and Pie charts. The dashboard fetches data directly from the Gold layer and refreshes automatically as Airflow processes new batches!
