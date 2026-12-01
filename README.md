# Kafka CSV Data Pipeline using Python and Pandas

## Project Overview

This project demonstrates a batch data processing pipeline using **Apache Kafka, Python, and Pandas**.

The pipeline reads order and customer data from CSV files, publishes the records to separate Kafka topics using two independent producers, and processes the events using a Kafka consumer.

The consumer combines the order and customer information using Pandas and stores the final output in a new CSV file.

## Architecture

```text
                  orders.csv
                      |
                      v
              Order Producer
                      |
                      v
                orders-topic
                      |
                      |
                      v
                Kafka Consumer
                      ^
                      |
                      |
              customers-topic
                      ^
                      |
                      |
            Customer Producer
                      ^
                      |
                      |
                customers.csv


                Kafka Consumer
                      |
                      v
              Pandas Data Processing
                      |
                      v
                Data Joining
                      |
                      v
             combined_orders.csv
```

## Technologies Used

- Python
- Apache Kafka
- Pandas
- kafka-python
- JSON
- CSV
- Docker
- AWS EC2
- Visual Studio Code

## Project Structure

```text
kafka-learning/
│
├── producer/
│   ├── order_producer.py
│   └── customer_producer.py
│
├── consumer/
│   └── consumer.py
│
├── Raw_csv/
│   ├── orders.csv
│   └── customers.csv
│
├── Sink_data/
│   └── combined_orders.csv
│
├── .venv/
├── .gitignore
└── README.md
```

## Dataset Information

### 1. Orders Dataset

File: `Raw_csv/orders.csv`

Contains order-related information.

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Customer identifier |
| order_date | Date of order |
| product | Product name |
| quantity | Product quantity |
| unit_price | Price per unit |
| order_status | Current order status |

### 2. Customers Dataset

File: `Raw_csv/customers.csv`

Contains customer-related information.

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| customer_name | Customer name |
| email | Customer email |
| city | Customer city |
| state | Customer state |

The `customer_id` column is used as the common key to combine both datasets.

## Kafka Topics

The project uses two Kafka topics:

| Topic | Description |
|---|---|
| orders-topic | Stores order events |
| customers-topic | Stores customer events |

Each producer publishes individual records as JSON events.

The producers also publish a `batch_complete` event after sending all records. The consumer uses these events to identify when both datasets have been received.

## Data Processing Workflow

1. Read the order CSV file using Pandas.
2. Read the customer CSV file using Pandas.
3. Convert each DataFrame row into a dictionary.
4. Serialize the records into JSON events.
5. Publish order events to `orders-topic`.
6. Publish customer events to `customers-topic`.
7. Consume events from both Kafka topics.
8. Store the received records in Python lists.
9. Convert the received records into Pandas DataFrames.
10. Remove duplicate order and customer records.
11. Join the datasets using `customer_id`.
12. Save the combined data into a new CSV file.

## Installation and Setup

### Step 1: Clone the Repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
```

Navigate to the project directory:

```bash
cd kafka-learning
```

### Step 2: Create a Virtual Environment

```bash
python3 -m venv .venv
```

Activate the virtual environment:

```bash
source .venv/bin/activate
```

### Step 3: Install Dependencies

```bash
pip install pandas kafka-python
```

## Kafka Configuration

The project uses a Kafka broker running through Docker on AWS EC2.

Kafka bootstrap server:

```text
localhost:9092
```

Create the orders topic:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic orders-topic \
  --partitions 1 \
  --replication-factor 1
```

Create the customers topic:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic customers-topic \
  --partitions 1 \
  --replication-factor 1
```

## Running the Pipeline

### Step 1: Start the Consumer

Open the first terminal:

```bash
cd ~/kafka-learning
source .venv/bin/activate

python consumer/consumer.py
```

The consumer will start listening to both Kafka topics.

### Step 2: Run the Order Producer

Open the second terminal:

```bash
cd ~/kafka-learning
source .venv/bin/activate

python producer/order_producer.py
```

The order producer reads the orders CSV and publishes order events to Kafka.

### Step 3: Run the Customer Producer

Open the third terminal:

```bash
cd ~/kafka-learning
source .venv/bin/activate

python producer/customer_producer.py
```

The customer producer reads the customers CSV and publishes customer events to Kafka.

### Step 4: Check the Output

After both producers complete their batches, the consumer processes the data and generates:

```text
Sink_data/combined_orders.csv
```

## Output

The final CSV contains order information enriched with customer details.

Example:

| order_id | customer_id | product | quantity | customer_name | city |
|---|---|---|---|---|---|
| O1001 | C001 | Laptop | 1 | Rahul Sharma | Pune |
| O1002 | C002 | Wireless Mouse | 2 | Priya Patil | Nashik |

The output is generated using a Pandas merge operation:

```python
combined_df = pd.merge(
    orders_df,
    customers_df,
    on="customer_id",
    how="left",
    validate="many_to_one"
)
```

## Key Features

- Separate Kafka producers for orders and customers.
- Independent Kafka topics for different datasets.
- Event-based data communication.
- JSON serialization and deserialization.
- Pandas-based CSV processing.
- Customer and order data integration.
- Duplicate record handling.
- Batch completion event handling.
- Automated output CSV generation.

## Future Enhancements

- Implement continuous streaming data processing.
- Add error handling and retry mechanisms.
- Store processed data in MySQL or ClickHouse.
- Implement Kafka message monitoring.
- Add data validation and quality checks.
- Integrate the pipeline with Apache Airflow.
- Implement a scalable multi-partition Kafka architecture.

## Author

**Sameer Pawar**

Data Engineering | Python | SQL | Apache Kafka | Pandas

GitHub: [Sameer213-R](https://github.com/Sameer213-R)

---

## License

This project is created for learning and demonstration purposes.
