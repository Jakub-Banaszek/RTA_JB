# Crypto Real-Time Price Aggregator (Kafka + Docker)

This project is a real-time data pipeline that streams Bitcoin (BTC) prices from multiple exchanges, processes them through a Kafka broker, and calculates a live global average and price spread (arbitrage).

## 🏗️ Architecture

- **Producers**: Python scripts connecting to Kraken (WebSocket) and Binance (WebSocket) to fetch live BTC prices.
- **Kafka**: The central nervous system that handles the data streams.
- **Aggregator**: A consumer service that listens to raw prices, normalizes data types, and calculates the running average.
- **Docker Compose**: Orchestrates all services (Kafka, Zookeeper, and 3 Python microservices).

## 🚀 How to Run

### Prerequisites
- [Docker Desktop](https://docs.docker.com/desktop/)

### Start the pipeline
```docker compose up -d --build```

### Monitor the Data

To see the live price aggregation and spread calculation:

```docker compose logs -f aggregator```

To see all raw logs (Kraken, Binance, and Kafka logs combined):

```docker compose logs -f```


### 🛠️ Data Flow

- Kraken Producer -> Topic: raw-prices (Currency: USD)

- Binance Producer -> Topic: raw-prices (Currency: USDT)

- Aggregator -> Consumes raw-prices -> Normalizes strings to floats -> Calculates Average -> Sends to processed-prices.


### 📊 Useful Commands

#### Check service status:

```docker compose ps```

#### Restart a specific service (e.g., Kraken):

```docker compose up -d --build producer-kraken```

#### To stop the containers and keep the data:

```docker compose stop```

#### To remove everything (including the Kafka volumes):

```docker compose down -v```