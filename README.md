# pypline-prac

Built this to learn how streaming kafka data pipelines actually work end to end.

Pulls live crypto prices from CoinGecko, throws them into Kafka, 
processes with Spark and dumps into a Delta lakehouse. 
Running the whole thing locally on Windows with Docker was genuinely horrible 
but got there in the end.

## What's in it

- Kafka — picks up the prices and queues them
- PySpark — reads from Kafka, cleans the data, runs quality checks
- Delta Lake — stores everything in bronze/silver/gold layers
- Docker — keeps Kafka and Zookeeper running locally

## Files

- `pipeline.py` — runs everything
- `transforms.py` — data quality logic
- `test_pipeline.py` — tests for the DQ checks
- `docker-compose.yml` — spins up Kafka

## To run

Start Kafka:
```
docker start pypline_prac-broker-1 pypline_prac-zookeeper-1
```

Run the pipeline:
```
python pipeline.py
```

Pulls BTC, ETH and SOL prices every 15 seconds.
Raw data goes to bronze, cleaned data to silver, averages to gold.
Warns you if anything looks off with the data.
