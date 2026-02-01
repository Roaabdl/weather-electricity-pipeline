# Weather Impact on Electricity Consumption - Data Pipeline

## Project Overview

This project implements an end-to-end Big Data pipeline that analyzes the impact of weather conditions on electricity consumption across European countries. The pipeline follows a modern Data Lake architecture (Bronze/Silver/Gold) with automated orchestration.

## Architecture

```
┌─────────────────┐
│  Data Sources   │
├─────────────────┤
│ Open-Meteo API  │  ← Weather Data
│ ENTSO-E API     │  ← Electricity Data
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Bronze Layer   │  ← Raw Data (JSON)
│  (Raw Storage)  │
└────────┬────────┘
         │
         ▼ Spark Transformations
┌─────────────────┐
│  Silver Layer   │  ← Cleaned Data (Parquet)
│  (Formatted)    │
└────────┬────────┘
         │
         ▼ Spark Join & Analysis
┌─────────────────┐
│   Gold Layer    │  ← Analytical Data (Parquet)
│  (Combined)     │
└────────┬────────┘
         │
         ▼ Indexing
┌─────────────────┐
│ Elasticsearch   │  ← Search & Analytics
│     Kibana      │  ← Visualization
└─────────────────┘
         ▲
         │
    Airflow DAG (Orchestration)
```

## Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Orchestration | Apache Airflow 2.7.3 | Workflow automation |
| Processing | Apache Spark 3.4.1 | Data transformations |
| Storage | Parquet + Local FS | Data lake layers |
| Search & Analytics | Elasticsearch 8.11.0 | Data indexing |
| Visualization | Kibana 8.11.0 | Dashboards |
| Containerization | Docker Compose | Environment management |

## Quick Start

### Prerequisites

- Docker Desktop installed
- 8GB RAM minimum
- 20GB free disk space
- ENTSO-E API token (free from https://transparency.entsoe.eu/)

### Installation

1. **Extract the project**
```bash
unzip weather-electricity-pipeline.zip
cd weather-electricity-pipeline
```

2. **Configure API Key**

Edit the `.env` file and add your ENTSO-E API token:
```bash
ENTSOE_API_KEY=your_token_here
```

3. **Build and Start Services**
```bash
# Build custom Airflow image with Docker CLI
docker-compose build

# Start all services
docker-compose up -d

# Wait ~2 minutes for all services to be healthy
```

4. **Verify Services**
```bash
docker-compose ps
```

All services should show "healthy" or "Up" status:
- ✅ Airflow (webserver, scheduler)
- ✅ Spark (master, worker)
- ✅ Elasticsearch
- ✅ Kibana
- ✅ PostgreSQL

### Running the Pipeline

#### Option 1: Single Country (France)

1. Open Airflow UI: http://localhost:8080
   - Username: `admin`
   - Password: `admin`

2. Find the DAG: `weather_electricity_pipeline`

3. Toggle it **ON** (switch on the left)

4. Click **Trigger DAG** (▶ play button)

5. Monitor execution (~5-10 minutes):
   - ✅ `ingest_weather_data`
   - ✅ `ingest_electricity_data`
   - ✅ `format_weather_data`
   - ✅ `format_electricity_data`
   - ✅ `combine_weather_electricity`
   - ✅ `index_to_elasticsearch`

#### Option 2: Multi-Country (France, Germany, Spain)

1. Open Airflow UI: http://localhost:8080

2. Find the DAG: `weather_electricity_multi_country`

3. Toggle it **ON**

4. Click **Trigger DAG**

5. Monitor execution (~15-20 minutes for 3 countries)

### Viewing Results

#### Kibana Dashboard

1. Open Kibana: http://localhost:5601

2. **Create Index Pattern** (first time only):
   - Go to: Stack Management → Index Patterns
   - Click: Create index pattern
   - Index pattern name: `weather-electricity-analysis`
   - Time field: `timestamp`
   - Click: Create index pattern

3. **Explore Data**:
   - Go to: Analytics → Discover
   - Select: `weather-electricity-analysis`
   - View: All indexed documents with weather + electricity data

4. **View Dashboard**:
   - Go to: Analytics → Dashboard
   - The pre-configured dashboard shows:
     - Temperature vs Load correlation over time
     - Hourly consumption patterns
     - Peak vs Off-peak analysis
     - Weekend vs Weekday comparison
     - Country comparisons (multi-country mode)

## Data Pipeline Details

### Data Sources

1. **Weather Data** (Open-Meteo API - No auth required)
   - Temperature, Humidity, Wind Speed
   - Precipitation, Cloud Cover
   - Hourly granularity, 30 days historical

2. **Electricity Data** (ENTSO-E API - Free token required)
   - Actual electricity load (consumption)
   - Country-level aggregation
   - Hourly granularity, 30 days historical

### Pipeline Stages

#### 1. Bronze Layer (Raw Ingestion)
- **Location**: `datalake/bronze/`
- **Format**: JSON
- **Scripts**: `scripts/ingest_weather.py`, `scripts/ingest_electricity.py`

#### 2. Silver Layer (Data Formatting)
- **Location**: `datalake/silver/`
- **Format**: Parquet
- **Jobs**: `spark_jobs/format_weather_multi.py`, `spark_jobs/format_electricity_multi.py`
- **Transformations**:
  - Timestamp normalization
  - Unit conversions
  - Column renaming
  - Data type casting

#### 3. Gold Layer (Data Combination & Analysis)
- **Location**: `datalake/gold/`
- **Format**: Parquet
- **Job**: `spark_jobs/combine_data_multi.py`
- **Transformations**:
  - Inner join on timestamp
  - Feature engineering (hour_of_day, day_of_week, temperature_category)
  - Derived metrics (is_peak_hour, is_weekend)

#### 4. Elasticsearch Indexing
- **Script**: `scripts/index_to_elasticsearch.py`
- **Index**: `weather-electricity-analysis`
- **Features**: Time-series optimized, all weather + electricity fields

## Key Findings

Based on the analysis pipeline results:

- **Strong Negative Correlation (-0.63)**: Temperature ↔ Electricity Load
  - Cold weather (< 5°C) → 20% higher consumption (heating)
  - Moderate weather → Lower baseline consumption

- **Time Patterns**:
  - Peak hours (8am-8pm): +10% higher load
  - Weekdays vs Weekends: +9% higher on weekdays
  - Hourly peaks: 11am-12pm and 6pm (business + residential)

- **Weather Factors Impact**:
  - Temperature: Primary driver
  - Humidity: Weak positive correlation (+0.38)
  - Wind/Precipitation: Minimal impact

## Scaling to More Countries

To add more countries, edit `config/countries_config.py`:

```python
{
    'name': 'Italy',
    'code': 'IT',
    'city': 'Rome',
    'latitude': 41.9028,
    'longitude': 12.4964,
    'timezone': 'Europe/Rome',
    'entsoe_domain': '10YIT-GRTN-----B',
    'enabled': True  # Set to True to enable
}
```

Then run the `weather_electricity_multi_country` DAG.

## Project Structure

```
weather-electricity-pipeline/
├── docker-compose.yml           # Services definition
├── Dockerfile.airflow           # Custom Airflow with Docker CLI
├── .env                         # Environment variables & API keys
├── README.md                    # This file
│
├── dags/                        # Airflow DAGs
│   ├── weather_electricity_pipeline.py      # Single country
│   └── multi_country_simple.py              # Multi-country
│
├── scripts/                     # Python ingestion scripts
│   ├── ingest_weather.py
│   ├── ingest_electricity.py
│   └── index_to_elasticsearch.py
│
├── spark_jobs/                  # PySpark transformation jobs
│   ├── format_weather_multi.py
│   ├── format_electricity_multi.py
│   └── combine_data_multi.py
│
├── config/                      # Configuration files
│   └── countries_config.py      # Multi-country settings
│
├── datalake/                    # Data lake storage
│   ├── bronze/                  # Raw data (JSON)
│   ├── silver/                  # Formatted data (Parquet)
│   └── gold/                    # Analytical data (Parquet)
│
├── logs/                        # Airflow logs
└── plugins/                     # Airflow plugins (if any)
```

## Troubleshooting

### Services Not Starting

```bash
# Check service status
docker-compose ps

# View logs for specific service
docker-compose logs airflow-webserver
docker-compose logs spark-master

# Restart all services
docker-compose restart
```

### Airflow UI Not Accessible

```bash
# Wait for health check
docker-compose exec airflow-webserver airflow db check

# If needed, reinitialize
docker-compose down
docker-compose up -d
```

### DAG Failures

1. Check task logs in Airflow UI (click on failed task → Logs)
2. Common issues:
   - Missing ENTSO-E API key in `.env`
   - Insufficient disk space
   - Docker socket not mounted (for Spark jobs)

### Elasticsearch/Kibana Issues

```bash
# Check Elasticsearch health
curl http://localhost:9200/_cluster/health

# Restart if needed
docker-compose restart elasticsearch kibana
```

## Maintenance

### Daily Automated Runs

The DAGs are configured to run daily (`@daily` schedule). To modify:

1. Edit the DAG file
2. Change `schedule='@daily'` to desired schedule:
   - `@hourly`: Every hour
   - `@weekly`: Every week
   - `0 0 * * *`: Cron syntax (midnight daily)

### Data Retention

The pipeline appends data by default. To clean up old data:

```bash
# Remove old Bronze data (keep last 7 days)
find datalake/bronze -type f -mtime +7 -delete

# Or clear all data and re-run
rm -rf datalake/bronze/* datalake/silver/* datalake/gold/*
```

## Performance Optimization

### For Production Deployment:

1. **Increase Spark Resources**:
   ```yaml
   # In docker-compose.yml
   SPARK_WORKER_MEMORY=4G
   SPARK_WORKER_CORES=4
   ```

2. **Add More Spark Workers**:
   ```bash
   docker-compose up -d --scale spark-worker=3
   ```

3. **Use External Storage** (S3, HDFS instead of local filesystem)

4. **Enable Airflow Executors** (CeleryExecutor for parallel task execution)

## License

This project is provided as-is for educational and analytical purposes.

## Support

For issues or questions:
1. Check the troubleshooting section above
2. Review Airflow task logs
3. Check Docker container logs
4. Verify API keys and configurations

---

**Built with**: Apache Airflow, Apache Spark, Elasticsearch, Kibana, Docker