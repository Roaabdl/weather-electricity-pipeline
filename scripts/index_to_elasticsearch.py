import os
from elasticsearch import Elasticsearch, helpers
import pandas as pd
from datetime import datetime
import json

def index_to_elasticsearch():
    """
    Index combined weather-electricity data from Gold layer to Elasticsearch
    """
    print("=" * 70)
    print("INDEXING TO ELASTICSEARCH")
    print("=" * 70)
    
    # Elasticsearch connection
    es_host = os.getenv('ELASTICSEARCH_HOST', 'elasticsearch')
    es_port = os.getenv('ELASTICSEARCH_PORT', '9200')
    es_url = f"http://{es_host}:{es_port}"
    
    print(f"\n🔌 Connecting to Elasticsearch: {es_url}")
    
    try:
        es = Elasticsearch([es_url], verify_certs=False)
        
        # Check connection
        if not es.ping():
            raise ConnectionError("Cannot connect to Elasticsearch")
        
        print("✓ Connected to Elasticsearch")
        print(f"✓ Cluster: {es.info()['cluster_name']}")
        
    except Exception as e:
        print(f"✗ Elasticsearch connection failed: {e}")
        raise
    
    # Index name
    index_name = "weather-electricity-analysis"
    
    # Delete existing index if it exists
    if es.indices.exists(index=index_name):
        print(f"\n🗑️ Deleting existing index: {index_name}")
        es.indices.delete(index=index_name)
    
    # Create index with mapping
    print(f"\n📋 Creating index: {index_name}")
    
    index_mapping = {
        "mappings": {
            "properties": {
                "timestamp": {"type": "date"},
                "temperature_celsius": {"type": "float"},
                "humidity_percent": {"type": "float"},
                "wind_speed_kmh": {"type": "float"},
                "precipitation_mm": {"type": "float"},
                "cloud_cover_percent": {"type": "integer"},
                "actual_load_mw": {"type": "float"},
                "actual_load_gw": {"type": "float"},
                "hour_of_day": {"type": "integer"},
                "day_of_week": {"type": "integer"},
                "temperature_category": {"type": "keyword"},
                "is_peak_hour": {"type": "boolean"},
                "is_weekend": {"type": "boolean"},
                "country": {"type": "keyword"},
                "location": {"type": "keyword"}
            }
        },
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0
        }
    }
    
    es.indices.create(index=index_name, body=index_mapping)
    print(f"✓ Index created with optimized mapping")
    
    # Read Gold layer data with Pandas (no Spark needed in Airflow container)
    print("\n📖 Reading Gold layer data from all countries...")
    
    import pandas as pd
    import pyarrow.parquet as pq
    import glob
    
    gold_base_path = "/opt/airflow/datalake/gold/weather_electricity_combined"
    
    # Find all country directories
    country_dirs = glob.glob(f"{gold_base_path}/*")
    
    if not country_dirs:
        # Fallback to old single-country structure
        gold_path = gold_base_path
        pandas_df = pd.read_parquet(gold_path)
        print(f"✓ Records from single country: {len(pandas_df)}")
    else:
        # Multi-country structure
        dfs = []
        for country_dir in country_dirs:
            country_code = country_dir.split('/')[-1]
            try:
                df = pd.read_parquet(country_dir)
                print(f"✓ Records from {country_code}: {len(df)}")
                dfs.append(df)
            except Exception as e:
                print(f"⚠️ Could not read data from {country_code}: {e}")
        
        if not dfs:
            raise ValueError("No data found in Gold layer")
        
        # Combine all countries
        pandas_df = pd.concat(dfs, ignore_index=True)
        print(f"✓ Total combined records: {len(pandas_df)}")
    
    total_records = len(pandas_df)
    print(f"✓ Records to index: {total_records}")
    
    # Convert to list of dictionaries for Elasticsearch bulk indexing
    print("\n⚙️ Preparing documents for indexing...")
    
    # Convert timestamps to ISO format strings
    pandas_df['timestamp'] = pandas_df['timestamp'].dt.strftime('%Y-%m-%dT%H:%M:%S')
    
    # Convert booleans to Python bool (Elasticsearch requirement)
    pandas_df['is_peak_hour'] = pandas_df['is_peak_hour'].astype(bool)
    pandas_df['is_weekend'] = pandas_df['is_weekend'].astype(bool)
    
    # Create bulk indexing actions
    actions = []
    for idx, row in pandas_df.iterrows():
        action = {
            "_index": index_name,
            "_id": idx,
            "_source": row.to_dict()
        }
        actions.append(action)
    
    print(f"✓ {len(actions)} documents prepared")
    
    # Bulk index to Elasticsearch
    print(f"\n📤 Indexing to Elasticsearch...")
    
    try:
        success, failed = helpers.bulk(es, actions, stats_only=True, raise_on_error=False)
        print(f"✓ Successfully indexed: {success} documents")
        if failed > 0:
            print(f"⚠️ Failed to index: {failed} documents")
    except Exception as e:
        print(f"✗ Bulk indexing error: {e}")
        raise
    
    # Verify indexing
    es.indices.refresh(index=index_name)
    doc_count = es.count(index=index_name)['count']
    print(f"✓ Total documents in index: {doc_count}")
    
    # Show sample document
    print("\n📄 Sample indexed document:")
    sample = es.search(index=index_name, size=1, body={"query": {"match_all": {}}})
    if sample['hits']['hits']:
        print(json.dumps(sample['hits']['hits'][0]['_source'], indent=2))
    
    # Index statistics
    print("\n📊 Index Statistics:")
    stats = es.indices.stats(index=index_name)
    size_mb = stats['indices'][index_name]['total']['store']['size_in_bytes'] / (1024 * 1024)
    print(f"  Index size: {size_mb:.2f} MB")
    print(f"  Documents: {doc_count}")
    
    print("\n" + "=" * 70)
    print("✅ ELASTICSEARCH INDEXING COMPLETE")
    print("=" * 70)
    print(f"\n🎯 Next steps:")
    print(f"  1. Open Kibana: http://localhost:5601")
    print(f"  2. Go to 'Stack Management' → 'Index Patterns'")
    print(f"  3. Create index pattern: {index_name}")
    print(f"  4. Set time field: timestamp")
    print(f"  5. Go to 'Discover' to explore data")
    print(f"  6. Create visualizations in 'Dashboard'")
    
    return {
        'index_name': index_name,
        'total_documents': doc_count,
        'size_mb': size_mb
    }

if __name__ == '__main__':
    index_to_elasticsearch()