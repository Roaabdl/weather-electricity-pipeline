import os
import json
import requests
from datetime import datetime, timedelta
from pathlib import Path

def ingest_weather_data():
    """
    Fetch weather data from Open-Meteo API and save to Bronze layer
    """
    # Configuration from environment variables
    lat = os.getenv('WEATHER_LAT', '48.8566')  # Paris
    lon = os.getenv('WEATHER_LON', '2.3522')
    
    # Date range (last 30 days)
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    
    # Open-Meteo API endpoint
    url = "https://archive-api.open-meteo.com/v1/archive"
    
    params = {
        'latitude': lat,
        'longitude': lon,
        'start_date': start_date.strftime('%Y-%m-%d'),
        'end_date': end_date.strftime('%Y-%m-%d'),
        'hourly': [
            'temperature_2m',
            'relative_humidity_2m',
            'wind_speed_10m',
            'precipitation',
            'cloud_cover'
        ],
        'timezone': 'Europe/Paris'
    }
    
    print(f"Fetching weather data from {start_date.date()} to {end_date.date()}")
    print(f"Location: Lat={lat}, Lon={lon}")
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        # Create bronze layer directory
        bronze_path = Path('/opt/airflow/datalake/bronze/weather')
        bronze_path.mkdir(parents=True, exist_ok=True)
        
        # Save with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_file = bronze_path / f'weather_data_{timestamp}.json'
        
        with open(output_file, 'w') as f:
            json.dump(data, f, indent=2)
        
        print(f"✓ Weather data saved to: {output_file}")
        print(f"✓ Records fetched: {len(data.get('hourly', {}).get('time', []))} hours")
        
        return str(output_file)
        
    except requests.exceptions.RequestException as e:
        print(f"✗ Error fetching weather data: {e}")
        raise
    except Exception as e:
        print(f"✗ Unexpected error: {e}")
        raise

if __name__ == '__main__':
    ingest_weather_data()