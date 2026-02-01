import os
import json
from datetime import datetime, timedelta
from pathlib import Path
from entsoe import EntsoePandasClient
import pandas as pd

def ingest_electricity_data(country):
    api_key = os.getenv('ENTSOE_API_KEY')
    if not api_key:
        raise ValueError("ENTSOE_API_KEY not set")

    country_code = country['code']
    timezone = country['timezone']

    client = EntsoePandasClient(api_key=api_key)

    end_date = pd.Timestamp.now(tz=timezone)
    start_date = end_date - pd.Timedelta(days=30)

    load_data = client.query_load(
        country_code=country_code,
        start=start_date,
        end=end_date
    )

    if isinstance(load_data, pd.Series):
        df = load_data.to_frame(name='actual_load_mw')
    else:
        df = load_data.copy()

    df.index.name = 'timestamp'
    df.reset_index(inplace=True)
    df['timestamp'] = df['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S%z')

    bronze_path = Path(f"/opt/datalake/bronze/electricity/{country_code}")
    bronze_path.mkdir(parents=True, exist_ok=True)

    output_file = bronze_path / f"electricity_{datetime.now():%Y%m%d_%H%M%S}.json"

    json.dump({
        "metadata": {
            "country": country['name'],
            "country_code": country_code,
            "timezone": timezone,
            "unit": "MW"
        },
        "data": df.to_dict(orient="records")
    }, open(output_file, "w"), indent=2)

    return str(output_file)


if __name__ == '__main__':
    ingest_electricity_data()