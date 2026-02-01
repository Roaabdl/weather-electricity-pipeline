import requests
import json
import time

def setup_kibana_dashboard():
    """
    Automated setup of Kibana dashboard with visualizations
    """
    print("=" * 70)
    print("KIBANA DASHBOARD SETUP")
    print("=" * 70)
    
    kibana_url = "http://localhost:5601"
    index_name = "weather-electricity-analysis"
    
    # Headers for Kibana API
    headers = {
        "kbn-xsrf": "true",
        "Content-Type": "application/json"
    }
    
    print(f"\n🔌 Connecting to Kibana: {kibana_url}")
    
    # Wait for Kibana to be ready
    max_retries = 30
    for i in range(max_retries):
        try:
            response = requests.get(f"{kibana_url}/api/status", timeout=5)
            if response.status_code == 200:
                print("✓ Kibana is ready")
                break
        except:
            pass
        
        if i < max_retries - 1:
            print(f"⏳ Waiting for Kibana... ({i+1}/{max_retries})")
            time.sleep(2)
    else:
        print("✗ Kibana not responding. Please start Kibana and try again.")
        return
    
    # Step 1: Create Index Pattern
    print(f"\n📋 Creating index pattern: {index_name}")
    
    index_pattern_payload = {
        "attributes": {
            "title": index_name,
            "timeFieldName": "timestamp"
        }
    }
    
    try:
        response = requests.post(
            f"{kibana_url}/api/saved_objects/index-pattern/{index_name}",
            headers=headers,
            json=index_pattern_payload
        )
        
        if response.status_code in [200, 409]:  # 409 means already exists
            print(f"✓ Index pattern created/exists: {index_name}")
            index_pattern_id = index_name
        else:
            print(f"⚠️ Index pattern creation response: {response.status_code}")
            print(response.text)
    except Exception as e:
        print(f"✗ Error creating index pattern: {e}")
        return
    
    # Step 2: Set as default index pattern
    print("\n⚙️ Setting as default index pattern...")
    
    try:
        default_index_payload = {
            "value": index_pattern_id
        }
        response = requests.post(
            f"{kibana_url}/api/kibana/settings/defaultIndex",
            headers=headers,
            json=default_index_payload
        )
        print("✓ Default index pattern set")
    except Exception as e:
        print(f"⚠️ Could not set default index pattern: {e}")
    
    print("\n" + "=" * 70)
    print("✅ KIBANA SETUP COMPLETE")
    print("=" * 70)
    
    print(f"\n🎯 Manual Dashboard Creation Guide:")
    print(f"\n1. Open Kibana: {kibana_url}")
    print(f"\n2. Navigate to 'Analytics' → 'Dashboard'")
    print(f"\n3. Click 'Create dashboard' → 'Create visualization'")
    print(f"\n4. Create these visualizations:")
    
    visualizations = [
        {
            "name": "Temperature vs Electricity Load (Time Series)",
            "type": "Line chart",
            "x_axis": "timestamp",
            "y_axis": ["temperature_celsius", "actual_load_gw"],
            "description": "Shows correlation over time"
        },
        {
            "name": "Load by Temperature Category",
            "type": "Bar chart",
            "x_axis": "temperature_category",
            "y_axis": "Average of actual_load_mw",
            "description": "Compare cold/moderate/hot consumption"
        },
        {
            "name": "Hourly Load Pattern",
            "type": "Line chart",
            "x_axis": "hour_of_day",
            "y_axis": "Average of actual_load_mw",
            "description": "Daily consumption pattern"
        },
        {
            "name": "Peak vs Off-Peak Load",
            "type": "Pie chart",
            "field": "is_peak_hour",
            "metric": "Average of actual_load_mw",
            "description": "Peak hour impact"
        },
        {
            "name": "Weekend vs Weekday Load",
            "type": "Bar chart",
            "x_axis": "is_weekend",
            "y_axis": "Average of actual_load_mw",
            "description": "Weekend effect"
        },
        {
            "name": "Weather Correlations Heatmap",
            "type": "Metric",
            "metrics": ["temperature_celsius", "humidity_percent", "wind_speed_kmh", "actual_load_mw"],
            "description": "All weather factors correlation"
        },
        {
            "name": "Load Statistics",
            "type": "Metric",
            "metrics": ["Average", "Min", "Max of actual_load_mw"],
            "description": "Key load statistics"
        }
    ]
    
    for i, viz in enumerate(visualizations, 1):
        print(f"\n   📊 Visualization {i}: {viz['name']}")
        print(f"      Type: {viz['type']}")
        if 'x_axis' in viz:
            print(f"      X-axis: {viz['x_axis']}")
        if 'y_axis' in viz:
            print(f"      Y-axis: {viz['y_axis']}")
        if 'field' in viz:
            print(f"      Field: {viz['field']}")
        print(f"      Purpose: {viz['description']}")
    
    print(f"\n5. Arrange all visualizations on the dashboard")
    print(f"\n6. Save dashboard as: 'Weather Impact on Electricity Consumption'")
    
    print(f"\n💡 Quick Tips:")
    print(f"   • Use time range selector (top-right) to focus on specific periods")
    print(f"   • Click 'Inspect' on any chart to see underlying data")
    print(f"   • Use filters to drill down (e.g., only peak hours)")
    print(f"   • Export dashboard for documentation")
    
    return {
        'kibana_url': kibana_url,
        'index_pattern': index_pattern_id,
        'status': 'ready'
    }

if __name__ == '__main__':
    setup_kibana_dashboard()