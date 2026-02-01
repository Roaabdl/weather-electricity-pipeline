"""
Configuration for multi-country weather & electricity data pipeline
Add more countries here to expand the pipeline
"""

COUNTRIES_CONFIG = [
    {
        'name': 'France',
        'code': 'FR',
        'city': 'Paris',
        'latitude': 48.8566,
        'longitude': 2.3522,
        'timezone': 'Europe/Paris',
        'entsoe_domain': '10YFR-RTE------C',
        'enabled': True
    },
    {
        'name': 'Germany',
        'code': 'DE',
        'city': 'Berlin',
        'latitude': 52.5200,
        'longitude': 13.4050,
        'timezone': 'Europe/Berlin',
        'entsoe_domain': '10Y1001A1001A83F',
        'enabled': True  # Set to True to enable
    },
    {
        'name': 'Spain',
        'code': 'ES',
        'city': 'Madrid',
        'latitude': 40.4168,
        'longitude': -3.7038,
        'timezone': 'Europe/Madrid',
        'entsoe_domain': '10YES-REE------0',
        'enabled': True  # Set to True to enable
    },
    {
        'name': 'Italy',
        'code': 'IT',
        'city': 'Rome',
        'latitude': 41.9028,
        'longitude': 12.4964,
        'timezone': 'Europe/Rome',
        'entsoe_domain': '10YIT-GRTN-----B',
        'enabled': False  # Set to True to enable
    },
    {
        'name': 'Netherlands',
        'code': 'NL',
        'city': 'Amsterdam',
        'latitude': 52.3676,
        'longitude': 4.9041,
        'timezone': 'Europe/Amsterdam',
        'entsoe_domain': '10YNL----------L',
        'enabled': False  # Set to True to enable
    }
]

def get_enabled_countries():
    """Get list of enabled countries"""
    return [c for c in COUNTRIES_CONFIG if c['enabled']]

def get_country_by_code(code):
    """Get country config by country code"""
    for country in COUNTRIES_CONFIG:
        if country['code'] == code:
            return country
    return None

def get_all_countries():
    """Get all configured countries"""
    return COUNTRIES_CONFIG