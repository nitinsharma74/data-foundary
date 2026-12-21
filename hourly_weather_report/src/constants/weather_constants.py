import os

HOURLY_WEATHER_BASE_URL = "https://api.weather.gov/stations/{station_id}/observations/latest"
WEATHER_STATION_IDS = ["KJFK", "KSFO", "KDFW"]
REQUEST_TIMEOUT_SECONDS = 30

_DEFAULT_CATALOG = os.getenv("WEATHER_TABLE_CATALOG", "workspace")
_DEFAULT_SCHEMA = os.getenv("WEATHER_TABLE_SCHEMA", os.getenv("BUNDLE_TARGET", "dev"))
WEATHER_TABLE_NAME = os.getenv(
    "WEATHER_TABLE_NAME",
    f"{_DEFAULT_CATALOG}.{_DEFAULT_SCHEMA}.hourly_weather_report",
)
