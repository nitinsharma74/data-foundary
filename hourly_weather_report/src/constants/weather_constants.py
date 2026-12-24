# The last 50 observations cover several hours, so a missed or failed run is backfilled by the next one.
HOURLY_WEATHER_URL = "https://api.weather.gov/stations/{station_id}/observations?limit=50"
WEATHER_STATION_IDS = ["KJFK", "KSFO", "KDFW"]
REQUEST_TIMEOUT_SECONDS = 30
WEATHER_TABLE_NAME = "workspace.dev.hourly_weather_report"
