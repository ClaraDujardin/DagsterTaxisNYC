import os

_ROOT = r"C:\Users\clara\Desktop\SUPINFO\Pg4\Sem2\4DATA\J3\TpNoteClara\dagster_university\dagster_university"

TAXI_TRIPS_TEMPLATE_FILE_PATH = os.path.join(_ROOT, "data", "raw", "taxi_trips_{}.parquet")
TAXI_ZONES_FILE_PATH = os.path.join(_ROOT, "data", "raw", "taxi_zones.csv")
MANHATTAN_STATS_FILE_PATH = os.path.join(_ROOT, "data", "staging", "manhattan_stats.geojson")
MANHATTAN_MAP_FILE_PATH = os.path.join(_ROOT, "data", "outputs", "manhattan_map.png")
TRIPS_BY_WEEK_FILE_PATH = os.path.join(_ROOT, "data", "outputs", "trips_by_week.csv")
REQUEST_DESTINATION_TEMPLATE_FILE_PATH = os.path.join(_ROOT, "data", "outputs", "{}.png")

START_DATE = "2023-01-01"
END_DATE = "2023-04-01"