import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import geopandas as gpd
from dagster import asset, AssetExecutionContext
from dagster_duckdb import DuckDBResource
from . import constants
from ..partitions import weekly_partition


@asset(deps=["taxi_trips", "taxi_zones"])
def manhattan_stats(database: DuckDBResource) -> None:
    """Calcule les stats des trajets par zone à Manhattan et sauvegarde en GeoJSON."""
    query = """
        SELECT
            zones.zone,
            zones.borough,
            zones.geometry,
            COUNT(1) AS num_trips
        FROM trips
        LEFT JOIN zones ON trips.pickup_zone_id = zones.zone_id
        WHERE borough = 'Manhattan' AND geometry IS NOT NULL
        GROUP BY zone, borough, geometry
    """
    with database.get_connection() as conn:
        trips_by_zone = conn.execute(query).fetch_df()

    trips_by_zone["geometry"] = gpd.GeoSeries.from_wkt(trips_by_zone["geometry"])
    trips_by_zone = gpd.GeoDataFrame(trips_by_zone)

    with open(constants.MANHATTAN_STATS_FILE_PATH, 'w') as output_file:
        output_file.write(trips_by_zone.to_json())


@asset(deps=["manhattan_stats"])
def manhattan_map() -> None:
    """Génère une carte choroplèthe des trajets à Manhattan."""
    trips_by_zone = gpd.read_file(constants.MANHATTAN_STATS_FILE_PATH)

    fig, ax = plt.subplots(figsize=(10, 10))
    trips_by_zone.plot(column="num_trips", cmap="plasma", legend=True, ax=ax, edgecolor="black")
    ax.set_title("Nombre de trajets par zone de taxi à Manhattan")
    ax.set_xlim([-74.05, -73.90])
    ax.set_ylim([40.70, 40.82])

    plt.savefig(constants.MANHATTAN_MAP_FILE_PATH, format="png", bbox_inches="tight")
    plt.close(fig)


@asset(
    deps=["taxi_trips"],
    partitions_def=weekly_partition
)
def trips_by_week(context: AssetExecutionContext, database: DuckDBResource) -> None:
    """Agrège les trajets par semaine et exporte en CSV."""
    partition_date_str = context.partition_key

    query = f"""
        SELECT
            CAST(DATE_TRUNC('week', pickup_datetime) + INTERVAL '1 week' AS VARCHAR) AS period,
            COUNT(*) AS num_trips,
            SUM(passenger_count) AS passenger_count,
            SUM(total_amount) AS total_amount,
            SUM(trip_distance) AS trip_distance
        FROM trips
        WHERE pickup_datetime >= '{partition_date_str}'
          AND pickup_datetime < CAST('{partition_date_str}' AS DATE) + INTERVAL '7 days'
        GROUP BY 1
        ORDER BY 1
    """
    with database.get_connection() as conn:
        trips = conn.execute(query).fetch_df()

    trips.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)