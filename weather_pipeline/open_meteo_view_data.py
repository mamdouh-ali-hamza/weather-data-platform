import duckdb

connection = duckdb.connect(
    "open_meteo_pipeline.duckdb"
)

# result = connection.sql("""
#     SELECT *
#     FROM weather_data.hourly_weather
#     LIMIT 10
# """)
result = connection.sql("""
    SELECT
        city,
        DATE_TRUNC('day', time) AS weather_date,
        AVG(temperature_2m) AS avg_temperature,
        MAX(temperature_2m) AS max_temperature,
        SUM(precipitation) AS total_precipitation

    FROM weather_data.hourly_weather

    GROUP BY
        city,
        weather_date

    ORDER BY
        city,
        weather_date;
""")

print(result.df())