import duckdb

connection = duckdb.connect(
    "open_meteo_pipeline.duckdb"
)

result = connection.sql("""
    SELECT
        latitude,
        longitude,
        DATE_TRUNC('month', date) AS weather_month,

        AVG(temperature_2m_mean) AS avg_temperature,
        MAX(temperature_2m_mean) AS max_daily_temperature,

        SUM(precipitation_sum) AS total_precipitation,
        SUM(rain_sum) AS total_rainfall,

        AVG(wind_speed_10m_mean) AS avg_wind_speed,
        MAX(wind_speed_10m_max) AS max_wind_speed

    FROM weather_data.daily_weather

    GROUP BY
        latitude,
        longitude,
        weather_month

    ORDER BY
        latitude,
        weather_month;
""")

print(result.df())

connection.close()