import dlt
import openmeteo_requests

import pandas as pd
import requests_cache

from retry_requests import retry


# Setup API client
cache_session = requests_cache.CachedSession(
    ".cache",
    expire_after=-1
)

retry_session = retry(
    cache_session,
    retries=5,
    backoff_factor=0.2
)

openmeteo = openmeteo_requests.Client(
    session=retry_session
)


@dlt.resource(
    name="daily_weather",
    write_disposition="replace"
)
def get_daily_weather(
    latitude: float = 30.0626,
    longitude: float = 31.2497,
    start_date: str = "2026-11-20",
    end_date: str = "2026-12-04",
):

    url = "https://archive-api.open-meteo.com/v1/archive"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "daily": [
            "temperature_2m_mean",
            "apparent_temperature_mean",
            "cloud_cover_mean",
            "cloud_cover_max",
            "daylight_duration",
            "precipitation_sum",
            "rain_sum",
            "snowfall_sum",
            "wind_speed_10m_max",
            "wind_speed_10m_mean",
        ],
        "timezone": "auto",
    }

    responses = openmeteo.weather_api(
        url,
        params=params
    )

    for response in responses:

        daily = response.Daily()

        daily_data = {
            "date": pd.date_range(
                start=pd.to_datetime(
                    daily.Time(),
                    unit="s",
                    utc=True
                ),
                end=pd.to_datetime(
                    daily.TimeEnd(),
                    unit="s",
                    utc=True
                ),
                freq=pd.Timedelta(
                    seconds=daily.Interval()
                ),
                inclusive="left"
            ).tz_convert(
                response.Timezone().decode()
            )
        }

        # Extract variables
        variables = [
            "temperature_2m_mean",
            "apparent_temperature_mean",
            "cloud_cover_mean",
            "cloud_cover_max",
            "daylight_duration",
            "precipitation_sum",
            "rain_sum",
            "snowfall_sum",
            "wind_speed_10m_max",
            "wind_speed_10m_mean",
        ]

        for index, variable in enumerate(variables):

            daily_data[variable] = (
                daily.Variables(index).ValuesAsNumpy()
            )

        # Convert to DataFrame
        df = pd.DataFrame(daily_data)

        # Add metadata
        df["latitude"] = response.Latitude()
        df["longitude"] = response.Longitude()
        df["elevation"] = response.Elevation()
        df["timezone"] = response.Timezone().decode()

        # Yield individual records
        yield from df.to_dict(orient="records")


def run_pipeline():

    pipeline = dlt.pipeline(
        pipeline_name="open_meteo_pipeline",
        destination="duckdb",
        dataset_name="weather_data",
    )

    load_info = pipeline.run(
        get_daily_weather()
    )

    print(load_info)


if __name__ == "__main__":
    run_pipeline()