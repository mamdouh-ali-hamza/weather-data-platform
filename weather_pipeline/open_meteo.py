import requests
import dlt

from datetime import date


BASE_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"


LOCATIONS = [
    {
        "city": "Berlin",
        "latitude": 52.52,
        "longitude": 13.41,
    },
    {
        "city": "Frankfurt",
        "latitude": 50.12,
        "longitude": 8.68,
    },
    {
        "city": "Hamburg",
        "latitude": 53.55,
        "longitude": 9.99,
    },
]


@dlt.resource(
    name="hourly_weather",
    write_disposition="replace",
)
def get_weather(
    start_date: str = "2026-11-01",
    end_date: str = "2026-12-06",
):

    for location in LOCATIONS:

        params = {
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "start_date": start_date,
            "end_date": end_date,
            "hourly": [
                "temperature_2m",
                "relative_humidity_2m",
                "precipitation",
                "wind_speed_10m",
                "wind_direction_10m",
                "weather_code",
            ],
            "timezone": "auto",
        }

        response = requests.get(
            BASE_URL,
            params=params,
            timeout=60,
        )

        response.raise_for_status()

        data = response.json()

        hourly = data["hourly"]

        timestamps = hourly["time"]

        for i, timestamp in enumerate(timestamps):

            yield {
                "city": location["city"],
                "requested_latitude": location["latitude"],
                "requested_longitude": location["longitude"],

                "time": timestamp,

                "temperature_2m": hourly["temperature_2m"][i],
                "relative_humidity_2m": hourly["relative_humidity_2m"][i],
                "precipitation": hourly["precipitation"][i],
                "wind_speed_10m": hourly["wind_speed_10m"][i],
                "wind_direction_10m": hourly["wind_direction_10m"][i],
                "weather_code": hourly["weather_code"][i],

            }


def run_pipeline():

    pipeline = dlt.pipeline(
        pipeline_name="open_meteo_pipeline",
        destination="duckdb",
        dataset_name="weather_data",
    )

    load_info = pipeline.run(
        get_weather()
    )

    print(load_info)


if __name__ == "__main__":
    run_pipeline()