"""
Weatherstack API client. Set WEATHERSTACK_API_KEY in the environment (do not commit keys).
"""
import os
import time
from typing import Optional

import requests

# Default query; override with WEATHER_QUERY if needed
_DEFAULT_QUERY = "New York"


def _api_url() -> str:
    key = os.environ.get("WEATHERSTACK_API_KEY", "").strip()
    query = os.environ.get("WEATHER_QUERY", _DEFAULT_QUERY).strip()
    if not key:
        raise ValueError(
            "WEATHERSTACK_API_KEY is not set. Export it or use mock data (see fetch_data)."
        )
    from urllib.parse import quote_plus

    return f"http://api.weatherstack.com/current?access_key={key}&query={quote_plus(query)}"


def mock_fetch_data():
    """Static payload for local/dev when the API is unavailable or rate-limited."""
    return {
        "request": {
            "type": "City",
            "query": "New York, United States of America",
            "language": "en",
            "unit": "m",
        },
        "location": {
            "name": "New York",
            "country": "United States of America",
            "region": "New York",
            "lat": "40.714",
            "lon": "-74.006",
            "timezone_id": "America/New_York",
            "localtime": "2026-03-18 11:33",
            "localtime_epoch": 1773833580,
            "utc_offset": "-4.0",
        },
        "current": {
            "observation_time": "03:33 PM",
            "temperature": -2,
            "weather_code": 113,
            "weather_icons": [
                "https://cdn.worldweatheronline.com/images/wsymbols01_png_64/wsymbol_0001_sunny.png"
            ],
            "weather_descriptions": ["Sunny"],
            "astro": {
                "sunrise": "07:03 AM",
                "sunset": "07:06 PM",
                "moonrise": "06:45 AM",
                "moonset": "06:57 PM",
                "moon_phase": "Waning Crescent",
                "moon_illumination": 1,
            },
            "air_quality": {
                "co": "239.85",
                "no2": "14.85",
                "o3": "80",
                "so2": "6.55",
                "pm2_5": "9.95",
                "pm10": "10.35",
                "us-epa-index": "1",
                "gb-defra-index": "1",
            },
            "wind_speed": 16,
            "wind_degree": 354,
            "wind_dir": "N",
            "pressure": 1030,
            "precip": 0,
            "humidity": 34,
            "cloudcover": 0,
            "feelslike": -7,
            "uv_index": 2,
            "visibility": 16,
            "is_day": "yes",
        },
    }


def fetch_data(
    max_retries: int = 4,
    base_wait_seconds: int = 20,
) -> dict:
    """
    Fetch live weather data. Retries on HTTP 429 (rate limit) with backoff.

    If all retries fail with 429 and WEATHER_USE_MOCK_ON_429 is true (default),
    returns mock_fetch_data() so pipelines (e.g. Airflow) can still complete.
    Set WEATHER_USE_MOCK_ON_429=false to fail hard on rate limits.
    """
    use_mock_on_429 = os.environ.get("WEATHER_USE_MOCK_ON_429", "true").lower() in (
        "1",
        "true",
        "yes",
    )

    try:
        url = _api_url()
    except ValueError as e:
        if use_mock_on_429:
            print(f"WARNING: {e} Using mock data.")
            return mock_fetch_data()
        raise

    print("Fetching data from Weatherstack (WEATHER_QUERY / WEATHERSTACK_API_KEY from env)")

    last_response: Optional[requests.Response] = None

    for attempt in range(max_retries):
        try:
            last_response = requests.get(url, timeout=45)
        except requests.exceptions.RequestException as e:
            print(f"Request error: {e}")
            if attempt == max_retries - 1:
                if use_mock_on_429:
                    print("WARNING: Request failed after retries; using mock data.")
                    return mock_fetch_data()
                raise
            time.sleep(base_wait_seconds * (attempt + 1))
            continue

        if last_response.status_code == 429:
            ra = last_response.headers.get("Retry-After")
            try:
                wait = int(ra) if ra else base_wait_seconds * (2**attempt)
            except ValueError:
                wait = base_wait_seconds * (2**attempt)
            wait = min(max(wait, 5), 120)

            if attempt < max_retries - 1:
                print(
                    f"Rate limited (429). Waiting {wait}s, then retry "
                    f"{attempt + 2}/{max_retries}..."
                )
                time.sleep(wait)
                continue

            # Final attempt still 429
            if use_mock_on_429:
                print(
                    "WARNING: Weatherstack returned 429 after all retries. "
                    "Using mock data. Reduce DAG frequency or upgrade your API plan."
                )
                return mock_fetch_data()
            last_response.raise_for_status()

        last_response.raise_for_status()
        print(f"Request successful with status code: {last_response.status_code}")
        return last_response.json()

    if last_response is not None:
        last_response.raise_for_status()
    raise RuntimeError("Unexpected: no response from Weatherstack")
