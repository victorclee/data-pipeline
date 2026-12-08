"""Open-Meteo historical archive (ERA5) source: one JSON file of hourly weather per month.

Times are requested in UTC (timezone=GMT) so raw has no DST gaps or repeats; conversion
to NYC local time happens in dbt staging. The archive has no ETag, so a month counts as
published once its last day is older than the archive lag, and a loaded month is final.
"""

import calendar
from collections.abc import Callable
from datetime import date, timedelta

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import RemoteMeta
from tlc_weather.sources import atomic_download

ARCHIVE_API = "https://archive-api.open-meteo.com/v1/archive"
CENTRAL_PARK = (40.78, -73.97)
HOURLY_VARS = (
    "temperature_2m",
    "precipitation",
    "rain",
    "snowfall",
    "wind_speed_10m",
    "weather_code",
)
ARCHIVE_LAG_DAYS = 5
WEATHER_FILE = "open_meteo.json"


def month_bounds(month: str) -> tuple[date, date]:
    year, mon = (int(part) for part in month.split("-"))
    return date(year, mon, 1), date(year, mon, calendar.monthrange(year, mon)[1])


class OpenMeteoSource:
    feed = "weather"

    def __init__(
        self,
        http: httpx.Client,
        today: Callable[[], date] = date.today,
        base_url: str = ARCHIVE_API,
        location: tuple[float, float] = CENTRAL_PARK,
    ) -> None:
        self._http = http
        self._today = today
        self._base = base_url
        self._lat, self._lon = location

    def url(self, month: str) -> str:
        first, last = month_bounds(month)
        params = {
            "latitude": self._lat,
            "longitude": self._lon,
            "start_date": first.isoformat(),
            "end_date": last.isoformat(),
            "hourly": ",".join(HOURLY_VARS),
            "timezone": "GMT",
        }
        return str(httpx.URL(self._base, params=params))

    def filename(self, month: str) -> str:
        return WEATHER_FILE

    def remote_meta(self, month: str) -> RemoteMeta | None:
        _, last = month_bounds(month)
        if self._today() <= last + timedelta(days=ARCHIVE_LAG_DAYS):
            return None
        return RemoteMeta(self.url(month), etag=None, content_length=None)

    def fetch(self, month: str, dest: str, fs: AbstractFileSystem) -> str:
        return atomic_download(self._http, self.url(month), dest, fs)
