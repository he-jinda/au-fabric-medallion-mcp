"""Reusable base ingestion extractor for Bronze-layer landing.

Provides standardized HTTP retry handling, polite rate limiting, secret hygiene
(redacting auth headers from logs/errors), UTC timestamp enforcement, Bronze
audit column injection, and partitioned Parquet persistence.

Designed for extensibility so v2 sources (e.g., AEMO market feeds) can subclass
`BaseExtractor` without altering downstream Medallion contracts.
"""

from __future__ import annotations

import hashlib
import logging
import os
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

UTC_TZ = timezone.utc
SYDNEY_TZ = ZoneInfo("Australia/Sydney")

REDACTED_HEADER_KEYS = frozenset({"authorization", "x-api-key", "api-key", "apikey"})


class MissingSecretError(RuntimeError):
    """Raised when a required secret environment variable is absent or empty."""


@dataclass(frozen=True)
class ExtractionResult:
    """Metadata summary returned after a Bronze extraction run."""

    source_system: str
    table_name: str
    batch_id: str
    ingestion_date: str
    ingestion_ts_utc: datetime
    row_count: int
    output_path: Path | None
    status: str


def utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(UTC_TZ)


def to_sydney_iso(ts_utc: datetime | pd.Timestamp | None) -> str | None:
    """Convert a UTC timestamp to an ISO-8601 string in Australia/Sydney time."""
    if ts_utc is None or pd.isna(ts_utc):
        return None
    if isinstance(ts_utc, pd.Timestamp):
        dt = ts_utc.to_pydatetime()
    else:
        dt = ts_utc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC_TZ)
    return dt.astimezone(SYDNEY_TZ).isoformat()


def sha256_bytes(payload: bytes) -> str:
    """Return the SHA-256 hex digest of raw response bytes."""
    return hashlib.sha256(payload).hexdigest()


def sanitize_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Return a copy of HTTP headers with sensitive credentials redacted."""
    if not headers:
        return {}
    return {
        k: ("<REDACTED>" if k.lower() in REDACTED_HEADER_KEYS else v)
        for k, v in headers.items()
    }


def require_env_var(var_name: str, load_dotenv_file: bool = True) -> str:
    """Load and validate a required environment variable without logging its value."""
    if load_dotenv_file:
        load_dotenv()
    value = os.environ.get(var_name, "").strip()
    if not value:
        raise MissingSecretError(
            f"Missing required environment variable '{var_name}'. "
            f"Set '{var_name}' in your local .env file or GitHub Actions Secrets "
            "before running this extractor."
        )
    return value


def configure_logging(level: str | None = None) -> logging.Logger:
    """Configure root logging with a clean UTC-oriented format."""
    log_level = (level or os.environ.get("LOG_LEVEL", "INFO")).upper()
    logging.basicConfig(
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    return logging.getLogger("au_fabric_medallion")


class BaseExtractor(ABC):
    """Abstract base class for Bronze-layer API extractors."""

    source_system: str = "unknown"
    table_name: str = "raw_unknown"

    def __init__(
        self,
        output_root: Path | str | None = None,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        backoff_factor: float = 1.0,
        rate_limit_seconds: float = 0.25,
        session: requests.Session | None = None,
    ) -> None:
        default_root = Path(os.environ.get("DATA_ROOT", "data")) / "bronze"
        self.output_root = Path(output_root) if output_root is not None else default_root
        self.timeout_seconds = timeout_seconds
        self.rate_limit_seconds = rate_limit_seconds
        self._last_request_monotonic: float | None = None
        self.logger = logging.getLogger(self.__class__.__name__)
        self.session = session or self._build_session(
            max_retries=max_retries,
            backoff_factor=backoff_factor,
        )

    @staticmethod
    def _build_session(max_retries: int, backoff_factor: float) -> requests.Session:
        """Build a requests Session configured with exponential backoff retries."""
        retry_strategy = Retry(
            total=max_retries,
            connect=max_retries,
            read=max_retries,
            status=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET", "HEAD"),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session = requests.Session()
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def _respect_rate_limit(self) -> None:
        """Sleep briefly between consecutive HTTP calls when rate limiting is enabled."""
        if self.rate_limit_seconds <= 0:
            return
        now = time.monotonic()
        if self._last_request_monotonic is not None:
            elapsed = now - self._last_request_monotonic
            remaining = self.rate_limit_seconds - elapsed
            if remaining > 0:
                time.sleep(remaining)
        self._last_request_monotonic = time.monotonic()

    def request_bytes(
        self,
        url: str,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        """Perform an HTTP GET request and return raw response bytes safely."""
        self._respect_rate_limit()
        safe_headers = sanitize_headers(headers)
        self.logger.debug(
            "HTTP GET url=%s params=%s headers=%s",
            url,
            params,
            safe_headers,
        )
        try:
            response = self.session.get(
                url,
                params=params,
                headers=headers,
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()
        except requests.HTTPError as exc:
            status_code = exc.response.status_code if exc.response is not None else "unknown"
            raise requests.HTTPError(
                f"HTTP {status_code} error while requesting {url} "
                f"(headers={safe_headers})",
                response=exc.response,
            ) from None
        except requests.RequestException as exc:
            raise requests.RequestException(
                f"Request failed for {url}: {exc.__class__.__name__}"
            ) from None

        return response.content

    def generate_batch_id(self, ingestion_ts_utc: datetime | None = None) -> str:
        """Generate a traceable batch identifier anchored in UTC."""
        ts = ingestion_ts_utc or utc_now()
        ts_compact = ts.strftime("%Y%m%dT%H%M%SZ")
        short_uid = uuid.uuid4().hex[:8]
        return f"{self.source_system}_{ts_compact}_{short_uid}"

    def attach_audit_columns(
        self,
        df: pd.DataFrame,
        ingestion_ts_utc: datetime,
        batch_id: str,
        raw_payload_hash: str | pd.Series,
    ) -> pd.DataFrame:
        """Attach mandatory Bronze audit columns to a DataFrame."""
        enriched = df.copy()
        ts = pd.Timestamp(ingestion_ts_utc)
        ts_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        enriched["_source_system"] = self.source_system
        enriched["_ingestion_ts_utc"] = ts_utc
        enriched["_batch_id"] = batch_id
        enriched["_raw_payload_hash"] = raw_payload_hash
        return enriched

    def write_bronze_parquet(
        self,
        df: pd.DataFrame,
        ingestion_ts_utc: datetime,
        batch_id: str,
        filename_suffix: str | None = None,
    ) -> ExtractionResult:
        """Persist a DataFrame to partitioned Bronze Parquet storage.

        Partition layout:
            <output_root>/<table_name>/ingestion_date=YYYY-MM-DD/<file>.parquet
        """
        ingestion_date = ingestion_ts_utc.strftime("%Y-%m-%d")
        if df.empty:
            self.logger.warning(
                "Skipping Parquet write for %s (batch_id=%s): 0 rows extracted.",
                self.table_name,
                batch_id,
            )
            return ExtractionResult(
                source_system=self.source_system,
                table_name=self.table_name,
                batch_id=batch_id,
                ingestion_date=ingestion_date,
                ingestion_ts_utc=ingestion_ts_utc,
                row_count=0,
                output_path=None,
                status="EMPTY",
            )

        partition_dir = (
            self.output_root / self.table_name / f"ingestion_date={ingestion_date}"
        )
        partition_dir.mkdir(parents=True, exist_ok=True)

        suffix = f"_{filename_suffix}" if filename_suffix else ""
        output_path = partition_dir / f"{self.table_name}_{batch_id}{suffix}.parquet"

        df.to_parquet(
            output_path,
            engine="pyarrow",
            compression="snappy",
            index=False,
        )
        self.logger.info(
            "Wrote %d rows to %s (batch_id=%s)",
            len(df),
            output_path,
            batch_id,
        )
        return ExtractionResult(
            source_system=self.source_system,
            table_name=self.table_name,
            batch_id=batch_id,
            ingestion_date=ingestion_date,
            ingestion_ts_utc=ingestion_ts_utc,
            row_count=len(df),
            output_path=output_path,
            status="SUCCESS",
        )

    @abstractmethod
    def extract(self) -> ExtractionResult:
        """Execute extraction and land raw data in the Bronze layer."""
