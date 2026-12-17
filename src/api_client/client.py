"""BoardGameGeek XML API2 client with rate limiting and request tracking."""

import logging
import os
import time
import uuid
from datetime import datetime, timedelta, UTC
from typing import Dict, List, Optional, Union
from urllib.parse import urljoin

import pandas as pd
import requests
import xmltodict
from dotenv import load_dotenv
from google.cloud import bigquery

from ..config import get_bigquery_config

# Load environment variables
load_dotenv()

# Get logger
logger = logging.getLogger(__name__)

# Hardcoded table names (managed by Terraform)
RAW_DATASET = "raw"
REQUEST_LOG_TABLE = "request_log"


class BGGAPIClient:
    """Client for the BoardGameGeek XML API2."""

    BASE_URL = "https://boardgamegeek.com/xmlapi2/"
    RATE_LIMIT = 2.0  # Maximum requests per second
    MAX_RETRIES = 3
    RETRY_DELAY = 5  # seconds
    THROTTLE_DELAY = 0.5  # seconds

    def __init__(self, throttle_delay: Optional[float] = None, log_requests: bool = True) -> None:
        """Initialize the API client.

        Args:
            throttle_delay: Seconds between requests. Defaults to THROTTLE_DELAY.
                Bulk callers should pass a larger value: BGG returns 429 well
                before the documented 2 req/s when requests are sustained.
            log_requests: Write a row to raw.request_log per request.
        """
        self.last_request_time = datetime.min.replace(tzinfo=UTC)
        self.session = requests.Session()
        self.throttle_delay = throttle_delay if throttle_delay is not None else self.THROTTLE_DELAY
        self.log_requests = log_requests
        # Secret stores commonly carry a trailing newline from paste; http.client
        # rejects it in a header value, which took down the first Actions run.
        self.api_token = (os.getenv("BGG_API_TOKEN") or "").strip() or None
        if not self.api_token:
            logger.warning("BGG_API_TOKEN not found in environment variables")

    def _wait_for_rate_limit(self) -> None:
        """Wait to respect the rate limit."""
        now = datetime.now(UTC)
        elapsed = (now - self.last_request_time).total_seconds()
        if elapsed < self.throttle_delay:
            time.sleep(self.throttle_delay - elapsed)
        self.last_request_time = datetime.now(UTC)

    def _log_request(
        self,
        request_id: str,
        url: str,
        game_ids: Optional[Union[int, List[int]]],
        start_time: datetime,
        end_time: datetime,
        status_code: int,
        success: bool,
        error_message: Optional[str],
        retry_count: int,
    ) -> None:
        """Log request details to BigQuery and console.

        Args:
            request_id: Unique identifier for the request
            url: The endpoint requested
            game_ids: ID or list of IDs of the requested games
            start_time: When the request was initiated
            end_time: When the response was received
            status_code: HTTP status code
            success: Whether the request was successful
            error_message: Error message if request failed
            retry_count: Number of retries attempted
        """
        duration = (end_time - start_time).total_seconds()
        status = "SUCCESS" if success else "FAILED"

        # Log to console
        logger.info(
            f"API Request {request_id} to {url} for games {game_ids}: {status} "
            f"(status={status_code}, duration={duration:.2f}s, retries={retry_count})"
        )
        if error_message:
            logger.error(f"Error details: {error_message}")

        if not self.log_requests:
            return

        # Log to BigQuery
        try:
            config = get_bigquery_config()
            client = bigquery.Client()

            # Prepare request log entry
            table_id = f"{config['project']['id']}.{RAW_DATASET}.{REQUEST_LOG_TABLE}"
            rows_to_insert = [
                {
                    "request_id": request_id,
                    "url": url,
                    "method": "GET",
                    "game_ids": str(game_ids) if game_ids else None,
                    "status_code": status_code,
                    "response_time": duration,
                    "error": error_message,
                    "request_timestamp": start_time.strftime("%Y-%m-%d %H:%M:%S.%f"),
                }
            ]

            # Insert into BigQuery
            errors = client.insert_rows_json(table_id, rows_to_insert)
            if errors:
                logger.error(f"Failed to log request to BigQuery: {errors}")

        except Exception as e:
            logger.error(f"Failed to log request to BigQuery: {e}")

    def get_thing(
        self,
        game_ids: Union[int, List[int]],
        stats: bool = True,
        type_filter: Optional[str] = "boardgame",
    ) -> Optional[Dict]:
        """Get details for one or more games.

        Args:
            game_ids: Single game ID or list of game IDs to fetch
            stats: Whether to include statistics
            type_filter: Value for the API's `type` param. Pass None to omit it,
                which returns each item with its own type - required for ID
                probing, where expansions and accessories must not be filtered out.

        Returns:
            Dictionary containing game details or None if request fails
        """
        # Convert single ID to list
        if isinstance(game_ids, int):
            game_ids = [game_ids]

        # Convert IDs to comma-separated string
        ids_str = ",".join(str(id) for id in game_ids)

        params = {
            "id": ids_str,
            "stats": int(stats),
        }
        if type_filter is not None:
            params["type"] = type_filter

        return self._get("thing", params, game_ids=game_ids, label=f"games {ids_str}")

    def get_hot(self, type_filter: str = "boardgame") -> Optional[Dict]:
        """Get BGG's current hot list: its top 50 trending items of one type.

        Args:
            type_filter: Value for the API's `type` param.

        Returns:
            Dictionary containing the ranked items or None if request fails
        """
        return self._get("hot", {"type": type_filter}, label=f"hot list ({type_filter})")

    def _get(
        self,
        path: str,
        params: Dict,
        game_ids: Optional[List[int]] = None,
        label: str = "",
    ) -> Optional[Dict]:
        """GET one XML API endpoint with the token, throttle, retries and request log.

        Args:
            path: Endpoint under BASE_URL, e.g. "thing" or "hot"
            params: Query parameters
            game_ids: IDs to record in the request log, if any
            label: What was requested, for log messages

        Returns:
            Parsed XML as a dictionary, or None if the request fails
        """
        request_id = str(uuid.uuid4())
        endpoint = urljoin(self.BASE_URL, path)

        # Add API token to headers
        headers = {}
        if self.api_token:
            headers["Authorization"] = f"Bearer {self.api_token}"

        retry_count = 0
        while retry_count <= self.MAX_RETRIES:
            self._wait_for_rate_limit()
            start_time = datetime.now(UTC)

            try:
                response = self.session.get(endpoint, params=params, headers=headers)
                end_time = datetime.now(UTC)

                # Handle response
                if response.status_code == 200:
                    try:
                        data = xmltodict.parse(response.text)
                        self._log_request(
                            request_id=request_id,
                            url=endpoint,
                            game_ids=game_ids,
                            start_time=start_time,
                            end_time=end_time,
                            status_code=response.status_code,
                            success=True,
                            error_message=None,
                            retry_count=retry_count,
                        )
                        return data
                    except Exception as e:
                        logger.error("Failed to parse XML for %s: %s", label, e)
                        self._log_request(
                            request_id=request_id,
                            url=endpoint,
                            game_ids=game_ids,
                            start_time=start_time,
                            end_time=end_time,
                            status_code=response.status_code,
                            success=False,
                            error_message=f"XML parsing error: {str(e)}",
                            retry_count=retry_count,
                        )
                        return None

                # Handle unauthorized
                elif response.status_code == 401:
                    logger.error("Unauthorized: Invalid or missing API token")
                    self._log_request(
                        request_id=request_id,
                        url=endpoint,
                        game_ids=game_ids,
                        start_time=start_time,
                        end_time=end_time,
                        status_code=response.status_code,
                        success=False,
                        error_message="Unauthorized: Invalid or missing API token",
                        retry_count=retry_count,
                    )
                    return None

                # Handle rate limiting
                elif response.status_code == 429:
                    logger.warning("Rate limited for %s, retrying...", label)
                    time.sleep(self.RETRY_DELAY * (retry_count + 1))
                    retry_count += 1
                    continue

                # Handle other errors
                else:
                    logger.error(
                        "Failed to fetch %s: %s %s",
                        label,
                        response.status_code,
                        response.text,
                    )
                    self._log_request(
                        request_id=request_id,
                        url=endpoint,
                        game_ids=game_ids,
                        start_time=start_time,
                        end_time=end_time,
                        status_code=response.status_code,
                        success=False,
                        error_message=response.text,
                        retry_count=retry_count,
                    )
                    if retry_count < self.MAX_RETRIES:
                        retry_count += 1
                        time.sleep(self.RETRY_DELAY * retry_count)
                        continue
                    return None

            except requests.exceptions.RequestException as e:
                end_time = datetime.now(UTC)
                logger.error("Request failed for %s: %s", label, e)
                self._log_request(
                    request_id=request_id,
                    url=endpoint,
                    game_ids=game_ids,
                    start_time=start_time,
                    end_time=end_time,
                    status_code=0,
                    success=False,
                    error_message=str(e),
                    retry_count=retry_count,
                )
                if retry_count < self.MAX_RETRIES:
                    retry_count += 1
                    time.sleep(self.RETRY_DELAY * retry_count)
                    continue
                return None

        return None

    def get_request_stats(self, minutes: int = 60) -> Dict[str, Union[int, float]]:
        """Get statistics about API requests from BigQuery.

        Args:
            minutes: Number of minutes to look back

        Returns:
            Dictionary containing request statistics
        """
        try:
            config = get_bigquery_config()
            client = bigquery.Client()

            # Query request log table
            query = f"""
            WITH recent_requests AS (
                SELECT *
                FROM `{config['project']['id']}.{RAW_DATASET}.{REQUEST_LOG_TABLE}`
                WHERE request_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {minutes} MINUTE)
            )
            SELECT
                COUNT(*) as total_requests,
                COUNTIF(status_code = 200) as successful_requests,
                COUNTIF(status_code != 200) as failed_requests,
                AVG(response_time) as avg_response_time,
                AVG(CAST(REGEXP_EXTRACT(error, r'retries=([0-9]+)') AS INT64)) as avg_retries
            FROM recent_requests
            """

            df = client.query(query).to_dataframe()
            if len(df) == 0:
                return {
                    "total_requests": 0,
                    "successful_requests": 0,
                    "failed_requests": 0,
                    "avg_response_time": 0,
                    "avg_retries": 0,
                }

            stats = df.iloc[0].to_dict()
            # Convert NaN to 0
            stats = {k: 0 if pd.isna(v) else v for k, v in stats.items()}
            return stats

        except Exception as e:
            logger.error(f"Failed to get request stats: {e}")
            return {
                "total_requests": 0,
                "successful_requests": 0,
                "failed_requests": 0,
                "avg_response_time": 0,
                "avg_retries": 0,
            }
