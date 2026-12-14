"""
Fault-tolerant HTTPX client with thread-safe rate limiting, shared WAF cooldown,
automatic /ar/ -> /en/ fallback, session reset, randomized jitter, exponential backoff,
and soft-block validation.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from typing import Callable

import httpx

from .config import BROWSER_USER_AGENT

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {408, 425, 429, 500, 502, 503, 504, 520, 522, 524}


class SoftBlockError(RuntimeError):
    """Raised when SFDA returns HTTP 200 with an empty/WAF-challenged HTML shell."""


class ResilientHttpClient:
    def __init__(
        self,
        *,
        timeout_sec: float = 50.0,
        max_retries: int = 5,
        min_delay_sec: float = 1.15,
        max_connections: int = 4,
        enable_en_fallback: bool | None = None,
    ) -> None:
        self.timeout_sec = timeout_sec
        self.max_retries = max_retries
        self.min_delay_sec = min_delay_sec
        self.max_connections = max_connections

        if enable_en_fallback is None:
            raw_fb = os.getenv("SFDA_ENABLE_EN_FALLBACK", "true").strip().lower()
            self.enable_en_fallback = raw_fb in ("1", "true", "yes", "on")
        else:
            self.enable_en_fallback = enable_en_fallback

        self._rate_lock = threading.Lock()
        self._client_lock = threading.Lock()
        self._last_request_monotonic = 0.0
        self._cooldown_until = 0.0
        self._client = self._build_client()

    def _build_client(self) -> httpx.Client:
        return httpx.Client(
            headers={
                "User-Agent": BROWSER_USER_AGENT,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "ar-SA,ar;q=0.9,en-US;q=0.8,en;q=0.7",
                "Cache-Control": "no-cache",
                "Pragma": "no-cache",
                "Connection": "keep-alive",
            },
            timeout=httpx.Timeout(self.timeout_sec, connect=20.0),
            limits=httpx.Limits(
                max_connections=self.max_connections,
                max_keepalive_connections=min(2, self.max_connections),
                keepalive_expiry=15.0,
            ),
            follow_redirects=True,
        )

    def reset_session(self) -> None:
        """Close the current HTTPX connection pool/cookies and open a clean client."""
        with self._client_lock:
            old_client = self._client
            self._client = self._build_client()
        try:
            old_client.close()
        except Exception:
            pass
        logger.debug("HTTPX session & connection pool reset cleanly.")

    def close(self) -> None:
        with self._client_lock:
            self._client.close()

    def __enter__(self) -> ResilientHttpClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _trigger_cooldown(self, seconds: float) -> None:
        with self._rate_lock:
            target = time.monotonic() + seconds
            if target > self._cooldown_until:
                self._cooldown_until = target

    def _wait_rate_limit(self) -> None:
        with self._rate_lock:
            now = time.monotonic()
            if now < self._cooldown_until:
                time.sleep(self._cooldown_until - now)
                now = time.monotonic()

            jitter = random.uniform(0.20, 0.65)
            target_gap = self.min_delay_sec + jitter
            elapsed = now - self._last_request_monotonic
            if elapsed < target_gap:
                time.sleep(target_gap - elapsed)
            self._last_request_monotonic = time.monotonic()

    @staticmethod
    def _to_english_url(url: str) -> str | None:
        if "/ar/" in url:
            return url.replace("/ar/", "/en/", 1)
        return None

    def get_text(
        self,
        url: str,
        *,
        validator: Callable[[str], bool] | None = None,
        referer: str | None = None,
    ) -> str:
        """
        Fetch a URL with rate limiting, shared WAF cooldown, automatic /ar/ -> /en/
        fallback on soft-blocks/disconnects, exponential backoff, and HTML validation.
        """
        en_url = self._to_english_url(url) if self.enable_en_fallback else None
        last_error: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            # On attempt 2 and 4, try the /en/ mirror if /ar/ failed previously.
            use_en = bool(en_url and attempt in (2, 4))
            target_url = en_url if use_en and en_url else url

            extra_headers: dict[str, str] = {}
            if referer:
                extra_headers["Referer"] = referer.replace("/ar/", "/en/", 1) if use_en else referer
            if use_en:
                extra_headers["Accept-Language"] = "en-US,en;q=0.9,ar-SA;q=0.7"

            self._wait_rate_limit()
            try:
                with self._client_lock:
                    client = self._client
                resp = client.get(target_url, headers=extra_headers or None)
                if resp.status_code in RETRYABLE_STATUS_CODES:
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP status {resp.status_code}",
                        request=resp.request,
                        response=resp,
                    )
                resp.raise_for_status()

                html = resp.text
                if validator is not None and not validator(html):
                    raise SoftBlockError(
                        f"HTTP 200 received for {target_url} (len={len(html)}) but failed HTML integrity check."
                    )

                if use_en:
                    logger.info("English fallback (/en/) succeeded for %s", target_url)
                return html
            except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError, SoftBlockError) as exc:
                last_error = exc
                if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code not in RETRYABLE_STATUS_CODES:
                    raise
                if attempt >= self.max_retries:
                    break
                if attempt >= 2:
                    self.reset_session()

                # Apply a brief shared cooldown so WAF rate-limit window can clear
                self._trigger_cooldown(random.uniform(2.5, 4.5))
                backoff = min(60.0, (2.0 ** attempt) + random.uniform(0.5, 2.0))
                logger.warning(
                    "Attempt %d/%d failed for %s (%s). Backing off %.1fs...",
                    attempt,
                    self.max_retries,
                    target_url,
                    exc,
                    backoff,
                )
                time.sleep(backoff)

        raise RuntimeError(f"Exhausted {self.max_retries} retries for {url}: {last_error}") from last_error
