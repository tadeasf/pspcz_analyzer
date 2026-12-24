"""HTTP client for psp.cz, which fails about 2 % of requests for no lasting reason."""

import time

import httpx
from loguru import logger

RETRY_WAITS = (1.0, 3.0, 10.0)  # seconds before each repeat
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})


class RetryTransport(httpx.HTTPTransport):
    """Repeats a GET that got no response or a temporary server error."""

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        """Send the request; the last attempt returns or raises whatever it gets."""
        for wait in RETRY_WAITS:
            try:
                response = super().handle_request(request)
            except httpx.TransportError as exc:
                reason = repr(exc)
            else:
                if response.status_code not in RETRY_STATUSES:
                    return response
                response.close()
                reason = f"HTTP {response.status_code}"
            logger.debug("[psp.cz] {} for {}, again in {} s", reason, request.url, wait)
            time.sleep(wait)
        return super().handle_request(request)


def psp_client(timeout: float = 30.0) -> httpx.Client:
    """Client for psp.cz pages and files.

    Args:
        timeout: Seconds to wait for data; connecting is given up after 10 s and repeated.

    Returns:
        A client to use in a ``with`` block.
    """
    return httpx.Client(
        timeout=httpx.Timeout(timeout, connect=10.0),
        follow_redirects=True,
        transport=RetryTransport(),
    )
