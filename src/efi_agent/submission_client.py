"""HTTP client for the submission endpoints of the AVefi API."""

from dataclasses import dataclass
import logging
import time

import httpx

log = logging.getLogger(__name__)

FINISHED = ("succeeded", "failed")


class SubmissionError(Exception):
    """Base class for errors reported by the submission API."""


class AuthenticationFailed(SubmissionError):
    """The API rejected the credentials (HTTP 401)."""


class QueueFull(SubmissionError):
    """The provider has too many queued jobs or bytes (HTTP 409)."""


class PayloadTooLarge(SubmissionError):
    """The body exceeds the API's byte limit (HTTP 413)."""


class Unavailable(SubmissionError):
    """The API or one of its dependencies is unavailable."""


class Rejected(SubmissionError):
    """The API refused the records (HTTP 422).

    Attributes
    ----------
    body : dict
        Response body with ``detail``, ``invalid``, ``dependants``,
        ``truncated``, ``validator`` and ``diagnostics`` when the
        validator rejected the records, or just ``detail``.

    """

    def __init__(self, body: dict):
        self.body = body
        super().__init__(body.get("detail", "Unprocessable submission"))


@dataclass
class Accepted:
    token: str
    status: str
    status_url: str


class SubmissionClient:
    """Submit record lists and follow the resulting jobs.

    Parameters
    ----------
    base_url : str
        API base including the version, e.g. ``https://host/rest/v1``.
    username, password : str
        Handle credentials of the data provider (Basic Auth).
    transport : httpx.BaseTransport, optional
        For tests.
    retries : int
        Attempts for transport errors and 5xx/503 answers.
    backoff : float
        First wait between attempts in seconds; doubles each time.

    """

    def __init__(
        self,
        base_url: str,
        username: str,
        password: str,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 120.0,
        retries: int = 5,
        backoff: float = 2.0,
        sleep=time.sleep,
    ):
        self._client = httpx.Client(
            base_url=base_url.rstrip("/") + "/",
            auth=httpx.BasicAuth(username, password),
            timeout=timeout,
            transport=transport,
        )
        self.retries = retries
        self.backoff = backoff
        self.sleep = sleep

    def close(self) -> None:
        self._client.close()

    def __enter__(self):
        """Return the client for use in a ``with`` block."""
        return self

    def __exit__(self, *exc):
        """Close the HTTP connection pool."""
        self.close()

    def _request(self, method: str, url: str, **kwargs) -> httpx.Response:
        wait = self.backoff
        for attempt in range(1, self.retries + 1):
            try:
                response = self._client.request(method, url, **kwargs)
            except httpx.TransportError as exc:
                if attempt == self.retries:
                    raise Unavailable(str(exc)) from exc
                log.warning("API not reachable (%s), retrying", exc)
            else:
                if response.status_code < 500:
                    return response
                if attempt == self.retries:
                    raise Unavailable(
                        f"HTTP {response.status_code} from {method} {url}"
                    )
                log.warning(
                    "API answered HTTP %s, retrying", response.status_code
                )
            self.sleep(wait)
            wait *= 2
        raise AssertionError("unreachable")

    @staticmethod
    def _check(response: httpx.Response) -> None:
        status = response.status_code
        if status == 401:
            raise AuthenticationFailed("API rejected the credentials")
        if status == 409:
            raise QueueFull(_detail(response))
        if status == 413:
            raise PayloadTooLarge(_detail(response))
        if status == 422:
            try:
                body = response.json()
            except ValueError:
                body = {"detail": response.text}
            if not isinstance(body, dict):
                body = {"detail": body}
            raise Rejected(body)
        response.raise_for_status()

    def submit(self, body: bytes) -> Accepted:
        """POST one list of records; ``body`` is sent unchanged."""
        response = self._request(
            "POST",
            "submissions",
            content=body,
            headers={"Content-Type": "application/json"},
        )
        self._check(response)
        data = response.json()
        return Accepted(
            token=data["token"],
            status=data["status"],
            status_url=data["status_url"],
        )

    def status(self, token: str) -> dict:
        """Return the status document of a job."""
        response = self._request("GET", f"submissions/{token}")
        self._check(response)
        return response.json()

    def journal(self, token: str, after: int = 0) -> list[dict]:
        """Return all journal entries after sequence ``after``."""
        entries = []
        while True:
            response = self._request(
                "GET", f"submissions/{token}/journal", params={"after": after}
            )
            self._check(response)
            page = response.json()
            entries.extend(page["entries"])
            if page.get("next_after") is None:
                return entries
            after = page["next_after"]


def _detail(response: httpx.Response) -> str:
    try:
        return str(response.json().get("detail", response.text))
    except (ValueError, AttributeError):
        return response.text
