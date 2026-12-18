"""POST /Emailer/email: sends the email request to the Emailer as JSON, through the session it is given."""

import requests

EMAIL_PATH = "/Emailer/email"
TIMEOUT_SECONDS = 10


class EmailerError(Exception):
    """Raised when the Emailer does not accept an email."""

    def __init__(self, status: int):
        super().__init__(f"Emailer responded with HTTP {status}")
        self.status = status


class EmailerClient:
    def __init__(self, session: requests.Session, base_url: str):
        self._session = session
        self._url = base_url.rstrip("/") + EMAIL_PATH

    def send(self, email: dict) -> None:
        response = self._session.post(
            self._url,
            json=email,
            headers={"Accept": "application/json"},
            timeout=TIMEOUT_SECONDS,
        )
        if not response.ok:
            raise EmailerError(response.status_code)
