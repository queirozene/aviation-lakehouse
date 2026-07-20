import time

import requests

from config import OPENSKY_CLIENT_ID, OPENSKY_CLIENT_SECRET, OPENSKY_TOKEN_URL


class OpenSkyAuth:
    """Gerencia o token OAuth2, renovando automaticamente antes de expirar."""

    def __init__(self):
        self._token = None
        self._expires_at = 0

    def get_token(self):
        if self._token is None or time.time() >= self._expires_at:
            self._refresh()
        return self._token

    def _refresh(self):
        response = requests.post(
            OPENSKY_TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": OPENSKY_CLIENT_ID,
                "client_secret": OPENSKY_CLIENT_SECRET,
            },
            timeout=15,
        )
        response.raise_for_status()
        payload = response.json()
        self._token = payload["access_token"]
        # Renova 30s antes do prazo real informado pela API, por seguranca
        self._expires_at = time.time() + payload["expires_in"] - 30
