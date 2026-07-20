import logging
import time

import requests

from auth import OpenSkyAuth
from credit_budget import CreditBudget
from producer import build_producer, publish_flight
from config import (
    BBOX,
    CREDITS_PER_CALL,
    DAILY_CREDIT_BUDGET,
    OPENSKY_STATES_URL,
    POLL_INTERVAL_SECONDS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("opensky-poller")

STATE_FIELDS = [
    "icao24", "callsign", "origin_country", "time_position", "last_contact",
    "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
    "true_track", "vertical_rate",
]


def parse_states(payload):
    states = payload.get("states") or []
    flights = []
    for state in states:
        flight = dict(zip(STATE_FIELDS, state))
        if flight.get("icao24") and flight.get("latitude") is not None:
            flights.append(flight)
    return flights


def fetch_states(auth):
    token = auth.get_token()
    response = requests.get(
        OPENSKY_STATES_URL,
        params=BBOX,
        headers={"Authorization": f"Bearer {token}"},
        timeout=15,
    )
    if response.status_code == 429:
        retry_after = int(response.headers.get("X-Rate-Limit-Retry-After-Seconds", 60))
        logger.warning("HTTP 429 da OpenSky. Aguardando %ss (header de retry).", retry_after)
        time.sleep(retry_after)
        return None
    response.raise_for_status()
    return response.json()


def run():
    auth = OpenSkyAuth()
    budget = CreditBudget(DAILY_CREDIT_BUDGET, CREDITS_PER_CALL)
    producer = build_producer()

    while True:
        if not budget.can_afford():
            wait_seconds = budget.seconds_until_reset()
            logger.warning(
                "Orcamento diario de creditos da OpenSky esgotado (%d/%d). "
                "Pausando poller por %.0fs ate o reset.",
                budget.used_today, budget.daily_budget, wait_seconds,
            )
            time.sleep(min(wait_seconds, 600))
            continue

        payload = fetch_states(auth)
        if payload is None:
            continue

        budget.record_usage()
        flights = parse_states(payload)
        for flight in flights:
            publish_flight(producer, flight)

        logger.info(
            "Publicadas %d posicoes. Creditos usados hoje: %d/%d.",
            len(flights), budget.used_today, budget.daily_budget,
        )

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    run()
