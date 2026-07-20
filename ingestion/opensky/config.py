import os

# Bounding box: America do Sul inteira
BBOX = {
    "lamin": -56.0,
    "lomin": -82.0,
    "lamax": 13.0,
    "lomax": -34.0,
}

POLL_INTERVAL_SECONDS = 15
CREDITS_PER_CALL = 4
DAILY_CREDIT_BUDGET = 4000

OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"
OPENSKY_TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network"
    "/protocol/openid-connect/token"
)

OPENSKY_CLIENT_ID = os.environ["OPENSKY_CLIENT_ID"]
OPENSKY_CLIENT_SECRET = os.environ["OPENSKY_CLIENT_SECRET"]

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = "flights.raw"
