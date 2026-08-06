import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "aviation-lakehouse-superset-secret")

SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# Necessario para o mapa de voos: os graficos deck.gl ficam atras de feature flag.
FEATURE_FLAGS = {
    "DASHBOARD_RBAC": False,
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Permite que dashboards facam auto-refresh em intervalos curtos (mapa ao vivo).
SUPERSET_WEBSERVER_TIMEOUT = 120

# Sem cache de resultado: queremos que o mapa reflita o estado atual da tabela.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
