"""Shared settings for the whole project. Everything else imports from here."""
import os
from pathlib import Path

# Project root = the folder that contains `backend/`
ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv():
    """Tiny .env reader (KEY=value lines) so the API key never has to live in code. Real environment variables win."""
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()
PROCESSED_DIR = ROOT / "data" / "processed"

REQUESTS_CSV = PROCESSED_DIR / "enriched_urban_requests.csv"
SENSORS_CSV = PROCESSED_DIR / "sensor_events_clean.csv"
PHASE2_CONFIG = PROCESSED_DIR / "phase2_config.json"

# Reference data for geospatial enrichment
RAW_DIR = ROOT / "data" / "raw"
ROADS_GEOJSON = RAW_DIR / "roads.geojson"
FACILITIES_GEOJSON = RAW_DIR / "facilities.geojson"
TANKS_CSV = PROCESSED_DIR / "enriched_water_tanks.csv"

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_EVENTS = "urban.events"
TOPIC_DLQ = "urban.events.dlq"
CONSUMER_GROUP = "urban-consumer"

# SQLite lives OUTSIDE OneDrive on purpose (OneDrive syncing a busy database causes lock errors).
# Override with the URBAN_DB environment variable if you like.
DB_PATH = Path(os.getenv("URBAN_DB", Path.home() / "geoagentic-data" / "urban.db"))

# Event handling
HIGH_SEVERITY = 8          # severity >= 8 counts as "high severity" in analytics

# Component monitoring (producer, consumer and, later, the dashboard API and agent worker)
HEARTBEAT_INTERVAL_S = 0.5  # how often a running component writes its status row
IDLE_AFTER_S = 5            # the consumer reports "idle" after this long without messages
OFFLINE_AFTER_S = 10        # a component with no heartbeat for this long is shown as offline


# Agents (Step 6)
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")   # check your free-tier quota in Google AI Studio
GEMINI_RPM = float(os.getenv("GEMINI_RPM", "8"))                    # requests per minute we allow ourselves
AGENT_MODE = os.getenv("AGENT_MODE", "auto")                        # auto = Gemini if a key exists | llm | rules
TANK_DEPENDENCY_RADIUS_M = 1000     # a road job this close to a stressed tank also involves the Water Agent
TANK_DEPENDENCY_STRESS = 60         # ... if the tank's stress score is at least this
CONGESTED_TRAFFIC = 50              # average traffic reading from which an area counts as congested