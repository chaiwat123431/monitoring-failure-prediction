"""app.config requires these two at import time, so without them no test module that imports the
app can even be collected. The defaults are the host-side addresses docker-compose.yml publishes:
unit tests never connect to them, integration tests do. A value set in the shell wins.
"""

import os

os.environ.setdefault("DATABASE_URL", "postgresql://app:app@localhost:5432/monitoring")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
