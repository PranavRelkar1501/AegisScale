"""FastAPI entrypoint (composition root): ``uvicorn main:app``.

Reads typed settings, sets up logging and builds the app. API_KEY and
INFLUX_TOKEN have no defaults (fail closed): a missing or empty value is a
validation error here, so the API refuses to start rather than silently
running with a well-known key. Everything else is in ``aegis_api``.
"""

from __future__ import annotations

from aegis_api.app import create_app
from common.logs import configure_logging
from common.settings import ApiSettings

# uvicorn installs its own plain-text handlers on these loggers before it
# imports this module; taking them over routes request logs through JSON too.
# uvicorn's own access log is replaced by aegis_api.access, which is
# structured and carries the request id, so keep only its warnings.
logger = configure_logging(
    "api", adopt=("uvicorn", "uvicorn.error", "uvicorn.access"), quiet=("uvicorn.access",)
)

settings = ApiSettings()
app = create_app(settings)
