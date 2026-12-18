"""Script to monitor AlphaKraken and send alerts via apprise."""
# ruff: noqa: E402

import logging

# needs to be before other imports to setup logging:
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

import os
from datetime import datetime, timedelta
from time import sleep
from uuid import uuid4

import pytz
from alerting.active_instance import ActiveInstanceElection
from alerting.alert_manager import AlertManager
from alerting.alerts.config import (
    ACTIVE_INSTANCE_TIMEOUT_SECONDS,
    CHECK_INTERVAL_SECONDS,
    SPECIAL_ALERT_COOLDOWN_MINUTES,
    STALE_STATUS_THRESHOLD_MINUTES,
)
from alerting.messenger import AlertTypes, Message

from shared import db
from shared.domain.errors import DatabaseUnavailableError
from shared.keys import EnvVars

# TODO: report when error has resolved
# TODO: add a "all is well" message once a day/week?
# TODO: health check if webapp is reachable


def main() -> None:
    """Main monitoring loop."""
    logging.info(
        f"Starting KrakenStatus monitor (check interval: {CHECK_INTERVAL_SECONDS}s, "
        f"stale threshold: {STALE_STATUS_THRESHOLD_MINUTES}m)"
    )

    alert_manager = AlertManager()
    # unique per instance, also if several instances run on the same host
    instance = f"{os.environ.get(EnvVars.KRAKEN_HOSTNAME, '')}-{uuid4().hex[:8]}"
    election = ActiveInstanceElection(
        instance, timedelta(seconds=ACTIVE_INSTANCE_TIMEOUT_SECONDS)
    )
    # sent by every instance, to see which ones are running
    alert_manager.send_once(
        "startup",
        Message("Monitoring started.", type=AlertTypes.INFO),
        SPECIAL_ALERT_COOLDOWN_MINUTES,
        datetime.now(pytz.UTC),
    )

    while True:
        now = datetime.now(pytz.UTC)
        # separate from the DB part, so that a failing DB-free check cannot stop the DB checks
        try:
            alert_manager.check_db_free_alerts(now)
        except Exception as e:  # noqa: BLE001
            alert_manager.report_exception(e, now)

        try:
            db.ping()
            if election.try_become_active(now):
                alert_manager.check_for_issues(now)
        except DatabaseUnavailableError as e:
            alert_manager.send_once(
                "db_connection_error",
                Message(f"Error connecting to the database: {e}"),
                SPECIAL_ALERT_COOLDOWN_MINUTES,
                now,
            )
        except Exception as e:  # noqa: BLE001
            alert_manager.report_exception(e, now)

        sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
