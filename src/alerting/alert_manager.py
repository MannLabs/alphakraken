"""Decide when to send alerts based on monitoring checks."""

import logging
from datetime import datetime, timedelta

from alerting.alerts import (
    BaseAlert,
    DiskSpaceAlert,
    HealthCheckFailedAlert,
    InstrumentFilePileUpAlert,
    InstrumentStallAlert,
    LocalDiskSpaceAlert,
    PumpPressureHighAlert,
    PumpPressureIncreaseAlert,
    QueueStopAlert,
    RawFileErrorAlert,
    S3UploadFailureAlert,
    StaleStatusAlert,
    StatusPileUpAlert,
    WebAppHealthAlert,
    config,
)
from alerting.alerts.base_alert import Issue
from alerting.alerts.config import Destinations
from alerting.alerts.recipients import get_messenger_ids_by_initials, get_recipients
from alerting.alerts.suppressions import is_muted
from alerting.messenger import Message, send
from alerting.utils import extract_error_line

from shared.db import alerts as alert_store
from shared.db import status as status_store
from shared.domain.alerts import AlertIssue, AlertSuppression
from shared.domain.status import KrakenStatus


def _enabled(alerts: list[BaseAlert]) -> list[BaseAlert]:
    """Return the alerts that are not disabled in alerts.yaml."""
    return [a for a in alerts if a.name not in config.DISABLED_ALERTS]


class AlertManager:
    """Runs the alert checks and decides what to notify."""

    def __init__(self):
        """Initialize with the alerts of both tiers."""
        # checked without DB access, with an in-memory cooldown; work while the DB is down
        self.db_free_alerts: list[BaseAlert] = [
            LocalDiskSpaceAlert(),
            WebAppHealthAlert(),
        ]
        # governed by `AlertIssue` records in the DB
        self.alerts: list[BaseAlert] = [
            StaleStatusAlert(),
            DiskSpaceAlert(),
            HealthCheckFailedAlert(),
            StatusPileUpAlert(),
            InstrumentFilePileUpAlert(),
            InstrumentStallAlert(),
            RawFileErrorAlert(),
            S3UploadFailureAlert(),
            PumpPressureIncreaseAlert(),
            PumpPressureHighAlert(),
            QueueStopAlert(),
        ]
        missing = [
            a.name for a in self.alerts if a.name not in config.ALERT_DESTINATIONS
        ] + [
            a.name
            for a in self.db_free_alerts
            if a.name not in config.ALERT_COOLDOWNS_MINUTES
        ]
        if missing:
            raise KeyError(f"Alerts without settings in alerts.yaml: {missing}")
        if config.DISABLED_ALERTS:
            logging.warning(f"Disabled alerts: {sorted(config.DISABLED_ALERTS)}")
        self.db_free_alerts = _enabled(self.db_free_alerts)
        self.alerts = _enabled(self.alerts)
        self._last_sent: dict[str, datetime] = {}
        # last suppressions read from the DB, also used while the DB is down
        self._suppressions: list[AlertSuppression] = []

    def check_for_issues(self, now: datetime) -> None:
        """Run the DB-backed checks and notify the issues that are due.

        The suppressions are those read by `check_db_free_alerts`.
        """
        logging.info("Checking for issues...")
        status_objects = status_store.find()
        records = {(r.alert, r.key): r for r in alert_store.find_issues()}
        messenger_ids_by_initials = get_messenger_ids_by_initials()

        for alert in self.alerts:
            # one failing alert must not silence the others
            try:
                self._check_alert(
                    alert, status_objects, records, messenger_ids_by_initials, now
                )
            except Exception as e:  # noqa: BLE001, PERF203
                self.report_exception(e, now, alert.name)

    def _check_alert(
        self,
        alert: BaseAlert,
        status_objects: list[KrakenStatus],
        records: dict[tuple[str, str], AlertIssue],
        messenger_ids_by_initials: dict[str, str],
        now: datetime,
    ) -> None:
        due: list[tuple[Issue, AlertIssue]] = []
        for issue in alert.get_issues(status_objects, now):
            if is_muted(alert, issue, self._suppressions):
                continue
            record = records.get((alert.name, issue.key))
            if record is None:
                record = alert_store.add_issue(
                    alert=alert.name, key=issue.key, first_seen=now
                )
            if _is_due(record, alert.get_cooldown_minutes(issue), now):
                due.append((issue, record))

        logging.debug(f"{alert.name}: {len(due)} issues due")
        # the records are only marked as notified once sent, so failed sends are retried
        delivered = _dispatch(
            alert, [issue for issue, _ in due], messenger_ids_by_initials
        )
        for issue, record in due:
            if issue in delivered:
                alert_store.set_issue_notified(record.id, now)

    def report_exception(
        self, e: Exception, now: datetime, scope: str = "checks"
    ) -> None:
        """Log an unexpected exception and tell ops, once per cooldown and scope."""
        logging.exception(f"Error in {scope}")
        self.send_once(
            f"exception:{scope}",
            Message(f"{type(e).__name__} in {scope}: {e} at: {extract_error_line(e)}"),
            config.SPECIAL_ALERT_COOLDOWN_MINUTES,
            now,
        )

    def _refresh_suppressions(self) -> None:
        """Read the active suppressions, keeping the last known ones if the DB is unreachable."""
        try:
            self._suppressions = alert_store.find_suppressions(active_only=True)
        except Exception:  # noqa: BLE001
            logging.warning(
                "Could not read the alert suppressions, using the last known ones"
            )

    def check_db_free_alerts(self, now: datetime) -> None:
        """Run the checks that need no DB, sending each issue with an in-memory cooldown.

        Reads the suppressions for the whole loop; the last ones that could be read apply while
        the DB is down.
        """
        self._refresh_suppressions()
        for alert in self.db_free_alerts:
            for issue in alert.get_issues([], now):
                if is_muted(alert, issue, self._suppressions):
                    logging.info(f"Muted {alert.name} issue {issue.identifier}")
                    continue
                self.send_once(
                    f"{alert.name}:{issue.key}",
                    Message(alert.format_message([issue]), alert.title),
                    alert.get_cooldown_minutes(issue),
                    now,
                )

    def send_once(
        self, key: str, message: Message, cooldown_minutes: int | None, now: datetime
    ) -> None:
        """Send a message to the ops channel, at most once per cooldown for the same key.

        A cooldown of None sends only once. A failed send is retried on the next call.
        """
        last_sent = self._last_sent.get(key)
        if last_sent is not None and (
            cooldown_minutes is None
            or now < last_sent + timedelta(minutes=cooldown_minutes)
        ):
            return

        message = Message(f"{message.body} [{key}]", message.title, message.type)
        if send(message, {Destinations.OPS}):
            self._last_sent[key] = now


def _is_due(record: AlertIssue, cooldown_minutes: int | None, now: datetime) -> bool:
    """Return whether the issue should be notified now."""
    if record.last_notified is None:
        return True
    if cooldown_minutes is None:
        return False
    return now > record.last_notified + timedelta(minutes=cooldown_minutes)


def _message(alert: BaseAlert, issues: list[Issue]) -> Message:
    """Build the message, tagged with the alert class name to name it in a suppression."""
    body = alert.format_message(issues)
    if alert.title is None:
        return Message(f"{body}\n[{alert.name}]")
    return Message(body, f"{alert.title} [{alert.name}]")


def _dispatch(
    alert: BaseAlert, issues: list[Issue], messenger_ids_by_initials: dict[str, str]
) -> list[Issue]:
    """Send the issues to the destinations of the alert and return the delivered ones.

    Channels get messages of at most MAX_ISSUES_PER_MESSAGE issues, users one message per
    issue of their files. An issue is delivered once any of its sends succeeded: a retry
    would resend it to the destinations that already got it. An issue without any send is
    delivered, too.
    """
    sent: list[Issue] = []
    failed: list[Issue] = []

    channels = alert.destinations - {Destinations.USER}
    if channels:
        for start in range(0, len(issues), config.MAX_ISSUES_PER_MESSAGE):
            chunk = issues[start : start + config.MAX_ISSUES_PER_MESSAGE]
            (sent if send(_message(alert, chunk), channels) else failed).extend(chunk)

    if Destinations.USER in alert.destinations:
        for issue in issues:
            recipients = get_recipients(issue.relevant_file, messenger_ids_by_initials)
            if not recipients:
                logging.info(
                    f"No recipients found for {alert.name} issue {issue.identifier}"
                )
                continue
            ok = send(_message(alert, [issue]), recipients=recipients)
            (sent if ok else failed).append(issue)

    return [issue for issue in issues if issue in sent or issue not in failed]
