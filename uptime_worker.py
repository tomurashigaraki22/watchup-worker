import logging
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import pymysql
import pymysql.cursors
import requests
from flask import Flask, current_app


@dataclass(frozen=True)
class CheckResult:
    monitor_id: str
    project_id: str
    status: str
    status_code: Optional[int]
    response_time_ms: Optional[int]
    error_message: Optional[str]


def _create_app() -> Flask:
    app = Flask(__name__)

    app.config["MYSQL_HOST"] = "148.113.201.195"
    app.config["MYSQL_PORT"] = int(os.environ.get("MYSQL_PORT", "3306"))
    app.config["MYSQL_USER"] = "admin"
    app.config["MYSQL_PASSWORD"] = "Pityboy@22"
    app.config["MYSQL_DB"] = "watchup"
    app.config["MYSQL_CONNECT_TIMEOUT_SECONDS"] = float(
        os.environ.get("MYSQL_CONNECT_TIMEOUT_SECONDS", "10")
    )
    app.config["MYSQL_READ_TIMEOUT_SECONDS"] = float(
        os.environ.get("MYSQL_READ_TIMEOUT_SECONDS", "30")
    )
    app.config["MYSQL_WRITE_TIMEOUT_SECONDS"] = float(
        os.environ.get("MYSQL_WRITE_TIMEOUT_SECONDS", "30")
    )
    app.config["MYSQL_TIME_ZONE"] = os.environ.get("MYSQL_TIME_ZONE", "+00:00")

    app.config["WORKER_SLEEP_SECONDS"] = float(os.environ.get("WORKER_SLEEP_SECONDS", "5"))
    app.config["MONITOR_BATCH_SIZE"] = int(os.environ.get("MONITOR_BATCH_SIZE", "400"))
    app.config["UP_STATUS_CODE_MAX"] = int(os.environ.get("UP_STATUS_CODE_MAX", "399"))
    app.config["HTTP_USER_AGENT"] = os.environ.get("HTTP_USER_AGENT", "watchup-worker")
    app.config["DEFAULT_INTERVAL_SECONDS"] = int(os.environ.get("DEFAULT_INTERVAL_SECONDS", "60"))

    log_level = os.environ.get("LOG_LEVEL", "INFO").upper()
    app.config["LOG_LEVEL"] = log_level

    return app


def _require_config(value: Optional[str], key: str) -> str:
    if value is None or not str(value).strip():
        raise RuntimeError(f"Missing required config: {key}")
    return str(value)


def get_db_connection() -> pymysql.connections.Connection:
    """
    Create and return a new MySQL connection using Flask config.

    Uses a dict cursor for ergonomic raw SQL access and sets the session time zone
    so all database-side timestamps are UTC.
    """
    host = _require_config(current_app.config.get("MYSQL_HOST"), "MYSQL_HOST")
    user = _require_config(current_app.config.get("MYSQL_USER"), "MYSQL_USER")
    password = _require_config(current_app.config.get("MYSQL_PASSWORD"), "MYSQL_PASSWORD")
    db = _require_config(current_app.config.get("MYSQL_DB"), "MYSQL_DB")
    port = int(current_app.config["MYSQL_PORT"])

    connect_timeout = float(current_app.config["MYSQL_CONNECT_TIMEOUT_SECONDS"])
    read_timeout = float(current_app.config["MYSQL_READ_TIMEOUT_SECONDS"])
    write_timeout = float(current_app.config["MYSQL_WRITE_TIMEOUT_SECONDS"])
    time_zone = str(current_app.config["MYSQL_TIME_ZONE"])

    return pymysql.connect(
        host=host,
        user=user,
        password=password,
        database=db,
        port=port,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False,
        connect_timeout=connect_timeout,
        read_timeout=read_timeout,
        write_timeout=write_timeout,
        init_command=f"SET time_zone = '{time_zone}'",
    )


def fetch_due_monitors(conn: pymysql.connections.Connection) -> List[Dict[str, Any]]:
    """
    Fetch monitors that are due to be checked.

    Returns a list of dictionaries with the columns required for checking and state updates.
    """
    batch_size = int(current_app.config["MONITOR_BATCH_SIZE"])

    sql = """
        SELECT
            id,
            project_id,
            name,
            url,
            interval_seconds,
            timeout_ms,
            status,
            consecutive_failures,
            last_checked_at,
            next_check_at
        FROM uptime_monitors
        WHERE
            is_active = 1
            AND deleted_at IS NULL
            AND (next_check_at IS NULL OR next_check_at <= UTC_TIMESTAMP())
        ORDER BY COALESCE(next_check_at, '1970-01-01 00:00:00') ASC
        LIMIT %s
    """

    with conn.cursor() as cur:
        cur.execute(sql, (batch_size,))
        rows = cur.fetchall()
        return list(rows)


def check_url(monitor: Dict[str, Any]) -> CheckResult:
    """
    Perform an HTTP GET request to the monitor's URL and return a normalized result.

    Captures status (up/down), HTTP status code (if available), response time in ms,
    and a human-readable error message for failure cases.
    """
    monitor_id = str(monitor.get("id") or "")
    project_id = str(monitor.get("project_id") or "")
    url = str(monitor.get("url") or "")

    if not monitor_id or not project_id:
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=None,
            error_message="missing monitor identifiers",
        )

    if not url:
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=None,
            error_message="missing url",
        )

    timeout_ms = monitor.get("timeout_ms")
    try:
        timeout_ms_int = int(timeout_ms)
        if timeout_ms_int <= 0:
            raise ValueError("timeout_ms must be positive")
    except Exception:
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=None,
            error_message="invalid timeout_ms",
        )

    timeout_seconds = timeout_ms_int / 1000.0
    headers = {"User-Agent": str(current_app.config["HTTP_USER_AGENT"])}
    up_status_code_max = int(current_app.config["UP_STATUS_CODE_MAX"])

    start = time.perf_counter()
    try:
        response = requests.get(
            url,
            timeout=timeout_seconds,
            headers=headers,
            allow_redirects=True,
        )
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        status_code = int(response.status_code)
        status = "up" if status_code <= up_status_code_max else "down"

        error_message = None
        if status == "down":
            error_message = f"http status {status_code}"

        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status=status,
            status_code=status_code,
            response_time_ms=elapsed_ms,
            error_message=error_message,
        )
    except requests.exceptions.Timeout:
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=elapsed_ms,
            error_message="timeout",
        )
    except requests.exceptions.SSLError:
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=elapsed_ms,
            error_message="ssl error",
        )
    except requests.exceptions.ConnectionError as exc:
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        msg = str(exc).strip() or "connection error"
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=elapsed_ms,
            error_message=msg[:2000],
        )
    except requests.exceptions.RequestException as exc:
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        msg = str(exc).strip() or "request error"
        return CheckResult(
            monitor_id=monitor_id,
            project_id=project_id,
            status="down",
            status_code=None,
            response_time_ms=elapsed_ms,
            error_message=msg[:2000],
        )


def insert_heartbeat(conn: pymysql.connections.Connection, result: CheckResult) -> None:
    """
    Insert one heartbeat row for a single monitor check.
    """
    heartbeat_id = str(uuid.uuid4())
    sql = """
        INSERT INTO uptime_heartbeats
            (id, project_id, monitor_id, status, status_code, response_time_ms, error_message, checked_at)
        VALUES
            (%s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP())
    """
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                heartbeat_id,
                result.project_id,
                result.monitor_id,
                result.status,
                result.status_code,
                result.response_time_ms,
                result.error_message,
            ),
        )


def update_monitor(
    conn: pymysql.connections.Connection, monitor: Dict[str, Any], result: CheckResult
) -> None:
    """
    Update the monitor's current state and scheduling fields.

    Always updates `last_checked_at` and `next_check_at`. Updates status and failure counters
    based on the check result.
    """
    interval_seconds = monitor.get("interval_seconds")
    try:
        interval_seconds_int = int(interval_seconds)
        if interval_seconds_int <= 0:
            raise ValueError("interval_seconds must be positive")
    except Exception:
        interval_seconds_int = int(current_app.config.get("DEFAULT_INTERVAL_SECONDS", 60))

    if result.status == "up":
        sql = """
            UPDATE uptime_monitors
            SET
                status = 'up',
                consecutive_failures = 0,
                last_checked_at = UTC_TIMESTAMP(),
                next_check_at = DATE_ADD(UTC_TIMESTAMP(), INTERVAL %s SECOND)
            WHERE id = %s
        """
        params: Tuple[Any, ...] = (interval_seconds_int, result.monitor_id)
    else:
        sql = """
            UPDATE uptime_monitors
            SET
                status = 'down',
                consecutive_failures = COALESCE(consecutive_failures, 0) + 1,
                last_checked_at = UTC_TIMESTAMP(),
                next_check_at = DATE_ADD(UTC_TIMESTAMP(), INTERVAL %s SECOND)
            WHERE id = %s
        """
        params = (interval_seconds_int, result.monitor_id)

    with conn.cursor() as cur:
        cur.execute(sql, params)


def handle_incident(
    conn: pymysql.connections.Connection, monitor: Dict[str, Any], result: CheckResult
) -> None:
    """
    Open or resolve incidents based on transitions in monitor state.

    - If a monitor is down and there is no open incident: creates a new open incident.
    - If a monitor is up and there is an open incident: resolves it.
    """
    monitor_id = result.monitor_id
    project_id = result.project_id

    find_sql = """
        SELECT id
        FROM uptime_incidents
        WHERE project_id = %s AND monitor_id = %s AND status = 'open'
        ORDER BY started_at DESC
        LIMIT 1
    """
    with conn.cursor() as cur:
        cur.execute(find_sql, (project_id, monitor_id))
        row = cur.fetchone()

    open_incident_id = str(row["id"]) if row else None

    if result.status == "down" and not open_incident_id:
        incident_id = str(uuid.uuid4())
        create_sql = """
            INSERT INTO uptime_incidents
                (id, project_id, monitor_id, status, started_at, resolved_at, started_reason, resolved_reason, last_error)
            VALUES
                (%s, %s, %s, 'open', UTC_TIMESTAMP(), NULL, %s, NULL, %s)
        """
        with conn.cursor() as cur:
            cur.execute(
                create_sql,
                (
                    incident_id,
                    project_id,
                    monitor_id,
                    "down",
                    result.error_message,
                ),
            )
        return

    if result.status == "up" and open_incident_id:
        resolve_sql = """
            UPDATE uptime_incidents
            SET
                status = 'resolved',
                resolved_at = UTC_TIMESTAMP(),
                resolved_reason = %s
            WHERE id = %s
        """
        with conn.cursor() as cur:
            cur.execute(resolve_sql, ("recovered", open_incident_id))


def process_monitor(conn: pymysql.connections.Connection, monitor: Dict[str, Any]) -> None:
    """
    Process a single monitor end-to-end:
    - Check the URL
    - Insert a heartbeat
    - Update monitor state
    - Create or resolve incidents

    Uses a transaction per monitor; rolls back on failures and never raises to the worker loop.
    """
    logger = logging.getLogger("uptime_worker")
    monitor_id = str(monitor.get("id") or "")
    url = str(monitor.get("url") or "")

    try:
        result = check_url(monitor)
        insert_heartbeat(conn, result)
        update_monitor(conn, monitor, result)
        handle_incident(conn, monitor, result)
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("Failed processing monitor", extra={"monitor_id": monitor_id, "url": url})


def run_worker_loop() -> None:
    """
    Run the uptime monitoring worker loop forever.

    Each cycle:
    - fetches due monitors
    - processes each monitor independently
    - sleeps for a configured interval between cycles

    The loop is resilient: failures on one monitor or one cycle do not crash the worker.
    """
    app = _create_app()

    logging.basicConfig(
        level=getattr(logging, app.config["LOG_LEVEL"], logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logger = logging.getLogger("uptime_worker")

    sleep_seconds = float(app.config["WORKER_SLEEP_SECONDS"])

    with app.app_context():
        while True:
            conn: Optional[pymysql.connections.Connection] = None
            try:
                conn = get_db_connection()
                due = fetch_due_monitors(conn)

                if not due:
                    conn.commit()
                    time.sleep(sleep_seconds)
                    continue

                for monitor in due:
                    process_monitor(conn, monitor)
                time.sleep(sleep_seconds)
            except Exception:
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                logger.exception("Worker cycle failed")
                time.sleep(sleep_seconds)
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass


if __name__ == "__main__":
    run_worker_loop()
