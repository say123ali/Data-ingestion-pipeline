"""
db_connectors.py
================
Database connector helpers for PostgreSQL (source) and MongoDB (target).

Features
--------
* **Automatic reconnection** — if the connection is lost, the connector
  transparently reconnects before returning a new cursor / client.
* **Thread safety** — each worker thread should obtain its *own* connection
  via ``get_connection()`` / ``get_client()``.
"""

import logging
import time

import psycopg2
from psycopg2 import OperationalError as PgOperationalError
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure as MongoConnectionFailure

logger = logging.getLogger("pipeline.connectors")


# ====================================================================== #
#  PostgreSQL Connector                                                   #
# ====================================================================== #

class PostgreSQLConnector:
    """
    Manages a connection to a PostgreSQL database with automatic
    reconnection and configurable retries.
    """

    def __init__(self, config: dict, max_retries: int = 5, backoff_base: int = 2):
        """
        Parameters
        ----------
        config : dict
            Keys: ``host``, ``port``, ``dbname``, ``user``, ``password``.
        max_retries : int
            Number of reconnection attempts.
        backoff_base : int
            Base delay (seconds) for exponential backoff.
        """
        self._config = config
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._conn = None

    # ------------------------------------------------------------------ #

    def get_connection(self):
        """
        Return an active ``psycopg2`` connection.

        If the existing connection is closed or missing, a new one is
        created with retry logic.

        Returns
        -------
        psycopg2.extensions.connection
        """
        if self._conn is None or self._conn.closed:
            self._connect()
        return self._conn

    def close(self):
        """Close the underlying connection (if open)."""
        if self._conn and not self._conn.closed:
            try:
                self._conn.close()
                logger.info("PostgreSQL connection closed.")
            except Exception:
                pass
            finally:
                self._conn = None

    # ------------------------------------------------------------------ #

    def _connect(self):
        """Attempt to connect with exponential back-off retries."""
        for attempt in range(1, self._max_retries + 1):
            try:
                self._conn = psycopg2.connect(
                    host=self._config["host"],
                    port=self._config["port"],
                    dbname=self._config["dbname"],
                    user=self._config["user"],
                    password=self._config["password"],
                )
                self._conn.autocommit = True
                logger.info(
                    "Connected to PostgreSQL (%s:%s/%s) on attempt %d.",
                    self._config["host"],
                    self._config["port"],
                    self._config["dbname"],
                    attempt,
                )
                return
            except PgOperationalError as exc:
                delay = min(
                    self._backoff_base ** attempt,
                    60,
                )
                logger.warning(
                    "PostgreSQL connection attempt %d/%d failed: %s  "
                    "— retrying in %ds …",
                    attempt,
                    self._max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)

        raise PgOperationalError(
            f"Failed to connect to PostgreSQL after {self._max_retries} attempts."
        )


# ====================================================================== #
#  MongoDB Connector                                                      #
# ====================================================================== #

class MongoDBConnector:
    """
    Manages a ``MongoClient`` with automatic reconnection and
    configurable retries.
    """

    def __init__(self, config: dict, max_retries: int = 5, backoff_base: int = 2):
        """
        Parameters
        ----------
        config : dict
            Keys: ``host``, ``port``, ``database``, ``collection``.
        max_retries : int
            Number of reconnection attempts.
        backoff_base : int
            Base delay (seconds) for exponential backoff.
        """
        self._config = config
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._client = None

    # ------------------------------------------------------------------ #

    def get_client(self) -> MongoClient:
        """
        Return an active ``MongoClient``.

        If the client is ``None`` or a ping fails, a new client is created.

        Returns
        -------
        pymongo.MongoClient
        """
        if self._client is None:
            self._connect()
        else:
            # Verify existing connection is alive
            try:
                self._client.admin.command("ping")
            except MongoConnectionFailure:
                logger.warning("MongoDB ping failed — reconnecting …")
                self._connect()
        return self._client

    def get_collection(self):
        """Return the target ``Collection`` object."""
        client = self.get_client()
        db = client[self._config["database"]]
        return db[self._config["collection"]]

    def close(self):
        """Close the underlying MongoClient (if open)."""
        if self._client:
            try:
                self._client.close()
                logger.info("MongoDB connection closed.")
            except Exception:
                pass
            finally:
                self._client = None

    # ------------------------------------------------------------------ #

    def _connect(self):
        """Attempt to connect with exponential back-off retries."""
        for attempt in range(1, self._max_retries + 1):
            try:
                self._client = MongoClient(
                    host=self._config["host"],
                    port=int(self._config["port"]),
                    serverSelectionTimeoutMS=5000,
                )
                # Force a connection attempt so errors surface now
                self._client.admin.command("ping")
                logger.info(
                    "Connected to MongoDB (%s:%s) on attempt %d.",
                    self._config["host"],
                    self._config["port"],
                    attempt,
                )
                return
            except MongoConnectionFailure as exc:
                delay = min(
                    self._backoff_base ** attempt,
                    60,
                )
                logger.warning(
                    "MongoDB connection attempt %d/%d failed: %s  "
                    "— retrying in %ds …",
                    attempt,
                    self._max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)

        raise MongoConnectionFailure(
            f"Failed to connect to MongoDB after {self._max_retries} attempts."
        )
