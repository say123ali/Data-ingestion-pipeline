"""
batch_processor.py
==================
Handles the extraction of batches from PostgreSQL and their insertion
into MongoDB, including:

  * **Retry with exponential backoff** for each batch.
  * **Checkpoint update** after every successful batch write.
  * **Connection-failure recovery** by re-obtaining connections from
    the connectors (which handle reconnection internally).
"""

import logging
import time
from decimal import Decimal
from datetime import date, datetime

from db_connectors import PostgreSQLConnector, MongoDBConnector
from checkpoint_manager import CheckpointManager

logger = logging.getLogger("pipeline.batch")


def _serialise_row(row: dict) -> dict:
    """
    Convert non-JSON-native Python types to serialisable equivalents
    so that ``pymongo`` can insert them without errors.

    Handles: ``Decimal`` → ``float``, ``date`` → ``str``,
    ``datetime`` → kept as-is (pymongo handles this natively).
    """
    clean = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            clean[key] = float(value)
        elif isinstance(value, date) and not isinstance(value, datetime):
            clean[key] = value.isoformat()
        else:
            clean[key] = value
    return clean


def fetch_batch(
    pg_connector: PostgreSQLConnector,
    table: str,
    order_column: str,
    last_value,
    batch_size: int,
) -> list[dict]:
    """
    Fetch the next ``batch_size`` rows from PostgreSQL, ordered by
    ``order_column``, starting *after* ``last_value``.

    Parameters
    ----------
    pg_connector : PostgreSQLConnector
    table : str
        SQL table name.
    order_column : str
        Column used for ordering / checkpointing.
    last_value
        The checkpoint value; rows with ``order_column > last_value``
        are returned.  Pass ``None`` to start from the beginning.
    batch_size : int

    Returns
    -------
    list[dict]
        Each dict maps ``column_name → value`` for one row.
    """
    conn = pg_connector.get_connection()
    cur = conn.cursor()

    if last_value is None:
        query = (
            f'SELECT * FROM "{table}" '
            f'ORDER BY "{order_column}" ASC '
            f"LIMIT %s"
        )
        cur.execute(query, (batch_size,))
    else:
        query = (
            f'SELECT * FROM "{table}" '
            f'WHERE "{order_column}" > %s '
            f'ORDER BY "{order_column}" ASC '
            f"LIMIT %s"
        )
        cur.execute(query, (last_value, batch_size))

    columns = [desc[0] for desc in cur.description]
    rows = cur.fetchall()
    cur.close()

    # Convert tuples → dicts and sanitise values
    return [_serialise_row(dict(zip(columns, row))) for row in rows]


def write_batch_with_retry(
    records: list[dict],
    mongo_connector: MongoDBConnector,
    checkpoint_mgr: CheckpointManager,
    order_column: str,
    retry_count: int,
    backoff_base: int,
    backoff_max: int,
    batch_id: int,
) -> bool:
    """
    Write a batch of records into MongoDB with retry + backoff.

    After a successful write the checkpoint is updated so that the
    pipeline can resume from this point on restart.

    Parameters
    ----------
    records : list[dict]
        The batch of documents to insert.
    mongo_connector : MongoDBConnector
    checkpoint_mgr : CheckpointManager
    order_column : str
        Column whose maximum value in this batch becomes the checkpoint.
    retry_count : int
        Maximum number of attempts (including the first).
    backoff_base : int
        Base multiplier for exponential backoff (seconds).
    backoff_max : int
        Cap on the backoff delay (seconds).
    batch_id : int
        Identifier for logging purposes.

    Returns
    -------
    bool
        ``True`` if the batch was written successfully; ``False`` if all
        retries were exhausted.
    """
    max_order_value = max(r[order_column] for r in records)

    for attempt in range(1, retry_count + 1):
        try:
            collection = mongo_connector.get_collection()
            collection.insert_many(records, ordered=False)

            # Persist the checkpoint
            checkpoint_mgr.update(max_order_value, len(records))

            logger.info(
                "Batch %d: wrote %d records (checkpoint → %s).",
                batch_id,
                len(records),
                max_order_value,
            )
            return True

        except Exception as exc:
            delay = min(backoff_base ** attempt, backoff_max)
            logger.warning(
                "Batch %d: attempt %d/%d failed: %s — retrying in %ds …",
                batch_id,
                attempt,
                retry_count,
                exc,
                delay,
            )
            time.sleep(delay)

    # All retries exhausted — this is NOT a silent failure
    logger.error(
        "Batch %d: FAILED after %d attempts. %d records NOT migrated. "
        "Max order_column value in batch: %s",
        batch_id,
        retry_count,
        len(records),
        max_order_value,
    )
    return False
