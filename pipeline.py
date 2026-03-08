"""
pipeline.py
===========
Orchestrates the full SQL → NoSQL data-migration pipeline.

Workflow
--------
1. Read the checkpoint to find out where the previous run stopped.
2. Fetch the total remaining row count from SQL.
3. Pre-fetch batches sequentially from PostgreSQL (they must be
   ordered to guarantee correctness).
4. Distribute the fetched batches across a pool of worker threads
   that write them into MongoDB **in parallel**, each with its own
   retry logic.
5. After all threads complete, report success / failure.

Thread Model
------------
* The **main thread** reads from PostgreSQL one batch at a time and
  puts each batch into a ``queue.Queue``.
* A pool of **worker threads** consume batches from the queue and
  write them to MongoDB independently.  Each worker has its own
  MongoDB connection.
* Checkpoint updates are serialised by the ``CheckpointManager``
  lock.
"""

import logging
import queue
import threading
import time

from config_loader import load_config
from checkpoint_manager import CheckpointManager
from db_connectors import PostgreSQLConnector, MongoDBConnector
from batch_processor import fetch_batch, write_batch_with_retry

logger = logging.getLogger("pipeline")


# ====================================================================== #
#  Worker function executed by each thread                                #
# ====================================================================== #

def _worker(
    worker_id: int,
    work_queue: queue.Queue,
    mongo_config: dict,
    checkpoint_mgr: CheckpointManager,
    order_column: str,
    retry_count: int,
    backoff_base: int,
    backoff_max: int,
    failure_flag: threading.Event,
):
    """
    Pull batches from the queue and write them to MongoDB.

    Parameters
    ----------
    worker_id : int
        Numeric identifier for logging.
    work_queue : queue.Queue
        Shared queue containing ``(batch_id, records)`` tuples.
    mongo_config : dict
        MongoDB connection settings (one connector per worker).
    checkpoint_mgr : CheckpointManager
    order_column : str
    retry_count, backoff_base, backoff_max : int
        Retry configuration.
    failure_flag : threading.Event
        Set by any worker that exhausts retries (signals a fatal batch
        failure to the main thread).
    """
    # Each worker thread gets its own MongoDB connection
    mongo_connector = MongoDBConnector(
        mongo_config,
        max_retries=retry_count,
        backoff_base=backoff_base,
    )

    try:
        while True:
            try:
                batch_id, records = work_queue.get(timeout=2)
            except queue.Empty:
                # No more work — exit the loop
                break

            if failure_flag.is_set():
                # Another worker failed fatally — drain and stop
                work_queue.task_done()
                continue

            success = write_batch_with_retry(
                records=records,
                mongo_connector=mongo_connector,
                checkpoint_mgr=checkpoint_mgr,
                order_column=order_column,
                retry_count=retry_count,
                backoff_base=backoff_base,
                backoff_max=backoff_max,
                batch_id=batch_id,
            )

            if not success:
                failure_flag.set()

            work_queue.task_done()
    finally:
        mongo_connector.close()
        logger.debug("Worker %d finished.", worker_id)


# ====================================================================== #
#  Main pipeline entry point                                              #
# ====================================================================== #

def run_pipeline(config_path: str = None):
    """
    Execute the full data-migration pipeline.

    Parameters
    ----------
    config_path : str, optional
        Path to the YAML configuration file.
    """
    # ---- 1. Load configuration ----
    cfg = load_config(config_path)
    sql_cfg = cfg["sql"]
    nosql_cfg = cfg["nosql"]
    pipe_cfg = cfg["pipeline"]
    ckpt_cfg = cfg["checkpoint"]
    log_cfg = cfg["logging"]

    # ---- 2. Setup logging ----
    _setup_logging(log_cfg)

    logger.info("=" * 60)
    logger.info("SQL → NoSQL Data Ingestion Pipeline — STARTED")
    logger.info("=" * 60)
    logger.info(
        "Config: batch_size=%d  threads=%d  retries=%d  backoff_base=%ds",
        pipe_cfg["batch_size"],
        pipe_cfg["thread_count"],
        pipe_cfg["retry_count"],
        pipe_cfg["retry_backoff_base"],
    )

    # ---- 3. Initialize components ----
    checkpoint_mgr = CheckpointManager(ckpt_cfg["file"])
    pg_connector = PostgreSQLConnector(
        sql_cfg,
        max_retries=pipe_cfg["retry_count"],
        backoff_base=pipe_cfg["retry_backoff_base"],
    )

    order_column = sql_cfg["order_column"]
    batch_size = pipe_cfg["batch_size"]
    thread_count = pipe_cfg["thread_count"]
    retry_count = pipe_cfg["retry_count"]
    backoff_base = pipe_cfg["retry_backoff_base"]
    backoff_max = pipe_cfg["retry_backoff_max"]

    last_value = checkpoint_mgr.last_migrated_value
    if last_value is not None:
        logger.info("Resuming from checkpoint: %s = %s", order_column, last_value)
    else:
        logger.info("No checkpoint found — starting from the beginning.")

    # ---- 4. Shared state for workers ----
    work_queue = queue.Queue(maxsize=thread_count * 2)  # small buffer
    failure_flag = threading.Event()

    # ---- 5. Start worker threads ----
    workers = []
    for wid in range(thread_count):
        t = threading.Thread(
            target=_worker,
            args=(
                wid,
                work_queue,
                nosql_cfg,
                checkpoint_mgr,
                order_column,
                retry_count,
                backoff_base,
                backoff_max,
                failure_flag,
            ),
            daemon=True,
            name=f"worker-{wid}",
        )
        t.start()
        workers.append(t)

    # ---- 6. Producer loop: fetch batches and enqueue them ----
    batch_id = 0
    total_fetched = 0
    start_time = time.time()

    try:
        while not failure_flag.is_set():
            batch = fetch_batch(
                pg_connector,
                sql_cfg["table"],
                order_column,
                last_value,
                batch_size,
            )
            if not batch:
                logger.info("No more rows to fetch — all data read from SQL.")
                break

            batch_id += 1
            total_fetched += len(batch)
            last_value = max(r[order_column] for r in batch)
            logger.debug(
                "Fetched batch %d (%d records, last %s=%s).",
                batch_id,
                len(batch),
                order_column,
                last_value,
            )
            work_queue.put((batch_id, batch))
    except Exception as exc:
        logger.error("Fatal error during SQL fetch: %s", exc, exc_info=True)
        failure_flag.set()
    finally:
        pg_connector.close()

    # ---- 7. Wait for workers to finish ----
    work_queue.join()
    # Signal workers there is no more data
    for t in workers:
        t.join(timeout=30)

    # ---- 8. Report ----
    elapsed = time.time() - start_time
    total_migrated = checkpoint_mgr.total_migrated

    logger.info("-" * 60)
    if failure_flag.is_set():
        logger.error(
            "Pipeline FINISHED WITH ERRORS. "
            "%d records fetched, %d records migrated in %.1fs.",
            total_fetched,
            total_migrated,
            elapsed,
        )
    else:
        logger.info(
            "Pipeline COMPLETED SUCCESSFULLY. "
            "%d records fetched, %d records migrated in %.1fs.",
            total_fetched,
            total_migrated,
            elapsed,
        )
    logger.info("-" * 60)

    return not failure_flag.is_set()


# ====================================================================== #
#  Logging setup                                                          #
# ====================================================================== #

def _setup_logging(log_cfg: dict):
    """Configure the root logger for the pipeline."""
    level = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)
    fmt = "%(asctime)s [%(levelname)s] %(name)s (%(threadName)s): %(message)s"
    handlers = [logging.StreamHandler()]

    log_file = log_cfg.get("file")
    if log_file:
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))

    logging.basicConfig(level=level, format=fmt, handlers=handlers)
