"""
checkpoint_manager.py
=====================
Manages the migration checkpoint so the pipeline can resume from
the last successfully processed record after a crash or restart.

The checkpoint is stored as a JSON file with the structure::

    {
        "last_migrated_value": <value>,
        "total_migrated":     <int>,
        "updated_at":         "<ISO-8601 timestamp>"
    }

Thread Safety
-------------
All public methods acquire an internal ``threading.Lock`` so that
multiple worker threads can safely update the checkpoint concurrently.
"""

import json
import os
import threading
from datetime import datetime, timezone


class CheckpointManager:
    """Persist and retrieve the last successfully migrated checkpoint value."""

    def __init__(self, checkpoint_path: str):
        """
        Parameters
        ----------
        checkpoint_path : str
            Path to the JSON checkpoint file.
        """
        self._path = checkpoint_path
        self._lock = threading.Lock()
        self._last_value = None
        self._total_migrated = 0

        # Load existing checkpoint (if any) from disk
        self._load()

    # ------------------------------------------------------------------ #
    #  Public API                                                         #
    # ------------------------------------------------------------------ #

    @property
    def last_migrated_value(self):
        """Return the last successfully migrated order-column value."""
        with self._lock:
            return self._last_value

    @property
    def total_migrated(self) -> int:
        """Return the running count of migrated records."""
        with self._lock:
            return self._total_migrated

    def update(self, value, batch_count: int):
        """
        Record a new checkpoint after a batch has been written successfully.

        Parameters
        ----------
        value
            The maximum ``order_column`` value in the batch that was just
            migrated (e.g., a primary-key integer or timestamp string).
        batch_count : int
            Number of records in the batch.
        """
        with self._lock:
            # Only advance the checkpoint — never go backwards
            if self._last_value is None or value > self._last_value:
                self._last_value = value
            self._total_migrated += batch_count
            self._save()

    def reset(self):
        """Delete the checkpoint file so migration restarts from scratch."""
        with self._lock:
            self._last_value = None
            self._total_migrated = 0
            if os.path.isfile(self._path):
                os.remove(self._path)

    # ------------------------------------------------------------------ #
    #  Internal helpers                                                   #
    # ------------------------------------------------------------------ #

    def _load(self):
        """Load checkpoint from disk (called once during ``__init__``)."""
        if not os.path.isfile(self._path):
            return
        try:
            with open(self._path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self._last_value = data.get("last_migrated_value")
            self._total_migrated = data.get("total_migrated", 0)
        except (json.JSONDecodeError, OSError):
            # Corrupt checkpoint — start fresh
            self._last_value = None
            self._total_migrated = 0

    def _save(self):
        """Persist the current checkpoint to disk (caller holds the lock)."""
        data = {
            "last_migrated_value": self._last_value,
            "total_migrated": self._total_migrated,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        tmp_path = self._path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, default=str)
        # Atomic rename to prevent partial writes
        os.replace(tmp_path, self._path)
