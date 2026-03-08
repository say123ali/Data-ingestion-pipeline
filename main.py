"""
main.py
=======
Entry point for the SQL → NoSQL Data Ingestion Pipeline.

Usage
-----
    python main.py                  # Use default config.yaml
    python main.py --config my.yaml # Use a custom config file
    python main.py --reset          # Delete checkpoint and start fresh

Exit Codes
----------
    0 — Pipeline completed successfully.
    1 — Pipeline completed with errors (some batches failed).
    2 — Pipeline could not start (config / connection error).
"""

import argparse
import sys
import os


def main():
    parser = argparse.ArgumentParser(
        description="SQL → NoSQL Data Ingestion Pipeline",
    )
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to the YAML configuration file (default: config.yaml).",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Delete the checkpoint file and restart migration from scratch.",
    )
    args = parser.parse_args()

    # Change working directory to the script's directory so that
    # relative paths (config.yaml, checkpoint.json) resolve correctly.
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    # --- Optional: reset checkpoint ---
    if args.reset:
        from config_loader import load_config
        from checkpoint_manager import CheckpointManager

        cfg = load_config(args.config)
        ckpt = CheckpointManager(cfg["checkpoint"]["file"])
        ckpt.reset()
        print("✅ Checkpoint has been reset.  Run again without --reset to migrate.")
        sys.exit(0)

    # --- Run the pipeline ---
    try:
        from pipeline import run_pipeline

        success = run_pipeline(config_path=args.config)
        sys.exit(0 if success else 1)

    except FileNotFoundError as exc:
        print(f"❌ Configuration error: {exc}", file=sys.stderr)
        sys.exit(2)
    except Exception as exc:
        print(f"❌ Fatal error: {exc}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
