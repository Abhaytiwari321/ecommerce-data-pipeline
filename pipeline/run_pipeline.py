"""Run the pipeline end to end, or one step at a time (this is what the Airflow tasks call).

    python -m pipeline.run_pipeline                 # all steps
    python -m pipeline.run_pipeline --step silver   # a single step
"""
import argparse
import json
import logging
import time
from pathlib import Path

from pipeline import config, extract, load, quality, transform_gold, transform_silver
from pipeline.spark import get_spark

STEPS = ["extract", "silver", "quality_silver", "gold", "quality_gold", "load_postgres", "load_duckdb"]
log = logging.getLogger("pipeline")


def run_step(step: str, ingest_date: str | None = None, local_source_dir: str | None = None):
    if step == "extract":
        paths = extract.download_sources(config.DATA_DIR / "landing", Path(local_source_dir) if local_source_dir else None)
        return extract.land_bronze(get_spark(), paths, ingest_date)
    if step == "silver":
        return transform_silver.build_silver(get_spark())
    if step == "quality_silver":
        return len(quality.assert_quality(get_spark(), "silver"))
    if step == "gold":
        return transform_gold.build_gold(get_spark())
    if step == "quality_gold":
        return len(quality.assert_quality(get_spark(), "gold"))
    if step == "load_postgres":
        return load.load_postgres()
    if step == "load_duckdb":
        return load.load_duckdb()
    raise ValueError(f"Unknown step {step}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--step", choices=STEPS)
    parser.add_argument("--ingest-date")
    parser.add_argument("--local-source-dir", help="use already-downloaded CSVs instead of the internet")
    parser.add_argument("--skip-postgres", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

    steps = [args.step] if args.step else STEPS
    if args.skip_postgres:
        steps = [s for s in steps if s != "load_postgres"]
    summary = {}
    for step in steps:
        t0 = time.time()
        log.info("=== %s ===", step)
        summary[step] = {"result": run_step(step, args.ingest_date, args.local_source_dir),
                         "seconds": round(time.time() - t0, 1)}
    config.REPORTS_DIR.mkdir(exist_ok=True)
    (config.REPORTS_DIR / "last_run.json").write_text(json.dumps(summary, indent=2, default=str))
    log.info("Pipeline finished: %s", json.dumps({k: v["seconds"] for k, v in summary.items()}))


if __name__ == "__main__":
    main()
