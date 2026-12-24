"""Extract: download the source CSV files and land them in the bronze layer.

Bronze keeps the data exactly as received (all columns as strings) plus two
metadata columns, partitioned by ingestion date so every run is traceable.
"""
import logging
import shutil
import urllib.request
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import config

log = logging.getLogger(__name__)


def download_sources(landing_dir: Path, local_source_dir: Path | None = None) -> dict[str, Path]:
    """Download each source file (or copy it from a local folder) into landing_dir."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    paths = {}
    for table, file_name in config.SOURCES.items():
        target = landing_dir / file_name
        if local_source_dir and (local_source_dir / file_name).exists():
            shutil.copy(local_source_dir / file_name, target)
        elif not target.exists():
            url = f"{config.SOURCE_BASE_URL}/{file_name}"
            log.info("Downloading %s", url)
            urllib.request.urlretrieve(url, target)
        paths[table] = target
    return paths


def land_bronze(spark: SparkSession, csv_paths: dict[str, Path], ingest_date: str | None = None) -> dict[str, int]:
    """Write every raw CSV to bronze/<table>/ingest_date=YYYY-MM-DD as Parquet."""
    ingest_date = ingest_date or date.today().isoformat()
    counts = {}
    for table, path in csv_paths.items():
        df = (
            spark.read.option("header", True).option("multiLine", True).option("escape", '"')
            .csv(str(path))
            .withColumn("_source_file", F.lit(path.name))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        out = config.BRONZE_DIR / table / f"ingest_date={ingest_date}"
        df.write.mode("overwrite").parquet(str(out))
        counts[table] = df.count()
        log.info("bronze.%s: %s rows", table, counts[table])
    return counts
