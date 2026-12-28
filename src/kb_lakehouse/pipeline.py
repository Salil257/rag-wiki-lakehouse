"""Bronze, silver and gold steps."""
from pyspark.sql import functions as F

from . import transforms as t

TABLES = ["bronze_documents", "quarantine_documents", "silver_documents",
          "gold_chunks", "gold_term_index"]


def ingest(spark, store, raw_path):
    """Append files not seen before, so a rerun never loads a file twice."""
    raw = spark.read.text(raw_path).select(
        F.col("_metadata.file_name").alias("source_file"), F.col("value").alias("raw")
    ).where(F.trim("value") != "").withColumn("ingested_at", F.current_timestamp())
    if store.exists("bronze_documents"):
        seen = store.read("bronze_documents").select("source_file").distinct()
        raw = raw.join(seen, "source_file", "left_anti")
    store.append(raw, "bronze_documents")


def run(spark, store, raw_path):
    """Load new files and rebuild the downstream tables. Returns row counts."""
    ingest(spark, store, raw_path)
    parsed = t.parse_bronze(store.read("bronze_documents"))
    store.overwrite(t.to_quarantine(parsed), "quarantine_documents")
    store.overwrite(t.to_silver(parsed), "silver_documents")
    store.overwrite(t.to_chunks(store.read("silver_documents")), "gold_chunks")
    store.overwrite(t.to_term_index(store.read("gold_chunks")), "gold_term_index")
    return {name: store.read(name).count() for name in TABLES}
