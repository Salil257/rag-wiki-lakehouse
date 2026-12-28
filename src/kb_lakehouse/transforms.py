"""Pure DataFrame transformations.

Only native Spark functions are used (no RDDs, no cache, no Python UDFs), so the
same code can run on local Spark and on Databricks serverless compute.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DOC_SCHEMA = (
    "doc_id string, version int, title string, category string, "
    "status string, updated_at string, body string"
)
STOPWORDS = (
    "a an and are as at be by can did do does for from has have how i if in is it "
    "my no not of on or our should so that the then there this to was we what when "
    "where which who why will with you your"
).split()


def parse_bronze(bronze: DataFrame) -> DataFrame:
    """Parse raw JSON lines and list every reason a record cannot be used."""
    parsed = bronze.select(
        "source_file", "raw", F.from_json("raw", DOC_SCHEMA).alias("d")
    ).select("source_file", "raw", "d.*")

    def blank(name):
        return F.coalesce(F.trim(F.col(name)), F.lit("")) == ""

    checks = [
        F.when(blank("doc_id"), F.lit("missing_doc_id")),
        F.when(F.col("version").isNull(), F.lit("missing_version")),
        F.when(blank("title"), F.lit("missing_title")),
        F.when(
            blank("body") & (F.coalesce("status", F.lit("")) != "retired"),
            F.lit("missing_body"),
        ),
        F.when(
            ~F.coalesce("status", F.lit("")).isin("active", "retired"),
            F.lit("bad_status"),
        ),
    ]
    return parsed.withColumn("errors", F.array_compact(F.array(*checks)))


def to_quarantine(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.size("errors") > 0).select("source_file", "raw", "errors")


def to_silver(parsed: DataFrame) -> DataFrame:
    """Keep the latest version of each document and drop retired ones."""
    latest = Window.partitionBy("doc_id").orderBy(
        F.col("version").desc(), F.col("source_file").desc(), F.col("raw").desc()
    )
    return (
        parsed.where(F.size("errors") == 0)
        .withColumn("rn", F.row_number().over(latest))
        .where((F.col("rn") == 1) & (F.col("status") == "active"))
        .select(
            "doc_id",
            "version",
            F.trim("title").alias("title"),
            F.lower(F.trim("category")).alias("category"),
            F.to_date("updated_at").alias("updated_at"),
            F.trim("body").alias("body"),
        )
    )


def to_chunks(silver: DataFrame) -> DataFrame:
    """One passage per paragraph, with the title kept for context."""
    return (
        silver.select(
            "doc_id", "version", "title", "category",
            F.posexplode(F.split("body", r"\n\s*\n")).alias("chunk_no", "text"),
        )
        .withColumn("text", F.trim("text"))
        .where(F.col("text") != "")
        .withColumn(
            "chunk_id",
            F.sha2(F.concat_ws("|", "doc_id", "version", "chunk_no", "text"), 256),
        )
    )


def tokens(column):
    """Lowercase, split on punctuation, drop stopwords, trim plural 's'."""
    words = F.split(F.lower(F.regexp_replace(column, r"[^A-Za-z0-9]+", " ")), " ")
    kept = F.filter(words, lambda w: (F.length(w) > 1) & ~w.isin(STOPWORDS))
    return F.transform(kept, lambda w: F.regexp_replace(w, r"(?<=[a-z]{3})s$", ""))


def to_term_index(chunks: DataFrame) -> DataFrame:
    """Term frequencies per passage: the table that search reads."""
    return (
        chunks.withColumn("terms", tokens(F.concat_ws(" ", "title", "text")))
        .withColumn("chunk_len", F.size("terms"))
        .select("chunk_id", "chunk_len", F.explode("terms").alias("term"))
        .groupBy("chunk_id", "chunk_len", "term")
        .agg(F.count("*").alias("tf"))
    )
