"""BM25 search, retrieval evaluation and grounded prompt building in Spark."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .transforms import tokens

K1, B = 1.5, 0.75


def search(questions: DataFrame, chunks: DataFrame, index: DataFrame, k=3) -> DataFrame:
    """Return the best passage from each of the top k documents per question.

    `questions` needs the columns question_id and question.
    """
    stats = chunks.agg(F.count("*").alias("n_chunks")).crossJoin(
        index.select("chunk_id", "chunk_len").distinct().agg(
            F.avg("chunk_len").alias("avg_len")
        )
    )
    doc_freq = index.groupBy("term").agg(F.count("*").alias("df"))
    terms = questions.select(
        "question_id", F.explode(F.array_distinct(tokens(F.col("question")))).alias("term")
    )
    idf = F.log(1 + (F.col("n_chunks") - F.col("df") + 0.5) / (F.col("df") + 0.5))
    norm = K1 * (1 - B + B * F.col("chunk_len") / F.col("avg_len"))
    scored = (
        terms.join(index, "term")
        .join(doc_freq, "term")
        .crossJoin(stats)
        .withColumn("s", idf * F.col("tf") * (K1 + 1) / (F.col("tf") + norm))
        .groupBy("question_id", "chunk_id")
        .agg(F.sum("s").alias("score"))
        .join(chunks, "chunk_id")
    )
    order = [F.col("score").desc(), F.col("chunk_id")]
    per_doc = Window.partitionBy("question_id", "doc_id").orderBy(*order)
    per_question = Window.partitionBy("question_id").orderBy(*order)
    return (
        scored.withColumn("r", F.row_number().over(per_doc))
        .where("r = 1")
        .withColumn("rank", F.row_number().over(per_question))
        .where(F.col("rank") <= k)
        .select("question_id", "rank", "score", "doc_id", "version", "title", "text")
    )


def evaluate(questions: DataFrame, results: DataFrame) -> DataFrame:
    """Hit@1, Hit@3 and MRR@3 against the expected document of each question."""
    hits = results.select("question_id", "rank", F.col("doc_id").alias("expected_doc_id"))
    return questions.join(hits, ["question_id", "expected_doc_id"], "left").agg(
        F.count("*").alias("questions"),
        F.avg(F.when(F.col("rank") == 1, 1.0).otherwise(0.0)).alias("hit_at_1"),
        F.avg(F.when(F.col("rank") <= 3, 1.0).otherwise(0.0)).alias("hit_at_3"),
        F.avg(F.coalesce(1 / F.col("rank"), F.lit(0.0))).alias("mrr_at_3"),
    )


def build_prompts(questions: DataFrame, results: DataFrame) -> DataFrame:
    """Build one prompt per question that limits the model to retrieved passages."""
    passage = F.concat(F.lit("["), "doc_id", F.lit("] "), "title", F.lit(": "), "text")
    context = (
        results.withColumn("p", F.struct("rank", passage.alias("passage")))
        .groupBy("question_id")
        .agg(F.sort_array(F.collect_list("p")).alias("ps"))
        .select("question_id", F.concat_ws("\n\n", "ps.passage").alias("context"))
    )
    return questions.join(context, "question_id").select(
        "question_id",
        "question",
        F.concat(
            F.lit(
                "Answer the store manager's question using only the passages below. "
                "Cite the document ID in square brackets after each fact. If the "
                "passages do not contain the answer, say you do not know.\n\n"
            ),
            "context", F.lit("\n\nQuestion: "), "question",
        ).alias("prompt"),
    )
