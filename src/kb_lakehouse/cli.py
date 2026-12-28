"""Local commands: run, ask and evaluate."""
import argparse

from pyspark.sql import SparkSession

from . import pipeline, search
from .storage import LocalStorage


def main():
    p = argparse.ArgumentParser(prog="kb_lakehouse")
    p.add_argument("--warehouse", default="warehouse")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("run").add_argument("--raw", default="data/raw")
    sub.add_parser("ask").add_argument("question")
    sub.add_parser("evaluate").add_argument("--questions", default="data/eval_questions.jsonl")
    args = p.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("kb-lakehouse")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    store = LocalStorage(spark, args.warehouse)

    if args.command == "run":
        for name, rows in pipeline.run(spark, store, args.raw).items():
            print(f"{name:24}{rows:>6}")
        return
    chunks, index = store.read("gold_chunks"), store.read("gold_term_index")
    if args.command == "ask":
        q = spark.range(1).selectExpr("'q' AS question_id").withColumn(
            "question", search.F.lit(args.question))
        rows = search.search(q, chunks, index).orderBy("rank").collect()
        if not rows:
            print("No matching passages.")
        for r in rows:
            print(f"{r['rank']}. [{r['doc_id']} v{r['version']}] {r['title']} "
                  f"(score {r['score']:.2f})\n   {r['text']}\n")
    else:
        q = spark.read.json(args.questions)
        results = search.search(q, chunks, index)
        m = search.evaluate(q, results).first()
        print(f"questions {m['questions']}  hit@1 {m['hit_at_1']:.2f}  "
              f"hit@3 {m['hit_at_3']:.2f}  mrr@3 {m['mrr_at_3']:.2f}")
        top = results.where("rank = 1").select("question_id", search.F.col("doc_id").alias("got"))
        for r in (q.join(top, "question_id", "left").where("got IS NULL OR got != expected_doc_id")
                  .orderBy("question_id").collect()):
            print(f"  not first: {r['question']} (expected {r['expected_doc_id']}, got {r['got']})")


if __name__ == "__main__":
    main()
