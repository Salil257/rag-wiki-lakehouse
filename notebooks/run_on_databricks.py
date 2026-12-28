# Databricks notebook source
# MAGIC %md
# MAGIC # Support knowledge pipeline
# MAGIC Copies the sample files to a Unity Catalog volume, builds the Delta tables and measures search quality.
# MAGIC Set `answer_model` to a model endpoint in your workspace to generate cited answers as well.

# COMMAND ----------
import shutil
import sys
from pathlib import Path

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "support_kb")
dbutils.widgets.text("answer_model", "")
schema = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
model = dbutils.widgets.get("answer_model").strip()

repo = Path.cwd().parent
sys.path.insert(0, str(repo / "src"))
from kb_lakehouse import pipeline, search
from kb_lakehouse.storage import DeltaStorage

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.landing")
landing = Path("/Volumes") / schema.replace(".", "/") / "landing"
(landing / "raw").mkdir(exist_ok=True)
for f in (repo / "data" / "raw").glob("*.jsonl"):
    shutil.copyfile(f, landing / "raw" / f.name)
shutil.copyfile(repo / "data" / "eval_questions.jsonl", landing / "eval_questions.jsonl")

# COMMAND ----------
store = DeltaStorage(spark, schema)
print(pipeline.run(spark, store, str(landing / "raw")))

# COMMAND ----------
questions = spark.read.json(str(landing / "eval_questions.jsonl"))
results = search.search(questions, store.read("gold_chunks"), store.read("gold_term_index"))
display(search.evaluate(questions, results))
display(results.orderBy("question_id", "rank"))

# COMMAND ----------
if model:
    from pyspark.sql import functions as F

    prompts = search.build_prompts(questions, results).limit(5)
    endpoint = model.replace("'", "")
    display(prompts.select("question", F.expr(f"ai_query('{endpoint}', prompt)").alias("answer")))
