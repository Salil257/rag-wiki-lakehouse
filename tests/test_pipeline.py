import json
import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from kb_lakehouse import pipeline, search
from kb_lakehouse.storage import LocalStorage

DATA = Path(__file__).parents[1] / "data"
FIRST, SECOND = sorted((DATA / "raw").glob("*.jsonl"))


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def env(spark, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    shutil.copy(FIRST, raw)
    return raw, LocalStorage(spark, tmp_path / "warehouse")


def ask(spark, store, text):
    q = spark.sql("SELECT 'q' AS question_id").withColumn("question", search.F.lit(text))
    return q, search.search(q, store.read("gold_chunks"), store.read("gold_term_index"))


def test_bad_records_are_quarantined_with_reasons(spark, env):
    raw, store = env
    pipeline.run(spark, store, str(raw))
    reasons = [set(r["errors"]) for r in store.read("quarantine_documents").collect()]
    assert len(reasons) == 3
    assert {"missing_body"} in reasons
    assert {"missing_doc_id"} in reasons


def test_every_bronze_row_is_accounted_for(spark, env):
    raw, store = env
    counts = pipeline.run(spark, store, str(raw))
    assert counts["bronze_documents"] == len(FIRST.read_text().splitlines())
    # One valid row is an exact duplicate.
    assert counts["silver_documents"] == counts["bronze_documents"] - 3 - 1


def test_rerun_changes_nothing(spark, env):
    raw, store = env
    assert pipeline.run(spark, store, str(raw)) == pipeline.run(spark, store, str(raw))


def test_second_file_updates_and_retires(spark, env):
    raw, store = env
    pipeline.run(spark, store, str(raw))
    shutil.copy(SECOND, raw)
    pipeline.run(spark, store, str(raw))
    docs = {r["doc_id"]: r for r in store.read("silver_documents").collect()}
    assert docs["POS-003"]["version"] == 2 and "1000 rupees" in docs["POS-003"]["body"]
    assert "POS-090" not in docs
    assert "DEL-004" in docs
    _, res = ask(spark, store, "shift lead PIN for refunds above 500 rupees")
    assert all("above 500" not in r["text"] for r in res.collect())


def test_search_ranks_documents_once(spark, env):
    raw, store = env
    pipeline.run(spark, store, str(raw))
    _, res = ask(spark, store, "espresso machine pressure")
    rows = res.orderBy("rank").collect()
    assert rows[0]["doc_id"] == "EQP-002"
    assert len({r["doc_id"] for r in rows}) == len(rows)
    assert ask(spark, store, "zzzz")[1].count() == 0


def test_prompt_contains_passages_and_ids(spark, env):
    raw, store = env
    pipeline.run(spark, store, str(raw))
    q, res = ask(spark, store, "espresso machine pressure")
    prompt = search.build_prompts(q, res).first()["prompt"]
    assert "[EQP-002]" in prompt and "do not know" in prompt


def test_evaluation_counts_misses(spark):
    q = spark.sql("SELECT * FROM VALUES ('a','x','D1'),('b','y','D2'),('c','z','D3') "
                  "AS t(question_id, question, expected_doc_id)")
    r = spark.sql("SELECT * FROM VALUES ('a',1,'D1'),('b',1,'D9'),('b',2,'D2') "
                  "AS t(question_id, rank, doc_id)")
    m = search.evaluate(q, r).first()
    assert m["questions"] == 3
    assert float(m["hit_at_1"]) == pytest.approx(1 / 3, abs=1e-4)
    assert float(m["hit_at_3"]) == pytest.approx(2 / 3, abs=1e-4)
    assert float(m["mrr_at_3"]) == pytest.approx(0.5, abs=1e-4)


def test_eval_questions_point_at_real_documents():
    ids = {json.loads(x)["doc_id"] for x in FIRST.read_text().splitlines() if x.endswith("}")}
    qs = [json.loads(x) for x in (DATA / "eval_questions.jsonl").read_text().splitlines()]
    assert all(q["expected_doc_id"] in ids for q in qs)
