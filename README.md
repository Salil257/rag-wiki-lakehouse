# RAG Wiki Lakehouse

A PySpark pipeline that turns messy support documents into searchable, cited passages, packaged to run on Databricks with Delta tables.

The scenario is a fictional café chain whose store staff cannot find the right support article quickly. All documents and questions are synthetic. The [scoping brief](docs/scoping.md) covers the problem, success measures and trade-offs.

## How it works

| Layer | Table | What happens |
|---|---|---|
| Bronze | `bronze_documents` | Raw JSON lines are appended. A file that was already loaded is skipped. |
| Quarantine | `quarantine_documents` | Unusable records are kept with the reasons they failed. |
| Silver | `silver_documents` | The latest version of each document is kept. Retired documents are dropped. |
| Gold | `gold_chunks`, `gold_term_index` | Documents are split into passages and indexed for search. |

Search uses BM25 keyword ranking. On Databricks, the retrieved passages can go to a model through `ai_query`, with a prompt that asks for document IDs and tells the model to say when it does not know.

## Run it locally

You need Python 3.10 or later and Java 17.

```bash
pip install -e ".[local]"
python -m kb_lakehouse.cli run
python -m kb_lakehouse.cli ask "Who can approve a refund of 900 rupees?"
python -m kb_lakehouse.cli evaluate
pytest
```

Local runs write Parquet files to `warehouse/`.

## Run it on Databricks

1. In your workspace, create a Git folder from this repository.
2. Open `notebooks/run_on_databricks.py`, attach serverless compute and choose **Run all**.
3. To generate answers, set `answer_model` to a model endpoint available in your workspace.

To deploy it as a job, use the Databricks CLI: `databricks bundle deploy`, then `databricks bundle run knowledge_pipeline`.

**Status:** tested on local Spark 3.5. The Databricks notebook, Delta tables, job and `ai_query` step have not been run in a workspace yet.

## Search quality

| Questions | Hit@1 | Hit@3 | MRR@3 |
|---|---|---|---|
| 20 | 0.75 | 0.80 | 0.77 |

This is a small synthetic set, so treat it as a regression check. The misses are mostly questions that share no words with the right article: "driver" against "rider", or "ill" against "sick". Embedding search is the natural next step, and this score is the baseline to beat.

## Limits

- Silver and gold are rebuilt on every run. That is simple and safe at this size, but a large collection would need incremental merges.
- There are no per-user access rules on documents.
