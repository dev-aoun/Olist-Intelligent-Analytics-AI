# NB_Olist_GenAI_RAG_Evaluation.py — Phase 10, Notebook 4
# Fabric notebook: evaluate retrieval using the curated relevant review keys
# and verify whether every answer sentence is an exact extract from a cited
# review. FAILS until the QA set is manually curated — that is intentional.
# Output: genai_rag_evaluation (append).

# CELL 1 — Imports and configuration
import json
import re
import uuid
import numpy as np
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType,
)

QA_TABLE = "genai_rag_qa_pairs"
CHUNK_TABLE = "genai_review_chunks"
OUTPUT_TABLE = "genai_rag_evaluation"
EVALUATION_RUN_ID = str(uuid.uuid4())
EVALUATED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
TOP_K = 10
print("Evaluation run:", EVALUATION_RUN_ID)

# CELL 2 — Load curated QA and review text
qa_pdf = spark.table(QA_TABLE).toPandas()
chunks_pdf = spark.table(CHUNK_TABLE).select(
    "review_record_key",
    "chunk_text",
).toPandas()
if qa_pdf.empty:
    raise ValueError("QA table is empty.")
if chunks_pdf.empty:
    raise ValueError("Review chunk table is empty.")
required_qa_columns = [
    "qa_id",
    "question",
    "expected_answer",
    "relevant_review_record_keys",
    "retrieved_review_record_keys",
    "answer_text",
    "cited_review_record_keys",
]
missing_columns = [
    column_name
    for column_name in required_qa_columns
    if column_name not in qa_pdf.columns
]
if missing_columns:
    raise ValueError(
        f"QA table missing columns: {missing_columns}"
    )
uncurated = qa_pdf[
    qa_pdf["expected_answer"].isna()
    | qa_pdf["relevant_review_record_keys"].isna()
]
if not uncurated.empty:
    raise ValueError(
        "QA set is not curated yet. Fill expected_answer and "
        f"relevant_review_record_keys for: {list(uncurated['qa_id'])}"
    )
review_text_lookup = {}
for row in chunks_pdf.to_dict("records"):
    key = str(row["review_record_key"])
    review_text_lookup.setdefault(key, []).append(str(row["chunk_text"]))
print("Curated QA pairs:", len(qa_pdf))
print("Reviews in lookup:", len(review_text_lookup))

# CELL 3 — Define retrieval metrics
def parse_key_list(value):
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value]
    parsed = json.loads(str(value))
    if not isinstance(parsed, list):
        raise ValueError("Review key field must contain a JSON list.")
    return [str(item) for item in parsed]


def calculate_recall_at_k(retrieved_keys, relevant_keys, k):
    relevant_set = set(relevant_keys)
    if not relevant_set:
        raise ValueError("Relevant review key set is empty.")
    retrieved_set = set(retrieved_keys[:k])
    return len(
        retrieved_set.intersection(relevant_set)
    ) / len(relevant_set)


def calculate_reciprocal_rank(retrieved_keys, relevant_keys):
    relevant_set = set(relevant_keys)
    for rank, review_key in enumerate(
        retrieved_keys,
        start=1,
    ):
        if review_key in relevant_set:
            return 1.0 / rank
    return 0.0


def calculate_ndcg_at_10(retrieved_keys, relevant_keys):
    relevant_set = set(relevant_keys)
    dcg = 0.0
    for rank, review_key in enumerate(
        retrieved_keys[:10],
        start=1,
    ):
        if review_key in relevant_set:
            dcg += 1.0 / np.log2(rank + 1)
    ideal_hits = min(len(relevant_set), 10)
    idcg = sum(
        1.0 / np.log2(rank + 1)
        for rank in range(1, ideal_hits + 1)
    )
    if idcg == 0:
        return 0.0
    return dcg / idcg


print("Retrieval metric functions defined.")

# CELL 4 — Define sentence-level extractive factuality check
# A sentence counts as supported only when:
# 1. It includes a [review_record_key: ...] citation.
# 2. That key is in the QA row's cited key list.
# 3. The sentence text, after normalizing whitespace and case, appears
#    exactly in one of the cited review's stored chunks.
def normalize_sentence(text):
    return re.sub(
        r"\s+",
        " ",
        str(text).strip(),
    ).casefold()


def check_answer_factuality(
    answer_text,
    cited_keys,
    review_text_lookup,
):
    lines = [
        line.strip()
        for line in str(answer_text).splitlines()
        if line.strip()
    ]
    if not lines:
        return 0, 0, 0.0, "NO_ANSWER"
    supported_count = 0
    unsupported_count = 0
    cited_set = set(cited_keys)
    for line in lines:
        citation_match = re.search(
            r"\[review_record_key:\s*([^\]]+)\]",
            line,
        )
        if citation_match is None:
            unsupported_count += 1
            continue
        key = citation_match.group(1).strip()
        if key not in cited_set:
            unsupported_count += 1
            continue
        sentence = re.sub(
            r"\[review_record_key:\s*[^\]]+\]",
            "",
            line,
        ).strip()
        norm_sentence = normalize_sentence(sentence)
        chunks = review_text_lookup.get(key, [])
        found = any(
            norm_sentence in normalize_sentence(chunk)
            for chunk in chunks
        )
        if found:
            supported_count += 1
        else:
            unsupported_count += 1
    total = supported_count + unsupported_count
    rate = supported_count / total if total > 0 else 0.0
    if unsupported_count == 0:
        status = "SUPPORTED"
    elif supported_count > 0:
        status = "PARTIAL"
    else:
        status = "UNSUPPORTED"
    return total, unsupported_count, rate, status


print("Factuality check defined.")

# CELL 5 — Evaluate every curated QA pair
evaluation_rows = []
for row in qa_pdf.itertuples(index=False):
    relevant_keys = parse_key_list(
        row.relevant_review_record_keys
    )
    retrieved_keys = parse_key_list(
        row.retrieved_review_record_keys
    )
    cited_keys = parse_key_list(
        row.cited_review_record_keys
    )
    if not relevant_keys:
        raise ValueError(
            f"{row.qa_id} has no relevant review keys."
        )
    recall_5 = calculate_recall_at_k(
        retrieved_keys,
        relevant_keys,
        5,
    )
    recall_10 = calculate_recall_at_k(
        retrieved_keys,
        relevant_keys,
        10,
    )
    reciprocal_rank = calculate_reciprocal_rank(
        retrieved_keys,
        relevant_keys,
    )
    ndcg_10 = calculate_ndcg_at_10(
        retrieved_keys,
        relevant_keys,
    )
    sentence_count, unsupported_count, factuality_rate, factuality_status = (
        check_answer_factuality(
            row.answer_text,
            cited_keys,
            review_text_lookup,
        )
    )
    evaluation_rows.append((
        EVALUATION_RUN_ID,
        EVALUATED_AT,
        str(row.qa_id),
        float(recall_5),
        float(recall_10),
        float(reciprocal_rank),
        float(ndcg_10),
        int(sentence_count),
        int(unsupported_count),
        float(factuality_rate),
        str(factuality_status),
    ))
print("QA pairs evaluated:", len(evaluation_rows))

# CELL 6 — Save evaluation results with explicit schema
evaluation_schema = StructType([
    StructField("evaluation_run_id", StringType(), False),
    StructField("evaluated_at", TimestampType(), False),
    StructField("qa_id", StringType(), False),
    StructField("recall_at_5", DoubleType(), False),
    StructField("recall_at_10", DoubleType(), False),
    StructField("reciprocal_rank", DoubleType(), False),
    StructField("ndcg_at_10", DoubleType(), False),
    StructField("answer_sentence_count", IntegerType(), False),
    StructField("unsupported_sentence_count", IntegerType(), False),
    StructField("factuality_rate", DoubleType(), False),
    StructField("factuality_status", StringType(), False),
])
evaluation_sdf = spark.createDataFrame(
    evaluation_rows,
    schema=evaluation_schema,
)
(
    evaluation_sdf.write
    .format("delta")
    .mode("append")
    .saveAsTable(OUTPUT_TABLE)
)
print("Saved:", OUTPUT_TABLE)

# CELL 7 — Verification and aggregate metrics
saved_all = spark.table(OUTPUT_TABLE)
saved_evaluation = saved_all.filter(
    saved_all["evaluation_run_id"] == EVALUATION_RUN_ID
)
saved_count = saved_evaluation.count()
if saved_count != len(qa_pdf):
    raise AssertionError(
        "Saved evaluation row count does not match curated QA count."
    )
invalid_metric_count = saved_evaluation.filter(
    (saved_evaluation["recall_at_5"] < 0)
    | (saved_evaluation["recall_at_5"] > 1)
    | (saved_evaluation["recall_at_10"] < 0)
    | (saved_evaluation["recall_at_10"] > 1)
    | (saved_evaluation["reciprocal_rank"] < 0)
    | (saved_evaluation["reciprocal_rank"] > 1)
    | (saved_evaluation["ndcg_at_10"] < 0)
    | (saved_evaluation["ndcg_at_10"] > 1)
    | (saved_evaluation["factuality_rate"] < 0)
    | (saved_evaluation["factuality_rate"] > 1)
).count()
if invalid_metric_count > 0:
    raise AssertionError("Evaluation metrics outside [0, 1].")
unsupported_total = (
    saved_evaluation
    .agg({"unsupported_sentence_count": "sum"})
    .first()[0]
)
sentence_total = (
    saved_evaluation
    .agg({"answer_sentence_count": "sum"})
    .first()[0]
)
agg_row = saved_evaluation.agg(
    F.avg("recall_at_5").alias("mean_recall_at_5"),
    F.avg("recall_at_10").alias("mean_recall_at_10"),
    F.avg("reciprocal_rank").alias("mean_reciprocal_rank"),
    F.avg("ndcg_at_10").alias("mean_ndcg_at_10"),
    F.avg("factuality_rate").alias("mean_factuality_rate"),
).first()
print("Evaluation rows:", saved_count)
print("Mean Recall@5:", round(float(agg_row["mean_recall_at_5"]), 4))
print("Mean Recall@10:", round(float(agg_row["mean_recall_at_10"]), 4))
print("Mean MRR:", round(float(agg_row["mean_reciprocal_rank"]), 4))
print("Mean nDCG@10:", round(float(agg_row["mean_ndcg_at_10"]), 4))
print("Mean factuality rate:", round(float(agg_row["mean_factuality_rate"]), 4))
print("Unsupported sentences:", unsupported_total, "/", sentence_total)
print("PASS: RAG evaluation saved and verified.")

# CELL 8 — Run log
rag_run_log_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("rows_written", IntegerType(), False),
    StructField("details", StringType(), True),
])
rag_log_row = [(
    EVALUATION_RUN_ID,
    "NB_Olist_GenAI_RAG_Evaluation",
    EVALUATED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    int(saved_count),
    "Retrieval metrics and extractive factuality checks completed.",
)]
rag_log_df = spark.createDataFrame(
    rag_log_row,
    schema=rag_run_log_schema,
)
(
    rag_log_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("genai_rag_run_log")
)
print("PASS: evaluation execution logged.")
