# NB_Olist_GenAI_TFIDF_Answering.py — Phase 10, Notebook 3 (TF-IDF FALLBACK)
# Use ONLY with NB_Olist_GenAI_TFIDF_Index (the TF-IDF fallback path).
# Retrieval uses TF-IDF cosine similarity instead of the FAISS index.
# Everything else is identical to NB_Olist_GenAI_RAG_Answering: 15 questions,
# extractive answers with review_record_key citations, curation-preserving save.
# Output: genai_rag_qa_pairs (overwrite, but preserves curated fields).

# CELL 1 — Imports and configuration
import os
import json
import re
import uuid
import pandas as pd
from datetime import datetime, timezone
import numpy as np
import joblib
import scipy.sparse
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
)

CHUNK_TABLE = "genai_review_chunks"
QA_TABLE = "genai_rag_qa_pairs"
BASE_PATH = "/lakehouse/default/Files/phase_10_genai"
TFIDF_DIR = os.path.join(BASE_PATH, "tfidf")
MATRIX_PATH = os.path.join(TFIDF_DIR, "tfidf_matrix.npz")
VECTORIZER_PATH = os.path.join(TFIDF_DIR, "tfidf_vectorizer.joblib")
MAPPING_PATH = os.path.join(TFIDF_DIR, "review_id_mapping.json")
TOP_K = 10
RUN_ID = str(uuid.uuid4())
PROCESSED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
print("TF-IDF answering run:", RUN_ID)

# CELL 2 — Load vectorizer, matrix, mapping and review chunks
for required_path in [
    MATRIX_PATH,
    VECTORIZER_PATH,
    MAPPING_PATH,
]:
    if not os.path.exists(required_path):
        raise FileNotFoundError(
            f"Required TF-IDF file is missing: {required_path}"
        )
tfidf_vectorizer = joblib.load(VECTORIZER_PATH)
tfidf_matrix = scipy.sparse.load_npz(MATRIX_PATH)
with open(
    MAPPING_PATH,
    "r",
    encoding="utf-8",
) as mapping_file:
    mapping_records = json.load(mapping_file)
mapping_by_position = {
    int(item["matrix_position"]): item
    for item in mapping_records
}
chunks_pdf = spark.table(CHUNK_TABLE).select(
    "chunk_id",
    "review_record_key",
    "chunk_text",
).toPandas()
chunks_by_id = {
    str(row["chunk_id"]): row
    for row in chunks_pdf.to_dict("records")
}
print("TF-IDF matrix shape:", tfidf_matrix.shape)
print("Chunks loaded:", len(chunks_pdf))

# CELL 3 — Define starter questions
qa_questions = [
    (
        "QA01",
        "Why do customers give low ratings when their orders arrive late?"
    ),
    (
        "QA02",
        "What problems do customers mention about delivery delays?"
    ),
    (
        "QA03",
        "What do customers say about damaged products?"
    ),
    (
        "QA04",
        "What complaints do customers make about product quality?"
    ),
    (
        "QA05",
        "What do customers say about packaging?"
    ),
    (
        "QA06",
        "What delivery or shipping problems appear in customer reviews?"
    ),
    (
        "QA07",
        "What do customers say about sellers and communication?"
    ),
    (
        "QA08",
        "What positive experiences do customers describe?"
    ),
    (
        "QA09",
        "What do customers complain about when an order is incomplete?"
    ),
    (
        "QA10",
        "What do customers say about wrong products being delivered?"
    ),
    (
        "QA11",
        "What do customers say about refunds and returns?"
    ),
    (
        "QA12",
        "What do customers say about delivery tracking?"
    ),
    (
        "QA13",
        "What do customers say when the product differs from its description?"
    ),
    (
        "QA14",
        "What do customers say about customer service response time?"
    ),
    (
        "QA15",
        "What do customers say about late delivery and damaged products together?"
    ),
]
print("Starter questions:", len(qa_questions))

# CELL 4 — Define retrieval and extractive answer functions
def split_answer_sentences(text):
    sentences = re.split(
        r"(?<=[.!?])\s+",
        str(text).strip(),
    )
    return [
        sentence.strip()
        for sentence in sentences
        if sentence.strip()
    ]


def retrieve_reviews(question, top_k):
    query_vector = tfidf_vectorizer.transform([question])
    # TF-IDF vectors are L2-normalized, so the dot product is cosine similarity.
    scores = tfidf_matrix.dot(query_vector.T).toarray().ravel()
    top_positions = np.argsort(-scores)[:top_k]
    results = []
    for position in top_positions:
        position = int(position)
        item = mapping_by_position.get(position)
        if item is None:
            continue
        chunk = chunks_by_id.get(str(item["chunk_id"]))
        if chunk is None:
            continue
        results.append({
            "score": float(scores[position]),
            "chunk_id": str(item["chunk_id"]),
            "review_record_key": str(item["review_record_key"]),
            "chunk_text": str(chunk["chunk_text"]),
        })
    # Deduplicate by review record, keep the highest-ranked chunk per
    # review, preserve retrieval order (needed for MRR / nDCG).
    unique_results = []
    seen_review_keys = set()
    for result in results:
        review_key = result["review_record_key"]
        if review_key in seen_review_keys:
            continue
        seen_review_keys.add(review_key)
        unique_results.append(result)
    return unique_results


def build_extractive_answer(retrieved, max_sentences=5):
    lines = []
    cited_keys = []
    for result in retrieved:
        if len(lines) >= max_sentences:
            break
        sentences = split_answer_sentences(result["chunk_text"])
        if not sentences:
            continue
        sentence = sentences[0]
        lines.append(
            sentence
            + " [review_record_key: "
            + result["review_record_key"]
            + "]"
        )
        cited_keys.append(result["review_record_key"])
    if not lines:
        return "", [], "NO_EVIDENCE"
    return "\n".join(lines), cited_keys, "EXTRACTIVE_EVIDENCE"


print("Retrieval and answer functions defined.")

# CELL 5 — Retrieve and answer the starter questions
qa_rows = []
for qa_id, question in qa_questions:
    retrieved = retrieve_reviews(
        question,
        TOP_K,
    )
    answer_text, cited_keys, answer_status = (
        build_extractive_answer(retrieved)
    )
    retrieved_keys = [
        result["review_record_key"]
        for result in retrieved
    ]
    qa_rows.append((
        qa_id,
        question,
        None,
        None,
        json.dumps(retrieved_keys),
        answer_text,
        json.dumps(cited_keys),
        answer_status,
        RUN_ID,
        PROCESSED_AT,
    ))
print("Questions processed:", len(qa_rows))
print(
    "Questions with retrieved evidence:",
    sum(
        1
        for row in qa_rows
        if row[7] == "EXTRACTIVE_EVIDENCE"
    ),
)

# CELL 6 — Save QA pairs with explicit schema (preserves curation)
qa_schema = StructType([
    StructField("qa_id", StringType(), False),
    StructField("question", StringType(), False),
    StructField("expected_answer", StringType(), True),
    StructField("relevant_review_record_keys", StringType(), True),
    StructField("retrieved_review_record_keys", StringType(), False),
    StructField("answer_text", StringType(), False),
    StructField("cited_review_record_keys", StringType(), False),
    StructField("answer_status", StringType(), False),
    StructField("retrieval_run_id", StringType(), False),
    StructField("processed_at", TimestampType(), False),
])


def not_null(value):
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        return False
    return True


existing_by_id = {}
if QA_TABLE in {
    table.name
    for table in spark.catalog.listTables()
}:
    existing_qa = spark.table(
        QA_TABLE
    ).select(
        "qa_id",
        "expected_answer",
        "relevant_review_record_keys",
    ).toPandas()
    for row in existing_qa.to_dict("records"):
        existing_by_id[str(row["qa_id"])] = row
preserved_rows = []
for row in qa_rows:
    previous = existing_by_id.get(str(row[0]))
    if previous is not None:
        if not_null(previous["expected_answer"]):
            row = (
                row[:2]
                + (previous["expected_answer"],)
                + row[3:]
            )
        if not_null(previous["relevant_review_record_keys"]):
            row = (
                row[:3]
                + (previous["relevant_review_record_keys"],)
                + row[4:]
            )
    preserved_rows.append(row)
qa_sdf = spark.createDataFrame(
    preserved_rows,
    schema=qa_schema,
)
(
    qa_sdf.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(QA_TABLE)
)
print("Saved:", QA_TABLE)

# CELL 7 — Verification
saved_qa = spark.table(QA_TABLE)
qa_count = saved_qa.count()
unique_qa_count = (
    saved_qa
    .select("qa_id")
    .distinct()
    .count()
)
missing_answer_count = saved_qa.filter(
    saved_qa["answer_text"].isNull()
).count()
if qa_count != len(qa_questions):
    raise AssertionError("Saved QA count does not match seed count.")
if unique_qa_count != len(qa_questions):
    raise AssertionError("QA IDs are not unique.")
if missing_answer_count > 0:
    raise AssertionError("Some QA rows have no answer text.")
print("PASS: TF-IDF question retrieval and answer generation verified.")
print("QA rows:", qa_count)
print(
    "Answers with evidence:",
    saved_qa.filter(
        saved_qa["answer_status"] == "EXTRACTIVE_EVIDENCE"
    ).count(),
)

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
    RUN_ID,
    "NB_Olist_GenAI_TFIDF_Answering",
    PROCESSED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    int(qa_count),
    "Starter QA questions retrieved (TF-IDF) and answered with extractive citations.",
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
print("PASS: TF-IDF answering execution logged.")
