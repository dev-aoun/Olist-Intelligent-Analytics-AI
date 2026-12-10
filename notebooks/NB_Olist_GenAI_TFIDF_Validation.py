# NB_Olist_GenAI_TFIDF_Validation.py — Phase 10, Notebook 5 (TF-IDF FALLBACK)
# Use ONLY with the TF-IDF fallback path (NB_Olist_GenAI_TFIDF_Index +
# NB_Olist_GenAI_TFIDF_Answering). Validates the TF-IDF artifacts instead
# of the FAISS files. All other checks are identical to
# NB_Olist_GenAI_Validation. FAILS if any mandatory deliverable is missing
# or incomplete — including an uncurated QA set. That is intentional.

# CELL 1 — Imports and configuration
import os
import json
import uuid
from datetime import datetime, timezone
import scipy.sparse
import joblib
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
)

CHUNK_TABLE = "genai_review_chunks"
QA_TABLE = "genai_rag_qa_pairs"
EVALUATION_TABLE = "genai_rag_evaluation"
RUN_LOG_TABLE = "genai_rag_run_log"
VALIDATION_TABLE = "genai_phase10_validation_results"
BASE_PATH = "/lakehouse/default/Files/phase_10_genai"
TFIDF_DIR = os.path.join(BASE_PATH, "tfidf")
MATRIX_PATH = os.path.join(TFIDF_DIR, "tfidf_matrix.npz")
VECTORIZER_PATH = os.path.join(TFIDF_DIR, "tfidf_vectorizer.joblib")
MAPPING_PATH = os.path.join(TFIDF_DIR, "review_id_mapping.json")
METADATA_PATH = os.path.join(TFIDF_DIR, "tfidf_metadata.json")
VALIDATION_RUN_ID = str(uuid.uuid4())
CHECKED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
validation_rows = []
print("Validation run (TF-IDF):", VALIDATION_RUN_ID)

# CELL 2 — Define validation helper
def record_check(
    check_name,
    passed,
    observed_value,
    expected_value,
    details,
):
    validation_rows.append((
        VALIDATION_RUN_ID,
        CHECKED_AT,
        str(check_name),
        "PASS" if passed else "FAIL",
        str(observed_value),
        str(expected_value),
        str(details),
    ))


print("Validation helper defined.")

# CELL 3 — Validate tables and review chunks
required_tables = [
    CHUNK_TABLE,
    QA_TABLE,
    EVALUATION_TABLE,
    RUN_LOG_TABLE,
]
available_tables = {
    table.name
    for table in spark.catalog.listTables()
}
for table_name in required_tables:
    exists = table_name in available_tables
    record_check(
        "table_exists_" + table_name,
        exists,
        exists,
        True,
        "Required Phase 10 Delta table.",
    )
if CHUNK_TABLE not in available_tables:
    raise AssertionError("Review chunk table is missing.")
chunks_df = spark.table(CHUNK_TABLE)
chunk_count = chunks_df.count()
unique_chunk_count = (
    chunks_df
    .select("chunk_id")
    .distinct()
    .count()
)
unique_review_count = (
    chunks_df
    .select("review_record_key")
    .distinct()
    .count()
)
empty_chunk_count = chunks_df.filter(
    F.length(F.trim(F.col("chunk_text"))) == 0
).count()
record_check(
    "chunk_count_positive",
    chunk_count > 0,
    chunk_count,
    "> 0",
    "Review chunks were built.",
)
record_check(
    "chunk_ids_unique",
    unique_chunk_count == chunk_count,
    unique_chunk_count,
    chunk_count,
    "chunk_id values must be unique.",
)
record_check(
    "chunks_have_source_reviews",
    unique_review_count > 0,
    unique_review_count,
    "> 0",
    "Chunks must trace back to source review records.",
)
record_check(
    "no_empty_chunks",
    empty_chunk_count == 0,
    empty_chunk_count,
    0,
    "No empty chunk_text values allowed.",
)

# CELL 4 — Validate TF-IDF matrix, vectorizer and mapping
required_files = [
    MATRIX_PATH,
    VECTORIZER_PATH,
    MAPPING_PATH,
    METADATA_PATH,
]
for file_path in required_files:
    file_exists = os.path.exists(file_path)
    record_check(
        "file_exists_" + os.path.basename(file_path),
        file_exists,
        file_exists,
        True,
        file_path,
    )
missing_files = [
    file_path
    for file_path in required_files
    if not os.path.exists(file_path)
]
if missing_files:
    raise AssertionError(
        f"Required TF-IDF files are missing: {missing_files}"
    )
tfidf_matrix = scipy.sparse.load_npz(MATRIX_PATH)
tfidf_vectorizer = joblib.load(VECTORIZER_PATH)
with open(
    MAPPING_PATH,
    "r",
    encoding="utf-8",
) as mapping_file:
    loaded_mapping = json.load(mapping_file)
with open(
    METADATA_PATH,
    "r",
    encoding="utf-8",
) as metadata_file:
    tfidf_metadata = json.load(metadata_file)
record_check(
    "tfidf_rows_match_chunks",
    int(tfidf_matrix.shape[0]) == int(chunk_count),
    int(tfidf_matrix.shape[0]),
    int(chunk_count),
    "One TF-IDF row per chunk.",
)
record_check(
    "mapping_count_matches_chunks",
    len(loaded_mapping) == int(chunk_count),
    len(loaded_mapping),
    int(chunk_count),
    "One mapping entry per chunk.",
)
record_check(
    "tfidf_vocabulary_nonempty",
    len(tfidf_vectorizer.vocabulary_) > 0,
    len(tfidf_vectorizer.vocabulary_),
    "> 0",
    "Vectorizer vocabulary must not be empty.",
)
record_check(
    "tfidf_method_recorded",
    tfidf_metadata.get("method") == "tfidf",
    tfidf_metadata.get("method"),
    "tfidf",
    "Metadata must record the TF-IDF fallback method.",
)
print("TF-IDF rows:", int(tfidf_matrix.shape[0]))
print("Vocabulary size:", len(tfidf_vectorizer.vocabulary_))

# CELL 5 — Validate QA and evaluation
qa_df = spark.table(QA_TABLE)
evaluation_df = spark.table(EVALUATION_TABLE)
qa_count = qa_df.count()
unique_qa_count = qa_df.select("qa_id").distinct().count()
record_check(
    "qa_set_minimum_size",
    qa_count >= 15,
    qa_count,
    "At least 15",
    "The manually curated QA set must contain at least 15 questions.",
)
record_check(
    "qa_ids_unique",
    unique_qa_count == qa_count,
    unique_qa_count,
    qa_count,
    "QA identifiers must be unique.",
)
uncurated_qa_count = qa_df.filter(
    F.col("expected_answer").isNull()
    | F.col("relevant_review_record_keys").isNull()
).count()
record_check(
    "qa_set_curated",
    uncurated_qa_count == 0,
    uncurated_qa_count,
    0,
    "Each QA question needs an expected answer and relevant review keys.",
)
evaluation_count = evaluation_df.count()
record_check(
    "evaluation_rows_exist",
    evaluation_count > 0,
    evaluation_count,
    "> 0",
    "Retrieval evaluation must have run.",
)
invalid_metric_count = evaluation_df.filter(
    (F.col("recall_at_5") < 0)
    | (F.col("recall_at_5") > 1)
    | (F.col("recall_at_10") < 0)
    | (F.col("recall_at_10") > 1)
    | (F.col("reciprocal_rank") < 0)
    | (F.col("reciprocal_rank") > 1)
    | (F.col("ndcg_at_10") < 0)
    | (F.col("ndcg_at_10") > 1)
    | (F.col("factuality_rate") < 0)
    | (F.col("factuality_rate") > 1)
).count()
record_check(
    "evaluation_metrics_in_range",
    invalid_metric_count == 0,
    invalid_metric_count,
    0,
    "All evaluation metrics must be in [0, 1].",
)
run_log_df = spark.table(RUN_LOG_TABLE)
for notebook_name in [
    "NB_Olist_GenAI_Review_Preparation",
    "NB_Olist_GenAI_TFIDF_Index",
    "NB_Olist_GenAI_TFIDF_Answering",
    "NB_Olist_GenAI_RAG_Evaluation",
]:
    logged = run_log_df.filter(
        (F.col("notebook_name") == notebook_name)
        & (F.col("status") == "SUCCESS")
    ).count() > 0
    record_check(
        "run_log_success_" + notebook_name,
        logged,
        logged,
        True,
        "Notebook must have a SUCCESS run-log entry.",
    )

# CELL 6 — Save validation results
validation_schema = StructType([
    StructField("validation_run_id", StringType(), False),
    StructField("checked_at", TimestampType(), False),
    StructField("check_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("observed_value", StringType(), True),
    StructField("expected_value", StringType(), True),
    StructField("details", StringType(), True),
])
validation_sdf = spark.createDataFrame(
    validation_rows,
    schema=validation_schema,
)
(
    validation_sdf.write
    .format("delta")
    .mode("append")
    .saveAsTable(VALIDATION_TABLE)
)
print("Saved:", VALIDATION_TABLE)

# CELL 7 — Final PASS/FAIL verification
saved_validation = spark.table(VALIDATION_TABLE).filter(
    F.col("validation_run_id") == VALIDATION_RUN_ID
)
saved_count = saved_validation.count()
if saved_count != len(validation_rows):
    raise AssertionError(
        "Saved validation count does not match executed checks."
    )
failed_count = saved_validation.filter(
    F.col("status") == "FAIL"
).count()
passed_count = saved_validation.filter(
    F.col("status") == "PASS"
).count()
display(saved_validation.orderBy("status", "check_name"))
print("Validation checks:", saved_count)
print("PASS:", passed_count)
print("FAIL:", failed_count)

# Run log BEFORE the raise, so failed validation runs are logged as FAILED.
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
    VALIDATION_RUN_ID,
    "NB_Olist_GenAI_TFIDF_Validation",
    CHECKED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS" if failed_count == 0 else "FAILED",
    int(saved_count),
    "Phase 10 automated validation (TF-IDF fallback).",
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
print("PASS: validation execution logged.")
if failed_count > 0:
    raise AssertionError(
        f"Phase 10 validation failed: {failed_count} checks failed."
    )
print("PASS: Phase 10 validation completed.")
