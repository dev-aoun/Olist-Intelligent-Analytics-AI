# NB_Olist_GenAI_Validation.py — Phase 10, Notebook 5
# Fabric notebook: verify the five Delta tables, review chunk quality,
# FAISS files and index size, QA-set coverage, retrieval evaluation, and
# extractive factuality. FAILS if any mandatory deliverable is missing or
# incomplete — including an uncurated QA set. That is intentional.

# CELL 1 — Imports and configuration
import os
import json
import uuid
from datetime import datetime, timezone
import faiss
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
INDEX_PATH = os.path.join(
    BASE_PATH,
    "index",
    "review_faiss.index",
)
EMBEDDING_PATH = os.path.join(
    BASE_PATH,
    "embeddings",
    "review_embeddings.npy",
)
MAPPING_PATH = os.path.join(
    BASE_PATH,
    "metadata",
    "review_id_mapping.json",
)
METADATA_PATH = os.path.join(
    BASE_PATH,
    "metadata",
    "index_metadata.json",
)
VALIDATION_RUN_ID = str(uuid.uuid4())
CHECKED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
validation_rows = []
print("Validation run:", VALIDATION_RUN_ID)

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

# CELL 4 — Validate embeddings, mapping and FAISS index
required_files = [
    INDEX_PATH,
    EMBEDDING_PATH,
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
        f"Required RAG files are missing: {missing_files}"
    )
import numpy as np
embedding_matrix = np.load(
    EMBEDDING_PATH
)
faiss_index = faiss.read_index(
    INDEX_PATH
)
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
    index_metadata = json.load(metadata_file)
record_check(
    "embedding_count_matches_chunks",
    int(embedding_matrix.shape[0]) == int(chunk_count),
    int(embedding_matrix.shape[0]),
    int(chunk_count),
    "One embedding per chunk.",
)
record_check(
    "faiss_index_matches_chunks",
    int(faiss_index.ntotal) == int(chunk_count),
    int(faiss_index.ntotal),
    int(chunk_count),
    "One FAISS vector per chunk.",
)
record_check(
    "mapping_count_matches_chunks",
    len(loaded_mapping) == int(chunk_count),
    len(loaded_mapping),
    int(chunk_count),
    "One mapping entry per chunk.",
)
record_check(
    "embedding_dimension_matches_metadata",
    int(embedding_matrix.shape[1]) == int(index_metadata["embedding_dimension"]),
    int(embedding_matrix.shape[1]),
    int(index_metadata["embedding_dimension"]),
    "Embedding dimension must match the saved metadata.",
)
print("Index vectors:", faiss_index.ntotal)
print("Embedding dimension:", int(embedding_matrix.shape[1]))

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
    "NB_Olist_GenAI_Embeddings_Index",
    "NB_Olist_GenAI_RAG_Answering",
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
    "NB_Olist_GenAI_Validation",
    CHECKED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS" if failed_count == 0 else "FAILED",
    int(saved_count),
    "Phase 10 automated validation.",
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
