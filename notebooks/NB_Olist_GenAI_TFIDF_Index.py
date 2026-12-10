# NB_Olist_GenAI_TFIDF_Index.py — Phase 10, Notebook 2 (TF-IDF FALLBACK)
# Use ONLY if HuggingFace stays rate-limited (429) and the multilingual
# model cannot be downloaded. This replaces the embedding + FAISS index
# with a TF-IDF index built locally — no download needed.
# TF-IDF is lexical (word overlap), weaker than semantic embeddings, but
# it works in Portuguese and the evaluation (NB4) and Power BI stay the same.
# Files: /lakehouse/default/Files/phase_10_genai/tfidf/

# CELL 1 — Imports and configuration
import os
import json
import uuid
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import joblib
import scipy.sparse
from sklearn.feature_extraction.text import TfidfVectorizer
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
)

CHUNK_TABLE = "genai_review_chunks"
BASE_PATH = "/lakehouse/default/Files/phase_10_genai"
TFIDF_DIR = os.path.join(BASE_PATH, "tfidf")
MATRIX_PATH = os.path.join(TFIDF_DIR, "tfidf_matrix.npz")
VECTORIZER_PATH = os.path.join(TFIDF_DIR, "tfidf_vectorizer.joblib")
MAPPING_PATH = os.path.join(TFIDF_DIR, "review_id_mapping.json")
METADATA_PATH = os.path.join(TFIDF_DIR, "tfidf_metadata.json")
RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
print("TF-IDF index run:", RUN_ID)

# CELL 2 — Load chunks
chunks_df = spark.table(CHUNK_TABLE)
chunks_pdf = chunks_df.select(
    "chunk_id",
    "review_record_key",
    "chunk_text",
).orderBy(
    "chunk_id"
).toPandas()
if chunks_pdf.empty:
    raise ValueError("No review chunks found.")
if chunks_pdf["chunk_id"].duplicated().any():
    raise ValueError("chunk_id must be unique.")
if chunks_pdf["review_record_key"].isna().any():
    raise ValueError("A chunk has no review_record_key.")
chunks_pdf["chunk_text"] = (
    chunks_pdf["chunk_text"]
    .fillna("")
    .astype(str)
)
chunks_pdf = chunks_pdf[
    chunks_pdf["chunk_text"].str.strip().ne("")
].reset_index(drop=True)
if chunks_pdf.empty:
    raise ValueError("No non-empty chunks are available.")
print("Chunks to index:", len(chunks_pdf))

# CELL 3 — Fit TF-IDF and transform chunks
vectorizer = TfidfVectorizer(
    lowercase=True,
    ngram_range=(1, 2),
    max_features=50000,
    min_df=2,
    sublinear_tf=True,
)
tfidf_matrix = vectorizer.fit_transform(
    chunks_pdf["chunk_text"].tolist()
)
print("TF-IDF matrix shape:", tfidf_matrix.shape)
print("Vocabulary size:", len(vectorizer.vocabulary_))

# CELL 4 — Save matrix, vectorizer and mapping
os.makedirs(TFIDF_DIR, exist_ok=True)
scipy.sparse.save_npz(MATRIX_PATH, tfidf_matrix)
joblib.dump(vectorizer, VECTORIZER_PATH)
mapping_records = []
for position, row in chunks_pdf.iterrows():
    mapping_records.append({
        "matrix_position": int(position),
        "chunk_id": str(row["chunk_id"]),
        "review_record_key": str(row["review_record_key"]),
    })
with open(
    MAPPING_PATH,
    "w",
    encoding="utf-8",
) as mapping_file:
    json.dump(
        mapping_records,
        mapping_file,
        ensure_ascii=False,
        indent=2,
    )
tfidf_metadata = {
    "method": "tfidf",
    "ngram_range": [1, 2],
    "max_features": 50000,
    "min_df": 2,
    "sublinear_tf": True,
    "vocabulary_size": int(len(vectorizer.vocabulary_)),
    "vector_count": int(tfidf_matrix.shape[0]),
    "chunk_count": int(len(chunks_pdf)),
    "run_id": RUN_ID,
    "created_at": datetime.now(timezone.utc).isoformat(),
}
with open(
    METADATA_PATH,
    "w",
    encoding="utf-8",
) as metadata_file:
    json.dump(
        tfidf_metadata,
        metadata_file,
        ensure_ascii=False,
        indent=2,
    )
print("Saved matrix:", MATRIX_PATH)
print("Saved vectorizer:", VECTORIZER_PATH)
print("Saved mapping:", MAPPING_PATH)
print("Saved metadata:", METADATA_PATH)

# CELL 5 — Verification
if not os.path.exists(MATRIX_PATH):
    raise FileNotFoundError("TF-IDF matrix was not saved.")
if not os.path.exists(VECTORIZER_PATH):
    raise FileNotFoundError("TF-IDF vectorizer was not saved.")
if not os.path.exists(MAPPING_PATH):
    raise FileNotFoundError("TF-IDF mapping was not saved.")
if not os.path.exists(METADATA_PATH):
    raise FileNotFoundError("TF-IDF metadata was not saved.")
loaded_matrix = scipy.sparse.load_npz(MATRIX_PATH)
loaded_vectorizer = joblib.load(VECTORIZER_PATH)
with open(
    MAPPING_PATH,
    "r",
    encoding="utf-8",
) as mapping_file:
    loaded_mapping = json.load(mapping_file)
if int(loaded_matrix.shape[0]) != len(chunks_pdf):
    raise AssertionError("Saved TF-IDF row count mismatch.")
if len(loaded_mapping) != len(chunks_pdf):
    raise AssertionError("Saved mapping count mismatch.")
if len(loaded_vectorizer.vocabulary_) == 0:
    raise AssertionError("Vectorizer vocabulary is empty.")
print("PASS: TF-IDF index saved and verified.")
print("Rows:", int(loaded_matrix.shape[0]))
print("Columns:", int(loaded_matrix.shape[1]))

# CELL 6 — Run log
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
    "NB_Olist_GenAI_TFIDF_Index",
    STARTED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    int(loaded_matrix.shape[0]),
    "TF-IDF index built and saved (fallback, no model download).",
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
print("PASS: TF-IDF execution logged.")
