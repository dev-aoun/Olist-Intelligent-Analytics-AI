# NB_Olist_GenAI_Embeddings_Index.py — Phase 10, Notebook 2
# Fabric notebook: embed each chunk with the multilingual sentence-transformer
# model and build a cosine-similarity FAISS index. The index stores positions,
# not review IDs — a separate mapping file preserves the link back to
# chunk_id and review_record_key.
# Files: /lakehouse/default/Files/phase_10_genai/{embeddings,index,metadata}/

# CELL 1 — Imports and configuration
import os
import json
import uuid
import shutil
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import faiss
from sentence_transformers import SentenceTransformer
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
)

CHUNK_TABLE = "genai_review_chunks"
# Local copy uploaded to Lakehouse Files because HuggingFace Hub was
# rate-limited (429) on 2026-12-10. Original Hub name:
# "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2".
MODEL_NAME = "/lakehouse/default/Files/phase_10_genai/model"
BATCH_SIZE = 64
BASE_PATH = "/lakehouse/default/Files/phase_10_genai"
EMBEDDING_PATH = os.path.join(
    BASE_PATH,
    "embeddings",
    "review_embeddings.npy",
)
INDEX_PATH = os.path.join(
    BASE_PATH,
    "index",
    "review_faiss.index",
)
MAPPING_PATH = os.path.join(
    BASE_PATH,
    "metadata",
    "review_id_mapping.json",
)
INDEX_METADATA_PATH = os.path.join(
    BASE_PATH,
    "metadata",
    "index_metadata.json",
)
RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
print("Embeddings run:", RUN_ID)
print("Model:", MODEL_NAME)

# CELL 2 — Load chunks and model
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
embedding_model = SentenceTransformer(MODEL_NAME)
print("Chunks to embed:", len(chunks_pdf))
print("Embedding model:", MODEL_NAME)

# CELL 3 — Generate embeddings
embedding_matrix = embedding_model.encode(
    chunks_pdf["chunk_text"].tolist(),
    batch_size=BATCH_SIZE,
    show_progress_bar=True,
    convert_to_numpy=True,
    normalize_embeddings=True,
)
embedding_matrix = np.asarray(
    embedding_matrix,
    dtype=np.float32,
)
if embedding_matrix.ndim != 2:
    raise ValueError("Embedding matrix must be two-dimensional.")
if embedding_matrix.shape[0] != len(chunks_pdf):
    raise ValueError("Embedding count does not match chunk count.")
if not np.isfinite(embedding_matrix).all():
    raise ValueError("Embedding matrix contains non-finite values.")
print("Embedding matrix shape:", embedding_matrix.shape)

# CELL 4 — Build FAISS index
embedding_dimension = int(embedding_matrix.shape[1])
faiss_index = faiss.IndexFlatIP(
    embedding_dimension
)
faiss_index.add(
    embedding_matrix
)
if faiss_index.ntotal != len(chunks_pdf):
    raise ValueError(
        "FAISS index size does not match embedding count."
    )
print("FAISS index vectors:", faiss_index.ntotal)
print("Embedding dimension:", embedding_dimension)

# CELL 5 — Save embeddings, index and mapping
os.makedirs(os.path.dirname(EMBEDDING_PATH), exist_ok=True)
os.makedirs(os.path.dirname(INDEX_PATH), exist_ok=True)
os.makedirs(os.path.dirname(MAPPING_PATH), exist_ok=True)
np.save(
    EMBEDDING_PATH,
    embedding_matrix,
)
faiss.write_index(
    faiss_index,
    INDEX_PATH,
)
mapping_records = []
for position, row in chunks_pdf.iterrows():
    mapping_records.append({
        "faiss_position": int(position),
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
index_metadata = {
    "model_name": MODEL_NAME,
    "similarity": "cosine_similarity_via_normalized_inner_product",
    "embedding_dimension": embedding_dimension,
    "vector_count": int(faiss_index.ntotal),
    "chunk_count": int(len(chunks_pdf)),
    "run_id": RUN_ID,
    "created_at": datetime.now(timezone.utc).isoformat(),
}
with open(
    INDEX_METADATA_PATH,
    "w",
    encoding="utf-8",
) as metadata_file:
    json.dump(
        index_metadata,
        metadata_file,
        ensure_ascii=False,
        indent=2,
    )
print("Saved embeddings:", EMBEDDING_PATH)
print("Saved index:", INDEX_PATH)
print("Saved mapping:", MAPPING_PATH)
print("Saved metadata:", INDEX_METADATA_PATH)

# CELL 6 — Verification
if not os.path.exists(EMBEDDING_PATH):
    raise FileNotFoundError("Embedding file was not saved.")
if not os.path.exists(INDEX_PATH):
    raise FileNotFoundError("FAISS index was not saved.")
if not os.path.exists(MAPPING_PATH):
    raise FileNotFoundError("FAISS mapping was not saved.")
if not os.path.exists(INDEX_METADATA_PATH):
    raise FileNotFoundError("Index metadata was not saved.")
loaded_embeddings = np.load(
    EMBEDDING_PATH
)
loaded_index = faiss.read_index(
    INDEX_PATH
)
with open(
    MAPPING_PATH,
    "r",
    encoding="utf-8",
) as mapping_file:
    loaded_mapping = json.load(mapping_file)
if loaded_embeddings.shape[0] != len(chunks_pdf):
    raise AssertionError("Saved embedding count mismatch.")
if loaded_index.ntotal != len(chunks_pdf):
    raise AssertionError("Saved FAISS index count mismatch.")
if len(loaded_mapping) != len(chunks_pdf):
    raise AssertionError("Saved mapping count mismatch.")
if len({
    item["review_record_key"]
    for item in loaded_mapping
}) == 0:
    raise AssertionError("Mapping has no review records.")
if loaded_embeddings.shape[1] != embedding_dimension:
    raise AssertionError("Saved embedding dimension mismatch.")
print("PASS: embeddings, FAISS index and mapping saved and verified.")
print("Vectors:", loaded_index.ntotal)
print("Dimension:", embedding_dimension)

# CELL 7 — Run log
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
    "NB_Olist_GenAI_Embeddings_Index",
    STARTED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    int(loaded_index.ntotal),
    "Multilingual embeddings and FAISS index saved.",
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
print("PASS: embedding execution logged.")
