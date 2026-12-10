# NB_Olist_GenAI_Review_Preparation.py — Phase 10, Notebook 1
# Fabric notebook: extract review messages, join actual late-delivery labels,
# clean conservatively, split long reviews into sentence-based chunks.
# Output: genai_review_chunks (overwrite — rebuilds from source each run).

# CELL 1 — Imports and configuration
import re
import uuid
import hashlib
import pandas as pd
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
)

REVIEWS_TABLE = "fact_order_reviews"
ORDERS_TABLE = "fact_orders"
OUTPUT_TABLE = "genai_review_chunks"
CHUNK_SIZE = 700
CHUNK_OVERLAP_SENTENCES = 1
RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
print("Preparation run:", RUN_ID)

# CELL 2 — Verify source columns
reviews_df = spark.table(REVIEWS_TABLE)
orders_df = spark.table(ORDERS_TABLE)
required_review_columns = [
    "review_record_key",
    "order_id",
    "review_score",
    "review_comment_message",
    "review_creation_date",
]
required_order_columns = [
    "order_id",
    "late_delivery_flag",
]
missing_review_columns = [
    column_name
    for column_name in required_review_columns
    if column_name not in reviews_df.columns
]
missing_order_columns = [
    column_name
    for column_name in required_order_columns
    if column_name not in orders_df.columns
]
if missing_review_columns:
    raise ValueError(f"Missing review columns: {missing_review_columns}")
if missing_order_columns:
    raise ValueError(f"Missing order columns: {missing_order_columns}")
print("Source columns verified.")

# CELL 3 — Select review messages and join delivery truth
review_source = reviews_df.select(
    "review_record_key",
    "order_id",
    "review_score",
    "review_comment_message",
    "review_creation_date",
)
order_source = orders_df.select(
    "order_id",
    "late_delivery_flag",
)
if order_source.groupBy("order_id").count().filter(
    F.col("count") > 1
).limit(1).count() > 0:
    raise ValueError(
        "fact_orders has duplicate order_id values; "
        "the review join would multiply records."
    )
joined_df = review_source.join(
    order_source,
    on="order_id",
    how="left",
)
joined_df = joined_df.filter(
    F.col("review_comment_message").isNotNull()
)
joined_df = joined_df.withColumn(
    "review_comment_message",
    F.trim(F.col("review_comment_message")),
)
joined_df = joined_df.filter(
    F.length(F.col("review_comment_message")) > 0
)
print("Joined rows with non-empty message:", joined_df.count())

# CELL 4 — Convert to Pandas for chunking
review_pdf = joined_df.select(
    "review_record_key",
    "order_id",
    "review_score",
    "late_delivery_flag",
    "review_comment_message",
    "review_creation_date",
).toPandas()
if review_pdf.empty:
    raise ValueError("No review messages with text were found.")
review_pdf["review_comment_message"] = (
    review_pdf["review_comment_message"]
    .fillna("")
    .astype(str)
)
review_pdf["review_record_key"] = (
    review_pdf["review_record_key"].astype(str)
)
review_pdf["order_id"] = review_pdf["order_id"].astype(str)
print("Review records ready for chunking:", len(review_pdf))

# CELL 5 — Define sentence splitting and chunking
def split_into_sentences(text):
    cleaned = re.sub(r"\s+", " ", str(text)).strip()
    if not cleaned:
        return []
    sentences = re.split(
        r"(?<=[.!?])\s+",
        cleaned,
    )
    return [
        sentence.strip()
        for sentence in sentences
        if sentence.strip()
    ]


def build_review_chunks(text, chunk_size, overlap_sentences):
    sentences = split_into_sentences(text)
    if not sentences:
        return []
    chunks = []
    current = []
    for sentence in sentences:
        trial = " ".join(current + [sentence])
        if current and len(trial) > chunk_size:
            chunks.append(" ".join(current))
            keep = current[-overlap_sentences:] if overlap_sentences > 0 else []
            current = keep + [sentence]
        else:
            current.append(sentence)
    if current:
        chunks.append(" ".join(current))
    return chunks


print("Chunking functions defined. Chunk size:", CHUNK_SIZE)

# CELL 6 — Build chunk records
def to_int_or_none(value):
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        return None
    return int(value)


def to_str_or_none(value):
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        return None
    return str(value)


processed_at = datetime.now(timezone.utc).replace(tzinfo=None)
chunk_rows = []
for row in review_pdf.itertuples(index=False):
    review_key = str(row.review_record_key)
    review_chunks = build_review_chunks(
        row.review_comment_message,
        CHUNK_SIZE,
        CHUNK_OVERLAP_SENTENCES,
    )
    if not review_chunks:
        continue
    total_chunks = len(review_chunks)
    late_flag = to_int_or_none(row.late_delivery_flag)
    review_score = to_int_or_none(row.review_score)
    creation_str = to_str_or_none(row.review_creation_date)
    for chunk_index, chunk_text in enumerate(review_chunks):
        chunk_identity = review_key + "::" + str(chunk_index)
        chunk_id = hashlib.sha256(
            chunk_identity.encode("utf-8")
        ).hexdigest()
        chunk_rows.append((
            chunk_id,
            review_key,
            str(row.order_id),
            review_score,
            late_flag,
            creation_str,
            chunk_index,
            total_chunks,
            chunk_text,
            len(chunk_text),
            processed_at,
        ))
print("Chunk rows built:", len(chunk_rows))

# CELL 7 — Save with explicit schema
chunk_schema = StructType([
    StructField("chunk_id", StringType(), False),
    StructField("review_record_key", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("review_score", IntegerType(), True),
    StructField("late_delivery_flag", IntegerType(), True),
    StructField("review_creation_date", StringType(), True),
    StructField("chunk_index", IntegerType(), False),
    StructField("chunk_count", IntegerType(), False),
    StructField("chunk_text", StringType(), False),
    StructField("char_count", IntegerType(), False),
    StructField("processed_at", TimestampType(), False),
])
chunk_sdf = spark.createDataFrame(
    chunk_rows,
    schema=chunk_schema,
)
(
    chunk_sdf.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(OUTPUT_TABLE)
)
print("Saved table:", OUTPUT_TABLE)

# CELL 8 — Verification
saved_chunks = spark.table(OUTPUT_TABLE)
saved_chunk_count = saved_chunks.count()
unique_chunk_count = (
    saved_chunks
    .select("chunk_id")
    .distinct()
    .count()
)
unique_review_count = (
    saved_chunks
    .select("review_record_key")
    .distinct()
    .count()
)
empty_chunk_count = saved_chunks.filter(
    F.length(F.trim(F.col("chunk_text"))) == 0
).count()
invalid_late_flag_count = saved_chunks.filter(
    F.col("late_delivery_flag").isNotNull()
    & ~F.col("late_delivery_flag").isin(0, 1)
).count()
print("Saved chunks:", saved_chunk_count)
print("Unique chunk_id:", unique_chunk_count)
print("Unique review records:", unique_review_count)
print("Empty chunks:", empty_chunk_count)
print("Invalid late flags:", invalid_late_flag_count)
if saved_chunk_count != len(chunk_rows):
    raise AssertionError("Saved chunk count does not match created count.")
if unique_chunk_count != saved_chunk_count:
    raise AssertionError("chunk_id values are not unique.")
if unique_review_count == 0:
    raise AssertionError("No source review records were retained.")
if empty_chunk_count > 0:
    raise AssertionError("Empty chunks were saved.")
if invalid_late_flag_count > 0:
    raise AssertionError("Invalid late_delivery_flag values were saved.")
print("PASS: review preparation saved and verified.")

# CELL 9 — Run log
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
    "NB_Olist_GenAI_Review_Preparation",
    STARTED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    int(saved_chunk_count),
    "Review messages prepared and sentence-chunked.",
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
print("PASS: preparation execution logged.")
