
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT_DIR = ROOT / "reports" / "tables"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

files = sorted(RAW_DIR.glob("*.csv"))

if len(files) != 9:
    raise RuntimeError(
        f"Expected 9 CSV files, found {len(files)}."
    )

dictionary = []

for path in files:
    df = pd.read_csv(path, low_memory=False)

    for column in df.columns:
        series = df[column]

        examples = (
            series.dropna()
            .astype(str)
            .drop_duplicates()
            .head(3)
            .tolist()
        )

        dictionary.append({
            "table_name": path.stem,
            "column_name": column,
            "detected_dtype": str(series.dtype),
            "non_null_count": int(series.notna().sum()),
            "missing_count": int(series.isna().sum()),
            "missing_percent": round(
                series.isna().mean() * 100, 2
            ),
            "distinct_values": int(series.nunique()),
            "example_values": " | ".join(examples),
        })

result = pd.DataFrame(dictionary)

result.to_csv(
    OUTPUT_DIR / "phase_2_data_dictionary.csv",
    index=False
)

print("\n========== DATA DICTIONARY ==========")
print(f"Tables: {result['table_name'].nunique()}")
print(f"Total columns: {len(result)}")
print(result.to_string(index=False))

print("\nData dictionary saved successfully.")
