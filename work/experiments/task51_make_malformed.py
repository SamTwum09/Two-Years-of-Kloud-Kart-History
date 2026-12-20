"""Task 5.1 negative-test harness (test evidence, not pipeline code).
COPIES a few raw dev files into /tmp/kk_51/<case>/ and damages only the copies. The raw folder is
only read (shutil.copy2 + pyarrow reads). Refuses to write anywhere outside /tmp/kk_51.
Cases:
  clean       7 untouched copies (one per variant): the gate must PASS
  A_renamed   legacy clickstream copy with price_ghs renamed to price_cedis   (required test 1)
  B_type      orders v2 copy with unit_price_ghs stored as double             (required test 2)
  C_values    invalid values: bad CSV date/int/timestamp, unknown event_type, malformed customer_id (extra)
  D_unknown   an unknown file and an impossible folder date (extra)
  E_fields    corrections CSV with one row carrying an extra field (final review R-3: must FAIL)
"""

import csv
import os
import shutil

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# NOTE (run 2): pq.read_table() on a path inside key=value folders adds those folder names as columns;
# run 1 wrote them back into the copies. ParquetFile(...).read() reads the file alone.

RAW = "/home/jovyan/data/dev"
OUT = "/tmp/kk_51"
SAMPLES = [
    "clickstream/year=2024/month=10/part-00000.parquet",
    "clickstream/ingest_date=2025-07-14/mb-00000.parquet",
    "orders/export_date=2024-11-02/part-00000.parquet",
    "orders/export_date=2025-08-02/part-00000.parquet",
    "reference/products.parquet",
    "reference/promotions.csv",
    "corrections/finance_corrections.csv",
]


def dst(case, rel):
    p = os.path.realpath(os.path.join(OUT, case, rel))
    assert p.startswith(OUT + "/"), p
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p


def copy_case(case):
    for rel in SAMPLES:
        shutil.copy2(os.path.join(RAW, rel), dst(case, rel))


def rewrite_csv(case, rel, edits):  # edits: {(row_index, column): new_value}
    p = dst(case, rel)
    rows = list(csv.reader(open(p, newline="", encoding="utf-8")))
    for (i, col), val in edits.items():
        rows[i][rows[0].index(col)] = val
    with open(p, "w", newline="", encoding="utf-8") as fh:
        csv.writer(fh).writerows(rows)


assert not os.path.exists(OUT), f"{OUT} already exists; remove it first"
for c in ("clean", "A_renamed", "B_type", "C_values", "D_unknown", "E_fields"):
    copy_case(c)

t = pq.ParquetFile(dst("A_renamed", SAMPLES[0])).read()  # file only: no folder-name columns
pq.write_table(
    t.rename_columns(["price_cedis" if n == "price_ghs" else n for n in t.column_names]), dst("A_renamed", SAMPLES[0])
)

t = pq.ParquetFile(dst("B_type", SAMPLES[3])).read()  # file only: no folder-name columns
i = t.column_names.index("unit_price_ghs")
pq.write_table(t.set_column(i, "unit_price_ghs", pc.cast(t.column(i), pa.float64())), dst("B_type", SAMPLES[3]))

rewrite_csv("C_values", SAMPLES[6], {(1, "raised_on"): "2026-13-45", (2, "line_no"): "two"})
rewrite_csv("C_values", SAMPLES[5], {(1, "starts_at_local"): "2024/10/07 20:00"})
t = pq.ParquetFile(dst("C_values", SAMPLES[1])).read()  # file only: no folder-name columns
i = t.column_names.index("event_type")
pq.write_table(
    t.set_column(i, "event_type", pa.array(["checkout"] + t.column(i).to_pylist()[1:], pa.string())),
    dst("C_values", SAMPLES[1]),
)
t = pq.ParquetFile(dst("C_values", SAMPLES[3])).read()  # file only: no folder-name columns
i = t.column_names.index("customer_id")
pq.write_table(
    t.set_column(i, "customer_id", pa.array(["X0012345"] + t.column(i).to_pylist()[1:], pa.string())),
    dst("C_values", SAMPLES[3]),
)

open(dst("D_unknown", "clickstream/README.txt"), "w").write("not a data file\n")
shutil.copy2(os.path.join(RAW, SAMPLES[1]), dst("D_unknown", "clickstream/ingest_date=2026-02-30/mb-00000.parquet"))

p = dst("E_fields", SAMPLES[6])
lines = open(p, encoding="utf-8").read().splitlines(keepends=True)
lines[3] = lines[3].rstrip("\r\n") + ",unexpected extra field\n"  # data row 3 (file line 4) gets a 6th field
open(p, "w", encoding="utf-8", newline="").writelines(lines)

print("created cases under", OUT, ":", sorted(os.listdir(OUT)))
