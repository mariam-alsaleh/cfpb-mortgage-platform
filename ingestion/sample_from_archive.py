"""Create a small development sample from the official full CSV.

Streams the archive (no full extraction needed) and keeps a random sample of
in-scope (Mortgage) rows plus some out-of-scope rows, so the whole pipeline can
be integrated quickly before processing the full scope.

Usage:
  python -m ingestion.sample_from_archive --zip /data/work/complaints.csv.zip --out /data/work/dev_sample.csv --n 5000
  python -m ingestion.historical_load --from-file /data/work/dev_sample.csv
"""
from __future__ import annotations

import argparse
import csv
import io
import random
import sys
import zipfile

csv.field_size_limit(sys.maxsize)


def sample(zip_path: str, out_path: str, n: int, other_ratio: float = 0.1, seed: int = 42,
           product: str = "Mortgage", rate: float = 0.02) -> int:
    rng = random.Random(seed)
    kept, others = 0, 0
    with zipfile.ZipFile(zip_path) as zf:
        member = next(m for m in zf.namelist() if m.endswith(".csv"))
        with zf.open(member) as raw, open(out_path, "w", newline="", encoding="utf-8") as out:
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline=""))
            writer = csv.writer(out)
            header = next(reader)
            writer.writerow(header)
            p_idx = header.index("Product")
            for row in reader:
                if kept >= n:
                    break
                if row[p_idx] == product and rng.random() < rate:
                    writer.writerow(row)
                    kept += 1
                elif row[p_idx] != product and others < n * other_ratio and rng.random() < rate / 10:
                    writer.writerow(row)
                    others += 1
    return kept + others


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zip", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--n", type=int, default=5000)
    args = parser.parse_args()
    print(f"rows written: {sample(args.zip, args.out, args.n)}")


if __name__ == "__main__":
    main()
