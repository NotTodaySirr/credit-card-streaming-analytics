"""PySpark parity test for SCRUM-30 (Q2/Q6) and SCRUM-32 (Q8) on Spark 3.5.4.

Run inside odap-spark-master:
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master local[*] \
      /opt/tests/test_spark_s2_06_s2_08.py
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

for candidate in (
    Path("/opt/spark-apps/batch"),
    Path(__file__).resolve().parent.parent / "spark" / "batch",
):
    if candidate.is_dir() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

import q2_q6_city_large_analytics as q26  # noqa: E402
import q8_weekday_weekend_analytics as q8  # noqa: E402


def _resolve_sample_dir() -> Path:
    for candidate in (
        Path("/opt/spark-data/sample"),
        Path(__file__).resolve().parent.parent / "data" / "sample",
    ):
        if (candidate / "sample_silver.csv").is_file():
            return candidate
    raise FileNotFoundError("Could not locate data/sample/sample_silver.csv")


def main() -> int:
    sample_dir = _resolve_sample_dir()
    silver_csv = sample_dir / "sample_silver.csv"
    geo_csv = sample_dir / "us_city_geography_reference.csv"

    with tempfile.TemporaryDirectory(prefix="spark_s2_06_08_") as tmp:
        py_dir = Path(tmp) / "python_out"
        sp_dir = Path(tmp) / "spark_out"

        # 1. Python reference outputs
        records = q26.load_silver_records_from_csv(silver_csv)
        geo = q26.load_geo_reference(geo_csv)
        q26_py = q26.analyze_q2_q6_records(records, geo, q6_threshold_mode="p95")
        q26_py_files = q26.export_q2_q6_local(q26_py, py_dir)

        q8_py = q8.analyze_q8_records(records)
        q8_py_files = q8.export_q8_local(q8_py, py_dir)

        # 2. PySpark outputs
        q26.run_spark_q2_q6(
            silver_path=str(silver_csv),
            output_dir=str(sp_dir),
            input_format="csv",
            geo_reference_path=str(geo_csv),
            q6_threshold_mode="p95",
        )
        q8.run_spark_q8(
            silver_path=str(silver_csv),
            output_dir=str(sp_dir),
            input_format="csv",
        )

        # 3. Byte-for-byte parity check
        for name, py_path in {**q26_py_files, **q8_py_files}.items():
            sp_path = sp_dir / py_path.name
            assert sp_path.is_file(), f"Missing Spark output file: {sp_path}"
            assert sp_path.read_bytes() == py_path.read_bytes(), (
                f"Mismatch between Spark and Python output for {name} ({py_path.name})"
            )

    print("[S2-06 & S2-08] PASS: Spark 3.5.4 outputs match Python reference byte-for-byte.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
