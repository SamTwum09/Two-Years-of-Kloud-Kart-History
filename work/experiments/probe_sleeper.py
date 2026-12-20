"""Probe 9b helper (approved 2026-12-14): a Spark application that only waits, so it can be killed with SIGKILL.
Touches no table and no data."""

import time

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("kk-probe-sleeper").getOrCreate()
print("SLEEPER_APP_ID", spark.sparkContext.applicationId, flush=True)
time.sleep(180)
spark.stop()
