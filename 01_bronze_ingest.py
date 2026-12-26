# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze ingest
# MAGIC Generates synthetic raw orders (with some dirty rows and duplicates) and loads them into `bronze_orders`.
# MAGIC Safe to re-run for the same `run_date` (delete + append = idempotent).

# COMMAND ----------

from datetime import date
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "job_practice")
dbutils.widgets.text("run_date", "")       # empty -> today
dbutils.widgets.text("num_rows", "1000")

catalog  = dbutils.widgets.get("catalog")
schema   = dbutils.widgets.get("schema")
run_date = dbutils.widgets.get("run_date").strip() or str(date.today())
num_rows = int(dbutils.widgets.get("num_rows"))

bronze_tbl = f"{catalog}.{schema}.bronze_orders"
seed = int(run_date.replace("-", ""))
print(f"run_date={run_date}  target={bronze_tbl}  rows={num_rows}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

categories = ["Electronics", "Grocery", "Fashion", "Home", "Toys"]
regions    = ["North", "South", "East", "West"]

def pick(values, s):
    arr = F.array(*[F.lit(v) for v in values])
    return F.element_at(arr, (F.floor(F.rand(s) * len(values)) + 1).cast("int"))

n_unique = int(num_rows * 0.95)   # modulo below creates ~5% duplicate order_ids

raw = (
    spark.range(num_rows)
    .withColumn("order_id", F.concat(
        F.lit(run_date.replace("-", "")), F.lit("-"),
        F.lpad((F.col("id") % F.lit(n_unique)).cast("string"), 6, "0")))
    .withColumn("customer_id", (F.floor(F.rand(seed + 1) * 200) + 1).cast("int"))
    .withColumn("category", pick(categories, seed + 2))
    .withColumn("region", pick(regions, seed + 3))
    .withColumn("quantity", (F.floor(F.rand(seed + 4) * 5) + 1).cast("string"))
    .withColumn("unit_price", F.round(F.rand(seed + 5) * 500 + 5, 2).cast("string"))
    .withColumn("order_ts", F.concat(
        F.lit(run_date), F.lit(" "),
        F.lpad(F.floor(F.rand(seed + 6) * 24).cast("string"), 2, "0"), F.lit(":00:00")))
    # inject dirty data: ~3% null quantity, ~2% negative quantity
    .withColumn("_r", F.rand(seed + 7))
    .withColumn("quantity",
        F.when(F.col("_r") < 0.03, F.lit(None).cast("string"))
         .when(F.col("_r") < 0.05, F.lit("-1"))
         .otherwise(F.col("quantity")))
    .drop("_r", "id")
    .withColumn("run_date", F.lit(run_date))
    .withColumn("ingested_at", F.current_timestamp())
)

# COMMAND ----------

if spark.catalog.tableExists(bronze_tbl):
    spark.sql(f"DELETE FROM {bronze_tbl} WHERE run_date = '{run_date}'")

raw.write.format("delta").mode("append").saveAsTable(bronze_tbl)

cnt = spark.table(bronze_tbl).filter(F.col("run_date") == run_date).count()
print(f"Bronze rows for {run_date}: {cnt}")

# pass a value to downstream tasks
dbutils.jobs.taskValues.set(key="bronze_rows", value=cnt)
