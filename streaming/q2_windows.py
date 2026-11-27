import argparse
from psycopg2.extras import execute_values
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from common import get_spark, KAFKA, pg_conn, set_trigger, start_monitor

p = argparse.ArgumentParser()
p.add_argument("--window", type=int, default=60)       # secondes d'event time
p.add_argument("--slide", type=int, default=0)         # 0 = fenêtre fixe
p.add_argument("--watermark", type=int, default=120)   # secondes
p.add_argument("--mode", default="append", choices=["append", "update", "complete"])
p.add_argument("--trigger", default="5")
p.add_argument("--max-offsets", type=int, default=5000)
p.add_argument("--starting", default="earliest")
p.add_argument("--dedup", action="store_true", help="dédoublonnage par flow_id (Kafka = au moins une fois)")
p.add_argument("--tag", default="run")
a = p.parse_args()

spark = get_spark("q2-windows")
schema = StructType([StructField("flow_id", StringType()), StructField("event_time", StringType()),
                     StructField("source_id", StringType()), StructField("prediction", IntegerType()),
                     StructField("proba", DoubleType()), StructField("true_label", StringType())])

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "predictions").option("startingOffsets", a.starting)
       .option("maxOffsetsPerTrigger", a.max_offsets).option("failOnDataLoss", "false").load())

ev = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*")
      .where("flow_id IS NOT NULL")
      .withColumn("event_time", F.to_timestamp("event_time"))
      .withWatermark("event_time", f"{a.watermark} seconds"))
if a.dedup:
    ev = ev.dropDuplicates(["flow_id", "event_time"])

win = (F.window("event_time", f"{a.window} seconds", f"{a.slide} seconds") if a.slide
       else F.window("event_time", f"{a.window} seconds"))
agg = (ev.groupBy(win)
       .agg(F.count("*").alias("n_flows"), F.sum("prediction").alias("n_attacks"))
       .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
               "n_flows", "n_attacks"))

SQL = """INSERT INTO attack_windows (window_start, window_end, n_flows, n_attacks) VALUES %s
         ON CONFLICT (window_start, window_end)
         DO UPDATE SET n_flows = EXCLUDED.n_flows, n_attacks = EXCLUDED.n_attacks"""

def write_pg(df, batch_id):
    rows = [(r.window_start, r.window_end, r.n_flows, r.n_attacks) for r in df.collect()]
    print(f"\n=== batch {batch_id} | mode={a.mode} | {len(rows)} fenêtre(s) reçue(s) par le sink ===", flush=True)
    df.orderBy("window_start").show(50, truncate=False)
    if rows:
        conn = pg_conn()
        try:
            with conn, conn.cursor() as cur:
                execute_values(cur, SQL, rows)
        finally:
            conn.close()

q = set_trigger(agg.writeStream.outputMode(a.mode).foreachBatch(write_pg)
                .option("checkpointLocation", f"/app/checkpoints/q2_{a.tag}"), a.trigger).start()
start_monitor(q, f"q2_{a.tag}")
q.awaitTermination()