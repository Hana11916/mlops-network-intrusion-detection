import argparse, hashlib
from psycopg2.extras import execute_values
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from common import get_spark, KAFKA, pg_conn, set_trigger, start_monitor

p = argparse.ArgumentParser()
p.add_argument("--gap", type=int, default=60)           # inactivité qui ferme la session (s)
p.add_argument("--min-attacks", type=int, default=5)    # seuil d'alerte
p.add_argument("--watermark", type=int, default=120)
p.add_argument("--trigger", default="5")
p.add_argument("--max-offsets", type=int, default=5000)
p.add_argument("--starting", default="earliest")
p.add_argument("--tag", default="run")
a = p.parse_args()

spark = get_spark("q3-sessions")
schema = StructType([StructField("flow_id", StringType()), StructField("event_time", StringType()),
                     StructField("source_id", StringType()), StructField("prediction", IntegerType()),
                     StructField("proba", DoubleType()), StructField("true_label", StringType())])
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "predictions").option("startingOffsets", a.starting)
       .option("maxOffsetsPerTrigger", a.max_offsets).option("failOnDataLoss", "false").load())

attacks = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*")
           .where("flow_id IS NOT NULL AND prediction = 1")
           .withColumn("event_time", F.to_timestamp("event_time"))
           .withWatermark("event_time", f"{a.watermark} seconds"))

sessions = (attacks.groupBy("source_id", F.session_window("event_time", f"{a.gap} seconds"))
            .agg(F.count("*").alias("n_attacks"))
            .select("source_id", F.col("session_window.start").alias("window_start"),
                    F.col("session_window.end").alias("window_end"), "n_attacks"))

SQL = """INSERT INTO alerts (alert_id, source_id, window_start, n_attacks) VALUES %s
         ON CONFLICT (alert_id) DO NOTHING"""

def process(df, batch_id):
    rows = df.where(F.col("n_attacks") >= a.min_attacks).collect()
    print(f"[batch {batch_id}] {df.count()} session(s) fermée(s), {len(rows)} alerte(s)", flush=True)
    if not rows:
        return
    data = [(hashlib.md5(f"{r.source_id}|{r.window_start}".encode()).hexdigest(),
             r.source_id, r.window_start, r.n_attacks) for r in rows]
    conn = pg_conn()
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, SQL, data)
    finally:
        conn.close()
    sdf = spark.createDataFrame([(d[0], d[1], str(d[2]), d[3]) for d in data],
                                "alert_id string, source_id string, window_start string, n_attacks long")
    (sdf.select(F.col("source_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
        .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", "alerts").save())

q = set_trigger(sessions.writeStream.outputMode("append").foreachBatch(process)
                .option("checkpointLocation", f"/app/checkpoints/q3_{a.tag}"), a.trigger).start()
start_monitor(q, f"q3_{a.tag}")
q.awaitTermination()
