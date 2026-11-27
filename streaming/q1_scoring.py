import argparse, os, time
import mlflow, mlflow.sklearn
from psycopg2.extras import execute_values
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from common import get_spark, KAFKA, pg_conn, set_trigger, start_monitor, load_features

p = argparse.ArgumentParser()
p.add_argument("--trigger", default="5")                 # secondes, ou availableNow
p.add_argument("--max-offsets", type=int, default=5000)
p.add_argument("--starting", default="earliest")
p.add_argument("--naive", action="store_true", help="écriture SANS anti-doublon (E6)")
p.add_argument("--crash-at-batch", type=int, default=-1, help="panne volontaire (E5/E6)")
p.add_argument("--tag", default="run")
a = p.parse_args()

FEATURES = load_features()
spark = get_spark("q1-scoring")
model = mlflow.sklearn.load_model(os.getenv("MODEL_URI", "models:/ids-binaire@champion"))

schema = StructType([StructField(c, DoubleType()) for c in FEATURES] + [
    StructField("flow_id", StringType()), StructField("event_time", StringType()),
    StructField("source_id", StringType()), StructField("true_label", StringType())])

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "network-flows").option("startingOffsets", a.starting)
       .option("maxOffsetsPerTrigger", a.max_offsets).option("failOnDataLoss", "false").load())
parsed = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"),
                    F.col("value").cast("string").alias("raw_json"))

TABLE = "flow_predictions_naive" if a.naive else "flow_predictions"
SQL = (f"INSERT INTO {TABLE} (flow_id, event_time, source_id, prediction, proba, true_label) VALUES %s"
       + ("" if a.naive else " ON CONFLICT (flow_id) DO NOTHING"))

def process(df, batch_id):
    t0 = time.time()
    df.persist()
    # 1) messages illisibles -> topic "rejects"
    bad = df.filter("j.flow_id IS NULL").select(F.col("raw_json").alias("value"))
    if bad.limit(1).count() > 0:
        (bad.write.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("topic", "rejects").save())
    # 2) messages valides -> scoring
    pdf = df.filter("j.flow_id IS NOT NULL").select("j.*").toPandas()
    if pdf.empty:
        df.unpersist(); return
    proba = model.predict_proba(pdf[FEATURES].astype("float32"))[:, 1]
    pdf["proba"] = proba
    pdf["prediction"] = (proba >= 0.5).astype(int)
    out = pdf[["flow_id", "event_time", "source_id", "prediction", "proba", "true_label"]]
    # 3) PostgreSQL (anti-doublon grâce à la clé flow_id)
    conn = pg_conn()
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, SQL, out.astype(object).values.tolist(), page_size=2000)
    finally:
        conn.close()
    # 4) topic "predictions"
    sdf = df.sparkSession.createDataFrame(out)
    (sdf.select(F.col("source_id").alias("key"), F.to_json(F.struct(*sdf.columns)).alias("value"))
        .write.format("kafka").option("kafka.bootstrap.servers", KAFKA)
        .option("topic", "predictions").save())
    print(f"[batch {batch_id}] {len(out)} flux, {int(out.prediction.sum())} attaques, "
          f"{time.time() - t0:.1f}s", flush=True)
    # 5) panne volontaire : après l'écriture, AVANT la validation (commit) du batch
    flag = "/app/checkpoints/crashed.flag"
    if a.crash_at_batch == batch_id and not os.path.exists(flag):
        open(flag, "w").close()
        print(">>> PANNE VOLONTAIRE avant commit du batch", batch_id, flush=True)
        os._exit(1)
    df.unpersist()

w = (parsed.writeStream.foreachBatch(process)
     .option("checkpointLocation", f"/app/checkpoints/q1_{'naive' if a.naive else 'idem'}_{a.tag}"))
q = set_trigger(w, a.trigger).start()
start_monitor(q, f"q1_{a.tag}")
q.awaitTermination()
