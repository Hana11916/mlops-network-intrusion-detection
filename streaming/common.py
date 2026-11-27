import os, csv, json, time, threading
import pyspark, psycopg2
from pyspark.sql import SparkSession

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

def get_spark(nom):
    v = pyspark.__version__
    scala = "2.13" if int(v.split(".")[0]) >= 4 else "2.12"
    s = (SparkSession.builder.appName(nom)
         .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{v}")
         .config("spark.jars.ivy", "/ivy")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
         .getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    return s

def pg_conn():
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"), dbname="ids",
                            user="ids", password=os.environ["POSTGRES_PASSWORD"])

def load_features():
    with open("/app/models/feature_columns.json") as f:
        return json.load(f)

def set_trigger(writer, t):
    if str(t).lower() == "availablenow":
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=f"{t} seconds")

def start_monitor(q, nom, every=2):
    """Écrit les métriques de chaque micro-batch dans reports/metrics_<nom>.csv."""
    os.makedirs("/app/reports", exist_ok=True)
    path = f"/app/reports/metrics_{nom}.csv"
    cols = ["ts", "batchId", "numInputRows", "inputRowsPerSecond", "processedRowsPerSecond",
            "triggerExecutionMs", "stateRows", "droppedByWatermark", "watermark", "endOffset"]
    def loop():
        last = -1
        new = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(cols)
            while q.isActive:
                p = q.lastProgress
                if p and p.get("batchId") != last:
                    last = p["batchId"]
                    ops = p.get("stateOperators") or []
                    src = (p.get("sources") or [{}])[0]
                    row = [p.get("timestamp"), last, p.get("numInputRows"),
                           round(p.get("inputRowsPerSecond") or 0, 1),
                           round(p.get("processedRowsPerSecond") or 0, 1),
                           (p.get("durationMs") or {}).get("triggerExecution"),
                           sum(o.get("numRowsTotal", 0) for o in ops),
                           sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
                           (p.get("eventTime") or {}).get("watermark"),
                           json.dumps(src.get("endOffset"))]
                    w.writerow(row); f.flush()
                    print("[monitor]", dict(zip(cols, row)), flush=True)
                time.sleep(every)
    threading.Thread(target=loop, daemon=True).start()
