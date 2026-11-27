from common import get_spark, KAFKA
from pyspark.sql import functions as F

spark = get_spark("test-kafka")
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "network-flows").option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 100).load())
q = (raw.select(F.col("key").cast("string").alias("source_id"), "partition", "offset",
                F.col("value").cast("string").substr(1, 80).alias("debut"))
     .writeStream.format("console").option("truncate", "false")
     .trigger(processingTime="5 seconds").start())
q.awaitTermination()
