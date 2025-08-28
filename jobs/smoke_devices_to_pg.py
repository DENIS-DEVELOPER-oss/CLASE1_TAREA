from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, explode, to_timestamp, size
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType

KAFKA="kafka:9092"; TOPIC="device-events"
JDBC="jdbc:postgresql://postgres:5432/bi"
PROPS={"user":"postgres","password":"postgres","driver":"org.postgresql.Driver"}
CHK="/tmp/checkpoints/smoke-to-pg"

spark = SparkSession.builder.appName("smoke-to-pg").getOrCreate()

device_schema = StructType([
    StructField("deviceId", StringType()),
    StructField("temperature", DoubleType()),
    StructField("measure", StringType()),
    StructField("status", StringType())
])
event_schema = StructType([
    StructField("eventId", StringType()),
    StructField("eventOffset", IntegerType()),
    StructField("eventPublisher", StringType()),
    StructField("customerId", StringType()),
    StructField("data", StructType([StructField("devices", ArrayType(device_schema))])),
    StructField("eventTime", StringType())
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

json_df = raw.selectExpr("CAST(value AS STRING) AS json").select(from_json(col("json"), event_schema).alias("e"))
json_df = json_df.filter(col("e.data.devices").isNotNull() & (size(col("e.data.devices")) > 0))

flat = (json_df
        .select(
            to_timestamp(col("e.eventTime"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("event_time"),
            explode("e.data.devices").alias("d")
        )
        .filter(col("event_time").isNotNull())
        .select(
            "event_time",
            col("d.deviceId").alias("device_id"),
            col("d.temperature").alias("temperature"),
            col("d.status").alias("status")
        ))

def sink(df, bid):
    rows = df.count()
    print(f"[SMOKE->PG] batch {bid} rows=", rows)
    if rows:
        (df.write.mode("append")
           .jdbc(JDBC, "debug_devices_flat", properties=PROPS))
        print("[SMOKE->PG] write OK")

q = (flat.writeStream
      .outputMode("append")
      .foreachBatch(sink)
      .option("checkpointLocation", CHK)
      .start())

q.awaitTermination()
