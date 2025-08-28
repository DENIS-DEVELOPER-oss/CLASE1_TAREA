from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, explode, to_timestamp, window, avg, count, sum as _sum, when, size
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType

KAFKA = "kafka:9092"
TOPIC = "device-events"
JDBC  = "jdbc:postgresql://postgres:5432/bi"
PROPS = {"user":"postgres","password":"postgres","driver":"org.postgresql.Driver"}
CHK   = "/tmp/checkpoints/kappa-devices"   # si cambias lógica, borra el checkpoint

spark = SparkSession.builder.appName("kappa-devices").getOrCreate()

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
    StructField("eventTime", StringType())  # "2023-01-05 11:13:53.643364"
])

# Kafka -> JSON (leer TODO desde el principio la 1ª vez)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")    # reprocesa histórico
       .load())

json_df = raw.selectExpr("CAST(value AS STRING) AS json") \
             .select(from_json(col("json"), event_schema).alias("e"))

# Filtra: devices no nulo y con tamaño > 0
json_df = json_df.filter(col("e.data.devices").isNotNull() & (size(col("e.data.devices")) > 0))

# Parseo explícito de microsegundos (6 dígitos)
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

# Métrica A: promedio temperatura por minuto y cuenta
temp_minute = (flat
  .withWatermark("event_time", "60 seconds")
  .groupBy(window(col("event_time"), "1 minute").alias("w"), col("device_id"))
  .agg(avg("temperature").alias("avg_temp"), count("*").alias("cnt"))
  .select(col("w.start").alias("minute_bucket"), "device_id", "avg_temp", "cnt"))

# Métrica B: conteos por estado por minuto
status_minute = (flat
  .withWatermark("event_time", "60 seconds")
  .groupBy(window(col("event_time"), "1 minute").alias("w"), col("device_id"))
  .agg(
      count("*").alias("cnt_total"),
      _sum(when(col("status")=="SUCCESS", 1).otherwise(0)).alias("cnt_success"),
      _sum(when(col("status")=="ERROR",   1).otherwise(0)).alias("cnt_error"),
      _sum(when(col("status")=="STANDBY", 1).otherwise(0)).alias("cnt_standby"),
  )
  .select(col("w.start").alias("minute_bucket"), "device_id", "cnt_total", "cnt_success", "cnt_error", "cnt_standby"))

def sink_temp(df, bid):
    rows = df.count()
    print(f"[KAPPA/TEMP] batch {bid} -> {rows} filas")
    if rows:
        df.write.mode("append").jdbc(JDBC, "metrics_devices_temp_minute", properties=PROPS)

def sink_status(df, bid):
    rows = df.count()
    print(f"[KAPPA/STATUS] batch {bid} -> {rows} filas")
    if rows:
        df.write.mode("append").jdbc(JDBC, "metrics_devices_status_minute", properties=PROPS)

q1 = (temp_minute.writeStream.outputMode("update")
      .foreachBatch(sink_temp)
      .option("checkpointLocation", f"{CHK}/temp")
      .start())

q2 = (status_minute.writeStream.outputMode("update")
      .foreachBatch(sink_status)
      .option("checkpointLocation", f"{CHK}/status")
      .start())

q1.awaitTermination(); q2.awaitTermination()
