import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, sum, max, min, when

# 1. 윈도우용 하둡 번역기 및 스파크 세팅
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
spark_version = pyspark.__version__
scala_version = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"

spark = SparkSession.builder.appName("CryptoAnomalyDetector").config("spark.jars.packages", kafka_package).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("🔥 스파크 감시자 가동! 1분 단위 가격 변동성을 감시합니다...")

# 2. 카프카에서 데이터 읽어오기 및 시간 변환
df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "crypto-topic").option("startingOffsets", "latest").load()

schema = StructType([
    StructField("coin_type", StringType()), StructField("price", DoubleType()),
    StructField("volume", DoubleType()), StructField("timestamp", LongType())
])

parsed_df = df.selectExpr("CAST(value AS STRING) as json_string").select(from_json(col("json_string"), schema).alias("data")).select("data.*")
time_df = parsed_df.withColumn("event_time", to_timestamp(col("timestamp") / 1000))

# 3. 🚀 핵심 로직: 1분 단위 묶기 + 변동성 계산 + 이상치 알림 추가
agg_df = time_df \
    .withWatermark("event_time", "1 minute") \
    .groupBy(window(col("event_time"), "1 minute"), col("coin_type")) \
    .agg(
        avg("price").alias("avg_price"),
        max("price").alias("max_price"),
        min("price").alias("min_price")
    ) \
    .withColumn("price_spread", col("max_price") - col("min_price")) \
    .withColumn("anomaly_alert", 
                when(col("price_spread") >= 50000, "🚨 변동성 주의!")
                .otherwise("✅ 정상"))

# 4. 보기 싫은 소수점(E8) 다 떼어내고 정수(Long)로 깔끔하게 정리!
final_df = agg_df.select(
    col("window"),
    col("coin_type"),
    col("avg_price").cast("long").alias("avg_price_krw"),
    col("price_spread").cast("long").alias("spread_krw"),
    col("anomaly_alert")
)

# 5. 화면 출력
query = final_df.writeStream.outputMode("update").format("console").option("truncate", "false").start()
query.awaitTermination()