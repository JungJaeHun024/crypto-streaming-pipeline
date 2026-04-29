import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, max, min, when

# 1. 스파크 및 카프카, DB(PostgreSQL) 번역기 자동 세팅
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
spark_version = pyspark.__version__
scala_version = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"
postgres_package = "org.postgresql:postgresql:42.6.0" # 🔥 DB 통신용 플러그인 추가!

spark = SparkSession.builder \
    .appName("CryptoToDB") \
    .config("spark.jars.packages", f"{kafka_package},{postgres_package}") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("🔥 스파크 엔진 가동! 계산된 데이터를 DB 금고로 쏟아붓습니다...")

# 2. 카프카에서 데이터 수집 및 파싱 (기존과 동일)
df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "crypto-topic").option("startingOffsets", "latest").load()
schema = StructType([StructField("coin_type", StringType()), StructField("price", DoubleType()), StructField("volume", DoubleType()), StructField("timestamp", LongType())])
parsed_df = df.selectExpr("CAST(value AS STRING) as json_string").select(from_json(col("json_string"), schema).alias("data")).select("data.*")
time_df = parsed_df.withColumn("event_time", to_timestamp(col("timestamp") / 1000))

# 3. 1분 단위 가격 변동성 계산 (기존과 동일)
agg_df = time_df.withWatermark("event_time", "1 minute") \
    .groupBy(window(col("event_time"), "1 minute"), col("coin_type")) \
    .agg(avg("price").alias("avg_price"), max("price").alias("max_price"), min("price").alias("min_price")) \
    .withColumn("price_spread", col("max_price") - col("min_price")) \
    .withColumn("anomaly_alert", when(col("price_spread") >= 50000, "🚨 변동성 주의!").otherwise("✅ 정상"))

# 4. DB 테이블 뼈대에 딱 맞게 데이터 모양 다듬기 (window 객체 분리)
final_df = agg_df.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("coin_type"),
    col("avg_price").cast("long").alias("avg_price_krw"),
    col("price_spread").cast("long").alias("spread_krw"),
    col("anomaly_alert")
)

# 5. 🔥 스파크가 1분마다 DB에 데이터를 꽂아 넣는 전용 함수
def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/crypto_db") \
        .option("dbtable", "bitcoin_stats") \
        .option("user", "crypto_user") \
        .option("password", "crypto_password") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
    print(f"✅ Batch {batch_id} DB 저장 완료! (현재 테이블에 적재 중...)")

# 6. 화면 출력이 아닌 DB 전송(foreachBatch)으로 파이프라인 시작!
query = final_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .start()

query.awaitTermination()