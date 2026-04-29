import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from pyspark.sql.functions import from_json, col, to_timestamp, window
import pyspark.sql.functions as F

# 1. 윈도우용 하둡 번역기 세팅
os.environ['HADOOP_HOME'] = 'C:\\hadoop'

# 2. 스파크 버전 자동 감지 및 엔진 생성
spark_version = pyspark.__version__
scala_version = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"

spark = SparkSession.builder \
    .appName("CryptoDataChef") \
    .config("spark.jars.packages", kafka_package) \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("🔥 스파크 요리사 등장! 실시간 1분 평균가 및 거래량을 계산합니다...")

# 3. 카프카에서 데이터 읽어오기
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-topic") \
    .option("startingOffsets", "latest") \
    .load()

# 4. JSON 데이터 구조(스키마) 정의하기
schema = StructType([
    StructField("coin_type", StringType()),
    StructField("price", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("timestamp", LongType())
])

# 5. 암호화된 데이터를 표 형태로 예쁘게 풀기
parsed_df = df.selectExpr("CAST(value AS STRING) as json_string") \
    .select(from_json(col("json_string"), schema).alias("data")) \
    .select("data.*")

# 6. 업비트의 시간(밀리초)을 스파크가 아는 시간(Timestamp) 형태로 변환
time_df = parsed_df.withColumn("event_time", to_timestamp(col("timestamp") / 1000))

# 7. 🚀 대망의 요리! 1분 단위로 묶어서 평균 가격과 총 거래량 계산 (Windowing)
agg_df = time_df \
    .withWatermark("event_time", "1 minute") \
    .groupBy(window(col("event_time"), "1 minute"), col("coin_type")) \
    .agg(
        F.avg("price").alias("avg_price"),
        F.sum("volume").alias("total_volume")
    )

# 8. 계산된 결과를 화면에 출력 (데이터가 갱신될 때마다 업데이트!)
query = agg_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()