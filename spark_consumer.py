import os
import pyspark
from pyspark.sql import SparkSession

# 1. 윈도우용 하둡 번역기 위치 설정
os.environ['HADOOP_HOME'] = 'C:\\hadoop'

# 2. 내 컴퓨터에 설치된 스파크 버전을 자동 감지해서 딱 맞는 부품 찾기!
spark_version = pyspark.__version__
scala_version = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"

# 3. 스파크 엔진(세션) 생성
spark = SparkSession.builder \
    .appName("CryptoStreamReader") \
    .config("spark.jars.packages", kafka_package) \
    .getOrCreate()

# 지저분한 로그 숨기기
spark.sparkContext.setLogLevel("WARN")

print(f"🔥 스파크 엔진({spark_version} 버전) 시동 완료! 카프카에서 데이터를 읽어옵니다...")

# 4. 카프카에서 실시간 스트리밍 읽어오기
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-topic") \
    .option("startingOffsets", "latest") \
    .load()

# 5. 알 수 없는 데이터를 문자열로 변환
parsed_df = df.selectExpr("CAST(value AS STRING) as json_data")

# 6. 화면에 실시간 표(Table) 형태로 출력
query = parsed_df \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()