from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest', 
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("📥 카프카에서 메시지를 읽어옵니다...")
for message in consumer:
    print(f"도착한 데이터: {message.value}")
    break