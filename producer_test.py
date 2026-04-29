from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("카프카로 메시지 전송을 시작합니다...")
producer.send('test-topic', {'message': 'Hello Kafka! 파이썬과 무사히 연결되었습니다!'})
producer.flush()

print("✅ 메시지 전송 완료!")
