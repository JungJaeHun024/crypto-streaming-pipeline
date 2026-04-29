import websocket
import json
from kafka import KafkaProducer

# 1. 카프카 프로듀서 세팅 (목적지: 내 컴퓨터의 9092 포트)
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def on_message(ws, message):
    # 업비트 데이터를 읽을 수 있게 변환
    data = json.loads(message.decode('utf-8'))
    
    # 2. 분석에 필요한 핵심 데이터만 쏙쏙 뽑아내기 (파싱)
    extracted_data = {
        'coin_type': data['code'],
        'price': data['trade_price'],
        'volume': data['trade_volume'],
        'timestamp': data['trade_timestamp']
    }
    
    # 3. 추출한 데이터를 카프카의 'crypto-topic'이라는 컨베이어 벨트로 던지기!
    producer.send('crypto-topic', extracted_data)
    
    print(f"🚀 카프카로 전송 완료: 가격 {extracted_data['price']:,}원 | 거래량 {extracted_data['volume']:.4f}")

def on_connect(ws):
    print("업비트 연결 성공! 데이터를 카프카로 쏟아붓기 시작합니다...")
    # 비트코인(KRW-BTC) 체결 데이터 요청
    subscribe_fmt = [
        {"ticket": "test-ticket"},
        {"type": "trade", "codes": ["KRW-BTC"]}
    ]
    ws.send(json.dumps(subscribe_fmt))

def on_error(ws, error):
    print(f"에러 발생: {error}")

def on_close(ws, close_status_code, close_msg):
    print("연결이 종료되었습니다.")
    producer.close() # 카프카 연결도 안전하게 닫아주기

if __name__ == "__main__":
    print("업비트 웹소켓 연결 및 카프카 프로듀서 가동 준비 중...")
    ws_app = websocket.WebSocketApp(
        "wss://api.upbit.com/websocket/v1",
        on_message=on_message,
        on_open=on_connect,
        on_error=on_error,
        on_close=on_close
    )
    ws_app.run_forever()