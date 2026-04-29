import websocket
import json

def on_message(ws, message):
    # 업비트에서 날아오는 데이터를 읽을 수 있게 변환
    data = json.loads(message.decode('utf-8'))
    # 비트코인 가격과 거래량을 예쁘게 출력
    print(f"🚀 [비트코인 체결] 가격: {data['trade_price']:,}원 | 거래량: {data['trade_volume']:.4f}")

def on_connect(ws):
    print("연결 성공! 실시간 데이터를 요청합니다...")
    # "비트코인(KRW-BTC)의 실시간 체결(trade) 데이터를 보내줘!" 라고 요청
    subscribe_fmt = [
        {"ticket": "test-ticket"},
        {"type": "trade", "codes": ["KRW-BTC"]}
    ]
    ws.send(json.dumps(subscribe_fmt))

def on_error(ws, error):
    print(f"에러 발생: {error}")

def on_close(ws, close_status_code, close_msg):
    print("업비트 연결이 종료되었습니다.")

if __name__ == "__main__":
    print("업비트 웹소켓에 연결을 시도합니다...")
    # 업비트 웹소켓 주소로 통신 시작
    ws_app = websocket.WebSocketApp(
        "wss://api.upbit.com/websocket/v1",
        on_message=on_message,
        on_open=on_connect,
        on_error=on_error,
        on_close=on_close
    )
    # 프로그램이 안 꺼지고 계속 데이터를 받도록 무한 실행
    ws_app.run_forever()