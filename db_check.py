import psycopg2

print("🏦 데이터베이스 금고 문을 엽니다...\n")

try:
    conn = psycopg2.connect(
        host="localhost", database="crypto_db",
        user="crypto_user", password="crypto_password", port="5432"
    )
    cur = conn.cursor()

    # 최신 데이터 5개만 가져오기
    cur.execute("SELECT window_start, avg_price_krw, spread_krw, anomaly_alert FROM bitcoin_stats ORDER BY window_start DESC LIMIT 5;")
    rows = cur.fetchall()

    print("📊 [최근 1분 단위 비트코인 통계]")
    print("-" * 50)
    for row in rows:
        print(f"시간: {row[0]} | 평균가: {row[1]:,}원 | 변동폭: {row[2]:,}원 | 알림: {row[3]}")
    print("-" * 50)

except Exception as e:
    print(f"❌ 에러: {e}")
finally:
    if 'cur' in locals(): cur.close()
    if 'conn' in locals(): conn.close()