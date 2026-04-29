import psycopg2

print("데이터베이스 금고에 접속을 시도합니다...")

try:
    # 1. DB 접속 (도커 설계도에 적었던 정보 그대로!)
    conn = psycopg2.connect(
        host="localhost",
        database="crypto_db",
        user="crypto_user",
        password="crypto_password",
        port="5432"
    )
    cur = conn.cursor()
    print("접속 성공! 테이블을 만듭니다...")

    # 2. 데이터를 담을 'bitcoin_stats' 라는 이름의 뼈대(테이블) 생성
    create_table_query = """
    CREATE TABLE IF NOT EXISTS bitcoin_stats (
        id SERIAL PRIMARY KEY,
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        coin_type VARCHAR(20),
        avg_price_krw BIGINT,
        spread_krw BIGINT,
        anomaly_alert VARCHAR(50)
    );
    """
    cur.execute(create_table_query)
    
    # 3. 변경사항 저장
    conn.commit()
    print("✅ 금고 안에 'bitcoin_stats' 뼈대가 성공적으로 만들어졌습니다!")

except Exception as e:
    print(f"❌ 에러 발생: {e}")

finally:
    # 4. 문단속 철저히!
    if 'cur' in locals():
        cur.close()
    if 'conn' in locals():
        conn.close()