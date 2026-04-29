\# 📈 Real-Time Cryptocurrency Data Pipeline



\## 🚀 프로젝트 개요 (Overview)

업비트(Upbit) WebSocket API를 활용하여 비트코인(BTC)의 실시간 틱 데이터를 수집하고, 대용량 트래픽을 분산 처리하여 시각화하는 \*\*실시간 데이터 파이프라인(End-to-End)\*\* 구축 프로젝트입니다. 

시장의 변동성을 실시간으로 모니터링하고 이상치(Anomaly)를 탐지하는 금융 데이터 아키텍처를 직접 구현했습니다.



\## 🏗️ 시스템 아키텍처 (Architecture)

\[Data Source] ➔ \[Message Queue] ➔ \[Stream Processing] ➔ \[Data Warehouse] ➔ \[Visualization]

\* \*\*Upbit WebSocket API\*\* ➔ \*\*Apache Kafka\*\* ➔ \*\*Apache Spark\*\* ➔ \*\*PostgreSQL\*\* ➔ \*\*Grafana\*\*



\## 🛠️ 기술 스택 (Tech Stack)

\* \*\*Language:\*\* Python, SQL

\* \*\*Data Engineering:\*\* Apache Kafka, Apache Spark (Structured Streaming)

\* \*\*Database:\*\* PostgreSQL

\* \*\*Visualization:\*\* Grafana

\* \*\*Infrastructure:\*\* Docker, Docker Compose (Windows 환경)



\## ✨ 핵심 기능 (Key Features)

1\. \*\*실시간 데이터 수집:\*\* 비트코인 호가 및 체결 데이터를 1초 단위 이하로 수집하여 Kafka Topic으로 발행 (Producer).

2\. \*\*스트리밍 분산 처리:\*\* Spark를 이용해 1분 단위(Window) 평균 가격 계산.

3\. \*\*이상치 탐지(Anomaly Detection):\*\* 1분 내 가격 변동폭(최고가-최저가)이 50,000 KRW를 초과할 경우 경고 알림(Alert) 발생.

4\. \*\*실시간 대시보드:\*\* Grafana를 DB와 직접 연동하여 5초 단위로 갱신되는 HTS 수준의 시각화 전광판 구축.



\## 💡 트러블슈팅 경험 (Troubleshooting)

\* \*\*Windows 환경 Spark 연동 이슈:\*\* `winutils.exe` 및 Hadoop 경로 권한 문제 해결을 통해 로컬 환경 최적화 완료.

\* \*\*DB-Grafana 통신 문제:\*\* Docker Network 내부에서 컨테이너 간(postgres:5432) 직접 통신 라우팅 설정 완료.

