# Kafka Migration Test Tool

Kafka MM2(MirrorMaker 2) 마이그레이션 중 Producer/Consumer lag 및 메시지 무결성을 체크하는 테스트 도구입니다.

## 🎯 목적

- Kafka 마이그레이션 시 Producer와 Consumer가 lag 없이 정상 동작하는지 검증
- 메시지 누락 및 순서 문제 감지
- 실시간 모니터링을 통한 즉각적인 문제 파악

## ✨ 주요 기능

- **Producer 기능**
  - Source Kafka로 1~N까지의 순차 메시지 전송 (무한 루프)
  - 메타데이터 포함: sequence, timestamp, uuid
  - 속도 제어 가능 (messages/second)
  - 실시간 전송 상태 모니터링

- **Consumer 기능**
  - Target Kafka로부터 메시지 수신
  - Consumer Group Offset 기반 Lag 측정
  - 누락 메시지 감지 및 추적
  - 실시간 수신 상태 모니터링

- **실시간 모니터링**
  - WebSocket 기반 실시간 업데이트
  - 총 보낸/받은 메시지 수
  - 현재 Consumer Lag
  - 누락된 메시지 목록

## 🛠 기술 스택

- **Backend**: Node.js, Express.js
- **Frontend**: EJS, Vanilla JavaScript
- **Kafka Client**: KafkaJS
- **Real-time**: WebSocket (ws)

## 📋 사전 요구사항

- Node.js v14 이상
- Kafka Cluster (Source & Target)
- npm 또는 yarn

## 🚀 설치 및 실행

### 1. 의존성 설치

```bash
npm install
```

### 2. 서버 실행

```bash
# 프로덕션 모드
npm start

# 개발 모드 (nodemon 사용)
npm run dev
```

### 3. 브라우저 접속

```
http://localhost:3000
```

## 📖 사용 방법

### 1. Producer 설정 (Source Kafka)

1. **Kafka 브로커 주소**: Source Kafka의 브로커 주소 입력 (예: `localhost:9092` 또는 `broker1:9092,broker2:9092`)
2. **토픽 이름**: 메시지를 보낼 토픽 이름
3. **전송 속도**: 초당 전송할 메시지 수 (속도 제어)
   - 프리셋 버튼으로 빠르게 선택 가능 (느리게 10/s, 보통 100/s, 빠르게 1,000/s, 매우 빠르게 10,000/s)
   - 직접 입력도 가능
   - 메시지 번호는 1부터 시작해서 Stop할 때까지 계속 증가 (1→2→3→4...)

### 2. Producer 실행

1. `Initialize` 버튼 클릭 - Kafka 연결 초기화
2. `Start` 버튼 클릭 - 메시지 전송 시작
3. `Stop` 버튼 클릭 - 메시지 전송 중지
4. `Disconnect` 버튼 클릭 - Kafka 연결 해제

### 3. Consumer 설정 (Target Kafka)

1. **Kafka 브로커 주소**: Target Kafka의 브로커 주소 입력
2. **토픽 이름**: 메시지를 받을 토픽 이름
3. **Consumer Group ID**: Consumer Group 식별자

### 4. Consumer 실행

1. `Initialize` 버튼 클릭 - Kafka 연결 초기화
2. `Start` 버튼 클릭 - 메시지 수신 시작
3. `Stop` 버튼 클릭 - 메시지 수신 중지
4. `Disconnect` 버튼 클릭 - Kafka 연결 해제

### 5. 실시간 모니터링

- **Producer Stats**: 총 보낸 메시지, 현재 시퀀스, 마지막 메시지
- **Consumer Stats**: 총 받은 메시지, 마지막 메시지
- **Lag & Missing**: Consumer Lag, 누락된 메시지 수 및 목록

## 📊 메시지 포맷

```json
{
  "sequence": 1,
  "timestamp": 1699516800000,
  "uuid": "550e8400-e29b-41d4-a716-446655440000",
  "value": 1
}
```

## 🔍 Lag 측정 방식

1. **Consumer Group Offset**: Consumer가 커밋한 마지막 offset
2. **Topic High Water Mark**: 토픽의 최신 offset
3. **Lag**: High Water Mark - Consumer Offset
4. **주기적 조회**: 2초마다 자동으로 lag 체크

## ⚠️ 주의사항

1. **Kafka 연결 정보**: 올바른 브로커 주소와 토픽 이름을 입력하세요
2. **네트워크 연결**: Source/Target Kafka 모두 접근 가능해야 합니다
3. **권한**: 토픽 읽기/쓰기 권한이 필요합니다
4. **리소스**: 높은 messages/second 설정 시 시스템 리소스를 확인하세요
5. **MM2 설정**: MM2가 정상적으로 구성되어 있어야 Target Kafka로 메시지가 전달됩니다

## 🎯 테스트 시나리오 예시

### 기본 테스트
1. Source Kafka에 Producer 연결 및 초기화
2. Target Kafka에 Consumer 연결 및 초기화
3. Producer 시작 (예: "보통 (100/s)" 프리셋 선택)
4. Consumer 시작
5. 실시간으로 Lag 및 누락 메시지 모니터링
6. 메시지 번호가 1부터 순차적으로 증가하는지 확인

### 부하 테스트
1. 속도 프리셋 버튼으로 점진적으로 증가
   - "느리게 (10/s)" → "보통 (100/s)" → "빠르게 (1,000/s)" → "매우 빠르게 (10,000/s)"
2. 각 단계에서 Lag 변화 관찰
3. 누락 메시지 발생 여부 확인
4. 시스템 안정성 확인

### MM2 장애 시뮬레이션
1. Producer/Consumer 실행 중
2. MM2 중지
3. Lag 증가 확인
4. MM2 재시작
5. Lag 복구 확인

## 🐛 문제 해결

### WebSocket 연결 오류
- 브라우저 콘솔에서 WebSocket 상태 확인
- 방화벽이나 프록시 설정 확인

### Kafka 연결 실패
- 브로커 주소가 올바른지 확인
- 네트워크 연결 상태 확인
- Kafka 로그 확인

### Lag가 계속 증가
- Consumer 처리 속도 확인
- Producer 전송 속도 조절
- Kafka 리소스 확인 (CPU, Memory, Disk)

## 📝 API 엔드포인트

### Producer
- `POST /api/producer/init` - Producer 초기화
- `POST /api/producer/start` - Producer 시작
- `POST /api/producer/stop` - Producer 중지
- `POST /api/producer/disconnect` - Producer 연결 해제
- `GET /api/producer/stats` - Producer 상태 조회

### Consumer
- `POST /api/consumer/init` - Consumer 초기화
- `POST /api/consumer/start` - Consumer 시작
- `POST /api/consumer/stop` - Consumer 중지
- `POST /api/consumer/disconnect` - Consumer 연결 해제
- `GET /api/consumer/stats` - Consumer 상태 조회

## 📁 프로젝트 구조

```
kafka-test-tools/
├── server.js                 # Express 서버 및 WebSocket 설정
├── routes/
│   └── api.js               # API 라우트
├── services/
│   ├── producer.js          # Kafka Producer 서비스
│   └── consumer.js          # Kafka Consumer 서비스
├── views/
│   └── index.ejs            # 메인 UI 템플릿
├── public/
│   ├── css/
│   │   └── style.css        # 스타일시트
│   └── js/
│       └── app.js           # 클라이언트 JavaScript
├── package.json
└── README.md
```

## 🔄 버전

**v1.0.0** - 초기 릴리즈

## 📄 라이선스

MIT License

## 👥 기여

버그 리포트나 기능 제안은 이슈로 등록해주세요.

