# 개선 및 고려사항

MM2 마이그레이션 테스트를 위한 추가 개선 포인트 및 고려사항입니다.

## 🔥 중요도 높음 (권장)

### 1. **메시지 전송 시간 측정 (Latency)**
**현재 상태**: timestamp를 메타데이터에 포함하지만 측정하지 않음

**개선 방안**:
- Producer가 보낸 timestamp와 Consumer가 받은 시간의 차이 계산
- 평균/최소/최대 latency 표시
- MM2의 복제 지연 시간 측정 가능

**구현 예시**:
```javascript
// Consumer에서
const latency = Date.now() - message.timestamp;
averageLatency = (averageLatency * count + latency) / (count + 1);
```

### 2. **순서 검증 (Out-of-Order Detection)**
**현재 상태**: 누락된 메시지만 체크

**개선 방안**:
- 받은 메시지의 순서가 올바른지 검증
- 순서가 뒤바뀐 메시지 감지 및 기록
- Partition 별 순서 보장 확인

**사용 케이스**:
- Kafka는 파티션 내에서만 순서 보장
- MM2 복제 시 순서 문제 발생 가능성 체크

### 3. **자동 재연결 로직**
**현재 상태**: 연결이 끊기면 수동으로 재연결 필요

**개선 방안**:
- Kafka 연결 실패 시 자동 재연결 시도
- 지수 백오프(exponential backoff) 적용
- 재연결 시도 횟수 및 상태 UI 표시

### 4. **데이터 무결성 검증 (Checksum)**
**현재 상태**: UUID만 포함, 내용 검증 없음

**개선 방안**:
- 메시지에 체크섬(checksum) 추가
- Consumer에서 체크섬 검증
- 손상된 메시지 감지

**구현 예시**:
```javascript
const crypto = require('crypto');
const checksum = crypto.createHash('md5').update(JSON.stringify(data)).digest('hex');
```

## 📊 모니터링 강화

### 5. **성능 메트릭 추가**
- **실제 처리량**: 설정한 msg/s vs 실제 msg/s 비교
- **처리 속도**: Consumer의 초당 처리 메시지 수
- **에러율**: 실패한 메시지 비율
- **메모리 사용량**: Node.js 프로세스 메모리 모니터링

### 6. **히스토리 및 로깅**
**현재 상태**: 실시간 데이터만 표시

**개선 방안**:
- 테스트 결과를 파일로 저장 (JSON, CSV)
- 시간대별 lag 변화 기록
- 에러 로그 파일 생성
- 테스트 리포트 생성 기능

**예시 로그 파일**:
```json
{
  "testId": "test-20231109-001",
  "startTime": "2023-11-09T10:00:00Z",
  "duration": 3600,
  "totalSent": 360000,
  "totalReceived": 359950,
  "missingMessages": 50,
  "averageLatency": 125,
  "maxLag": 100
}
```

### 7. **시각화 (Chart)**
**현재 상태**: 숫자로만 표시

**개선 방안**:
- Chart.js 또는 D3.js로 그래프 추가
- 실시간 lag 변화 그래프
- 처리량 그래프 (messages/second over time)
- Latency 분포도

## 🛠 사용성 개선

### 8. **설정 프리셋 (Preset)**
**현재 상태**: 매번 수동 입력

**개선 방안**:
- 자주 사용하는 설정을 프리셋으로 저장
- LocalStorage 또는 파일로 저장
- 빠른 테스트 시작 가능

### 9. **배치 테스트 기능**
**개선 방안**:
- 여러 시나리오 자동 실행
- 점진적 부하 증가 (100 → 1000 → 10000 msg/s)
- 자동화된 안정성 테스트

**예시 시나리오**:
```javascript
const scenarios = [
  { duration: 60, msgPerSec: 100 },
  { duration: 60, msgPerSec: 500 },
  { duration: 60, msgPerSec: 1000 },
];
```

### 10. **알림 기능 (Alert)**
**개선 방안**:
- Lag이 임계값을 넘으면 알림
- 누락 메시지가 발생하면 알림
- 브라우저 알림 또는 이메일/Slack 연동

## 🔒 보안 및 안정성

### 11. **Kafka 인증 지원**
**현재 상태**: 인증 없는 연결만 지원

**개선 방안**:
- SASL/PLAIN 인증
- SSL/TLS 암호화
- ACL 권한 설정 가이드

**구현 예시**:
```javascript
const kafka = new Kafka({
  clientId: 'kafka-test-producer',
  brokers: brokers,
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: 'user',
    password: 'password'
  }
});
```

### 12. **에러 핸들링 강화**
- 네트워크 오류 처리
- Kafka 브로커 다운 시나리오
- 메모리 부족 처리
- Graceful shutdown

## 🎯 MM2 특화 기능

### 13. **MM2 Health Check**
**개선 방안**:
- MM2 connector 상태 체크
- Checkpoint topic 모니터링
- Heartbeat topic 확인
- MM2 lag 별도 측정

### 14. **토픽 자동 매핑**
**현재 상태**: 토픽 이름 수동 입력

**개선 방안**:
- MM2의 `source.topic` 네이밍 규칙 자동 적용 옵션
- 토픽 존재 여부 사전 체크
- 파티션 수 비교

### 15. **Consumer Group 관리**
**개선 방안**:
- Consumer Group offset 리셋 기능
- Consumer Group 정보 조회
- Lag by partition 표시

## 🧪 테스트 케이스 확장

### 16. **다양한 메시지 타입**
**현재 상태**: 숫자 시퀀스만 전송

**개선 방안**:
- JSON 객체 (다양한 구조)
- Binary data
- 큰 메시지 (1MB+)
- 압축 옵션 (gzip, snappy)

### 17. **멀티 파티션 테스트**
**개선 방안**:
- 특정 파티션으로 메시지 전송
- 파티션별 통계
- Rebalancing 시뮬레이션

## 💡 구현 우선순위 제안

### Phase 1 (즉시 적용 가능)
1. ✅ 메시지 전송 시간 측정 (Latency)
2. ✅ 자동 재연결 로직
3. ✅ 로깅 기능

### Phase 2 (중기)
1. 순서 검증
2. 설정 프리셋
3. 알림 기능
4. 성능 메트릭

### Phase 3 (장기)
1. 시각화 (Chart)
2. Kafka 인증 지원
3. MM2 Health Check
4. 배치 테스트 기능

## 🔍 테스트 시 주의사항

### 네트워크 대역폭
- 높은 msg/s 설정 시 네트워크 병목 가능
- 모니터링: `iftop`, `nethogs` 사용

### Kafka 리소스
- Broker CPU/Memory 모니터링
- Disk I/O 확인
- Partition 수 고려

### Node.js 메모리
- Long-running 테스트 시 메모리 누수 체크
- `--max-old-space-size` 옵션 고려

### MM2 설정
- `tasks.max` 설정 확인
- `offset.lag.max` 설정
- `sync.group.offsets.enabled` 확인

## 📚 참고 문서

- [KafkaJS Documentation](https://kafka.js.org/)
- [MM2 Architecture](https://cwiki.apache.org/confluence/display/KAFKA/KIP-382%3A+MirrorMaker+2.0)
- [Kafka Monitoring](https://kafka.apache.org/documentation/#monitoring)

