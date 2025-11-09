## 목적
목적은 kafka를 mm2를 사용해서 마이그레이션 하는데,
그 과정에서 producer,consumer가 lag 없이 잘 동작되는지 체크하는 test tool이야

예를 들어 한 토픽을 입력하면 1~N 까지의 숫자를 빠르게 보내면 (메타데이터 포함가능)
Consumer 쪽에서도 lag 없이 잘 받는지 체크하는

이런 테스트 툴이 필요해

## 요구사항

- Front 부분에서 Producer Kafak, Consumer 할 Kafka 부분이 필요
- Source kafka, Target kafka 이 두곳의 연결정보를 UI 에서 입력가능
- 속도 제어 가능 
- 중간중간 Lag 체크 가능 (이건 가능한지 판단 필요) 
- Consumer Group의 Offset 정보를 주기적으로 조회하는 방식 구성 
- 실시간 모니터링 가능하다면 구성 (시각화까지는 필요없음 / 테스트 결과 내보내기도 필요없음)

## 요구사항 세부정리

- 메시지 개수도 UI 입력 가능 - 보통 테스트 할때까지 계속 보낸다는 가정이라, 그냥 계속 1~N-[metadata] 형식으로 발송 (속도만 제어하면 될 듯)
- 메타데이터는 아래와 같음
    - sequence number
    - timestamp
    - uuid
- 실시간 모니터링 항목
    - 총 보낸 메시지 수
    - 총 받은 메시지 수
    - 현재 lag
    - 누락된 메시지 (있다면)

- 토픽이름도 UI 에서 입력받아야 함 (자동생성 X)
- MM2 를 사용하지만 토픽이름의 대한 고려할 필요 없음

## 기술

- Nodejs / HTML Template Engine
- Express.js / EJS