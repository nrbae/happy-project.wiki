## 4. 카프카 프로듀서
> 참고
> - [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python) : 성능 빠름(librdkafka 설치 필요)
> - [kafka-python](https://github.com/dpkp/kafka-python)

메시지를 생산해서 카프카의 토픽으로 메시지를 보내는 역할을 하는 애플리케이션, 서버 등을 모두 프로듀서라고 함.
- 주요 기능
    - 각각의 메시지를 토픽 파티션에 매핑하고 파티션의 리더에 요청을 보냄.
    - 키 값을 정해 해당 키를 가진 모든 메시지를 동일한 파티션으로 전달. (키 값이 없을 경우 -> 라운드 로빈 방식으로 파티션에 균등하게 분배)

 