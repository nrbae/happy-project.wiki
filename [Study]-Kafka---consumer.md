## 5. 카프카 컨슈머
컨슈머의 주요 기능은 특정 파티션을 곤리하고 있는 파티션 리더에게 메시지 가져오기를 요청하는 것.<br/>
각 요청은 로그의 오프셋을 명시하고 그 위치로부터 로그 메시지를 수신함.<br/>
컨슈머는 가져올 메시지의 위치를 조정할 수 있고, 필요하면 이미 가져온 데이터도 다시 가져올 수 있음.

### 5-1. 컨슈머 주요 옵션
> 참고 : [consumer configs](http://kafka.apache.org/documentation/#consumerconfigs)
- 뉴 컨슈머 : 컨슈머의 오프셋을 카프카의 토픽을 이용해 저장하는 컨슈머 종류.
#### - bootstrap.servers
카프카 클러스터에 처음 연결하기 위한 호스트와 포트 정보로 구성된 리스트 정보.
#### - fetch.[min|max].bytes
한번에 가져올 수 있는 최소/최대 데이터 사이즈.
#### - group.id
컨슈머가 속한 컨슈머 그룹을 식별하는 식별자.
#### - request.timeout.ms
요청에 대해 응답을 기다리는 최대 시간.
#### - session.timeout.ms
컨슈머와 브로커사이의 세션 타임 아웃 시간.<br/>
이 값을 기본값보다 낮게 설정하면 실패를 빨리 감지할 수 있지만, 가비지 컬렉션이나 poll 루프를 완료하는 시간이 길어지게되면 원하지 않게 리밸런스가 일어나기도 함.
#### - heartbeat.interval.ms
그룹 코디네이터에게 얼마나 자주 kafkaConsumer poll()로 하트비트를 보낼것인지 조정. <br/>
session.timeout.ms보다 낮아야 함. (3분의 1 정도)

### 5-2. 예제
- 컨슈머 그룹<br/>
컨슈머를 실행할 때 항상 컨슈머 그룹이 필요. <br/>
추가 옵션으로 컨슈머 그룹 이름을 지정할 수 있음. (추가 옵션 지정하지 않았을 경우 : console-consumer-xxxx 로 자동 생성)
```
$ /home1/irteam/apps/kafka/bin/kafka-console-consumer.sh \ 
--bootstrap-server kafkaserver1:9092,kafkaserver2:9092,kafkaserver3:9092 \
--topic test-topic --group test-consumer-group --from-beginning

$ /home1/irteam/apps/kafka/bin/kafka-consumer-groups.sh \
--bootstrap-server kafkaserver1:9092,kafkaserver2:9092,kafkaserver3:9092 \
--list
```
