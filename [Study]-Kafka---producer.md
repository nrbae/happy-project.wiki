## 4. 카프카 프로듀서
> 파이썬 패키지 설치 필요
> - [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python) : 성능 빠름(librdkafka 설치 필요)
> - [kafka-python](https://github.com/dpkp/kafka-python)

메시지를 생산해서 카프카의 토픽으로 메시지를 보내는 역할을 하는 애플리케이션, 서버 등을 모두 프로듀서라고 함.
- 주요 기능
    - 각각의 메시지를 토픽 파티션에 매핑하고 파티션의 리더에 요청을 보냄.
    - 키 값을 정해 해당 키를 가진 모든 메시지를 동일한 파티션으로 전달. (키 값이 없을 경우 -> 라운드 로빈 방식으로 파티션에 균등하게 분배)

### 4-1. 예제
#### 4-1-1. 비동기 전송
프로듀서가 보낸 모든 메시지에 대해 응답을 기다리면 시간이 많이 소요됨. 하지만 메시지를 보내지 못했을 때 예외를 처리하거나 에러를 기록(에러 로그)하기 위해서는 비동기 전송이 필요.
- 자바로 구현하기
    - 프로듀서 API 도큐먼트 (http://kafka.apache.org/10/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html)
```java
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

class MyCallback implements Callback {
    public void onCompletion(RecordMetadata metadata, Exception exception){
        if (metadata != null) {
            System.out.println("Partition : " + metadata.partition() + ", Offset : " + metadata.offset() + "");
        } else {
            exception.printStackTrace();
        }
    }
}

public class KafkaBookProducer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "kafkaServer1:9092,kafkaServer2:9092,kafkaServer3:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<String, String>(props);
        try{
            producer.send(new ProducerRecord<String, String>("test-topic", "This is a first message."), new MyCallback());
        } catch (Exception exception) {
            exception.printStackTrace();
        } finally {
            producer.close();
        }
    }
}
```
- 파이썬으로 구현하기
```python
from kafka import KafkaProducer

producer = KafkaProducer(acks=1, compression_type='gzip', 
bootstrap_servers='kafkaServer1:9092,kafkaServer2:9092,kafkaServer3:9092')

producer.send('test-topic', 'This is a first message.')
```

#### 4-1-2. key 옵션
프로듀서의 경우 key 옵션을 줄 수 있는데, 해당 옵션을 주지 않을 경우 라운드로빈 방식으로 파티션마다 균등하게 메시지를 보냄.
key를 지정하여 특정 파티션으로만 메시지를 보낼 수 있음.
- 사전 토픽 생성 및 메시지 확인
```
$ /home1/irteam/apps/kafka/bin/kafka-topics.sh \
--zookeeper zkserver1:2181,zkserver2:2181,zkserver3:2181/test-topic \ 
--replication-factor 1 --partitions 2 --topic key-test-topic create

$ /home1/irteam/apps/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server kafkaserver1:9092,kafkaserver2:9092,kafkaserver3:9092 \
--topic key-test-topic (--partition [0|1]) --from-beginning
```
- 파이썬으로 구현하기
```python
from kafka import KafkaProducer

producer = KafkaProducer(acks=1, compression_type='gzip', 
bootstrap_servers='kafkaServer1:9092,kafkaServer2:9092,kafkaServer3:9092')

for i in range(1, 11):
    if i % 2 == 1:
        producer.send('key-test-topic', key='1', value='%d - send message - key=1' % i)
    else:
        producer.send('key-test-topic', key='2', value='%d - send message - key=2' % i)
```
