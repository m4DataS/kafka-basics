from kafka import KafkaProducer 
import json

producer = KafkaProducer(
    bootstrap_servers='localhost:9092', 
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

producer.send('test-topic', {"msg": "hello kafka"}) # Default usually 1 partition per topic, unless configured num.partitions in the broker.
producer.flush()
print("Message sent!")