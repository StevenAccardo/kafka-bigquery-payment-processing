import os
from confluent_kafka import Producer

def get_producer() -> Producer:
  return Producer({
    'bootstrap.servers': os.getenv('CONFLUENT_BOOTSTRAP_SERVERS'),
    'sasl.username': os.getenv('CONFLUENT_API_KEY'),
    'sasl.password': os.getenv('CONFLUENT_API_SECRET'),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN'
  })
  
def publish_event(producer: Producer, topic: str, key: str, value: str):
  producer.produce(
    topic=topic,
    key=key,
    value=value
  )
  producer.flush()