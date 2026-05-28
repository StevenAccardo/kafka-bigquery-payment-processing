import os
import json
from dotenv import load_dotenv
load_dotenv()

from confluent_kafka import Consumer
from bigquery_writer import write_to_bigquery

def get_consumer() -> Consumer:
  return Consumer({
    'bootstrap.servers': os.getenv('CONFLUENT_BOOTSTRAP_SERVERS'),
    'sasl.username': os.getenv('CONFLUENT_API_KEY'),
    'sasl.password': os.getenv('CONFLUENT_API_SECRET'),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'group.id': 'paystream-bigquery-consumer',
    'auto.offset.reset': 'earliest'
  })
  
def run():
  consumer = get_consumer()
  consumer.subscribe(['payments.initiated', 'payments.status'])
  print('Consumer running -waiting for events...')
  
  try:
    while True:
      msg = consumer.poll(timeout=1.0)
      if msg is None:
        continue
      if msg.error():
        print(f'Consumer error: {msg.error()}')
        continue
      
      event = json.loads(msg.value().decode('utf-8'))
      print(f'Recieved: {event}')
      write_to_bigquery(event)
      
  except KeyboardInterrupt:
    print('Shutting down...')
  finally:
    consumer.close()

if __name__ == '__main__':
  run()