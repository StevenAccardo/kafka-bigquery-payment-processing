import os
import json
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from dotenv import load_dotenv
load_dotenv()

from confluent_kafka import Consumer
from bigquery_writer import write_to_bigquery


class HealthHandler(BaseHTTPRequestHandler):
  def do_GET(self):
    self.send_response(200)
    self.end_headers()
    self.wfile.write(b'ok')
  def log_message(self, format, *args):
    pass

def start_health_server():
  server = HTTPServer(('0.0.0.0', 8080), HealthHandler)
  print('Health server endpoint ready...')
  server.serve_forever()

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
  threading.Thread(target=start_health_server, daemon=True).start()
  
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