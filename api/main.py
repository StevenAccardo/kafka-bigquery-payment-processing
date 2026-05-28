from fastapi import FastAPI, HTTPException
from models import PaymentRequest, Payment, PaymentStatusUpdate
from producer import get_producer, publish_event
from datetime import datetime, timezone
from dotenv import load_dotenv
import json

load_dotenv()

app = FastAPI(title="Payment API")

producer = get_producer()

@app.get('/health')
def health():
  return {'status': 'ok'}

@app.post('/payment')
def create_payment(request: PaymentRequest):
  try:
    payment = Payment(
      user_id=request.user_id,
      amount=request.amount,
      currency=request.currency
    )
    publish_event(
      producer=producer,
      topic='payments.initiated',
      key=payment.payment_id,
      value=json.dumps(payment.model_dump())
    )
    return {
      'status': 'published',
      'payment_id': payment.payment_id
    }
  except Exception as e:
    raise HTTPException(status_code=500, detail=str(e))
  
@app.post("/payment/{payment_id}/status")
def update_payment_status(payment_id: str, update: PaymentStatusUpdate):
  try:
    event = {
      "payment_id": payment_id,
      "user_id": update.user_id,
      "status": update.status,
      "event_time": datetime.now(timezone.utc).isoformat()
    }
    publish_event(
      producer=producer,
      topic="payments.status",
      key=payment_id,
      value=json.dumps(event)
    )
    return {"status": "published", "payment_id": payment_id}
  except Exception as e:
    raise HTTPException(status_code=500, detail=str(e))