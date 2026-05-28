from pydantic import BaseModel
from datetime import datetime, timezone
import uuid

class PaymentRequest(BaseModel):
  user_id: str
  amount: float
  currency: str = 'usd'
  
class Payment(BaseModel):
  payment_id: str = None
  user_id: str
  amount: float
  currency: str
  status: str = 'initiated'
  event_time: str = None
  
  def model_post_init(self, __context):
    if not self.payment_id:
      self.payment_id = f"pay_{uuid.uuid4().hex[:12]}"
    if not self.event_time:
      self.event_time = datetime.now(timezone.utc).isoformat()
      
class PaymentStatusUpdate(BaseModel):
    status: str
    user_id: str