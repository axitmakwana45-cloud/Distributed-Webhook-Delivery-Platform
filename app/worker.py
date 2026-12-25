import json, logging
from urllib.parse import urlparse
import httpx
from redis import Redis
from app.db import settings, SessionLocal
from app.models import Event, Subscription, Delivery
from app.security import validate_target_url, sign_payload, CircuitBreaker

logging.basicConfig(level=logging.INFO)
log=logging.getLogger("webhook-worker")

def deliver(db,redis,event_id):
    event=db.query(Event).filter_by(id=event_id).first()
    if not event: return
    subs=db.query(Subscription).filter(Subscription.user_id==event.user_id,Subscription.is_active.is_(True),Subscription.event_type.in_([event.event_type,"*"])).all()
    breaker=CircuitBreaker(redis)
    body=json.dumps({"id":event.id,"type":event.event_type,"data":event.payload},separators=(",",":")).encode()
    for sub in subs:
        d=Delivery(event_id=event.id,subscription_id=sub.id,status="pending")
        db.add(d); db.commit(); db.refresh(d)
        host=urlparse(sub.target_url).hostname or "unknown"
        try:
            validate_target_url(sub.target_url); breaker.before(host)
            ts,sig=sign_payload(sub.secret,body)
            headers={"Content-Type":"application/json","X-Webhook-Timestamp":ts,"X-Webhook-Signature":sig,"X-Webhook-Event":event.event_type,"X-Webhook-Delivery":str(d.id)}
            with httpx.Client(timeout=settings.webhook_timeout_seconds,follow_redirects=False) as client: response=client.post(sub.target_url,content=body,headers=headers)
            d.attempts=1; d.response_status=response.status_code
            if 200<=response.status_code<300: d.status="success"; breaker.success(host)
            else: d.status="failed"; d.last_error=f"HTTP {response.status_code}"; breaker.failure(host)
        except Exception as exc:
            d.attempts=1; d.status="failed"; d.last_error=str(exc)[:2000]
            try: breaker.failure(host)
            except Exception: log.exception("Circuit breaker update failed")
        db.add(d); db.commit()

def run():
    r=Redis.from_url(settings.redis_url,decode_responses=True)
    try: r.xgroup_create(settings.redis_stream_name,settings.redis_consumer_group,id="0",mkstream=True)
    except Exception as e:
        if "BUSYGROUP" not in str(e): raise
    log.info("Worker consuming %s",settings.redis_stream_name)
    while True:
        batches=r.xreadgroup(settings.redis_consumer_group,settings.worker_consumer_name,{settings.redis_stream_name:">"},count=10,block=5000)
        for _,messages in batches:
            for mid,fields in messages:
                db=SessionLocal()
                try: deliver(db,r,int(fields["event_id"])); r.xack(settings.redis_stream_name,settings.redis_consumer_group,mid)
                except Exception: log.exception("Failed stream message %s",mid)
                finally: db.close()

if __name__=="__main__": run()
