"""Exact filters and authenticated keyset cursors; no offset history scans."""
import base64
from dataclasses import dataclass
from datetime import datetime,timedelta
import hmac
import json
import re
from zoneinfo import ZoneInfo

from compact_behavior.extract import canonical
from contracts.userid.validate import positive_int64,key
from userid_product.identity import nanoseconds
from .config import WebError

KEY=re.compile(r"[a-f0-9]{64}\Z")
VERDICTS=("CONFIRMED","DISMISSED","NEEDS_REVIEW")


def exact_key(value):
    if not isinstance(value,str) or not KEY.fullmatch(value):raise WebError("KEY_INVALID")
    return value


def revision(value):
    if not isinstance(value,str) or not re.fullmatch(r"[1-9][0-9]{0,9}",value) or int(value)>2147483647:
        raise WebError("REVISION_INVALID")
    return int(value)


@dataclass(frozen=True)
class Filters:
    date: str
    days: int
    start_ns: str
    end_ns: str
    user_id: str
    actor_key: str
    service: str
    state: str


def filters(args,scope):
    zone=ZoneInfo("Asia/Tehran")
    day=args.get("date") or datetime.now(zone).strftime("%Y-%m-%d")
    try:
        start=datetime.strptime(day,"%Y-%m-%d").replace(tzinfo=zone)
        if start.strftime("%Y-%m-%d")!=day:raise ValueError()
        raw=args.get("days","1")
        if not re.fullmatch(r"[1-9][0-9]?",raw):raise ValueError()
        days=int(raw)
        if not 1<=days<=30:raise ValueError()
        low=str(int((start-timedelta(days=days-1)).timestamp())*1_000_000_000)
        end=str(int((start+timedelta(days=1)).timestamp())*1_000_000_000)
        nanoseconds(low);nanoseconds(end)
    except (ValueError,TypeError,OverflowError):raise WebError("DATE_RANGE_INVALID") from None
    uid=args.get("user_id","")
    if uid and not positive_int64(uid):raise WebError("USERID_INVALID")
    service=args.get("service","")
    if not isinstance(service,str) or len(service)>160 or any(ord(c)<32 for c in service):raise WebError("SERVICE_INVALID")
    state=args.get("state","OPEN")
    if state not in ("OPEN","ACTIVE","ACKNOWLEDGED","RESOLVED","ARCHIVED","ALL"):raise WebError("CASE_STATE_INVALID")
    return Filters(day,days,low,end,uid,key("userid-actor-1",scope,uid) if uid else "",service,state)


class Cursors:
    def __init__(self,secret):
        self.secret=hmac.digest(secret,b"userid-http-cursors-1","sha256")

    def encode(self,context,position):
        payload=canonical(dict(context=context,position=position)).encode()
        return base64.urlsafe_b64encode(payload+hmac.digest(self.secret,payload,"sha256")).decode().rstrip("=")

    def decode(self,value,context):
        if not isinstance(value,str) or not 1<=len(value)<=2048:raise WebError("CURSOR_INVALID")
        try:
            if not re.fullmatch(r"[A-Za-z0-9_-]+",value):raise ValueError()
            data=base64.urlsafe_b64decode(value+"="*((-len(value))%4));payload,signature=data[:-32],data[-32:]
            if not hmac.compare_digest(signature,hmac.digest(self.secret,payload,"sha256")):raise ValueError()
            body=json.loads(payload)
            if set(body)!={"context","position"}:raise ValueError()
        except (ValueError,TypeError,UnicodeDecodeError):raise WebError("CURSOR_INVALID") from None
        if body["context"]!=context:raise WebError("CURSOR_STALE",409)
        return body["position"]
