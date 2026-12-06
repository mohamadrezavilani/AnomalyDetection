"""Server-rendered Persian UI and versioned HTTP API for an explicit instance."""
import json
import logging
import secrets

from flask import Flask,request,session,render_template,jsonify,redirect,url_for
from werkzeug.exceptions import HTTPException
from contracts.userid.http import validate_reply
from compact_behavior.extract import canonical
from compact_behavior.json_value import unique_object
from . import API_VERSION
from .config import WebError
from .query import Cursors,filters,revision
from .repository import Gateway
from . import presentation as labels
from .calendar import solar_day,solar_local
from .explorer import FIELDS as BEHAVIOR_FIELDS,behavior_view

MESSAGES={
"READ_TIMEOUT":"خواندن اطلاعات در مهلت این درخواست کامل نشد. بازهٔ نمایش را کوتاه و دوباره امتحان کنید.",
"DATABASE_UNAVAILABLE":"ارتباط خواندن اطلاعات کامل نشد. نتیجه‌ای دربارهٔ عادی بودن ترافیک اعلام نشده است.",
"READ_MODEL_MIGRATION_REQUIRED":"نمای خواندن این نصب هنوز آماده نشده است.",
"READ_MODEL_REBUILD_REQUIRED":"ساخت نمای پرونده‌های قبلی هنوز کامل نشده است؛ اطلاعات به‌عنوان فهرست کامل نمایش داده نمی‌شود.",
"CURSOR_STALE":"اطلاعات از زمان صفحهٔ قبلی تغییر کرده است. فهرست را از ابتدا باز کنید.",
"REVIEW_STALE":"نسخهٔ یافته یا ورودی تحلیل تغییر کرده است. نظر ثبت نشد؛ پرونده را دوباره باز کنید.",
"SUBMISSION_CONFLICT":"شناسهٔ ارسال قبلاً برای نظر دیگری استفاده شده است. پرونده را دوباره باز کنید.",
"CSRF_INVALID":"اعتبار فرم تمام شده است. نظر ثبت نشد؛ صفحه را دوباره باز کنید.",
"SOURCE_NOT_INITIALIZED":"منبع این نصب هنوز آماده نشده است.",
"IP_SEARCH_INDEX_REQUIRED":"نمایهٔ جست‌وجوی IP هنوز آماده نیست. جست‌وجو با RequestID یا UserID در دسترس است.",
"DATE_RANGE_INVALID":"زمان‌ها را به وقت تهران وارد کنید؛ پایان باید پس از شروع و بازه حداکثر ۳۰ روز باشد.",
"REQUESTID_INVALID":"RequestID معتبر وارد کنید.",
"USERID_INVALID":"UserID باید عدد صحیح مثبت با حداکثر مقدار Int64 باشد.",
"IP_INVALID":"نشانی IP معتبر وارد کنید.",
}


def create_app(config,connection,*,secret_key,gateway=None):
    secret=secret_key.encode() if isinstance(secret_key,str) else secret_key
    if not isinstance(secret,bytes) or len(secret)<32:raise ValueError("WEB_SECRET_AT_LEAST_32_BYTES_REQUIRED")
    app=Flask(__name__,template_folder="templates",static_folder="static")
    app.secret_key=secret
    app.config.update(MAX_CONTENT_LENGTH=16384,SESSION_COOKIE_NAME="p24_userid_review",SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",JSON_SORT_KEYS=False)
    app.json.ensure_ascii=False
    backend=gateway or Gateway(config,connection,Cursors(secret))
    app.extensions["userid_gateway"]=backend
    app.jinja_env.filters.update(tehran=labels.tehran,metric=labels.metric,state_label=lambda s:labels.STATES.get(s,s),
        method_label=lambda s:labels.METHODS.get(s,s),service_label=labels.service_label,entity_label=labels.entity_label,
        unit_label=lambda s:labels.UNITS.get(s,s),reference_label=lambda s:labels.REFERENCE_MODES.get(s,s),
        shamsi_day=solar_day,shamsi_local=solar_local,
        pretty=lambda v:json.dumps(v,ensure_ascii=False,indent=2))

    @app.context_processor
    def context():return dict(api_version=API_VERSION,scope=config.source_scope,reviewer=config.reviewer,explain=labels.explain)

    @app.before_request
    def query_boundary():
        for name in request.args:
            if len(request.args.getlist(name))!=1:raise WebError("QUERY_FIELD_REPEATED")

    def checked(value):
        validate_reply(value)
        if len(canonical(value).encode())>config.response_bytes:raise WebError("RESPONSE_BUDGET",503)
        return value

    @app.after_request
    def headers(response):
        response.headers["Cache-Control"]="no-store"
        response.headers["X-P24-Read-Budget-Ms"]=str(config.read_budget_ms)
        response.headers["X-Content-Type-Options"]="nosniff"
        return response

    @app.errorhandler(Exception)
    def failure(exc):
        from psycopg import OperationalError
        if isinstance(exc,WebError):code,status=exc.code,exc.status
        elif getattr(exc,"sqlstate",None)=="57014":code,status="READ_TIMEOUT",503
        elif isinstance(exc,OperationalError) or getattr(exc,"sqlstate",None)=="55P03":code,status="DATABASE_UNAVAILABLE",503
        elif isinstance(exc,HTTPException):code,status="HTTP_"+str(exc.code),exc.code
        else:code,status="INTERNAL_ERROR",500
        ref=secrets.token_hex(4)
        logging.getLogger("userid.web").log(logging.ERROR if status>=500 else logging.INFO,
            "web ref=%s endpoint=%s code=%s sqlstate=%s phase=%s elapsed_ms=%s",ref,request.endpoint,code,getattr(exc,"sqlstate",None),
            getattr(exc,'read_phase','connection_or_render'),getattr(exc,'read_elapsed_ms',None))
        message=MESSAGES.get(code,"درخواست کامل نشد. پارامترها یا نسخهٔ صفحه را بررسی کنید.")
        if request.path.startswith("/api/"):
            return jsonify(api_version=API_VERSION,kind="error",source_scope=config.source_scope,
                           data=dict(code=code,reference=ref,message=message),next_cursor=None),status
        return render_template("error.html",title="دریافت اطلاعات کامل نشد",code=code,reference=ref,message=message),status

    def arguments(allowed):
        if set(request.args)-set(allowed):raise WebError("QUERY_FIELD_UNKNOWN")

    @app.get("/healthz")
    def live():return jsonify(status="ok",service="userid_web",api_version=API_VERSION)

    @app.get("/api/v1/status")
    def api_status():
        arguments(())
        with backend.session() as reader:return jsonify(checked(reader.status()))

    @app.get("/api/v1/review-context")
    def review_context():
        arguments(())
        session.setdefault("csrf",secrets.token_urlsafe(32))
        return jsonify(checked(dict(api_version=API_VERSION,kind="review_context",source_scope=config.source_scope,
            data=dict(csrf_token=session["csrf"],reviewer=config.reviewer,verdicts=["CONFIRMED","DISMISSED","NEEDS_REVIEW"]),next_cursor=None)))

    @app.get("/api/v1/cases")
    def api_cases():
        arguments(("date","days","user_id","service","state","cursor"));q=filters(request.args,config.source_scope)
        with backend.session() as reader:return jsonify(checked(reader.cases(q,request.args.get("cursor"))))

    @app.get("/api/v1/cases/<key>")
    def api_case(key):
        arguments(("cursor",))
        with backend.session() as reader:return jsonify(checked(reader.case(key,request.args.get("cursor"))))

    @app.get("/api/v1/cases/<key>/feedback")
    def api_feedback_log(key):
        arguments(("cursor",))
        with backend.session() as reader:return jsonify(checked(reader.feedback_log(key,request.args.get("cursor"))))

    @app.get("/api/v1/cases/<key>/findings/<finding_key>/witnesses")
    def api_witnesses(key,finding_key):
        arguments(("revision","cursor"));pin=revision(request.args.get("revision"))
        with backend.session() as reader:return jsonify(checked(reader.witnesses(key,finding_key,pin,request.args.get("cursor"))))

    @app.get("/api/v1/behaviors/<key>")
    def api_behavior(key):
        arguments(("revision",));pin=revision(request.args["revision"]) if "revision" in request.args else None
        with backend.session() as reader:return jsonify(checked(reader.behavior(key,pin)))

    def csrf():
        expected=session.get("csrf")
        received=request.headers.get("X-CSRF-Token") if request.is_json else request.form.get("csrf")
        if not isinstance(expected,str) or not isinstance(received,str) or not secrets.compare_digest(expected,received):raise WebError("CSRF_INVALID",403)

    @app.post("/api/v1/cases/<key>/feedback")
    def api_review(key):
        arguments(());csrf()
        if not request.is_json:raise WebError("JSON_REQUIRED",415)
        try:payload=json.loads(request.get_data(),object_pairs_hook=unique_object,parse_constant=lambda _:(_ for _ in ()).throw(ValueError()))
        except (ValueError,UnicodeDecodeError):raise WebError("JSON_INVALID") from None
        with backend.session(write=True) as reader:return jsonify(checked(reader.review(key,payload))),201

    def bounded(value):
        if len(canonical(value).encode())>config.response_bytes:raise WebError("RESPONSE_BUDGET",503)
        return value

    def explorer_page(require_user=False):
        arguments(BEHAVIOR_FIELDS)
        with backend.session() as reader:result=bounded(reader.behaviors(request.args,require_user=require_user))
        q=result["filters"]
        params={"from":q["start"],"to":q["end"],"request_id":q["request_id"],"user_id":q["user_id"],"ip":q["ip"],"scope":q["scope"]}
        endpoint="users" if require_user else "behaviors"
        nxt=url_for(endpoint,**params,cursor=result["next_cursor"]) if result["next_cursor"] else None
        return render_template("behaviors.html",title="رفتارهای یک کاربر" if require_user else "رفتارهای ثبت‌شده",
                               result=result,filters=q,next_url=nxt,user_search=require_user)

    @app.get("/")
    def behaviors():
        # Preserve links issued by the first UserID release, whose root was the
        # cases list. New behavior searches use explicit from/to parameters.
        if set(request.args)&{"date","days","state","service"}:
            arguments(("date","days","user_id","service","state","cursor"))
            return redirect(url_for("cases",**request.args),code=302)
        return explorer_page()

    @app.get("/users")
    def users():return explorer_page(True)

    @app.get("/signals")
    def signals():
        arguments(("date","days","user_id","service","cursor"))
        with backend.session() as reader:result=bounded(reader.signals(request.args))
        params={k:result["filters"][k] for k in ("date","days","user_id","service")}
        nxt=url_for("signals",**params,cursor=result["next_cursor"]) if result["next_cursor"] else None
        return render_template("signals.html",title="سیگنال‌های آنومالی",result=result,filters=result["filters"],next_url=nxt)

    @app.get("/incidents")
    def incidents():
        arguments(("date","days","user_id","service","state","cursor","tab"))
        params={k:v for k,v in request.args.items() if k!="tab"}
        if request.args.get("tab")=="signals":params.pop("state",None)
        else:
            tab=request.args.get('tab','services')
            if tab not in ('services','sessions','users','cases'):raise WebError('CASE_VIEW_INVALID')
            params['view']={'services':'services','sessions':'users','users':'users','cases':'all'}[tab]
        return redirect(url_for("signals" if request.args.get("tab")=="signals" else "cases",**params),code=302)

    @app.get("/cases")
    def cases():
        arguments(("date","days","user_id","service","state","cursor","view"))
        view=request.args.get('view','services')
        with backend.session() as reader:
            q=reader.html_case_filters(request.args)
            data=bounded(reader.case_browser(q,view,request.args.get('cursor')))
        params={k:getattr(q,k) for k in ("date","days","user_id","service","state")}
        nxt=url_for("cases",**params,view=view,cursor=data["next_cursor"]) if data["next_cursor"] else None
        links={v:url_for('cases',**params,view=v) for v in ('services','users','all')}
        for group in data['groups']:
            more=dict(params)
            if view=='services':more['service']=group['group_key']
            if view=='users':more['user_id']=group['user_id']
            group['more_url']=url_for('cases',**more,view='all')
        return render_template("cases.html",title="پرونده‌های آنومالی",result=data,filters=q,next_url=nxt,view=view,view_links=links,
                               signal_url=url_for('signals',**{k:v for k,v in params.items() if k!='state'}))

    @app.get("/cases/<key>")
    def case_detail(key):
        arguments(("cursor",))
        with backend.session() as reader:result=checked(reader.case(key,request.args.get("cursor")))
        session.setdefault("csrf",secrets.token_urlsafe(32))
        nxt=url_for("case_detail",key=key,cursor=result["next_cursor"]) if result["next_cursor"] else None
        return render_template("case.html",title="بررسی پرونده",result=result["data"],csrf=session["csrf"],submission_id=lambda:secrets.token_hex(16),next_url=nxt)

    @app.post("/cases/<key>/feedback")
    def review(key):
        arguments(());csrf()
        expected={"finding_key","finding_revision","case_revision","verdict","note","submission_id","csrf"}
        if set(request.form)!=expected or any(len(request.form.getlist(k))!=1 for k in request.form):raise WebError("REVIEW_FIELDS_INVALID")
        payload={k:v for k,v in request.form.items() if k!="csrf"}
        for name in ("finding_revision","case_revision"):payload[name]=revision(payload[name])
        with backend.session(write=True) as reader:checked(reader.review(key,payload))
        return redirect(url_for("case_detail",key=key),code=303)

    @app.get("/cases/<key>/feedback")
    def feedback_log(key):
        arguments(("cursor",))
        with backend.session() as reader:result=checked(reader.feedback_log(key,request.args.get("cursor")))
        nxt=url_for("feedback_log",key=key,cursor=result["next_cursor"]) if result["next_cursor"] else None
        return render_template("feedback.html",title="تاریخچهٔ بازخورد",key=key,items=result["data"]["items"],next_url=nxt)

    @app.get("/cases/<key>/findings/<finding_key>/witnesses")
    def witnesses(key,finding_key):
        arguments(("revision","cursor"));pin=revision(request.args.get("revision"))
        with backend.session() as reader:
            result=checked(reader.witnesses(key,finding_key,pin,request.args.get("cursor")))
            finding=reader.witness_finding
        nxt=url_for("witnesses",key=key,finding_key=finding_key,revision=pin,cursor=result["next_cursor"]) if result["next_cursor"] else None
        return render_template("witnesses.html",title="درخواست‌های شاهد",key=key,result=result["data"],finding=finding,next_url=nxt,behavior_view=behavior_view)

    @app.get("/behaviors/<key>")
    def behavior(key):
        arguments(("revision",));pin=revision(request.args["revision"]) if "revision" in request.args else None
        with backend.session() as reader:result=checked(reader.behavior(key,pin))
        return render_template("behavior.html",title="رفتار ثبت‌شده",result=result["data"],view=behavior_view(result["data"]["behavior"]))

    @app.get("/status")
    @app.get("/readiness")
    def readiness():
        arguments(())
        with backend.session() as reader:result=checked(reader.status())
        return render_template("readiness.html",title="آمادگی و پوشش روش‌ها",status=result["data"])

    return app
