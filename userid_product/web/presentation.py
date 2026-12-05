"""Operator labels and explanations; no scores are presented as probabilities."""
from datetime import datetime
from zoneinfo import ZoneInfo
from .calendar import solar_day,PERSIAN

METHODS={
"actor_rate":"حجم درخواست‌های کاربر","service_rate":"حجم درخواست‌های خدمت","service_mix":"ترکیب خدمت‌ها",
"isolation_forest":"الگوی چندمتغیره","service_sequence":"توالی خدمت‌ها","timing_regularization":"نظم زمانی",
"repeated_target":"تکرار یک هدف استعلام","target_diversity":"تنوع هدف‌های استعلام","long_target_enumeration":"تنوع تجمیعی هدف‌ها",
"reported_result":"نتیجهٔ گزارش‌شدهٔ API","response_shape":"ساختار پاسخ","response_numeric":"مقدار عددی پاسخ",
"service_latency":"میانگین زمان HTTP","request_span":"فاصلهٔ اولین تا آخرین شاهد","rate_limit_rejections":"رد به علت محدودیت نرخ",
"access_denied_attempts":"رد دسترسی کاربر","invalid_session_attempts":"سشن نامعتبر در یک IP","ip_rotation":"تغییر IP کاربر",
"long_ip_rotation":"تغییر IP در دورهٔ بلند","service_traversal":"تنوع خدمت‌ها","workflow_change":"تغییر ردپای اجرا",
"service_workflow":"ردپای اجرای خدمت","actor_population":"جمعیت شناسه‌های کاربر در خدمت","shared_targets":"هدف مشترک چند UserID",
"multi_scale_rate":"حجم درخواست در دورهٔ کامل","peer_actor_rate":"حجم نسبت به همتایان خدمت","business_result":"گزارش سرویس‌دهنده",
"otp_result":"کد پاسخ ورود با OTP","payment_result":"نتیجهٔ مالی خارج از دامنه","service_population":"جمعیت UserID کل منبع"}
STATES={"ACTIVE":"نیازمند بررسی","ACKNOWLEDGED":"بررسی‌شده","RESOLVED":"کنارگذاشته‌شده","ARCHIVED":"یافتهٔ پیشین",
"FRESH":"به‌روز","SOURCE_DIRTY":"در انتظار بازتحلیل","MODEL_MISMATCH":"مدل متفاوت","SUMMARY_MISMATCH":"مرجع متفاوت",
"NO_ANALYSIS":"هنوز تحلیل نشده","NORMAL":"در محدودهٔ مرجع","ANOMALY":"غیرعادی، نیازمند بررسی",
"INSUFFICIENT_DATA":"دادهٔ کافی نیست","INVALID_INPUT":"ورودی نامعتبر","OUT_OF_SCOPE":"خارج از دامنه",
"CONFIRMED":"تأیید مورد","DISMISSED":"مثبت کاذب","NEEDS_REVIEW":"نیازمند بررسی بیشتر"}
STATES.update({"AVAILABLE":"ثبت‌شده","MISSING":"ثبت نشده","INVALID":"نامعتبر","CONFLICT":"متعارض",
    "CONFLICTING":"متعارض","VALID":"معلوم","COMPLETE":"تکمیل‌شده","PARTIAL":"ناقص","EXPIRED":"مهلت تمام‌شده",
    "PENDING":"در انتظار تکمیل","UNAVAILABLE":"در دسترس نیست","UNRESOLVED":"نامعلوم"})
UNITS={"requests":"درخواست","milliseconds":"میلی‌ثانیه","numeric_value":"مقدار عددی","targets":"هدف متمایز","userids":"شناسهٔ کاربر","distance":"فاصلهٔ توزیع",
       "score":"امتیاز مدل، نه احتمال","fraction":"سهم","coefficient":"ضریب تغییرات","userids":"شناسهٔ کاربر"}
REFERENCE_MODES={"PERSONAL":"سابقهٔ همین UserID","PEER":"همتایان گذشته","SERVICE":"سابقهٔ خدمت","NETWORK":"سابقهٔ زمینهٔ شبکه",
                 "ENGINEERING_FLOOR":"کف نسخه‌دار مهندسی","UNAVAILABLE":"مرجع آماده نیست"}


def tehran(ns):
    if ns is None:return '—'
    local=datetime.fromtimestamp(int(ns)//1_000_000_000,ZoneInfo('Asia/Tehran'))
    return (solar_day(local.date())+' '+local.strftime('%H:%M:%S')).translate(PERSIAN)


def metric(value):
    if value is None:return "—"
    return f"{value:,.4g}" if isinstance(value,(int,float)) else str(value)


def service_label(service):
    if service=="__source_userid_population__":return "جمعیت کل منبع"
    return service if service else "الگوی کلی موجودیت"


def entity_label(summary):
    if summary["entity_type"]=="ACTOR":return "UserID "+(summary["identity"]["user_id"] or "بازیابی‌نشده")
    if summary["entity_type"]=="NETWORK":return "زمینهٔ شبکه؛ هویت یک نفر نیست"
    return service_label(summary["entity_key"])


def explain(preview):
    if preview is None:return "یافتهٔ جاریِ ردنشده‌ای برای نمایش به‌عنوان دلیل اصلی وجود ندارد."
    label=METHODS.get(preview["method"],preview["method"])
    observed,threshold=metric(preview["observed"]),metric(preview["threshold"])
    unit=UNITS.get(preview["details"]["unit"],preview["details"]["unit"])
    return f"{label}: مقدار مشاهده‌شده {observed}؛ آستانهٔ مقایسه {threshold} {unit}."
