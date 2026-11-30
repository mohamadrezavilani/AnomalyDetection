# قرارداد داده و یکپارچه‌سازی UserID نسخهٔ ۳

قرارداد جاری p24-userid-3، سیاست هویت userid-identity-2 و ویژگی userid-features-3 است. CR-004 مرز تحلیل WP03 را تکمیل می‌کند. schema و نمونهٔ فعال در [v3](../../contracts/userid/v3/schema.json) و [examples](../../contracts/userid/v3/examples.json) هستند؛ v1/v2 مدارک تاریخی تغییرناکرده‌اند. producer/state نسخهٔ ۳ و storage نسخهٔ ۲ هستند. نسخهٔ ناشناخته رد می‌شود و relabel کردن DB یا state قدیمی مجاز نیست. شرح پیاده‌سازی [DETECTORS_FA](DETECTORS_FA.md) مرجع مصرف WP04 است.

CR-007 فیلد اختیاری numeric_paths_v1 را در data مؤلفه و metric_display را در details نتیجه اضافه می‌کند. [نمونه‌های عددی](../../contracts/userid/v3/numeric-examples.json) کلید دارای نقطه، مسیر تودرتو، آرایه و فیلد ۱۶۱ نویسه‌ای را نشان می‌دهند. شناسهٔ مسیر از سگمنت نوع‌دار مشتق می‌شود و نمایش JSON bracket جداست؛ دادهٔ تاریخی مبهم خودکار به encoding تازه تغییر نام نمی‌دهد. کلید یافته، تراز پنج‌دقیقه‌ای و eligible≤total در validator الزامی‌اند.

CR-008 فیلدهای اختیاری گواه صفر جاری، شمار واقعی مراجع، نقش خدمت و مقدار خامِ موضوعِ منطبق با token را اضافه می‌کند؛ [نمونه‌های اصلاح](../../contracts/userid/v3/repair-examples.json) همراه validator منتشر می‌شوند. REQUESTED_DISPATCH به معنی اجرای خدمت نیست و فقط هدف ورودیِ دارای binding صریح را وارد شمار می‌کند. receiptهای پس از commit و صف/پوشش در HTTP v1 فیلد صریح دارند.

CR-009، subject_token را برای هدفِ برندهٔ تکرار/اشتراک و signal_start_ns/signal_end_ns را برای بازهٔ واقعی نیمه‌باز اضافه می‌کند. interval دوپنجره‌ای فقط برای target_diversity/repeated_target و حداکثر ۳۰۰ ثانیه معتبر است؛ شاهد باید داخل همین interval و برای همان token باشد. این‌ها فیلدهای اختیاری core v3 هستند؛ نمونه‌ها و validator همراه مصرف‌کننده تغییر کرده‌اند. analysis_receipt، اتصال داخلی summary/entities/findings به ورودی واقعی است و DTO عمومی نهم نمی‌سازد.

## شناسه و قالب‌های دقیق

UserID نرمال‌شده رشتهٔ ASCII مثبت با نمایش استاندارد و در بازهٔ ۱ تا ۹۲۲۳۳۷۲۰۳۶۸۵۴۷۷۵۸۰۷ است. عدد صحیح دقیق Python/ES می‌تواند طبق همین قرارداد به رشته تبدیل شود؛ float، bool، توان علمی، رقم فارسی، فاصله، علامت جمع، صفر پیشرو، صفر، مقدار منفی و ماسک شناسهٔ معتبر نمی‌سازند. معنای کسب‌وکاری صفر همچنان تأیید نشده و actor صفر ایجاد نمی‌شود.

RequestID این پروفایل از Guid.NewGuid منبع می‌آید و در مرز نرمال‌شده ۳۲ hex کوچک بدون خط تیره است. ورودی ۸-۴-۴-۴-۱۲ یا ۳۲ رقم hex فقط پس از بررسی کامل قالب به حروف کوچک و بدون خط تیره تبدیل می‌شود. GUID تهی، فاصله و خط تیره در جای نادرست رد می‌شوند. تابع canonical_request_id همین مرز را آزمون‌پذیر می‌کند. دادهٔ فاقد RequestID یا با قالب نامعتبر به یک درخواست مشترک متصل نمی‌شود؛ در diagnostics محدود و شمارش پوشش باقی می‌ماند. پشتیبانی از RequestID opaque آینده، تغییر قرارداد می‌خواهد.

source_scope صریح، پایدار و مستقل از IP/UA است؛ مانند pishkhan24:production:core. محیط و قلمرو حساب را از نمونهٔ UserID حدس نمی‌زنیم. UserID هم‌نام در payload یا provider، متعلق به این قرارداد هویت نیست.

Nanoseconds نیز رشتهٔ ده‌دهی استاندارد در محدودهٔ Int64 غیرمنفی است. مبنای زمانی UTC، با دقت اصلی و بدون تبدیل float است؛ تاریخ نمایشی تهران از آن مشتق می‌شود.

## تولید کلید

SHA-256 روی UTF-8 از JSON array فشردهٔ سه رشته، با ensure_ascii=False و separators=(',',':') محاسبه می‌شود:

- actor_key: ["userid-actor-1", source_scope, user_id]
- request_key: ["userid-request-1", source_scope, request_id]
- behavior_key: ["userid-behavior-1", source_scope, request_id]

document_key از SHA-256 روی JSON array فشردهٔ ["userid-document-1", source_scope, _index, _id] ساخته می‌شود. منشأ گمشده به یک مقدار مشترک تبدیل نمی‌شود؛ WP01 باید وضعیت آن را در کنترل تمامیت/diagnostics مشخص کند.

behavior_key با رسیدن هویت یا تعارض عوض نمی‌شود؛ revision عوض می‌شود. actor_key فقط برای هویت VALID ساخته می‌شود. این hash قاعدهٔ کلید پایدار است و ادعای ناشناس‌سازی داده نیست. کلید finding/case به تعریف روش، بعد ویژگی و نسخهٔ سیاست وابسته است و جزئیات آن در WP03/WP04 با تغییر نسخه تعیین می‌شود.

## وضعیت و نوع هویت

| status | user_id و actor_key | candidateها و رفتار |
|---|---|---|
| MISSING | null | هیچ مقدار معتبر؛ فقدان/تهی‌بودن، actor مصنوعی نمی‌سازد |
| VALID | یک مقدار و کلید مطابق scope | دقیقاً یک candidate، شاهد معتبر و بدون مشاهدهٔ نامعتبر |
| INVALID | null | مقدار/قالب نامعتبر یا تأییدنشده؛ reason صریح، بدون انتخاب winner |
| CONFLICT | null | دست‌کم دو UserID معتبر متفاوت در یک درخواست؛ candidateها حفظ می‌شوند |

ترتیب تصمیم: CONFLICT بر INVALID، سپس VALID و سپس MISSING تقدم دارد. مشاهدهٔ مفقود کنار یک مقدار معتبر، به‌تنهایی آن مقدار را متعارض نمی‌کند. مقدار معتبر کنار مشاهدهٔ نامعتبر، در این نسخه actor معتبر قطعی نمی‌سازد.

نوع هویت یکی از ACCOUNT، GUEST یا UNDETERMINED است. هر شاهد مثبت یک document_key و request_key متناظر با همان قلمرو و درخواست دارد. شاهد نوع هویت باید مقدار مشاهده‌شدهٔ observed_kind، زمان و نام فیلد صریح source.identity_kind را حمل کند. source.verified به تنهایی نگاشت تأییدشده‌ای ندارد. در صورت تعارض دو شاهد صریح نوع، هر دو شاهد باقی می‌مانند و نوع UNDETERMINED می‌شود. این تعارض با تعارض دو UserID متفاوت است. kind حساب/مهمان به شاهد SOURCE_AUTH_STATE مطابق همان UserID نیاز دارد. پروفایل لاگ فعلی چنین metadata عمومی ندارد؛ WP01 به طور پیش‌فرض UNDETERMINED صادر می‌کند. مسیر موفق Login یا عدد شناسه، شاهد نوع همهٔ رویدادها نیست.

evidence به مکان metadata، document_key و زمان رویداد/مشاهده اشاره دارد و observed_user_id را نگه می‌دارد. candidateهای ادعاشده باید در همین evidence حضور داشته باشند. identity_as_of_ns اولین زمان رویدادِ شاهد UserID منتخب است؛ نبود زمان، جعل timestamp نمی‌کند. kind_evidence مستقل است.

منبع _source.UserID یا metadata تخت، scalar است. fields.UserID تک‌عضوی به عنوان docvalue پذیرفته می‌شود. مقادیر معتبر متفاوت میان این دو مکان CONFLICT‌اند؛ float و آرایهٔ نامعتبر با همسان‌سازی دلخواه پنهان نمی‌شوند. candidateها کران دارند؛ عبور از سقف به خطای صریح/عدم publication منجر می‌شود، نه حذف بی‌صدای تعارض.

## انواع مرزی

| record_type | تولیدکننده و مصرف‌کننده | معنا |
|---|---|---|
| SourceRecord | WP01 transport به extractor | metadata و message خام در حافظه، حتی با UserID نامعتبر؛ خروجی عمومی وب نیست |
| SourceWindow | WP01 به WP02 | پنجرهٔ کامل، aligned پنج‌دقیقه‌ای، شمارش و مبنای تمامیت |
| RequestIdentity | WP01 به WP02/WP03 | هویت نرمال‌شده با provenance و status/kind مستقل |
| FeatureSet | WP01 به WP02/WP03 | نسخه، eligibility مستقل actor/account/service/result و اجزای input/output |
| Behavior | WP01/WP02 به WP03/WP04 | یک اجرای منطقی، هویت، state، revision، خدمت، نتیجه و ویژگی |
| AnalysisResult | WP03 به WP02/WP04 | نتیجه، entity، source/reference fence، مرجع و شاهد نسخه‌دار |
| CaseView | WP04 | پروندهٔ قابل توضیح و نظر انسانی متصل به revision |
| RuntimeConfig | WP05 | instance، DB مستقل، پورت، Task، مسیر و نقش‌های مجاز همان نصب |

SourceRecord شامل origin._index و origin._id است. مصرف‌کننده می‌تواند document_key را دوباره بسازد. WP01 هنگام ساخت شاهد بررسی می‌کند که مقدار و مکان metadata واقعاً از همان سند و RequestID آمده باشند. WP02 و WP06 اتصال به نسخهٔ شاهد را در آزمون جریان کامل بررسی می‌کنند. اعتبارسنج تک‌رکوردی به سند خارجی یا پایگاه داده دسترسی ندارد.

SourceRecord مرز دادهٔ دریافت‌شده است و به معنی معتبر بودن UserID داخل metadata نیست. انواع بعدی باید از هویت نرمال‌شده استفاده کنند. SourceWindow با complete=true قرارداد publication است؛ دریافت ناقص خروجی publishable نمی‌سازد. source_finality در نمونهٔ فعلی NOT_ESTABLISHED است.

## eligibility و نتیجه

SourceWindow.document_digest به manifest خصوصی document_key/content_hash همان batch متصل است. hash، محتوای SourceRecord نرمال‌شده را بدون seen_at پوشش می‌دهد؛ این گواهی raw-log archive نیست. پنجرهٔ کامل بدون manifest متناظر، ورودی publish نیست. origin و request_key شاهد نسخهٔ ۲ حفظ‌اند و معنای هویت/کلید تغییر نکرده است. در افق mutable، حذف/تغییر منشأ قبلی خطاست؛ پنجرهٔ بسته فقط با digest قبلی replay می‌شود و دادهٔ متفاوت آن late-discard است. جزئیات retention و fence در [رابط ذخیره](STORAGE_FA.md) است.

actor_eligible به هویت VALID و زمان‌دار، عملیات COMPLETE از نوع business/user_management و شاهد هویت حداکثر در زمان عملیات نیاز دارد. account_eligible افزون بر آن kind=ACCOUNT می‌خواهد. وجود هویت UNDETERMINED می‌تواند تحلیل فعالیت همان شناسه را مجاز کند، ولی ادعای حساب واردشده را مجاز نمی‌کند.

در Behavior هیچ شاهد هویت با seen_at_ns پس از known_at_ns وارد آن revision نمی‌شود. محتوای مشاهده‌شده و زمان عملیات نیز از known_at_ns جلو نمی‌افتند. شاهد دیررس با زمان رویداد قدیمی در revision تازه قابل استفاده است. account_eligible به شاهد صریح حساب با زمان رویداد حداکثر برابر زمان عملیات نیاز دارد. این قاعده مانع انتساب گذشتهٔ مهمان به حساب بعد از ورود می‌شود.

فقدان یا تعارض هویت، الزاماً تحلیل سطح خدمت را حذف نمی‌کند؛ service/result و هر جزء محتوا eligibility مستقل دارند. صحت اتصال محتوا و عملیات باید جدا بررسی شود. stateهای PENDING/EXPIRED/CONFLICT یا roleهای support/system/unknown اجرای تجاری کامل شمرده نمی‌شوند.

اجزای targets/numeric/shape مستقل‌اند. جزء eligible باید زمان و basis معتبر PUBLIC_API، BUSINESS_SQL یا REVIEWED_PROVIDER داشته باشد. UNCONFIRMED و UNAVAILABLE واجد شرایط نیستند. PARTIAL وضعیت نقص را حفظ می‌کند؛ استفادهٔ lower-bound یا هر آمار ناقص، تعریف روش و شاهد مستقل می‌خواهد.

data.feature_snapshot همان قالب کراندار WP01 را دارد. targets، چندمجموعهٔ مقدارهای نوع‌دار هر مسیر است و numeric آمار count/min/max/mean هر مسیر را دارد. shape_hash اثر انگشت شکل است. eligibility به snapshot واقعی و complete بودن همان جزء نیاز دارد. اسکن کامل ممکن است هیچ هدفی در آن مسیر نیابد. برای روش‌های مربوط به هدف استعلام، WP03 علاوه بر این پرچم باید ورودی منتخب و محور مستند همان خدمت را در data.inquiry_subjects_v1 داشته باشد. BillId هم‌نام در خروجی، GUID درخواست، UserID و تعداد تکرار عضو آرایه جایگزین آن نمی‌شوند. در یک RequestID یک هدف تأییدشده تنها یک بار در شمار درخواست به آن هدف وارد می‌شود. محتوای چندمقداری یک محور که نگاشت آن در مسیر WP01 تعریف نشده، برای همان محور پوشش نامعلوم دارد. یک feature_snapshot جدید در کنار snapshot موجود ذخیره نمی‌شود.

service_eligible به service_key منتسب نیاز دارد. برای درخواست‌های دارای هدف ورودی معتبر، نتیجهٔ موفق، خطا و نامعلوم در شمار اهداف اثر ندارد. در ردِ پیش از اجرای خدمت، attempt با شاهد مقصد حفظ می‌شود. مقصد تنها نام خدمت است. بدون شاهد مستقل خودِ هدف، شناسهٔ قبض به آن درخواست نسبت داده نمی‌شود.

REPORTED_SUCCESS برای پایان API به کد دقیق G00000 و واژهٔ ASCII successful با تطبیق مستقل از بزرگی حروف وابسته است. api_name املای اصلی را حفظ می‌کند. کد یا نام نامطمئن می‌تواند UNKNOWN بماند. business_state مستقل است و نتیجهٔ مالی در برنامهٔ پایه OUT_OF_SCOPE می‌ماند. پاسخ موفق provider جانبی، نتیجهٔ نهایی را عوض نمی‌کند.

## observations و CR-001

Behavior اکنون observations با version=userid-observations-1، service_binding، request_context و attempt دارد. زمینه با userid-request-context-1، مقادیر کراندار و منشأ و زمان رشته‌ای نگهداری می‌شود. دادهٔ بدنه جای header احراز‌شده نیست؛ missing/limited/چندمقداری باید توسط مصرف‌کننده حفظ شود. IP و UA actor یا نوع حساب تعیین نمی‌کنند.

attempt تنها با پایان عمومی هم‌زمان و جفت دقیق کد/نام نسخه‌دار قابل ادعاست: ACCESS_DENIED، INVALID_SESSION، VALIDATION_REJECTED یا RATE_LIMIT. requested_service مقصد درخواست‌شده است، نه اجرای آن. در attempt، actor/account/service/result و همهٔ eligibilityهای محتوا برای اجرای عادی خاموش‌اند. WP03 برای تحلیل اقدام ردشده، هویت و تاریخ و منشأ مناسب همان روش را جدا بررسی می‌کند. هم‌زمانی dispatch قطعی و رد پیش از اجرا، تعارض شواهد است.

CR-001 در p24-userid-1.1 منتشر شد. نسخهٔ ۲ همان observations و قواعد attempt را حفظ می‌کند. schema و مثال‌های تحویل ۱٫۱ در contracts/userid/v1 و اعتبارسنج اصلی در commit 2965e9f9 قابل بازیابی‌اند.

## تحلیل، مرجع و پرونده

AnalysisResult، source_epoch و source_window_revision و reference_epoch و نسخهٔ مدل/ویژگی/هویت را دارد. نسخه‌ها و epochهای نتیجه باید با snapshot منطبق باشند؛ اعتبار commit با revision/dirty/capture پنجرهٔ هدف، ورودی دقیق Behavior و بردار مراجع واقعاً مصرف‌شده بررسی می‌شود. epochهای snapshot نمی‌توانند از DB جلوتر باشند؛ افزایش epoch سراسری به‌خاطر پنجرهٔ نامرتبط، به‌تنهایی تحلیل معتبر جاری را رد نمی‌کند. نتیجه و ACK اتمیک commit می‌شوند. cutoff مرجع از شروع پنجرهٔ مورد تحلیل جلوتر نیست.

entity از نوع ACTOR، SERVICE یا NETWORK است. actor_key در نتیجهٔ شبکه/خدمت null است؛ اثر انگشت شبکه به حساب تعبیر نمی‌شود. نتیجهٔ NORMAL/ANOMALY برای روش actor بدون actor معتبر مجاز نیست؛ نبود هویت INVALID_INPUT یا INSUFFICIENT_DATA است.

NORMAL و ANOMALY به پنجرهٔ پایان‌یافته، مقدار مشاهده، آستانه و مرجع معتبر وابسته‌اند. برای PAST_DATA شمار پنجره و نمونه مثبت و fingerprint مرجع لازم است. حداقل آماری کافی و اینکه snapshot واقعی فقط دادهٔ قابل‌دانستن پیش از cutoff را دارد، با روش نسخه‌دار WP03 و بازپخش WP06 سنجیده می‌شود. صفرِ مشاهده‌شدهٔ معتبر می‌تواند NORMAL باشد. warmup همچنان INSUFFICIENT_DATA است. ANOMALY شاهد نسخه‌دار نیز می‌خواهد. ENGINEERING_FLOOR در نسخهٔ پایه فقط برای دو روش access_denied_attempts و invalid_session_attempts تعریف شده است؛ افزودن آن به روش دیگر، تصمیم نسخه‌دار می‌خواهد. مرجع unavailable به ناهنجاری تبدیل نمی‌شود.

پروندهٔ ACTIVE دست‌کم یک یافتهٔ ANOMALY معتبر دارد. شاهد درخواست، behavior_key/revision دارد و باید با خدمت، موجودیت، محور و بازهٔ همان یافته منطبق باشد. برای افت معتبر تا صفر در روش‌های پشتیبانی‌شده، coverage_evidence به گواه کامل پنجرهٔ جاری و capture_revision متصل است؛ نبود قرنطینه و نبود درخواست واجد شرایط نیز کنترل می‌شود و درخواست تاریخی به‌عنوان شاهد جاری نمایش داده نمی‌شود. این استثنا، یافتهٔ دلخواه بدون شاهد را مجاز نمی‌کند. بازخورد به finding_key/revision اصلی خود متصل می‌ماند؛ تغییر نتیجه، نظر قدیمی را حذف یا به revision تازه منتسب نمی‌کند.

CaseView دقیقاً یک موجودیت دارد. چند خدمت یک actor می‌توانند در یک پرونده بیایند. آخرین revision هر finding_key وضعیت جاری را تعیین می‌کند. بازخورد باید به کلید در همان پرونده و revision حداکثر برابر آخرین نسخهٔ آن اشاره کند. وجود دقیق revision تاریخی در ذخیره‌ساز با WP02 است. RuntimeConfig دو مسیر مطلق و مجزا می‌خواهد که هیچ‌کدام زیرمسیر دیگری نباشد. WP05 مسیر واقعی را پس از حل پیوندها و junction روی سرور کنترل می‌کند.

## نسخه‌بندی و تغییر

consumer باید نسخهٔ ناشناخته را رد یا به مسیر ناسازگار مشخص هدایت کند؛ fallback به Session یا قرارداد Compact انجام نمی‌شود. تغییر breaking در schema، enum، الگوریتم کلید یا eligibility، نسخه و CR لازم دارد. افزودن فیلد مجاز فقط با به‌روزشدن schema/مثال/آزمون و مصرف‌کنندگان انجام می‌شود.

فرمان‌های بررسی توسعه:

```text
python -m pip install -r requirements-userid.txt
python -B -m unittest -v tests.test_userid_contracts tests.test_userid_extraction
python -B -m contracts.userid.validate
```

این وابستگی در محیط تست قرارداد نصب می‌شود و requirements نصب قدیمی تغییر نکرده است. ابزار از Draft202012Validator همراه FormatChecker استفاده می‌کند؛ format به تنهایی enforcement نیست. مرجع API: https://python-jsonschema.readthedocs.io/en/v4.25.1/validate/ .

## افزوده‌های CR-004 در نسخهٔ ۳

observations نسخهٔ ۲ سه بخش دارد: timing با reported_duration_ms و first/last_evidence_ns؛ trace با مسیر، زمان، شمار دقیق رویدادهای معنایی متمایز، count_complete و limited؛ business با وضعیت OBSERVED/UNAVAILABLE و provider/code/reported_class/observed_at_ns و catalog_sha256. span و trace زمانی باید به known_at_ns محدود و ترتیبشان صحیح باشد. replay و کپی یک رویداد، شمارش trace را زیاد نمی‌کند. محدودیت شمارش در همان مؤلفه حفظ می‌شود.

AnalysisResult اکنون ۳۰ method و status=OUT_OF_SCOPE دارد. details شامل policy_version، metric/unit، reference_mode، horizon_windows، پوشش، جهت tail، median/MAD، نوع score و limitations است. schema، validator و examples هم‌زمان تغییر کرده‌اند. OUT_OF_SCOPE نه NORMAL است و نه INVALID_INPUT؛ payment_result از آن برای دامنهٔ مالی استفاده می‌کند. OTP گزارش کد LoginByOTP است و شاهد Verified نیست.

کلید finding برابر SHA-256 از JSON array فشردهٔ ["userid-finding-1", scope, window_start_ns, method, entity_type+":"+entity_key, dimension, horizon_windows, model_version] است. repository نسخهٔ finding را تعیین می‌کند. مدل، policy و اثر انگشت کد/قرارداد را به نام مرجع اضافه می‌کند؛ source/reference fence و شاهد revision همچنان اجباری‌اند. کف cold-start هدف فعال نشده است.

AnalysisBatch رابط داخلی پایتون با summary/entities/findings/health است، نه نهمین DTO عمومی. snapshot با include_entities=True و commit_analysis با entities صریح، ردیف‌های خلاصه را در همان تراکنش نتیجه/ACK می‌خواند و ثبت می‌کند. خلاصهٔ window، root hash entityها را دارد. history مرجع و entityها تغییرناپذیر است. فقط ANOMALY به finding تبدیل می‌شود؛ NORMAL و insufficient در health و decision digest حفظ می‌شوند. برای روش بدون entity، health یک علامت ناکافی بودن با NO_ELIGIBLE_ENTITY است، نه شمار یک کاربر؛ decision_count فقط تعداد DTOهای واقعیِ ارزیابی‌شده را می‌شمارد.

## افزودهٔ HTTP در CR-005

قرارداد HTTP نسخهٔ جداگانهٔ p24-userid-http-1 دارد و DTOهای v3 را با resolver محلی مصرف می‌کند. core v3 و نسخهٔ feature/identity/model تغییر نکرده‌اند. envelope با api_version/kind/source_scope/data/next_cursor و ۹ مثال مصنوعی در contracts/userid/http/v1 است. [WEB_FA](WEB_FA.md) مرجع مسیرها، صفحه‌بندی و freshness و ثبت نظر است. CaseView اصلی حداکثر ۳۲ یافته دارد؛ core_truncated و صفحهٔ data.findings امکان بررسی همهٔ یافته‌ها را صریح می‌کنند. latest_feedback هر یافته فقط به همان key/revision متصل است؛ witness availability و انطباق آن با سیگنال جدا گزارش می‌شوند. API نامعلوم یا read model ناقص، نتیجهٔ NORMAL تولید نمی‌کند.
