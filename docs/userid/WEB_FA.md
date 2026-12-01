# وب و API مستقل UserID — WP04

مرجع مشترک ۱٫۸، ۲۹ نوامبر ۲۰۲۶ تهران. مبنا: WP03 در PR 95 و commit برابر d51765d80d63b0cebec9eb9a181304fae655e762. CR-005 قرارداد `p24-userid-http-1` و نمای `userid-read-model-1` را اضافه می‌کند. قرارداد دادهٔ `p24-userid-3`، ویژگی و هویت و مدل WP03 تغییر نکرده‌اند. این تحویل نصب روی سرور نیست.

## جریان اپراتور

فهرست فارسی راست‌به‌چپ، خلاصهٔ «چه چیزی غیرعادی است، مقدار مشاهده و آستانه، پنجره، خدمت، وضعیت بررسی» را نشان می‌دهد. جزئیات مرجع، MAD/median، علت، پوشش، نسخه و محدودیت‌ها در بخش بازشدنی‌اند. فیلتر تاریخ به وقت تهران، UserID دقیق، خدمت دقیق و وضعیت وجود دارد؛ پیش‌فرض یک روز است. فهرست خالی به معنی عادی بودن همهٔ ترافیک نیست. صفحهٔ آمادگی، health/reasons آخرین پنجره را جدا از پرونده‌ها نشان می‌دهد.

UserID در URL/فرم/JSON/HTML رشته می‌ماند؛ Int64 حداکثری بدون تبدیل به عدد جاوااسکریپت نمایش داده می‌شود. نوع مهمان یا حساب تا وجود شاهد UNDETERMINED است. کد API، نتیجهٔ مالی و احراز هویت یکی نیستند. OTP شاهد Verified نیست؛ نتیجهٔ مالی همچنان OUT_OF_SCOPE است.

هر پرونده یک source، پنجره، موجودیت و مدل دارد. کلید آن digest آرایهٔ `["userid-case-1", scope, window_start_ns, entity_type, entity_key, model_version]` است. نتیجهٔ قبلی حذف نمی‌شود؛ تغییر هویت یا بازتحلیل می‌تواند یافته را پیشین کند. وضعیت بررسی مستقل از تازگی داده است:

| وضعیت | قاعده روی یافته‌های ANOMALY فعلی و آخرین نظر همان revision |
|---|---|
| ACTIVE | دست‌کم یک یافته هنوز تعیین تکلیف نشده یا NEEDS_REVIEW است |
| ACKNOWLEDGED | همه تأیید یا رد شده‌اند و دست‌کم یکی CONFIRMED است |
| RESOLVED | همه DISMISSED هستند |
| ARCHIVED | هیچ یافتهٔ ANOMALY فعلی در پرونده نمانده است |

شاهد از behavior_history و دقیقاً behavior_revision نتیجه خوانده می‌شود. current_revision جدا نمایش داده می‌شود؛ رفتار امروز جای شاهد زمان تحلیل نمی‌نشیند. وجود شاهد و انطباق آن با محور سیگنال جداست. شاهد عمومی WP03 که برای همان هدف/خدمت/دوره کافی نیست با OUTSIDE_SIGNAL یا INSUFFICIENT_FEATURES مشخص می‌شود. این رابط ضعف شاهد عمومی را پنهان یا detector را اصلاح نمی‌کند؛ ارزیابی مستقل مدیر و WP06 می‌توانند آن را دنبال کنند. مقدار خام هدف فقط هنگامی نمایش داده می‌شود که feature_snapshot واقعاً مسیر بررسی‌شده و مقدار با hash منطبق را نگه داشته باشد؛ نوع و متن آن، شامل صفر ابتدایی، محفوظ‌اند. در بسیاری از ورودی‌ها فقط digest محور inquiry باقی مانده است؛ در آن حالت رابط نبود مقدار خام را صریح می‌گوید و آن را از hash حدس نمی‌زند.

نظر روی finding_key/finding_revision و case_revision ثبت می‌شود. فرم یا JSON کهنه پس از انتشار ورودی مؤثر یا بازتحلیل با 409 رد می‌شود. تغییر epoch کل منبع به‌علت پنجرهٔ آینده، پروندهٔ پنجرهٔ سالم قبلی را کهنه نمی‌کند. نظر قبلی در ledger تغییرناپذیر می‌ماند و به revision تازه منتقل نمی‌شود. submission_id از تکرار ثبت همان درخواست جلوگیری می‌کند؛ استفادهٔ دوباره با محتوای متفاوت 409 است.

## قرارداد HTTP

مرجع اجرایی: [schema](../../contracts/userid/http/v1/schema.json)، [۹ مثال مصنوعی](../../contracts/userid/http/v1/examples.json)، [validator](../../contracts/userid/http/__init__.py). پاسخ شامل api_version، kind، source_scope، data و next_cursor است. resolver فقط schema محلی v3 را ثبت می‌کند؛ هیچ schema از شبکه دریافت نمی‌شود. `$id` تاریخی schema مرکزی بدون تغییر حفظ شده است.

| روش و مسیر | خروجی / نکته |
|---|---|
| GET /healthz | زنده بودن فرایند؛ شاهد اتصال DB یا آماده بودن منبع نیست |
| GET /api/v1/status | آخرین پنجره، تازگی، health/reasons/counts و epochها |
| GET /api/v1/cases | date=YYYY-MM-DD، days=1..30، user_id، service، state، cursor |
| GET /api/v1/cases/{case_key} | CaseView به‌همراه summary و صفحهٔ یافته‌ها |
| GET /api/v1/cases/{case_key}/findings/{finding_key}/witnesses | revision اجباری؛ شواهد نسخهٔ ثابت و صفحه‌بندی |
| GET /api/v1/behaviors/{behavior_key} | revision اختیاری؛ نسخهٔ دقیق یا آخرین نسخه و برچسب تفاوت |
| GET /api/v1/cases/{case_key}/feedback | ledger با reviewer و applies_to_current |
| GET /api/v1/review-context | cookie/token CSRF، نام اپراتور تنظیم‌شده، verdictهای مجاز |
| POST /api/v1/cases/{case_key}/feedback | JSON با X-CSRF-Token و cookie همان client |

بدنهٔ POST فقط finding_key، finding_revision و case_revision صحیح، verdict از CONFIRMED/DISMISSED/NEEDS_REVIEW، note حداکثر ۴۰۰۰ نویسه و submission_id هگز ۳۲ نویسه دارد. کلید تکراری JSON، NaN/Infinity، پارامتر ناشناخته/تکراری، UID نامعتبر و revision نادرست رد می‌شوند. صفحه‌های HTML همین رفتار را با فرم و redirect 303 دارند.

CaseView مرکزی حداکثر ۳۲ یافته دارد. `core_truncated` این حد را صریح می‌کند؛ همهٔ یافته‌های پرونده از `data.findings` صفحه‌بندی‌شده قابل دسترسی‌اند، نه فقط ۳۲ مورد اول. note هر صفحه از همان finding/revision خوانده می‌شود. cursor با HMAC به instance/source/filter/epoch بسته است؛ تغییر دادهٔ خواندن یا منبع، ادامهٔ قدیمی را با 409 متوقف می‌کند. cursor شاهدهای ثابت به fingerprint همان فهرست تاریخی بسته است.

خطاهای 400/403/404/409 و 503 نتیجهٔ NORMAL تولید نمی‌کنند. timeout واقعی PostgreSQL با SQLSTATE=57014 به READ_TIMEOUT/503 و مرجع پیگیری بی‌محتوا تبدیل می‌شود. DSN، SQL، پارامتر حساس و متن exception در پاسخ یا لاگ عمومی چاپ نمی‌شوند. همهٔ پاسخ‌ها no-store هستند؛ HTML autoescape دارد و قلم محلی با مجوز OFL همراه است.

## ذخیره، migration و کارایی

SQL 001 و 002 دست‌نخورده‌اند. migration افزایشی `003_web_read_model.sql` جدول‌های case_index، case_findings، case_services، case_projection_windows، read_epochs و review_submissions و indexهای مربوط را ایجاد می‌کند. تحلیل، projection و ACK زیر همان قفل source و در همان تراکنش ثبت می‌شوند. قطع پس از projection هیچ summary/projection/ACK جزئی باقی نمی‌گذارد. feedback و شمار وضعیت پرونده نیز اتمیک‌اند.

فهرست از ستون‌های کم‌حجم و indexدار خوانده می‌شود؛ برای هر سطر، JSON سنگین finding اسکن نمی‌شود. صفحه‌بندی case و finding و feedback کلیدمحور است. اندازهٔ پیش‌فرض به‌ترتیب ۲۵/۲۴/۲۰، شاهد ۸، بازه ۱ روز، سقف پاسخ JSON چهار MiB و بودجهٔ خواندن تجمعی سه ثانیه است. تراکنش خواندن REPEATABLE READ READ ONLY و اتصال صریح expected DB/instance/source دارد. هر request اتصال خودش را می‌بندد. سقف projection هر پنجره ۵۰هزار finding است؛ عبور، خطای صریح و rollback دارد.

نصب WP03 که migration 003 ندارد به نوشتن قبلی ادامه می‌دهد؛ HTTP تا آماده شدن migration و projection کامل، 503 صریح می‌دهد و پنهانی DDL یا rebuild اجرا نمی‌کند. DB/feature/model برچسب تازه نمی‌گیرند. نصب تازه projection را از اولین تحلیل تولید می‌کند. بازسازی دادهٔ UserID قبلی با ابزار توسعهٔ صریح و batch حداکثر ۲۰۰ پنجره انجام می‌شود؛ بدون --apply فقط PLAN_ONLY است:

```text
python -B -m userid_product.rebuild_cases --connection-json TEST_CONNECTION.json --database p24_userid_test_web --instance-id TEST_INSTANCE --source-scope p24:synthetic --limit 20
```

برای اعمال فقط همان batch، --apply افزوده می‌شود؛ مقدار after_ns خروجی، ورودی --after-ns فراخوانی بعد است تا windows=0 برسد. این فرمان migration، تحلیل، تغییر cursor منبع، انتقال baseline سشن یا حذف DB انجام نمی‌دهد. عملیات واقعی نصب و پشتیبان/rollback در WP05 تعیین می‌شود.

## توسعه و بررسی

```text
python -m pip install -r requirements-userid-web.txt
python -B -m unittest -v tests.test_userid_contracts tests.test_userid_extraction tests.test_userid_storage_contracts tests.test_userid_analysis tests.test_userid_web
python -B -m contracts.userid.validate
```

factory تنها `userid_product.web.create_app(config, connection, secret_key=...)` است. config از WebConfig با database/instance_id/source_scope و reviewer صریح ساخته می‌شود. connection دیکشنری اتصال به همان DB از خانوادهٔ p24_userid_* است؛ secret حداقل ۳۲ بایت دارد. factory هیچ پورت، Worker، migration یا اتصال خودکار باز نمی‌کند. اپراتور از config می‌آید، نه از ورودی کاربر؛ این نام ادعای حساب SSO نیست. احراز دسترسی استقرار، bind/reverse proxy، secret و چرخهٔ عمر فرایند در WP05 بسته می‌شود. سرور توسعهٔ Flask راه نصب تولید نیست.

آزمون‌های native با P24_USERID_TEST_DSN و DB جدا از خانوادهٔ p24_userid_test_* اجرا می‌شوند. نبود DSN یا مرورگر در suite مربوط خطاست، skip موفق نیست. آزمون مرورگر Playwright 1.62.0 و Chromium/Chrome واقعی می‌خواهد؛ مسیر با P24_USERID_BROWSER تعیین می‌شود. artifactهای تصویری CI فقط دادهٔ مصنوعی دارند.

```text
python -B -m unittest -v tests.test_userid_storage_pg tests.test_userid_analysis_pg tests.test_userid_web_pg
python -B -m unittest -v tests.test_userid_web_browser
```

qualifier لینوکس `tools/qualify_userid_storage.py` با --web و --browser همین مسیر را در یک PostgreSQL موقت، سپس recovery پس از SIGKILL اجرا می‌کند. گزارش و test log خارج از مخزن می‌مانند. CI قرارداد روی Windows/Ubuntu، native روی PostgreSQL 16/18 و مرورگر روی PostgreSQL 18 اجرا می‌شود؛ رسید واقعی نتیجه در PR و سند مشترک ثبت می‌شود.

## نتیجهٔ بررسی توسعه

در محیط توسعه، ۵۹ آزمون native روی PostgreSQL 17.12 و ۲ آزمون مرورگر با Chromium headless 150.0.7871.100 پاس شدند. برای محدودیت socket محیط، مرورگر محلی در single-process اجرا شد؛ CI از Chrome عادی استفاده می‌کند. fingerprint همهٔ جدول‌های جدید پس از SIGKILL و restart یکسان بود. ۱۴ آزمون HTTP قابل‌حمل و ۲۴۵ آزمون قرارداد/استخراج/ذخیره/تحلیل/قدیمی نیز پاس شدند. ۸۸ فایل manifest نسخهٔ Compact بدون تغییر باقی ماندند. مدل همچنان userid-ad-1-619158c326f9eadb358c است. نتیجهٔ دقیق CI Windows/Ubuntu، PG16/18، مرورگر و commit ادغام در PR و سند مشترک ثبت می‌شود؛ هیچ capture واقعی یا تنظیم خصوصی به artifact این بسته افزوده نشده است.

## تحویل به WP05 و محدودیت پذیرش

WP05 باید نصب مستقل روی ۵۰۲۲، code/data root و Task جدا، secret و reviewer، نسخهٔ دقیق build و model، migration/restore و راه‌اندازی وب را با manifest مناسب آماده کند. وب فعلی روی پورت فعلی و DB فعلی حفظ می‌شود؛ توقف دریافت/AD قدیمی هنوز انجام نشده است. هیچ فرمانی در این فاز روی سرور کاربر لازم نیست. بازگشت کد، DB را حذف یا Writer قدیمی را روشن نمی‌کند؛ برای rollback از WP04، پیش از بازگشت schema از backup تأییدشده استفاده شود و down migration حدسی اجرا نشود.

پایلوت زنده، دقت تشخیص با برچسب انسانی، تاریخچهٔ روز/هفته، ظرفیت هم‌زمان دریافت+AD+وب، پایداری هشت‌ساعته و پذیرش استقرار NOT_RUN این بسته‌اند و در WP05/WP06 سنجیده می‌شوند. مرورگر مصنوعی و تست تراکنش، مدرک این موارد نیستند. ارزیابی مستقل مدیر همچنان باز است.

## افزودهٔ telemetry در CR-014

HTTP v1 سه فیلد اختیاری first_analysis، current_analysis و latest_analysis را به data.telemetry اضافه می‌کند. کلیدهای قدیمی samples/p95_seconds/last_ack_ns سنجهٔ جاری‌اند؛ نمونهٔ قدیمی سه‌کلیدی معتبر است. هر سنجه total_windows، samples، unmeasured_windows، p95_seconds، max_seconds، last_ack_ns و measurement_status دارد. status یکی از NO_WINDOWS/MEASURED/PARTIAL/UNMEASURED است. latest_analysis زمان و revision اولین و جاریِ آخرین پنجره را صریح دارد. رسید جاری مفقود، seconds=null است حتی اگر رسید قبلی وجود داشته باشد. current فقط ورودی/مدل/خلاصهٔ سازگار و ACK به‌روز را پوشش می‌دهد. وضعیت قدیمیِ فاقد افزوده در UI قابل نمایش است.

پرس‌وجو حداکثر ۱۰۰۰ پنجرهٔ منتشرشدهٔ اخیر را می‌سنجد؛ p95 فقط نمونه‌های دارای جفت receipt معتبر را دارد. پوشش نمونه کنار عدد نمایش داده می‌شود. صفحهٔ آمادگی فقدان receipt آخرین پنجره را «اندازه‌گیری نشده» نشان می‌دهد. صفحهٔ فهرست و قرارداد هشت DTO اصلی تغییر نکرده‌اند.
