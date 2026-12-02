# اجرای مستقل و نگهداری نسخهٔ قدیمی — WP05

## نصب جداگانهٔ رابط آشنا — CR-017، مرجع ۱٫۲۱

این مرحله با درخواست مالک، وب پایلوت UserID را به رابط آشنای CR-016 می‌برد و دریافت و AD نسخهٔ پذیرفته‌شده را روشن نگه می‌دارد. سایت ارائهٔ Compact روی ۵۰۲۱ جایگزین نمی‌شود. مرجع وب، کامیت ثابت `ab634128097e9b58babf98d923c9cb177a33a0ed` است؛ چهار CI پس از ادغام آن موفق بوده‌اند. این نصب، پذیرش عملیاتی محصول یا جایگزینی سایت ارائه نیست.

| جزء | نسخه / محل کنترل |
|---|---|
| دریافت و AD | بستهٔ d1ddd6d با SHA-256 برابر fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20؛ همان config و data_root قبلی |
| وب تازه | USERID-RUNTIME-20261202-VIEWER1، ۱۸۴ فایل، SHA-256 برابر 1a90a9d4a2f8a0715236889af10861a0d569bcf2fe5fdb1c6cce6c31c7f961b9؛ کد و کنترل مستقل |
| مدل | در هر دو بسته userid-ad-1-b28126179a3ab3a434aa؛ هیچ بازتحلیل ناشی از تغییر مدل UI لازم نیست |
| داده و ورود | همان database/instance/source و فایل secrets؛ نظر اپراتور و شاهد تاریخی همان DB خوانده می‌شوند |

ابزار [install_userid_web.py](../../tools/install_userid_web.py) در مفسر محیط مستقلِ فعلی اجرا می‌شود. بدون apply فقط برنامه را می‌دهد. Git باید در PATH باشد. دریافت و AD باید از همان بستهٔ d1ddd6d، فعال و بدون خطا باشند و supervisor/history فعال نباشند؛ وضعیت متفاوت پیش از جابه‌جایی وب گزارش می‌شود. ابزار خطای BLOCKED پردازش را خودکار پاک نمی‌کند.

```powershell
& $PilotPython -X utf8 $Installer --current-config $CurrentPilotConfig --apply
```

مسیرها از config فعلی استخراج می‌شوند: کد تازه کنار انتشار قبلی با نام userid-web-ab63412 و کنترل وب در viewer-ab63412 کنار data فعلی قرار می‌گیرند. config وب تازه فقط role=web دارد؛ config و owner دریافت/AD عوض نمی‌شوند. هیچ pip، migration، create_source، rewind، حذف شواهد، Task یا توقف گروهی اجرا نمی‌شود. فایل‌های کد در حال اجرا درجا ویرایش نمی‌شوند. Git checkout تازه LF را کنترل می‌کند و SHA/manifest/مدل/requirements هر دو بسته را می‌سنجد؛ همان venv، با وابستگی‌های یکسان، قابل استفاده است.

نمایهٔ اختیاری IP فقط در DB مستقل UserID، با فرمان concurrent نسخهٔ وب آماده می‌شود. در زمان ساخت، وب فعلی و پردازش ادامه دارند. ابزار هر ۲۰ ثانیه انتظار ساخت و وضعیت پردازه‌های دریافت/AD را گزارش می‌کند؛ سقف ساخت ۳۰ دقیقه است. نمایهٔ نامعتبر یا هم‌نامِ نامنتظر حذف خودکار نمی‌شود؛ خروجی برای بررسی برمی‌گردد و وب فعلی حفظ می‌شود. دادهٔ کسب‌وکار با این مرحله نوشته نمی‌شود.

فقط نقش web فعلی با درخواست token همان مالک و تغییر محدود desired از فهرست خارج می‌شود. دریافت/AD در همان desired می‌مانند. وب تازه از فرمان canonical و به‌صورت detached روی ۵۰۲۲ بالا می‌آید؛ supervisor فعال نمی‌شود. شش GET احرازشده، رابط تازه، source و instance را کنترل می‌کنند؛ خطای گذرای 503 حداکثر سه بار تکرار می‌شود و مهلت خواندن صفحات افزایش ندارد. مشاهدهٔ پیش‌فرض ۴۵ ثانیه است؛ پایان آن Workerها را متوقف نمی‌کند. PID/token/زمان ایجاد دریافت و AD، config قبلی، جهت cursor و سلامت قابل مشاهدهٔ ۵۰۲۱ کنترل می‌شوند. جلو نرفتن cursor در یک مشاهدهٔ کوتاه به‌تنهایی خطا نیست؛ ممکن است منبع منتظر پنجرهٔ بعد باشد.

نتیجهٔ موفق `USERID_FAMILIAR_WEB_ONLINE` و گزارش عمومی `setup/Web_Install_Result.json` است. فقط خروجی نهایی یا همین گزارش عمومی برای پشتیبانی لازم است. journal و config زیر private، حاوی مشخصات کنترل‌اند و نباید ارسال شوند. ابزار هیچ رمز یا فرمان پردازه را در خروجی عمومی چاپ نمی‌کند. خواندن فایل‌های فعال Windows در خودِ observer با share-delete انجام می‌شود؛ کد Workerهای در حال اجرا تغییر نمی‌کند.

اگر وب تازه راه نیفتد، ابزار فقط وب تازه را با token خاموش و وب قبلی UserID را برمی‌گرداند. بازگشت دستی با همان ابزار و config دریافت انجام می‌شود:

```powershell
& $PilotPython -X utf8 $Installer --current-config $CurrentPilotConfig --rollback --apply
```

اجرای دوبارهٔ نصب پس از موفقیت، همان وب فعال را نگه می‌دارد. پس از قطع کنترل‌کننده در مرحلهٔ تعویض، journal خصوصی ادامهٔ امن را ممکن می‌کند. مسیر یا صاحب نامنتظر، تغییر config/desired خارجی، توقف پردازش، یا timeout حل‌نشده، نتیجهٔ موفق تولید نمی‌کند. اگر بازگشت خودکار تأیید نشود، گزارش صریحاً old_userid_web_restored=false می‌دهد؛ PID نامعلوم کشته نمی‌شود.

پس از جداشدن وب، فرمان عمومی start/stop نسخهٔ قدیمی را برای نگهداری وب استفاده نکنید: آن فرمان همهٔ نقش‌های همان config را مدیریت می‌کند. ابزار بالا فرمان نصب/بازگشت وب این مرحله است. راه‌اندازی پس از reboot یا فعال‌کردن ناظر/Task، اقدام عملیاتی جداگانه با برنامهٔ خودش است. دقت برچسب‌خورده، ظرفیت واقعی ۸٬۰۶۴ پنجره و پایلوت هشت‌ساعته همچنان شرط پذیرش مستقل‌اند.

شواهد این تحویل: guardهای قابل‌حمل و share-delete واقعی Windows؛ بسته‌های ثابت قدیم/جدید با PostgreSQL 16 و 18، ادامهٔ دریافت و AD با PID ثابت، ورود و شش مسیر وب، تکرار نصب، rollback، خطای warm-up و قطع کنترل‌کننده. نتیجهٔ قطعی CI در PR ابزار ثبت می‌شود. آزمون محلیِ دارای ref جایگزین، فقط وقتی همان fingerprint بستهٔ ثابت وب را دارد مجاز است؛ CI خود کامیت ab63412 را استفاده می‌کند. اجرای موفق آزمایش، ادعای نصب روی میزبان مالک نیست.

## سابقهٔ راهنمای WP05

بستهٔ تاریخی CR-012، مرجع ۱٫۱۶: **USERID-RUNTIME-20261201-REVIEW5** با ۱۷۹ فایل. اصلاح مبنای تاریخی و ابزار پروفایل در [مرجع جاری](MASTER_PLAN_FA.md) ثبت است؛ نسخه‌های پایین سابقهٔ تحویل‌اند. گزارش userid-offline-profile-2 زمان داده و تحلیل معتبر را جدا می‌کند و جمعیتِ فاقد تحلیل به‌روز را null می‌دهد. schema و migration جدید لازم نیست. خروجی GET محدودِ نسخهٔ قدیمی فقط برای آماده‌سازی نامزدهای دقت است و استقرار یا پذیرش دقت محسوب نمی‌شود.

بستهٔ تاریخی CR-011، مرجع ۱٫۱۵: **USERID-RUNTIME-20261130-REVIEW4** با ۱۷۹ فایل. اصلاح انتخاب بازه و سابقهٔ IP در [مرجع جاری](MASTER_PLAN_FA.md) ثبت است؛ بخش‌های نسخه‌دار قدیمی زیر، سابقهٔ تحویل‌اند. migration جدید لازم نیست. ابزار qualifier پس از capture replay، پروفایل عضویت نهایی actorها را در DB محلی p24_userid_test_* اندازه می‌گیرد و شکاف/تحلیل dirty را پوشش کامل نمی‌نامد. نبود تاریخچهٔ واقعی ۲۸روزه، دقت برچسب‌خورده و پایلوت مستقل است؛ این بسته فرمان نصب روی سرور نیست.

مرجع جاری [MASTER_PLAN_FA نسخهٔ ۱٫۲۱](MASTER_PLAN_FA.md) است. نسخهٔ نهایی و fingerprint از رسید PR جاری خوانده شوند. CR-014 انتظار قفل و زمان تحلیل جاری را تکمیل کرد؛ CR-015 تعارض انتشار رقیب را از خطای منبع جدا می‌کند. این راهنما مجوز نصب یا تغییر سرور نیست.

تاریخچهٔ تحویل WP05: مرجع مشترک ۱٫۱۳، ۳۰ نوامبر ۲۰۲۶ تهران. تحویل اصلی WP05 در PR 97 و commit 6e4b301 ثبت شد؛ build آن USERID-RUNTIME-20261129-1 بود. بستهٔ اصلاحی تاریخی USERID-RUNTIME-20261129-REVIEW در PR 99 و commit `30ce4235ca7cd72bb0ec25a6abbfbb55010b6231` ادغام شده است؛ [CR-007 و CR-008](COORDINATION_FA.md) اصلاحات دریافت، پوشش، شاهد، مدل، صف، حافظه و ادامهٔ عملیات را تکمیل کردند؛ migration 004 افزایشی و rebuild صریح projection نسخهٔ ۲ همراه آن‌اند. [مرجع جاری](MASTER_PLAN_FA.md) رسید چهار workflow موفق و دامنهٔ تحویل را ثبت می‌کند. migrationهای 001 تا 003 و byteهای قدیمی ثابت‌اند. این تحویل توسعه، اجرای فرمان روی سرور یا پذیرش ظرفیت واقعی نیست؛ R15 در کد با صف DB و reconnect آزموده شده است؛ عملیات واقعی سرور همچنان NOT_RUN است.

اصلاح CR-009 با build `USERID-RUNTIME-20261130-REVIEW2` و ۱۷۷ فایل تحویل می‌شود. migration 005 فقط ایندکس انتخاب مرجع actor است؛ مدل تازه، مرجع ناسازگار را قدیمی‌ترین اول بازسازی می‌کند. snapshot و رسید انتخابی متعلق به همان پردازه‌اند و پس از restart از نو خوانده می‌شوند. نصب واقعی، ظرفیت همهٔ کاربران، بازیابی سرور و پایلوت همچنان دروازهٔ مستقل‌اند؛ آزمون ۸٬۰۶۴ مرجع مصنوعی مجوز freeze یا start سرور نیست.

## اجزای قابل اجرا

| جزء | رفتار |
|---|---|
| prepare | بررسی manifest، مسیر واقعی، DB/instance/source و migration صریح؛ به‌صورت پیش‌فرض PLAN_ONLY |
| ingest | پنجرهٔ کامل ES با projection حاوی UserID؛ استخراج و publication اتمیک WP02 |
| analysis | اجرای run_one نسخه‌دار WP03، projection و ACK اتمیک؛ تغییر fingerprint مدل، مرجع ناسازگار را در صف بازسازی قرار می‌دهد |
| web | Waitress روی تنها پورت ۵۰۲۲؛ تنظیمات و secret و reviewer مستقل |
| history | یک بازهٔ صریحِ پوشش‌داده‌شده، حداکثر ۲۸۸ پنجره؛ تقدم دریافت و صف AD |
| supervisor | نقش‌های فعال همین نصب؛ حداکثر سه تلاش راه‌اندازی، با شمارش پایدار |
| archive-web | نمایش Compact با کد ثابت و نقش SQL فقط SELECT؛ چرخهٔ عمر مستقل از stop/rollback نسخهٔ جدید |

دریافت اولیهٔ تاریخچه، همان پیشروی پیوستهٔ ingest از source_start_ns است. نشانگر منبع جهش یا عقب‌گرد نمی‌کند. نقش history برای بازخوانی محدودِ بازهٔ قبلاً پوشش‌داده‌شده است؛ تاریخچهٔ پیش از start یا پرش به زنده بدون قرارداد جدید ایجاد نمی‌شود. فقدان سند و پنجرهٔ معتبرِ خالی با شکست تمامیت فرق دارد.

هر پنجرهٔ تازه حداکثر دو پنجرهٔ overlap قبلی را در صف محلی محدود قرار می‌دهد. در حالت عقب‌ماندگی صفر، همان پنجره‌ها پیوسته poll نمی‌شوند. شمارش تلاش پیش از دریافت ثبت می‌شود؛ crash هم تلاش محسوب می‌شود. پس از سه شکست، کار BLOCKED می‌ماند و cursor جلو نمی‌رود. پس از رفع علت و توقف نقش‌های منبع، retry-source --apply بودجهٔ یک دورهٔ دستی جدید را ثبت می‌کند؛ این فرمان داده یا cursor را تغییر نمی‌دهد. pending و sealing همان سیاست watermark رویداد WP02 هستند.

## تنظیمات و استقلال نصب

[Schema اجرایی](../../contracts/userid/runtime/v1/schema.json) و [مثال مصنوعی](../../contracts/userid/runtime/v1/example.json) مرجع‌اند. مثال روی سرور قابل اجرا فرض نشود: start، scope، DB، مسیرها، stream قدیمی و پورت واقعی باید از ممیزی و تصمیم نصب بیایند. legacy=null فقط نصب آزمایشی/مستقل بدون نسخهٔ قدیمی را مدل می‌کند؛ در cutover این پروژه باید مشخصات نسخهٔ موجود ثبت شود.

پوشهٔ code، پوشهٔ data و code/project قدیمی با مسیر واقعی disjoint بررسی می‌شوند؛ alias و symlink مجوز استفاده از مسیر مشترک نمی‌دهند. Python جدید از venv قدیمی گرفته نمی‌شود. config و secrets خارج از code نگهداری می‌شوند. owner.json نصب را به instance، DB، source، code/data، fingerprint بسته و endpointهای منبع/DB می‌بندد؛ تغییر endpoint با همان scope پذیرفته نمی‌شود. تغییر رمز اتصال نیازمند تغییر هویت منبع نیست.

فایل secrets.local.json خصوصی شامل database، elasticsearch و web_secret است؛ maintenance فقط برای CREATE DATABASE صریح، legacy_database برای نقش SELECT قدیمی و web_auth اختیاری برای دسترسی وب است. database به نام دقیق DB جدید محدود است؛ maintenance فقط postgres است. config واقعی، secret، داده و گزارش backup وارد Git نمی‌شوند. هیچ تنظیم قدیمی به‌صورت خودکار کشف یا اجرا نمی‌شود.

نمونهٔ ساختاری خصوصی با مقادیر جایگزین:

```json
{
  "database": {"host":"127.0.0.1","port":5432,"dbname":"p24_userid_example","user":"NEW_RUNTIME_ROLE","password":"REPLACE"},
  "elasticsearch": {"host":"https://example.invalid","index_pattern":"REPLACE","username":"REPLACE","password":"REPLACE","verify_certs":true},
  "web_secret":"REPLACE_WITH_AT_LEAST_32_RANDOM_BYTES",
  "web_auth":{"username":"REPLACE","password":"REPLACE_WITH_AT_LEAST_16_CHARACTERS"},
  "maintenance":{"host":"127.0.0.1","port":5432,"dbname":"postgres","user":"EXPLICIT_ADMIN","password":"REPLACE"},
  "legacy_database":{"host":"127.0.0.1","port":5432,"dbname":"OBSERVED_OLD_DATABASE","user":"OLD_SELECT_ONLY_ROLE","password":"REPLACE"}
}
```

bind پیش‌فرض مثال 127.0.0.1 است. listener شبکه‌ای بدون web_auth رد می‌شود. در صورت تنظیم web_auth، HTML/API آرشیو و نسخهٔ جدید Basic Auth دارند؛ healthz فقط زنده بودن را نشان می‌دهد. Basic Auth در دسترسی شبکه‌ای باید پشت HTTPS/reverse proxy اجرا شود؛ secret نام اپراتور، ادعای SSO ایجاد نمی‌کند. وب توسعهٔ Flask مسیر نصب نیست.

## چرخهٔ عمر و Taskها

نصب به Python 3.12 و requirements-userid-runtime.txt نیاز دارد. code در انتشار ثابت و data خارج از آن قرار می‌گیرد. بستهٔ Git و manifest تحویل‌اند؛ ZIP روتین یا مسیر به‌روزرسانی درجا برای نسخهٔ قدیمی ایجاد نشده است. دستور پایه در code جدید:

```text
python -m pip install -r requirements-userid-runtime.txt
python -B -m userid_product.runtime version --config ABSOLUTE_DEPLOYMENT_JSON
python -B -m userid_product.runtime prepare --config ABSOLUTE_DEPLOYMENT_JSON
python -B -m userid_product.runtime prepare --config ABSOLUTE_DEPLOYMENT_JSON --create-database --apply
python -B -m userid_product.runtime status --config ABSOLUTE_DEPLOYMENT_JSON
```

برای DB موجودِ متعلق به همین نصب، create-database حذف می‌شود. prepare ضمن ایجاد source دقیق، migrationهای موجود، از جمله 004_observations.sql، را صریح اجرا می‌کند؛ داده reset نمی‌شود. پیش از بررسی اپراتوری پرونده‌های موجود، rebuild صریح projection نسخهٔ ۲ لازم است؛ مسیر و رسید آن در [راهنمای وب](WEB_FA.md) آمده است. تغییر نصب در حال اجرا پذیرفته نمی‌شود. وب خودکار migrate/backfill نمی‌کند.

start، stop، rollback، prepare، task-install، task-disable، backup، restore و legacy-freeze بدون --apply فقط برنامه برمی‌گردانند. run، scheduled و archive-web entry point پردازه‌اند؛ مسیر کنترل عادی start است. status و version خواندنی‌اند. legacy-inventory فقط با --receipt یک گزارش محلی می‌نویسد.

```text
python -B -m userid_product.runtime start --config ABSOLUTE_DEPLOYMENT_JSON --apply
python -B -m userid_product.runtime stop --config ABSOLUTE_DEPLOYMENT_JSON --apply
python -B -m userid_product.runtime retry-source --config ABSOLUTE_DEPLOYMENT_JSON --apply
python -B -m userid_product.runtime task-install --config ABSOLUTE_DEPLOYMENT_JSON --apply
python -B -m userid_product.runtime task-install --role archive --config ABSOLUTE_DEPLOYMENT_JSON --apply
python -B -m userid_product.runtime rollback --config ABSOLUTE_DEPLOYMENT_JSON --apply
```

Taskهای Windows فقط P24-UserID-INSTANCE-supervisor و P24-UserID-INSTANCE-archive هستند. Action شامل Python و config و working directory دقیق است؛ Task موجود با Action متفاوت overwrite/disable نمی‌شود. نصب Task آن را فوراً start نمی‌کند. Task از SYSTEM و RestartCount=3 استفاده می‌کند؛ رمز در Action نیست. desired roles خالی پس از stop باعث می‌شود Task یا reboot، دریافت/AD را خودکار روشن نکند. Task آرشیو مستقل است.

نقش اجرایی علاوه بر PID به زمان ایجاد پردازه، argv و token متصل است و advisory lease در DB/instance/source/role دارد. start تا وضعیت واقعی نقش‌ها، به‌ویژه bind وب، صبر می‌کند؛ stop با token و خروج تأییدشده تمام می‌شود. هیچ PID ناشناس یا پردازهٔ نصب دیگر kill نمی‌شود. source/SQL error فقط code و SQLSTATE بی‌محتوا دارد؛ DSN و exception خصوصی چاپ نمی‌شوند. status backlog منبع، صف AD، زمان heartbeat و آخرین نتیجهٔ محدود را جدا می‌دهد.

## ممیزی و برنامهٔ مشخص سرور

ابتدا فقط فایل stdlib-only زیر روی سرور فعلی اجرا می‌شود؛ نه import پروژه دارد، نه به DB وصل می‌شود و نه Task/Worker را تغییر می‌دهد:

```text
.venv\Scripts\python.exe tools\inspect_userid_host.py --project ABSOLUTE_OLD_PROJECT_ROOT --output UserID_Host_Inventory.json
```

مسیر فایل ابزار باید محل واقعی دریافت آن باشد. ممیزی، candidateهای code root، تطبیق manifest، listenerهای ۵۰۲۱/۵۰۲۲، Taskهای P24 و fingerprint argv پردازه‌های Compact را می‌دهد. argv کامل و رمز چاپ نمی‌شود. با این نتیجه، پورت اصلی ارائه و listener اضافی، مسیر کد ثابت، نام DB/schema/stream، Taskها و زمان شروع منبع جدید در برنامهٔ اجرایی ثبت می‌شوند. اگر پورت اصلی قدیمی ۵۰۲۲ باشد، تعارض با الزام پورت جدید تصمیم حل‌نشده است؛ کد آن را پنهانی جابه‌جا نمی‌کند.

آرشیو به نقش login فقط SELECT نیاز دارد؛ superuser، CREATE و هر مجوز مؤثر INSERT/UPDATE/DELETE/TRUNCATE/TRIGGER رد می‌شوند. نقش باید USAGE دو schema و SELECT جدول‌ها و sequenceهایشان داشته باشد. ساخت/تغییر این نقش یک اقدام صریح DBA در برنامهٔ نهایی است؛ ابزار inventory خودش آن را ایجاد نمی‌کند.

## ترتیب cutover قابل بررسی

۱. ثبت inventory خواندنی و config مستقل؛ تثبیت code قدیمی و تأیید نمایش فعلی، backup/restore قبلی و شواهد native/browser/recovery/capacity. فایل acceptance باید fingerprint همین بسته و نتیجهٔ PASS هر gate را داشته باشد؛ دادهٔ مصنوعی جای ظرفیت نمایندهٔ تولید را نمی‌گیرد.

۲. legacy-inventory --receipt OLD_INVENTORY.json، سپس legacy-freeze بدون --apply برای برنامهٔ دقیق. apply فقط پس از بررسی همین برنامه و تطبیق مالکیت/config/Action و tokenهای receipt اجرا می‌شود؛ رشد عادی شمار سطر یا زمان آخرین داده، تغییر مالکیت محسوب نمی‌شود. همهٔ نقش‌ها و دو Task شناخته‌شدهٔ قدیمی با XML و Action دقیق پیش از اولین تغییر کنترل می‌شوند؛ supervisor و سپس history/ingest/analysis/web با token خود نصب متوقف می‌شوند. journal پایدار، ادامه پس از توقف نیمه‌تمام را ثبت می‌کند. نسخهٔ ناشناخته یا token نامعتبر متوقف نمی‌شود و خطای صریح می‌دهد.

۳. archive-web روی پورت قبلی و با role SELECT راه می‌افتد. راه‌اندازی نمایش در freeze تأیید می‌شود. root و قالب‌ها و صفحه‌بندی قدیمی حفظ‌اند؛ برچسب آرشیو اضافه می‌شود، همهٔ POSTها رد می‌شوند و تاریخ پیش‌فرض incidents از آخرین دادهٔ ذخیره‌شده است. آمادگی آماری یا freshness قدیمی بازنویسی نمی‌شود.

۴. legacy-backup و legacy-restore از وضعیت نهایی متوقف‌شده؛ restore فقط در DB تازه انجام می‌شود. تطبیق تمام جدول‌ها و sequenceها در هر دو schema و برابری وضعیت اصلی با backup لازم است. receipt فقط پس از اجرای واقعی VERIFIED می‌شود.

۵. start جدید تنها پس از تأیید freeze، غیرفعال بودن Taskهای قدیمی، نبود پردازهٔ قدیمی، پاسخ آرشیوی و restore نهایی مجاز است. Taskهای جدید سپس با Action دقیق ثبت می‌شوند. وب آرشیوی پس از stop/rollback جدید برقرار می‌ماند. rollback به هیچ عنوان Writer قدیمی را روشن یا DB را حذف نمی‌کند.

فرمان‌های عملیاتی این ترتیب:

```text
python -B -m userid_product.runtime legacy-inventory --config ABSOLUTE_DEPLOYMENT_JSON --receipt OLD_INVENTORY.json
python -B -m userid_product.runtime legacy-freeze --config ABSOLUTE_DEPLOYMENT_JSON --receipt OLD_INVENTORY.json
python -B -m userid_product.runtime legacy-freeze --config ABSOLUTE_DEPLOYMENT_JSON --receipt OLD_INVENTORY.json --acceptance QUALIFICATION.json --apply
python -B -m userid_product.runtime legacy-backup --config ABSOLUTE_DEPLOYMENT_JSON --pg-bin ABSOLUTE_PG_BIN --apply
python -B -m userid_product.runtime legacy-restore --config ABSOLUTE_DEPLOYMENT_JSON --pg-bin ABSOLUTE_PG_BIN --receipt LEGACY_BACKUP_RECEIPT --target p24_userid_legacy_restore_check --apply
```

این‌ها برنامهٔ اجرایی‌اند و در تحویل توسعه روی سرور کاربر اجرا نشده‌اند. مقادیر placeholder جای برنامهٔ تأییدشدهٔ سرور نیستند. پس از توقف بخشی از نقش‌ها و شکست یک gate، وضعیت صریح گزارش می‌شود؛ بازگشت خودکار به Writer قبلی یا حذف شاهد انجام نمی‌شود.

## backup و restore نسخهٔ جدید

```text
python -B -m userid_product.runtime backup --config ABSOLUTE_DEPLOYMENT_JSON --pg-bin ABSOLUTE_PG_BIN --apply
python -B -m userid_product.runtime restore --config ABSOLUTE_DEPLOYMENT_JSON --pg-bin ABSOLUTE_PG_BIN --receipt BACKUP_RECEIPT --target p24_userid_restore_check --apply
```

pg_dump و fingerprint جدول‌ها از یک snapshot صادرشدهٔ REPEATABLE READ استفاده می‌کنند. sequenceها MVCC نیستند؛ مقدارشان پیش و پس از dump مقایسه می‌شود. اگر sequence در این بازه جلو برود، backup موفق اعلام نمی‌شود و پس از آرام‌شدن نوشتن دوباره گرفته می‌شود. custom dump فقط schema مربوط را شامل می‌شود؛ فایل تنظیمات و رمزها داخل آن نیستند، اما داده و بازخورد حساس‌اند و در data/backups خصوصی می‌مانند. رمز به command line ابزار داده نمی‌شود. فایل ناتمام به‌جای backup موفق عرضه نمی‌شود.

restore فقط CREATE روی DB تازهٔ p24_userid_* دارد؛ target موجود، DB جاری و DB قدیمی رد می‌شوند. pg_restore تراکنشی است؛ شکست، DB آزمایشی را با خطای صریح نگه می‌دارد و دادهٔ اصلی را تغییر نمی‌دهد. تطبیق محتوا/تعداد جدول‌ها، revision، نظر و وضعیت sequenceها شرط VERIFIED است. ابزار client PostgreSQL باید با نسخهٔ server سازگار باشد. secret/cfg جداگانه باید در پشتیبان خصوصی نصب نگهداری شوند؛ بازیابی داده خودکار config یا مسیر سرویس را عوض نمی‌کند.

## آزمون و حدود تحویل

PortableRuntime جداسازی مسیر و alias، marker/endpoint، schema، حالت PLAN_ONLY، مالکیت PID، credential وب، Task specification و gate را بررسی می‌کند. suite اختصاصی Windows، ثبت واقعی Task، اجرای entry point و disable را در Windows CI انجام می‌دهد؛ نبود Windows محلی موفقیت آن محسوب نمی‌شود.

NativeRuntime با PostgreSQL واقعی، ES پروتکل آزمایشی، پردازه‌های واقعی، Waitress روی ۵۰۲۲، crash/restart پردازه، توقف مستقل دو نصب، سقف recheck، failure بدون پیشروی، lease رقابتی، آرشیو با پرونده و شاهد واقعیِ مصنوعی، عدم نوشتن، نقش SQL، backup/restore دو schema و حفظ sequenceها را بررسی می‌کند. تست‌های WP02/WP03/WP04 و مرورگر موجود نیز حفظ‌اند. qualifier با --runtime، PG موقت و recovery پس از SIGKILL را اجرا می‌کند. نتایج دقیق و CI روی همان درخت کد در PR و مرجع مشترک ثبت می‌شوند.

پورت/Task/ES/DB سرور واقعی، حجم پرتراکم چندروزه، دقت برچسب‌خورده، ظرفیت هم‌زمان نماینده، پایلوت هشت‌ساعته و cutover/restore روی سرور کاربر NOT_RUN هستند. gate تولید با گزارش مصنوعی PASS نمی‌شود. بازنشستگی و حذف DB قدیمی پس از WP06 و پایان نیاز ارائه تصمیم جدا دارد؛ هیچ فرمان حذف داده در runtime تحویل نشده است.

## سنجش هم‌زمان آفلاین و قفل publication

فرمان tools/qualify_userid_concurrent.py --help فقط راهنما را نشان می‌دهد. اجرای آن به --pg-bin و --pg-share محلی، --manifest فایل‌های خصوصی و --report نیاز دارد؛ تنظیمات واقعی یا DSN موجود را نمی‌پذیرد. cluster و DB از خانوادهٔ p24_userid_test_* تازه‌اند. این ابزار benchmark کوتاه فایل است؛ منبع ES زنده، supervisor و recheck را benchmark نمی‌کند و هشت ساعت یا تاریخچهٔ نماینده را جایگزین نمی‌کند. بار وب شامل status و فهرست API/HTML است؛ case_detail در این گزارش اندازه‌گیری نمی‌شود.

WAITING_FOR_SOURCE_LOCK در نقش analysis به معنی انتظار برای publication هم‌زمان است. خطای 55P03 پس از rollback به انتظار تبدیل می‌شود؛ PID Worker و پنجرهٔ معوق حفظ‌اند. خطای 57014 و خطاهای دیگر به این وضعیت تغییرنام نمی‌دهند. مدت قفل یا statement بالا نرفته است.

## انتظار قفل Writer و سنجهٔ نسخهٔ جاری در CR-014

اگر publish پس از خواندن موفق منبع به 55P03 برسد، ingest/history همان job را در حالت WAITING_FOR_SOURCE_LOCK نگه می‌دارند. rollback پیش از receipt انتظار انجام شده است؛ cursor و شمارها جلو نمی‌روند و تلاش از budget خطای ES کم نمی‌شود. خطای واقعی منبع و crash همچنان تلاش محسوب می‌شوند؛ سه خطا هنوز مسیر BLOCKED را دارند. انتظار با stop اپراتور قطع می‌شود و راه‌اندازی بعدی همان job را ادامه می‌دهد. توقف اپراتور با Supervisor بی‌اثر نمی‌شود.

در CR-015، تغییر publication epoch توسط نویسندهٔ دیگر نیز پس از rollback همان تلاش را پس می‌دهد، ولی رسید متمایز WAITING_FOR_PUBLICATION_FENCE دارد. دور بعد fence را دوباره می‌خواند؛ cursor، شمارهای ثبت و coverage_known تا receipt قطعی تغییر نمی‌کنند. بازخوانی کامل تاریخچه بدون خطای واقعی یا نتیجهٔ نامعلوم، پس از یک یا سه تعارض همچنان COMPLETE است. شمار خطاهای واقعی قبلی و سقف سه تلاش حفظ‌اند؛ این مسیر بودجهٔ خطاهای منبع را پاک نمی‌کند.

ابزار هم‌زمان و API status از storage.timing استفاده می‌کنند. publication_to_first_analysis_commit و publication_to_analysis_commit جدا هستند؛ دومی فقط receipt مربوط به تحلیل جاریِ به‌روز و سازگار را می‌شمارد. برای هرکدام، تعداد نمونه، کل پنجره و پنجرهٔ بدون اندازه‌گیری می‌آید. receipt گمشده با timestamp تحلیل یا receipt قدیمی جایگزین نمی‌شود. timing_version ابزار userid-analysis-latency-2 است. کمبود receipt جاری، gate را UNMEASURED و خروجی CLI را ناموفق می‌کند؛ p95>=300 نیز FAIL است. گزارش داده و وضعیت صف همچنان ذخیره می‌شود تا نبود اندازه‌گیری با خرابی داده یکی نشود.

در بازبینی fixture منبع، رکورد اولیه باید با همان RequestID و document origin بازخوانی‌شونده سازگار باشد؛ خطای SOURCE_DOCUMENT_REMOVED_MUTATED_OR_MOVED همچنان باید BLOCKED بماند. اصلاح انتظار قفل، حذف یا جابه‌جایی سند منبع را مجاز نمی‌کند.
