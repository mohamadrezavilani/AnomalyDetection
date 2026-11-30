# پیاده‌سازی و تحویل WP02

افزودهٔ جاری CR-011 / مرجع ۱٫۱۵: Worker در snapshot با analysis_policy، فقط NETWORKهای موجود در خلاصهٔ جاری و تمام SERVICEهای مرجع کوتاه را می‌خواند. actorها دسته‌ای و مرجع بلند جریانی می‌مانند. نمونهٔ ۹۰۰ IP تاریخی، درخواست عادی و سپس بازگشت یک IP را بدون افزایش بودجه ثبت می‌کند. رابط snapshot بدون analysis_policy همچنان خواندن کاملِ ممیزی است؛ شرح تاریخی «همهٔ service/networkها» در بخش‌های پایین مربوط به همان رابط است. hash، رسید projection، reference vector و fenceهای commit حفظ‌اند. SQL 001 تا 005 ثابت است.

رسید تاریخی WP02، ادغام‌شده در PR 94؛ قرارداد p24-userid-2.1، identity/features نسخهٔ ۲ و رابط userid-storage-1. کار از تحویل WP01 آغاز و با بازبینی WP00 در c68f3067c87acf884fb8d90ec5bea1b613a0d688 همگام شده است. شاخه codex/userid-wp02 است؛ رسید PR و CI وضعیت ادغام را مشخص می‌کند.

WP02 ذخیره‌سازی مستقل و آزمون بومی را تحویل می‌دهد. SQL یا پیکربندی نصب قدیمی مصرف نمی‌شود؛ ایجاد DB و عملیات این مرحله فقط در محیط آزمایشی جدا انجام شده است. هیچ collector، AD یا وب تولید فعال نشده است. **برای این تحویل اجرای دستور نصب، migration یا restart روی سرور لازم نیست.**

**رابط جاری CR-009:** Worker، snapshot را با analysis_policy صریح می‌خواند. metadata تمام افق، projection محدود مرجع کوتاه و سهم‌های بلندِ actorهای لازم جدا خوانده می‌شوند؛ contributionهای بلند به‌ترتیب actor تجمیع و به fitted scalar تبدیل می‌شوند. projection رسید همان پردازه دارد؛ پس از restart باید snapshot تازه گرفت. commit نسخهٔ WP03، analysis_receipt ورودی واقعی و تمام خروجی‌ها را پیش از ACK کنترل می‌کند. request_reanalysis فقط هدف را dirty می‌کند؛ مصرف‌کنندگان پس از تغییر مؤثر summary بی‌اعتبار می‌شوند. SQL 005 ایندکس تاریخچهٔ actor را اضافه می‌کند؛ 001 تا 004 ثابت‌اند. رابط کاملِ بدون analysis_policy برای ممیزی حفظ شده است. [مرجع ۱٫۱۳](MASTER_PLAN_FA.md) شاهد و محدودیت ظرفیت را دارد.

## فایل‌ها و وابستگی‌ها

| مسیر | مسئولیت |
|---|---|
| userid_product/storage/database.py | expected DB/instance، عدم پذیرش DB نامرتبط و migration تراکنشی با checksum |
| userid_product/migrations/001_initial.sql | schema مستقل userid و جداول/ایندکس/قیود اولیه |
| userid_product/storage/repository.py | publication، state، revision، تاریخچه، dirty/retraction، افق و نگهداری محدود |
| userid_product/storage/analysis.py | snapshot علّی و commit اتمیک summary/finding/ACK؛ فاقد الگوریتم AD |
| userid_product/storage/protocol.py | AnalysisSnapshot و بودجه‌های نسخه‌دار |
| userid_product/db.py | create/migrate/status صریح؛ بدون کشف خودکار config یا راه‌اندازی سرویس |
| tools/qualify_userid_storage.py | cluster دورریختنی، آزمون native، capture خصوصی و بازیابی پس از SIGKILL |
| tests/test_userid_storage_contracts.py | هفت آزمون قابل اجرای Linux/Windows بدون DB |
| tests/test_userid_storage_pg.py | ۳۵ آزمون تراکنش و رقابت و نسخه‌ها روی PostgreSQL واقعی |

requirements-userid اکنون jsonschema==4.25.1 و psycopg[binary]==3.3.6 دارد. requirements قدیمی، کد Compact و manifestهای آن تغییر نکرده‌اند. import هیچ اتصالی باز نمی‌کند. هر worker باید Database/Repository و اتصال خودش را داشته باشد؛ اشتراک یک connection میان workerها رابط مجاز نیست.

## محافظ دیتابیس و migration

Database به connection dict، expected_database و instance_id صریح نیاز دارد. نام فقط خانوادهٔ p24_userid_* است و با dbname پیکربندی و current_database واقعی تطبیق می‌یابد. options/service/DSN پنهان جای این کنترل را نمی‌گیرد. جدول userid.instance، instance و نسخهٔ storage/contract/identity/features را تثبیت می‌کند؛ نسخه یا instance ناشناخته پیش از نوشتن رد می‌شود.

bootstrap فقط DB بدون اشیای برنامهٔ دیگر را می‌پذیرد. migration و بررسی bootstrap با advisory lock مشترک سریالی می‌شوند. SQL، metadata نسخه و checksum در یک تراکنش‌اند؛ شکست DDL چیزی از نصب نیمه‌کاره باقی نمی‌گذارد. checksum متفاوت یا نسخهٔ ناشناخته، migration خودکار انجام نمی‌دهد. ایجاد DB عملیات مدیریتی جدا با اتصال صریح postgres است؛ DB موجود overwrite نمی‌شود.

نام پیشنهادی p24_userid_v1 شمارهٔ قرارداد DTO نیست؛ انتخاب/مالکیت نهایی با WP05 است. هیچ دادهٔ نسخهٔ سشن به این schema منتقل نمی‌شود. ابزارهای native فقط نام p24_userid_test_* را قبول می‌کنند و cluster مستقل خودشان را ایجاد/حذف می‌کنند.

## انتشار پنجره و manifest

CR-003، document_digest را به SourceWindow اضافه می‌کند. extract_window علاوه بر stateها، source_documents را به‌صورت document_key → content_hash در batch برمی‌گرداند. hash روی SourceRecord نرمال‌شدهٔ پروفایل، بدون seen_at است؛ metadata مصرف‌نشده، _score و sort شاهد محتوای رفتاری نیستند. origin فیزیکی نسخهٔ ۲ حفظ شده است. manifest فقط hash دارد و raw-log archive نیست.

publish ابتدا شمارش، hash manifest، scope و بودجهٔ state را بررسی می‌کند. در تراکنش همان منبع، expected_publication_epoch زیر lock دوباره سنجیده می‌شود. سپس certificate و منشأها، checkpoint/Behavior/history، journal اصلاح سهم actor، dirty و cursor با هم نوشته می‌شوند. رسید PUBLISHED بعد از commit واقعی برمی‌گردد. فراخوانی در transaction بیرونی رد می‌شود تا رسیدِ commit پیش از commit مالک بیرونی صادر نشود.

در افق قابل اصلاح، منشأ قبلی نباید حذف، تغییر یا به پنجرهٔ دیگری منتقل شود. append معتبر پذیرفته می‌شود؛ حذف/تغییر دادهٔ قبلی، کل انتشار را rollback می‌کند. replay دقیق، با ساعت مشاهدهٔ جدید هم REPLAY_UNCHANGED است و cursor/epoch/revision تازه نمی‌سازد. cursor فقط پنجرهٔ بعدی پیوسته را جلو می‌برد؛ شکاف یا شروع پیش از مبدأ مجاز نیست.

دو نوع نسخهٔ پنجره جدا هستند: capture_revision تغییر مجموعهٔ اسناد دریافت‌شده است؛ revision ورودی منطقی همان پنجره برای AnalysisResult.source_window_revision است. رفتار دیررس می‌تواند ورودی پنجرهٔ قبلی را اصلاح کند، حتی وقتی certificate آن پنجره تغییر نکرده است.

## اصلاح رفتار و هویت

کلید RequestID/Behavior و namespace مطابق قرارداد مشترک‌اند. تغییر UID از MISSING به VALID یا VALID به CONFLICT، همان رفتار را اصلاح می‌کند؛ UID در session_id قرار نمی‌گیرد. state_hash تغییر checkpoint و behavior_hash تغییر مؤثر تحلیل را جدا می‌کنند. تغییر صرف نمونهٔ provenance، رفتار تاریخی با همان revision را بازنویسی نمی‌کند؛ checkpoint شاهد تازه را نگه می‌دارد.

Behavior و finding revision تاریخی تغییرناپذیرند. behavior_changes، actor قدیم/جدید، eligibility هر دو و پنجرهٔ قدیم/جدید را ثبت می‌کند. جابه‌جایی پایان منطقی درخواست از pending به پنجرهٔ بعدی، هر دو پنجره را dirty می‌کند. WP03 باید از وضعیت فعلی همان پنجره دوباره محاسبه کند تا سهم actor قبلی باقی نماند؛ ذخیره‌ساز هیچ نتیجهٔ ناهنجاری تولید نمی‌کند.

checkpoint، Behavior، summary و finding در ستون JSON متنی PostgreSQL نگهداری می‌شوند. این انتخاب برای حفظ نوع عدد، exponent و صفر منفی است؛ تبدیل JSONB می‌تواند در خواندن دوباره float نمای علمی را به int تبدیل کند و hash/shape را تغییر دهد. ستون‌های scalar برای جست‌وجوی actor، زمان، درخواست و صف ایندکس دارند. UserID و زمان DTO رشته می‌مانند؛ زمان صحیح خصوصی Python هم بدون float به JSON رفت‌وبرگشت می‌کند.

## افق دیررسی و retention

افق اولیه از ابتدای نخستین پنجرهٔ درخواست، شش پنجره است: deadline = first_window_start + 6 × 5min. watermark همان cursor رویداد است، نه ساعت سیستم. تا آن افق، RequestState قابل اصلاح است. با پایان افق، درخواست کامل/متعارض SEALED می‌شود؛ pending به Behavior EXPIRED تبدیل می‌شود و checkpoint بزرگ هر دو پاک می‌شود. tombstone درخواست و Behavior/history باقی می‌مانند تا RequestID قدیمی دوباره ساخته یا به UID دیگری منتقل نشود.

manifest تفصیلی و hash fragmentها فقط برای افق قابل اصلاح لازم‌اند و با بودجهٔ محدود حذف می‌شوند. certificate و digest پنجره، تاریخچه و feedback حفظ می‌شوند. replay دقیق پنجرهٔ بسته از همان digest قابل تشخیص است؛ capture متفاوت پس از بسته‌شدن افق، LATE_WINDOW_DISCARDED است و marker شمارشی یک‌بار ثبت می‌شود. شواهد درخواست بسته در پنجرهٔ جدید، late_evidence می‌شود و رفتار قبلی را باز نمی‌کند. تضمین منشأ تفصیلی در افق mutable است؛ قرارداد منبع اسناد immutable دارد و تغییر پنجرهٔ بسته پذیرفته نمی‌شود.

overlap اولیه دو پنجره است. اصلاح پنجرهٔ mutable قدیمی‌تر فقط با history=True صریح پذیرفته می‌شود؛ این پرچم افق بسته را باز نمی‌کند. maintain نیز محدود است: حداکثر ۶۰هزار درخواست و یک میلیون hash سند در هر فراخوانی. حلقهٔ recheck یا scan بی‌پایان تاریخچه وجود ندارد. زمان‌بندی maintenance و پایش عقب‌ماندگی با WP05 است. retention خودکار برای حذف Behavior، finding، نظر انسانی یا DB قدیمی وجود ندارد.

## اتصال WP03 و fenceها

```python
from userid_product.storage import Database, Repository
from userid_product.storage.analysis import reference_fingerprint

db = Database(connection, expected_database=database_name, instance_id=instance_id)
repository = Repository(db)
work = repository.select_work(source_scope)
snapshot = repository.snapshot(
    source_scope, work["start_ns"], model_version="userid-ad-example-1",
    summary_version="userid-summary-example-1", reference_windows=12,
)
# WP03 محاسبه و آمادگی هر روش را پیاده‌سازی می‌کند؛ این دو متغیر خروجی آن‌اند.
# summary, findings = analyze(snapshot)
# repository.commit_analysis(snapshot, summary, findings)
```

مدل نمونه در قطعهٔ بالا صرفاً محل اتصال WP03 را نشان می‌دهد. در رابط جاری، select_work قدیمی‌ترین پنجرهٔ dirty یا ناسازگار با model/summary درخواست‌شده را برای بازتحلیل در DB ثبت و انتخاب می‌کند. snapshot با REPEATABLE READ READ ONLY، Behaviorهای همان پنجره و summaryهای قبل از شروع آن را برمی‌گرداند. وضعیت مرجع AVAILABLE/MISSING/DIRTY/INCOMPATIBLE صریح است؛ مرجع ناموجود به NORMAL تبدیل نمی‌شود. سقف lookback جاری ۴۰٬۳۲۰ پنجره و پیش‌فرض سیاست ۸۰۶۴ پنجره است؛ بودجهٔ snapshot/مراجع و آمادگی هر روش جدا اعمال می‌شوند.

| fence | کاربرد |
|---|---|
| publication_epoch | مقایسهٔ انتشار/maintenance ورودی با آخرین Writer همان منبع |
| source_epoch | نسخهٔ سراسری منشأ snapshot؛ افزایش ناشی از پنجرهٔ نامرتبط به‌تنهایی تحلیل جاری را رد نمی‌کند |
| reference_epoch | نسخهٔ سراسری ثبت summaryها؛ اعتبار مرجع با بردار مؤثر سنجیده می‌شود، نه برابری epoch سراسری |
| source_window_revision | نسخهٔ ورودی منطقی پنجرهٔ هدف |
| dirty_version | نسخهٔ دقیق کاری که ACK می‌شود |
| capture_revision | مجموعهٔ اسناد گواهی‌شدهٔ هدف در لحظهٔ snapshot |

commit_analysis زیر lock، revision/dirty/capture پنجرهٔ هدف، شمار/کلید/revision/hash دقیق Behaviorهای snapshot و vector مرجع مؤثر را بررسی می‌کند؛ تغییر summary یا حذف Behavior در حافظهٔ caller پذیرفته نمی‌شود. epochهای نتیجه باید با snapshot منطبق و در محدودهٔ نسخهٔ DB باشند؛ برابری با epoch سراسریِ فعلی شرط نیست. cutoff همین شروع پنجره است. fingerprint مرجع از reference_fingerprint(snapshot) می‌آید و vector ورودی شامل summary_revision/hash و وضعیت پنجره‌ها را تثبیت می‌کند؛ تغییر پنجره یا مرجع واقعاً مصرف‌شده، snapshot تازه می‌خواهد. روش WP03 انتخاب/تبدیل نمونه‌ها را در model/summary version خود مشخص می‌کند.

PAST_DATA به پنجره‌های AVAILABLE واقعی نیاز دارد. witness باید behavior_key/revision فعلی همان scope و زمان علّی داشته باشد؛ یافتهٔ actor ارزیابی‌شده نمی‌تواند شاهد کاربر دیگری را به خود نسبت دهد یا هویتِ بعد از عملیات را به گذشته ببرد. تلاش ردشده برای access_denied_attempts/rate_limit_rejections هم kind شاهد مناسب می‌خواهد. NORMAL/ANOMALY روی پنجرهٔ هنوز پایان‌نیافته ذخیره نمی‌شود. این کنترل‌ها جای ممیزی یا آزمون دقت روش‌های WP03 را نمی‌گیرند.

summary، یافته‌ها، تاریخچه و ACK یک commit دارند. رقابت منبع/مرجع/dirty یا قطع backend، نتیجهٔ جزئی و ACK موفق نمی‌سازد. dependencyهای مرجع، پنجره‌های مصرف‌کننده را به‌صورت گذرا dirty می‌کنند؛ قید علّی چرخه را منع می‌کند و سقف صف ۵۰۰هزار است. نتایج قبلی تا تحلیل جدید حفظ‌اند ولی dirty بودن، اعتبار فعلی آن‌ها را تعیین می‌کند. request_reanalysis برای تغییر نسخه/طرح تحلیل موجود است؛ scheduler و روش‌ها با WP03/WP05 هستند.

## پرونده و بازخورد برای WP04

finding_history مرجع واقعی finding_key/revision است؛ feedback با FK به همان نسخه و source_scope متصل است. verdictها CONFIRMED، DISMISSED و NEEDS_REVIEW هستند. محاسبهٔ دوباره یا خروج یافته از نتیجهٔ جاری، نظر قدیمی را حذف/منتقل نمی‌کند. یافتهٔ حذف‌شده از خروجی جدید فقط is_current=false می‌گیرد؛ وضعیت NORMAL جعلی تولید نمی‌شود. CaseView/API و احراز هویت reviewer با WP04 هستند.

## آزمون و پذیرش این تحویل

مجموعهٔ قابل حمل: ۱۰۰ آزمون قرارداد/استخراج/مرز ذخیره و ۹۶ رگرسیون قدیمی؛ workflow روی Ubuntu و Windows اجرا می‌شود. ۳۵ آزمون native روی PostgreSQL 16 و 18 در workflow مستقل اجرا می‌شوند. نبود P24_USERID_TEST_DSN در اجرای native خطاست، نه skip موفق. ابزار local یک cluster تازه می‌سازد و اثری بر نصب موجود ندارد.

```text
python -m pip install -r requirements-userid.txt
python -B -m unittest -v tests.test_userid_contracts tests.test_userid_extraction tests.test_userid_storage_contracts
python -B -m contracts.userid.validate
# فقط با DSN صریح DB آزمایشی اختصاصی:
python -B -m unittest -v tests.test_userid_storage_pg
```

در qualifier محلی، علاوه بر آزمون‌ها، چهار capture خصوصی به DB واقعی منتشر می‌شوند، replay پنجرهٔ اول بدون تغییر epoch/revision بررسی می‌شود، سپس process group همان PostgreSQL با SIGKILL متوقف و دوباره راه‌اندازی می‌شود. fingerprint تمام جداول برنامه باید پیش/پس از recovery برابر باشد. لاگ خام، UID و تنظیمات خصوصی وارد Git نمی‌شوند؛ گزارش عمومی فقط آمار و نسخه/رسید آزمون دارد.

معیار بازپخش: ۳۰۶٬۹۳۵ سند و ۶۷٬۰۹۵ درخواست منطقی، ۶۱٬۶۴۲ UID معتبر و ۵٬۴۵۳ مفقود، ۶۰ عضویت مشترک بین پنجره‌ها و ۶۶ pending. باید digest رفتار ذخیره‌شده با replay مستقل همین نسخه تطبیق کند. زمان extraction و publication جدا گزارش می‌شوند و شامل AD/وب/ES زنده نیستند؛ ظرفیت تولید یا پذیرش پایلوت از این نمونه نتیجه نمی‌شود.

نتیجهٔ واقعی روی PostgreSQL 18.7 آزمایشی: تمام ۳۵ آزمون native و ۱۹۶ آزمون قابل حمل/رگرسیون موفق بودند. هر چهار capture به DB منتشر شدند؛ ۳۰۶٬۹۳۵ manifest و ۶۷٬۰۹۵ درخواست یکتا باقی ماندند. هویت معتبر/مفقود و ۶۶ pending دقیقاً با استخراج مستقل منطبق بود. replay پنجرهٔ اول، REPLAY_UNCHANGED و بدون تغییر cursor/epoch بود. پس از SIGKILL و راه‌اندازی مجدد همان cluster، fingerprint تمام جداول برنامه برابر ماند.

digest رفتارهای ذخیره‌شده و بازپخش مستقل نسخهٔ p24-userid-2.1 در scope یکسان، هر دو `0bb5ddd5669dd4129a6c52e3e8dcaedfd043d4d263de3a49da61a43dda94d3a5` بودند؛ بنابراین تطبیق فقط شمارش سطر نبود. publication چهار پنجره در محیط توسعه به ترتیب ۴۴٫۳۵، ۴۳٫۹۴، ۴۵٫۰۲ و ۴۴٫۵۶ ثانیه طول کشید، با اجرای هم‌زمان qualification مستقل و بدون کنترل بار پس‌زمینه. این اندازه‌گیری، ظرفیت یا latency سرور تولید نیست. نتیجهٔ PostgreSQL 16 و اجرای Windows از رسید واقعی CI خوانده شود.

NOT_RUN در رسید تاریخی WP02: نصب روی سرور، اتصال ES زندهٔ نصب جدید، AD، API/مرورگر، هم‌زمانی وب/AD/ingest، پایداری هشت‌ساعته و restore پشتیبان سرور. AD، API/مرورگر و نقش‌های هم‌زمان پس از آن با دادهٔ مصنوعی و PostgreSQL واقعی مستقل آزموده شدند؛ نتیجهٔ جاری در [مرجع ۱٫۱۲](MASTER_PLAN_FA.md) است. آزمون‌های تولید و دادهٔ واقعیِ موردنیاز پذیرش همچنان انجام نشده‌اند.

## افزودهٔ WP03 و رابط جاری

رابط فعال اکنون userid-storage-2 و قرارداد p24-userid-3 است. SQL 001 و checksum آن حفظ شده‌اند؛ 002 جداول analysis_entities و analysis_entity_history را اضافه می‌کند. DB نسخهٔ ۲٫۱ خودکار relabel نمی‌شود؛ این تحویل از DB آزمایشی تازه شروع می‌کند. گزارش زمان/digest و NOT_RUNهای بالا رسید تاریخی WP02 هستند؛ نتیجهٔ WP03 در DETECTORS_FA.md است.

snapshot(..., include_entities=True) projection actorهای هدف و همهٔ service/networkها را در همان repeatable-read می‌خواند؛ body hash هر ردیف بررسی و دادهٔ projection هنگام commit دوباره تطبیق می‌شود. commit_analysis(..., entities=...) root/count manifest را کنترل می‌کند. current entityها، تاریخچهٔ تغییرناپذیر، reference vector تحلیل، summary/findings/retraction/ACK در یک transaction هستند. failure بعد از entity write هم rollback می‌شود. حدود entity برابر ۲۰۰هزار ردیف و ۱۲۸ MiB است؛ خواندن bodyها با cursor محدود و کنترل بودجه پیش از نگهداری هر ردیف انجام می‌شود. summary پنجره همچنان حداکثر ۲۵۶ KiB است و cap مرجع ۴۰٬۳۲۰ پنجره است؛ عبور از هر بودجه ACK ندارد. انتخاب default روش‌ها ۸۰۶۴ پنجره است؛ fallback کوتاه ۲۸۸ پنجره‌ای، افق پیش‌فرض نیست. آمادگی و qualification افق‌های طولانی در راهنمای WP03 آمده است. migration افزایشی 004 رسیدهای پس از commit و عمر صف را اضافه می‌کند؛ SQL 001 تا 003 ثابت‌اند.
