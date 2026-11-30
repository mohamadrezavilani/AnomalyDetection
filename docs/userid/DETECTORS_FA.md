# پیاده‌سازی تحلیل UserID و رسید تاریخی WP03

رسید اولیهٔ WP03 با مرجع **۱٫۷** در ۲۹ نوامبر ۲۰۲۶ و مبنای WP02 در `c92744657be200c79424704750e264f98816029f` ثبت شد. آن تحویل، تحلیل مستقل UserID و اتصال آن به PostgreSQL را پوشش می‌داد؛ API، وب و runtime در PRهای بعدی تکمیل شدند. راهنمای جاری با [مرجع ۱٫۱۳](MASTER_PLAN_FA.md) هماهنگ است. **برای بازبینی توسعه هیچ دستور نصب، migration یا restart روی سرور لازم نیست.**

اصلاحات PR 99 در `30ce4235ca7cd72bb0ec25a6abbfbb55010b6231` ادغام شدند. CR-008، صف مدل ادامه‌پذیر، پوشش مشترک، شاهد منطبق، همتای بدون خود کاربر، شمار واقعی آموزش/کالیبراسیون و افق پیش‌فرض ۸۰۶۴ پنجره را تکمیل کرد. [دفتر روش‌ها](METHOD_ACCEPTANCE.csv) با روش‌های Worker و معیارهای تاریخی آزموده شده است؛ آمار کیفیت تولید NOT_EVALUATED است. گواه پوشش جاری جای شاهد تاریخی برای صفر واقعی را می‌گیرد.

CR-009 پس از بازگشت ارزیابی 6315917، رسید ورودی/خروجی تحلیل، انتساب هویت تا زمان عملیات، پذیرش شاهد REQUESTED_DISPATCH و انتخاب token پرتکرار را اصلاح می‌کند. مرز دو پنجره، بازهٔ واقعی ۳۰۰ثانیه‌ای است؛ interval در details ثبت و در پرونده نمایش داده می‌شود. Worker از projection انتخابی و تجمیع جریانی مرجع actor استفاده می‌کند؛ رابط snapshot کامل برای ممیزی و مقایسه حفظ است. شاهد مقیاس و حد پذیرش در مرجع جاری ثبت شده‌اند.

## قرارداد و مسیر شروع ایجنت بعدی

قرارداد فعال **p24-userid-3**، هویت **userid-identity-2**، ویژگی **userid-features-3**، extractor/state نسخهٔ ۳، observations نسخهٔ ۲ و storage نسخهٔ ۲ است. schema و مثال فعال در `contracts/userid/v3` هستند؛ v1/v2 و SQL اولیه تغییر نکرده‌اند. CR-004 در COORDINATION ثبت شده است. این نسخه، checkpoint یا DB آزمایشی نسخهٔ ۲ را به نام نسخهٔ ۳ تغییر نمی‌دهد؛ باید DB مستقل تازه و replay نسخهٔ جدید داشت. DB تولید UserID هنوز ایجاد نشده است.

| مسیر | مسئولیت |
|---|---|
| userid_product/analysis/policy.py | سیاست آمادگی و بودجه، نسخهٔ مدل و اثر انگشت کد/پارامتر/قرارداد |
| userid_product/analysis/summary.py | یک سهم به ازای RequestID، eligibility و پوشش مستقل، خلاصهٔ actor/service/network |
| userid_product/analysis/statistics.py | مرجع مقاوم، فاصلهٔ توزیع و آمار فاصلهٔ زمانی |
| userid_product/analysis/seasonality.py | ساعت و روز هفتهٔ تهران، با fallback صریح به سابقهٔ غلتان |
| userid_product/analysis/periods.py | جمع شمارش و اجتماع دقیق مجموعه در افق کامل یک‌ساعت/روز/هفته |
| userid_product/analysis/engine.py | ارزیابی ۳۰ شناسهٔ روش، شاهد، علت و رسید سلامت همهٔ تصمیم‌ها |
| userid_product/analysis/runner.py | یک پنجرهٔ dirty یا ناسازگار با مدل/خلاصه، قدیمی‌ترین اول؛ snapshot نسخه‌دار، محاسبه و commit اتمیک؛ فاقد حلقهٔ collector |
| userid_product/observations.py | trace و مدت‌ها و نتیجهٔ گزارش‌شدهٔ provider؛ بدون Session store |
| userid_product/migrations/002_analysis_entities.sql | خلاصه‌های تفکیک‌شده و تاریخچهٔ تغییرناپذیر آن‌ها |
| docs/userid/CRITERIA_STATUS.csv | نگاشت دقیق ۳۰ معیار تاریخی به روش جدید و محدودیت معنایی |

ورودی عمومی `evaluate(snapshot, policy)` و خروجی `AnalysisBatch(summary, entities, findings, health)` است. اجرای متصل، `run_one(repository, source_scope, policy)` است. `IDLE` به معنی نبود کار واجد انتخاب، شامل پنجرهٔ dirty یا ناسازگار با مدل/خلاصهٔ جاری، است. `REFERENCE_REBUILD_REQUIRED` به معنی آماده نبودن نسخهٔ مرجع است و ACK نمی‌زند؛ هنگام عوض کردن سیاست، Worker پنجره‌های ناسازگار قبلی را قدیمی‌ترین اول و در هر مرحله یک پنجره در DB برای بازتحلیل علامت می‌زند. استثنای stale fence نیازمند snapshot تازه است، نه retry کردن نتیجهٔ قبلی.

## معنای شمارش و شواهد

UserID می‌تواند مهمان یا حساب اصلی باشد؛ هیچ روشِ این بسته آن را «حساب واردشده» نمی‌نامد. kind همچنان UNDETERMINED و account_eligible خاموش است. actor باید VALID، مربوط به همان scope و تا زمان عملیات قابل انتساب باشد. تعداد درخواست، تعداد RequestID منطقی است؛ تعداد اسناد، سشن‌های ماسک‌شده، توکن، IP و UserAgent تعداد کاربر نیستند. بدون UID، تحلیل معتبر خدمت حفظ می‌شود.

آمار هدف، فقط از `input.inquiry_subjects_v1` و محور دقیق همان خدمت و eligibility و زمان معتبر می‌آید. BillID خروجی، payload.UserId، GUID یا رشتهٔ هم‌نام در provider جایگزین آن نیست. یک موضوع در هر درخواست یک سهم دارد. روش repeated_target تکرار همان موضوع و target_diversity تنوع موضوع‌ها را می‌سنجد. مجموعه‌های بلندمدت دقیقاً union می‌شوند؛ distinctهای پنجره‌ها با هم جمع نمی‌شوند. پوشش ناقص یا سرریز، NORMAL نمی‌سازد.

IP فقط از metadata بدون تعارض log.IP یا sql.access.@ipaddress و در زمانی حداکثر تا پایان همان عملیات پذیرفته می‌شود. این فقط زمینهٔ شبکه است؛ کاربران با IP مشترک یکی نمی‌شوند. service_population جمعیت UserIDهای واجد تحلیل در کل منبع و actor_population جمعیت UserIDهای یک خدمت است؛ نام تاریخی «چند سشن» به این معنا بازتعریف شده، نه بازسازی Session حذف‌شده.

Trace شامل حضور مسیر و شمار رویدادهای معنایی متمایز هر مسیر است. امضای خصوصی مسیر/زمان/متن، replay و کپی همان log با origin تازه را دوباره نمی‌شمارد؛ متن یا امضای رویداد به DTO عمومی نمی‌رود. حداکثر ۶۴ مسیر و ۶۴ رویداد هر مسیر نگه داشته می‌شود. دیررسی یا نبود زمان و سرریز، ارزیابی workflow مربوط را ناممکن می‌کند. تغییر توزیع trace، تضمین صحت همهٔ مراحل دامنه نیست؛ service_sequence ترتیب خدمات کاربر را جدا می‌سنجد.

`reported_duration_ms` زمان اعلام‌شدهٔ HTTP با واحد تأییدشدهٔ میلی‌ثانیه است؛ service_latency تغییر **میانگین آن در پنجره** را می‌سنجد. request_span میانگین فاصلهٔ اولین و آخرین شاهد است و معادل زمان HTTP یا p95 نیست. ادغام درخواست دیررس می‌تواند span را اصلاح کند. خروجی عددی نیز میانگینِ ویژگی همان مسیر در هر درخواست و سپس پنجره است؛ دامنهٔ money/units از نام فیلد حدس زده نمی‌شود.

business_result فقط تغییر توزیع کد/طبقهٔ گزارش‌شدهٔ provider را با اتصال دقیق همان درخواست و کاتالوگ بررسی‌شده می‌سنجد. حتی reported_class=empty، business_state=UNKNOWN و financial_state=OUT_OF_SCOPE را تغییر نمی‌دهد. تطبیق کد بدون نام عملیات و اتصال معتبر پذیرفته نیست. OTP فقط روی مسیر بررسی‌شدهٔ `Core.v1/LoginByOTP` تغییر **کد پاسخ گزارش‌شده** را می‌سنجد؛ صحت OTP، Verified یا ورود موفق اثبات نمی‌شود. payment_result صریحاً OUT_OF_SCOPE است، چون زنجیرهٔ مالی در دامنهٔ فعلی نیست.

## آمادگی و مدل‌ها

| خانواده | شرط و روش |
|---|---|
| حجم، تنوع و آمار عددی | معمولاً ۱۲ پنجره و ۳۰ درخواست مرجع معتبر؛ median/MAD و spread مثبت برای MAD صفر؛ مقایسهٔ دوطرفه برای حجم خدمت، جمعیت خدمت و مقدار عددی |
| محتوا، ترکیب خدمت و workflow | حداقل ۱۰ مشاهدهٔ فعلی، ۱۲ پنجره/۳۰ نمونهٔ گذشته؛ بخش قدیمی‌تر fit و بخش جدیدتر calibration؛ فاصلهٔ Jensen–Shannon |
| actor_rate و تنوع هدف | سابقهٔ کافی همان UserID مقدم است؛ در نبود آن فقط cohort گذشتهٔ دارای ویژگی مناسب استفاده می‌شود. کف ۱۰/۱۲ هدفِ نسخهٔ سشن به UserID منتقل نشده است |
| Isolation Forest | یک مدل مشترک قطعی، ۳۲ درخت و sample=128؛ حداقل ۱۲۰ بردار fit و ۴۰ calibration در پنجره‌های جدا؛ آستانه max(calibration)+0.02؛ دادهٔ ثابت/کم ناکافی است؛ امتیاز احتمال نیست |
| توالی خدمات | حداقل ۳۶ پنجره، ۵۰۰ انتقال fit، بخش calibration زمانی و حداقل ۳ انتقال فعلی؛ تساوی زمان/سرریز ترتیب نامعلوم است؛ اتصال فقط با پنجرهٔ بلافاصلهٔ قبلی و فاصلهٔ حداکثر پنج دقیقه |
| نظم زمانی | حداقل ۲۰ فاصله در ۶۰ ثانیه، ۳۰ نمونهٔ واجد شرایط در ۱۲ پنجره؛ CV کمتر و میانهٔ فاصله سریع‌تر از مرجع گذشته لازم‌اند |
| دوره‌های بلند | هر پنجرهٔ دوره باید موجود و واجد شرایط باشد؛ پیش‌فرض حداقل سه دورهٔ مرجع غیرهم‌پوشان و سه درخواست مرجع؛ target period وارد baseline نمی‌شود؛ این شرط آمادگی، کف ثابت تعداد هدف نیست |
| رد دسترسی | همان UserID و همان مقصد، حداقل ۲۰ رد، span حداقل ۳۰ ثانیه و سه درخواست شاهد؛ با سابقهٔ کافی آستانه از کف پایین‌تر نمی‌رود |
| سشن نامعتبر | cohort IP معتبر، حداقل ۱۰۰ رد و span حداقل ۳۰ ثانیه و سه شاهد؛ شاخهٔ «۵ توکن/۳۰ رد» بدون توکن قابل اثبات فعال نیست؛ actor/account ساخته نمی‌شود |
| محدودیت نرخ | رد پیش از اجرای عادی، مرجع آماری مستقل UserID؛ هیچ اجرای خدمت یا پرداختی از آن نتیجه نمی‌شود |

مرجع فقط از پنجره‌های AVAILABLE پیش از شروع هدف است؛ DIRTY، MISSING و INCOMPATIBLE صفر فرض نمی‌شوند. هویت/محتوا/زمینه‌ای که زمانش از cutoff مؤلفه جلوتر است وارد آن نمی‌شود. شرط عمومی پوشش ۹۰٪ است. پایان نیافتن پنجره، تصمیم NORMAL/ANOMALY نمی‌سازد. نبود entity برای هر روش در health با علت NO_ELIGIBLE_ENTITY و INSUFFICIENT_DATA دیده می‌شود.

وقتی دادهٔ کافی از حداقل چهار تاریخِ دارای همان روز هفته و همان ساعت تهران وجود داشته باشد، مرجع کوتاه از همان cohort تقویمی انتخاب می‌شود. در غیر این صورت ۲۸۸ پنجرهٔ اخیرِ افق ۲۸ روزه با limitation=SEASONAL_REFERENCE_UNAVAILABLE استفاده می‌شود. تقویم تعطیلات و نوع guest/account مدل نمی‌شوند. روش‌های توالی و timing مرجع غلتان جدا دارند. پارامترها و کد نرمال‌شدهٔ LF و نسخهٔ قرارداد در model_version اثر انگشت دارند؛ تغییر کد حین اجرای process با خطای ANALYSIS_SOURCE_CHANGED_RESTART_REQUIRED رد می‌شود.

**محدودیت مهم تاریخچه:** default lookback برابر ۸۰۶۴ پنجره، معادل ۲۸ روز، است. این افق با fallback کوتاه ۲۸۸ پنجره‌ای و سقف ۲۸۸ پنجره‌ای هر کار بازخوانی history فرق دارد. افق‌های ۱ساعت، ۱روز و ۱هفته کد و oracle مستقل دارند، اما آماده شدنشان به دوره‌های کامل و پوشش کافی وابسته است. سقف خواندن ۴۰٬۳۲۰ پنجره و بودجهٔ ۲۰۰هزار entity row / ۱۲۸ MiB است؛ عبور از بودجه خطا می‌دهد و ACK نمی‌شود. برای سابقهٔ پرتراکم روزانه/هفتگی، qualification کارایی و در صورت نیاز rollup/index در WP06 لازم است؛ آمادگی عملیاتی این افق‌ها از نمونهٔ بیست‌دقیقه‌ای ادعا نمی‌شود.

## ذخیره، بازبینی و قرارداد WP04

summary کوچک پنجره، root hash و شمار entityها، نمونه‌های مدل و شمار تصمیم‌های NORMAL/ANOMALY/INSUFFICIENT_DATA/INVALID_INPUT/OUT_OF_SCOPE را دارد. تمام تصمیم‌ها به ترتیب قطعی hash می‌شوند؛ فقط anomalyها به عنوان finding ذخیره می‌شوند. این سیاست `anomalies-and-health-1` است. نبود finding معادل عادی بودن تمام روش‌ها نیست؛ WP04 باید health، پوشش و علت ناکافی بودن را کنار وضعیت پرونده بخواند. callback اختیاری observe در evaluate برای ممیزی همهٔ DTOهاست و به پیش‌فرضِ ذخیرهٔ میلیون‌ها نتیجهٔ NORMAL تبدیل نشده است.

entity summary در جدول جدا و تاریخچهٔ تغییرناپذیر ذخیره می‌شود. snapshot فقط actorهای هدف و service/networkهای مرجع را زیر بودجه برمی‌گرداند؛ حذف actor از projection، summary کامل و نمونهٔ مدل مشترک را عوض نمی‌کند. root تمام entityها در manifest و hash هر ردیف، ورودی را تثبیت می‌کند. reference vector و fingerprint هر تحلیل در analysis_history می‌مانند تا baseline قدیمی قابل بازیابی باشد.

summary، entityها و تاریخچه، findings و کنارگذاری یافتهٔ قبلی، dependencies و ACK در یک تراکنش‌اند. source/reference/window/dirty/capture fence و دادهٔ entity مرجع قبل از commit دوباره بررسی می‌شوند. خطا و سرریز هیچ ACK جزئی نمی‌سازند. رسیدن هویت متعارض همان رفتار را revision می‌کند، سهم actor و یافتهٔ فعلی کنار می‌روند، مرجع وابسته dirty می‌شود و feedback متصل به finding_revision قدیمی حفظ می‌شود.

finding_key از namespace `userid-finding-1`، scope، شروع پنجره، method، entity، dimension، horizon و model_version ساخته می‌شود. finding_revision را repository تعیین می‌کند. AnalysisResult شامل observed/threshold، median/MAD، واحد، مدل و cohort مرجع، fingerprint و cutoff، وضعیت و reason و شاهد behavior_key/revision است. WP04 نباید از شمارش UID نام حساب واقعی بسازد یا feedback را بدون revision منتقل کند.

## آزمون و پذیرش

```text
python -m pip install -r requirements-userid.txt -r requirements-compact.txt
python -B -m contracts.userid.validate
python -B -m unittest -v tests.test_userid_contracts tests.test_userid_extraction tests.test_userid_storage_contracts tests.test_userid_analysis
# فقط با DSN صریح DB اختصاصی p24_userid_test_*:
python -B -m unittest -v tests.test_userid_storage_pg tests.test_userid_analysis_pg
python -B -m compact_product version
```

آزمون‌های مستقل، burst و رفتار عادی، هدف تکراری/متنوع، خطای UID، هدف خروجی، cutoff، پوشش و سرریز، روز/هفته و gap، sequence، timing، forest و split زمانی، بازپخش trace و کد provider را بررسی می‌کنند. آزمون native اتصال واقعی producer به detector، برداشت هدف، rollback پس از entity write، stale fence، جعل projection، بودجه، retraction با حفظ feedback و pin قدیمی و دو روش رد دسترسی/سشن را پوشش می‌دهد. نبود DSN آزمایشی خطاست، نه skip.

رسید تاریخی WP03 در بخش بعد و نتیجهٔ جاری PR 99 و CI در [مرجع جاری](MASTER_PLAN_FA.md) ثبت است. API، مرورگر و نقش‌های هم‌زمان با دادهٔ مصنوعی در محیط مستقل آزموده شده‌اند. precision/recall و false-positive با پرونده‌های واقعی برچسب‌خورده، ES زندهٔ نصب جدید، دورهٔ پرتراکم روز/هفته، ظرفیت تولید، هشت ساعت پایلوت و restore پشتیبان تولید **NOT_RUN** هستند. نسخهٔ نمایشی، پورت‌ها، Writerهای قدیمی و DB تولید هیچ تغییری نکرده‌اند.

## رسید تاریخی آزمون WP03

روی Ubuntu/Python 3.12، **۲۴۵ آزمون** شامل ۱۰۰ قرارداد/استخراج/مرز ذخیره، ۴۹ oracle مستقل WP03 و ۹۶ رگرسیون قدیمی موفق شدند؛ هر هشت نمونهٔ قرارداد v3 معتبرند. روی PostgreSQL **17.12** آزمایشی، **۴۵ آزمون native** شامل ۳۵ آزمون ذخیره و ۱۰ اتصال واقعی AD موفق شدند. workflow همین مجموعه را روی Ubuntu/Windows و PostgreSQL 16/18 اجرا می‌کند؛ رسید قطعی CI و تحویل از PR و سند مشترک خوانده شود. اثر انگشت تمام ۸۸ فایل نسخهٔ نمایشی همچنان `527978ec05cabc4ce3aaff20ae97f81d72c0bc5e6edf2f78467d418fbac3f6b0` است.

health روش فاقد entity، علامت ناکافی بودن با NO_ELIGIBLE_ENTITY است؛ «۱» در این وضعیت یک علامت آمادگی است و تعداد UserID نیست. decision_count و decision_digest فقط DTOهای واقعیِ تولیدشده را می‌شمارند.


رسید عمومی این بسته شامل کد، نسخه‌ها و آزمون‌های مصنوعی/بومی و CI است. جزئیات بازپخش capture در سند مشترک مالک نگهداری می‌شود. آزمون‌های head نهایی، پوشش مؤلفه، کران پایین عدد منفی و شمار پنجره‌های واقعاً مشارکت‌کنندهٔ forest را نیز بررسی می‌کنند.
