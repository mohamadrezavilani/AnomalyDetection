# هماهنگی و تصمیم‌های بازطراحی UserID

نسخهٔ مرجع مشترک **۱٫۱۵**؛ WP00 تا WP05 ادغام شده‌اند. مأموریت جاری CR-011، دو اصلاح بازبینی 9058b65 و پروفایل آفلاین نمونه‌های موجود است. نصب واقعی، ظرفیت نماینده، دقت و پایلوت مستقل‌اند.

## تصمیم‌ها

| شناسه | تصمیم و دلیل | اثر |
|---|---|---|
| D01 | نصب جدید در DB مستقل؛ جلوگیری از آمیختن هویت و baseline سشن با UserID | WP02/WP05؛ فقط خانوادهٔ p24_userid_* و کنترل expected DB/instance |
| D02 | کد Compact فعلی در این فاز دست‌نخورده می‌ماند؛ نصب ارائه از نسخهٔ ثابت اجرا شود | همه؛ هیچ activation از طریق import یا تغییر manifest قدیمی |
| D03 | مرزهای کد جدید در userid_product و مالکیت مسیرها مشخص است | WP01-WP05؛ root/shared modules صاحب تغییر واحد دارند |
| D04 | بازاستفادهٔ parser/feature خالص فقط از adapter صریح و با آزمون و نسخهٔ معلوم | WP01/WP03؛ Session store/runtime قدیمی وارد محصول جدید نمی‌شود |
| D05 | UserID در session_id قرار نمی‌گیرد؛ قرارداد جدید نام و نسخهٔ جدا دارد | همه؛ schema فیلد session_id را در DTO نرمال‌شده نمی‌پذیرد |
| D06 | هویت، نوع هویت، محتوا و eligibility مستقل‌اند؛ نبود UID سرویس سالم را حذف نمی‌کند | WP01/WP03/WP04؛ پوشش و Unknown صریح |
| D07 | کلید رفتار مستقل از actor است؛ تغییر هویت همان رفتار را revision می‌کند | WP01/WP02/WP03؛ اصلاح و retraction سهم قبلی و مرجع وابسته |
| D08 | publication/cursor/dirty و نتیجه/ACK، fence و commit مشخص دارند | WP02/WP03؛ crash و source/reference change باید آزموده شوند |
| D09 | پورت جدید فقط ۵۰۲۲؛ Task و controller محدود به instance هستند | WP05؛ rollback، Writer قدیمی را روشن نمی‌کند |
| D10 | schema و semantic validator و مثال با هم قراردادند | همه؛ صرف JSON Schema format بدون checker، دقت Int64 را تضمین نمی‌کند |
| D11 | اسناد جاری مخزن canonical و Page نمای هم‌نسخهٔ قابل ارسال است | WP00؛ اصلاح در Git و انتقال نسخه/commit به Page |
| D12 | بدهی cleanup بعد از dependency audit بسته می‌شود | همه؛ فایل قدیمیِ مصرف‌شده با حدس حذف نمی‌شود |

نام p24_userid_v1 گزینهٔ مبنا برای نصب جدید است؛ موجودبودن/مالکیت آن در زمان نصب بررسی و در config ثبت می‌شود. نمونهٔ تست از p24_userid_test_contracts استفاده می‌کند. هیچ DB در WP00 ساخته نشده است.

## بودجه‌های اولیه و تصمیم‌های باز

سقف‌های ورودی، حافظه، candidate و provenance باید پیش از publication اعمال شوند. schema v2 برای هر درخواست حداکثر چهار UserID متمایز و ۱۶ شاهد هویت نمونه‌برداری‌شده دارد. محدودکردن نمونهٔ provenance، مجوز حذف candidate متعارض یا نادیده‌گرفتن خطا نیست. عبور از حد نمایش candidate، خطای صریح و عدم پیشروی cursor می‌خواهد.

مقادیر اولیهٔ عملیاتی از قرارداد پذیرفته‌شدهٔ قبلی گرفته می‌شوند: pending شش پنجره، overlap دو پنجره، lag شصت ثانیه. این‌ها تضمین finality یا زمان قطعی ورود همهٔ لاگ‌ها نیستند. تنظیم نهایی سقف‌ها و بودجهٔ history با ۱۲ پنجرهٔ جدید و پایلوت نماینده سنجیده می‌شود.

Q01 تا Q06 در MASTER_PLAN_FA ثبت‌اند. نبود metadata نوع هویت مانع پیاده‌سازی identity_status نیست؛ kind تا دریافت شاهد UNDETERMINED می‌ماند. دقت Detector و پایداری هشت‌ساعته خروجی WP00 نیستند.

## ترتیب ادغام و نقاط اتصال

۱. WP00: قرارداد v1، مثال‌ها و CI مشترک به main برسند.
۲. WP01 و WP02: adapter/identity/extraction و storage interface علیه همین fixtureها جدا ساخته شوند؛ کلید و revision و خطا قبل از اتصال نهایی یکسان باشند.
۳. WP03: ابتدا FeatureSet و snapshot/reference interface، سپس روش‌ها و ادامهٔ چندروزه؛ تا schema/feature مشخص نشده، مدل فرضی کامل اعلام نشود.
۴. WP04: می‌تواند با مثال‌های CaseView/API شروع کند؛ اتصال به DB و نتیجه پس از تثبیت read API انجام شود.
۵. WP05: طرح جداسازی و نمایش آرشیوی موازی آماده شود؛ عملیات سرور پس از پیش‌شرط‌ها و مأموریت اجرایی انجام می‌شود.
۶. WP06: از همان قراردادهای مشترک، آزمون مستقل می‌سازد؛ پیش از ادغام نهایی، اتصال واقعی و recovery و مرورگر را بررسی می‌کند.

هر PR باید WP، نسخهٔ قرارداد، commit مبنا، اثر بر نصب قدیمی، migration لازم یا NONE، آزمون واقعی و NOT_RUN را بیان کند. ادغام main طبق اجازهٔ مالک پس از بررسی تغییر و موفقیت بررسی‌های مرتبط انجام می‌شود. main جدید به معنی نصب روی سرور نیست.

تحویل producer و رابط ذخیرهٔ WP01 در [EXTRACTION_FA](EXTRACTION_FA.md) است. WP02 از extract_window/merge/materialize و دو امضای state_hash و behavior_hash استفاده می‌کند؛ persistence، revision پایدار، dirty/retraction، cursor و recovery را خودش فراهم می‌کند.

## مرز مالکیت و پیشگیری از تداخل

| فایل یا قلمرو مشترک | هماهنگ‌کنندهٔ تغییر |
|---|---|
| contracts/userid، نسخهٔ DTO، الگوریتم کلید و enum | WP00 با تولیدکننده و مصرف‌کنندهٔ قرارداد |
| root package/dependency/config مشترک userid_product | WP00 با WP05 و بستهٔ متأثر |
| migration و قیود تراکنش و repository | WP02؛ تغییر قرارداد مرزی با WP00 |
| تعریف feature و model/reference نسخه‌دار | WP01 و WP03 با WP00 |
| read API، CaseView و feedback | WP04 با WP02/WP03 |
| Task/launcher/پورت/آرشیو قدیمی | WP05؛ سایر بسته‌ها درجا تغییر نمی‌دهند |
| dataset و fixture مشترک و acceptance | WP06 با WP00؛ دادهٔ واقعی خصوصی می‌ماند |

هر ایجنت شاخه/worktree مستقل دارد. ادغام نباید تغییر دیگران را reset، overwrite یا force-push کند. اگر main جلو رفته، ابتدا تفاوت و وابستگی بررسی و سپس شاخه به‌روز و آزمون لازم تکرار می‌شود. شاخهٔ فعال دیگران محل حل تعارض نیست.

## تغییر قرارداد

CR شامل شناسه، علت و شاهد، نسخهٔ فعلی/جدید، بسته‌های متأثر، اثر بر داده و rollback، راه سازگاری و آزمون است. یک پیشنهاد، تصمیم پذیرفته‌شده یا کار انجام‌شده محسوب نمی‌شود. تغییر enum/meaning/key/eligibility بدون به‌روزرسانی schema، مثال و تست مصرف‌کننده ادغام نمی‌شود.

### CR-001 — پذیرفته‌شده در WP00/WP01

- علت: schema اولیهٔ Behavior برای IP/UA با provenance و ردهای پیش از dispatch محل انتقال مستقل نداشت؛ حذف این شواهد، ورودی روش invalid_session_attempts و توضیح intent را از مصرف‌کننده می‌گرفت.
- نسخه: p24-userid-1 → p24-userid-1.1؛ افزودن observations اجباری و versionهای userid-observations-1 و userid-request-context-1. schema، semantic validator، هشت fixture، producer و آزمون‌ها یکجا تغییر می‌کنند.
- اثر: WP01 producer و WP02/WP03/WP04 مصرف‌کنندگان آینده؛ identity policy، feature version، کلیدها و RuntimeConfig ثابت‌اند. kind حساب از IP/UA یا Login استنتاج نمی‌شود.
- سازگاری: consumer نسخهٔ ۱ را به ۱٫۱ تغییرنام نمی‌دهد؛ نسخهٔ ناشناخته صریح رد می‌شود. WP02 تا WP06 هنوز تخصیص/استقرار ندارند و دادهٔ تولید UserID برای migration وجود ندارد. migration=NONE.
- rollback: بازگشت commitهای همین بسته فقط producer/قرارداد جدید را برمی‌گرداند؛ نصب قدیمی، فایل‌های runtime و manifestهایش تغییر نکرده‌اند. پس از ساخت مصرف‌کننده/DB جدید، rollback باید آن وابستگی‌ها را نیز نسخه‌دار لحاظ کند.
- آزمون: انطباق همهٔ fixtureها، بازپخش خصوصی منبع، جفت کد/نام دقیق، خاموش‌بودن eligibility اجرای عادی برای attempt، زمینهٔ نامعتبر/جای‌نگهدار، حفظ منشأ و زمان، و رد نسخهٔ قدیمی.

## CR-002

بازبینی WP00 روی PR 91 نشان داد که یک شاهد می‌تواند هم مهمان و هم حساب قلمداد شود، warmup به NORMAL تبدیل شود و بازخورد یک یافته به پروندهٔ دیگری متصل شود. اصلاح با خروجی واقعی WP01 در PR 93 روی 2965e9f9 یکپارچه شد. نسخهٔ سند ۱٫۵ و نسخه‌های داده، هویت و ویژگی به ترتیب p24-userid-2، userid-identity-2 و userid-features-2 است.

| بسته | اثر و معیار پذیرش |
|---|---|
| WP01 | منشأ فیزیکی سند و شاهد همان RequestID، زمان وقوع و زمان مشاهده تفکیک می‌شوند. محتوای متعارض، نوع هویت نامعلوم و شواهد دیررس پوشش آزمون دارند. خالی‌بودن GUID در مسیر قرنطینه ثبت می‌شود. |
| WP02 | رابط extract_window، merge و materialize حفظ شده است. state خصوصی و extractor نسخهٔ ۲ دارند. request_key شاهد در زمان تولید DTO افزوده می‌شود تا در هر خط checkpoint تکرار نشود. پنجره، checkpoint و dirty/retraction باید با هم commit شوند. |
| WP03 | NORMAL و ANOMALY به مقایسهٔ قابل بازیابی و پنجرهٔ پایان‌یافته نیاز دارند. برای هدف، هم eligibility ورودی و هم محور واقعی inquiry_subjects_v1 لازم است. آزمون ده هدف متفاوت و ده تکرار یک هدف با نتایج مختلف روی تولیدکننده اجرا می‌شود. |
| WP04 | هر پرونده یک موجودیت دارد، نظر به همان یافته و revision ارجاع دارد، و جدیدترین revision وضعیت کنونی را تعیین می‌کند. وجود دقیق revision تاریخی با repository بررسی می‌شود. |
| WP05 | code_root/data_root دو مسیر مطلق و جدا هستند. کنترل پیوند واقعی مسیرها و مالکیت DB هنگام نصب انجام می‌شود. |
| WP06 | بازپخش تطبیقی، افزون بر تعداد سطر، هویت، محتوای رفتاری، کیفیت، زمینه و attempt هر RequestID را مقایسه می‌کند. معیار ظرفیت، انتشار واقعی همراه AD و وب است. |

contracts/userid/v1 نسخهٔ ۱٫۱ را حفظ می‌کند. بازگشت کامل ابزارهای WP01 با pin به 2965e9f9 انجام می‌شود. state آزمایشی نسخهٔ ۱ برای مصرف‌کنندهٔ نسخهٔ ۲ بازپخش می‌شود. تغییر دستی برچسب state، دادهٔ معتبر نمی‌سازد. هنوز migration تولید لازم نیست. الگوریتم کلیدهای actor/request/behavior و نسخه‌های observations/request-context ثابت‌اند.

**تصمیم باقی‌مانده برای WP03.** build 38 می‌توانست پیش از آماده‌شدن مرجع آماری، تنوع هدف را با کف عملیاتی ۱۰ شناسهٔ آب یا ۱۲ در برخی مسیرهای مستند و با کنترل پوشش و تمرکز گزارش کند. قرارداد PR 91 و PR 93 کف عملیاتی را فقط برای دو روش رد دسترسی یا سشن مجاز دانسته است. شمارش استعلام از نتیجهٔ پاسخ مستقل است. سیاست نمایش شروع سرد برای کاربری که چند بار وارد می‌شود باید با تصمیم مالک ثبت شود. اعداد نسخهٔ سشن معادل کالیبراسیون حساب نیستند. درخواست ردشده‌ای که فقط نام خدمت را دارد برای تحلیل تنوع فاقد هدف قابل‌استناد است.

نام روش در schema به معنای آمادگی آن نیست. WP01 زمینهٔ درخواست و intent را تحویل داده است. WP03 برای هر روش از جمله مدت اجرا و تلاش‌های ردشده، فیلد منتقل‌شده، مبدأ زمان، واحد، cutoff، کیفیت و حداقل تاریخچه را باید به آزمون همان روش متصل کند.

## CR-003 — گواهی پنجره و ذخیرهٔ مستقل WP02

- علت: count پنجره به‌تنهایی برای تشخیص replay، حذف/تغییر سند و cursor اتمیک کافی نیست. گواهی باید با دقیقاً همان منشأها و محتوای نرمال‌شده قابل بررسی باشد.
- نسخه: p24-userid-2 → p24-userid-2.1 در خانوادهٔ v2؛ SourceWindow.document_digest اجباری و manifest خصوصی hashها در batch افزوده می‌شود. schema، مثال، producer، storage و آزمون‌ها با هم تغییر می‌کنند. identity/features و state/extractor نسخهٔ ۲ ثابت‌اند؛ اصل اصلاحات CR-002 حفظ است.
- رابط جدید: userid-storage-1 شامل PublicationReceipt و AnalysisSnapshot پایتون، fence منبع/مرجع/پنجره/dirty و reference fingerprint است؛ شرح کامل [STORAGE_FA](STORAGE_FA.md) مرجع WP03/WP04 است.
- ذخیره: DB مستقل با expected name/instance، migration اولیهٔ checksumدار، JSON بدون تغییر نوع عدد برای checkpoint/Behavior/summary، تاریخچه و journal actor قبلی، dirty و cursor اتمیک، pending شش پنجره و افق بستهٔ غیرقابل بازشدن. feedback با FK به revision واقعی یافته می‌ماند.
- سازگاری/rollback: مصرف‌کنندهٔ ۲، payload نسخهٔ ۲٫۱ را صرفاً تغییرنام نمی‌دهد. state خصوصیِ ۲ و الگوریتم کلیدها تغییر نکرده‌اند. migration فقط برای DB جدید است؛ انتقال DB/baseline سشن وجود ندارد. rollback کد، DB را حذف یا Writer قدیمی را فعال نمی‌کند. قرارداد تاریخی v1 دست‌نخورده است.
- آزمون: manifest، mutation/removal، رقابت دو Writer، rollback/قطع backend، هویت دیررس و retraction، sealing/expiry، snapshot علّی و fence/ACK، تاریخچه/feedback، تطبیق digest دادهٔ ذخیره‌شده با replay و recovery پس از SIGKILL در PostgreSQL آزمایشی.

## CR-004 — مرز و تحلیل UserID در WP03

- وضعیت: پیاده‌سازی و آزمون هم‌زمان producer/contract/storage/detectors؛ رسید قطعی ادغام در PR تحویل و سند مشترک ثبت می‌شود. مبنا c92744657be200c79424704750e264f98816029f است.
- علت: normalized Behavior مدت HTTP، span و trace و reported provider را منتقل نمی‌کرد؛ summary تک‌ردیفی نیز برای entityهای UserID کافی نبود. عنوان روش بدون شاهد و حداقل مرجع، اجرای Detector محسوب نمی‌شود.
- نسخه: p24-userid-3، userid-features-3، observations-2، state/extractor-3 و storage-2؛ identity-2 و کلید actor/behavior حفظ می‌شوند. schema/examples فعال v3 هستند؛ v1/v2 و SQL 001 تغییر نکرده‌اند. DB یا state قدیمی relabel نمی‌شود. نصب جدید هنوز DB تولید ندارد؛ replay از capture در DB مستقل تازه روش qualification است.
- افزوده‌ها: timing، trace کراندار و idempotent با count_complete، reported provider evidence، ۳۰ method، details و OUT_OF_SCOPE. مدل اثر انگشت کد/پارامتر/قرارداد دارد. کلید finding با model/horizon/dimension به نسخهٔ روش بسته است. summary entity و تاریخچه و vector مرجع در تراکنش نتیجه/ACK ثبت می‌شوند. تغییر کدِ درحال اجرا خطای نیاز به restart می‌دهد.
- دامنهٔ مالی OUT_OF_SCOPE است. OTP فقط reported API code در Core.v1/LoginByOTP است؛ Verified/login موفق و نوع حساب ادعا نمی‌شوند. چندسشن به جمعیت UserID بازتعریف شده؛ مقدار Session ماسک‌شده بازسازی نمی‌شود.
- تصمیم cold-start در چارچوب قرارداد پایه: مرجع ناکافی همچنان INSUFFICIENT_DATA است. اعداد ۱۰/۱۲ هدف سشن فعال نشده‌اند. فعال کردن کف جدید، تصمیم نسخه‌دار مالک و calibration مستقل می‌خواهد؛ نبود این تصمیم اجرای آماری فعلی را متوقف نکرده است.
- حدود و پذیرش: default lookback=288؛ روز/هفته و cohort تقویمی با این مقدار آماده نمی‌شوند. reducer و oracle آن‌ها موجود است؛ history/lookback، بودجه و ظرفیت پرتراکم در qualification بعدی صریح بررسی می‌شوند. [راهنمای روش‌ها](DETECTORS_FA.md) و [نگاشت ۳۰ معیار](CRITERIA_STATUS.csv) مرجع فعلی‌اند.
- مصرف WP04: فقط ANOMALY در finding ذخیره می‌شود؛ health و reasons و decision_digest از summary خوانده شوند. نبود finding معادل NORMAL نیست. feedback فقط با finding_revision، witness با behavior_revision و baseline با fingerprint/reference vector قابل مصرف است. تغییر هویت، یافتهٔ فعلی را کنار می‌گذارد و سابقهٔ feedback را حفظ می‌کند.

## CR-005 — وب و نمای خواندن WP04

- علت: فهرست اپراتور نباید برای هر درخواست روی JSON سنگین یافته‌ها اسکن کند؛ بازخورد نسخهٔ کهنه و جایگزینی شاهد تاریخی با رفتار تازه نیز معنای تحلیل را مخدوش می‌کند.
- نسخه: قرارداد مرکزی p24-userid-3، feature/identity و مدل WP03 ثابت‌اند. HTTP مستقل p24-userid-http-1، schema/examples/semantic validator و نمای userid-read-model-1 افزوده می‌شوند؛ breaking relabel روی دادهٔ قبلی انجام نمی‌شود.
- ذخیره: migration 003 افزایشی و checksumدار، projection با نتیجه/ACK اتمیک، feedback با projection وضعیت و شناسهٔ ارسال یک‌باره اتمیک است. SQL 001/002 و نصب Compact تغییر نکرده‌اند. DB جدید یا UserID موجود فقط با فرمان صریح migrate می‌شود؛ HTTP خودکار DDL یا backfill اجرا نمی‌کند.
- معنا: کلید پرونده به source/window/entity/model بسته است؛ freshness بر revision/dirty/ACK همان پنجره و مدل است، نه برابری epoch سراسری. CaseView حداکثر ۳۲ یافته دارد و envelope همهٔ یافته‌ها را با pagination و core_truncated صریح عرضه می‌کند. نظر قدیمی و شاهد behavior_revision حفظ می‌شوند؛ شاهد نامنطبق بر محور/دوره با برچسب صریح نشان داده می‌شود.
- سازگاری/rollback: Writer WP03 بدون migration 003 مسیر قبلی را حفظ می‌کند؛ HTTP ناقص‌بودن read model را 503 می‌دهد. بازسازی projection batchدار و صریح است و detector را اجرا نمی‌کند. بازگشت کد، DB را حذف یا Writer قدیمی را فعال نمی‌کند؛ استقرار/restore بر عهدهٔ WP05 است.
- آزمون: قرارداد HTTP و دقت رشتهٔ Int64، native استخراج تا API و نظر، قفل/rollback/بازتحلیل/پین تاریخی، timeout واقعی، projection rebuild و Chromium واقعی. شرح و نتیجهٔ قطعی در [WEB_FA](WEB_FA.md)، PR و سند مشترک ثبت می‌شوند؛ پایلوت/دقت تولید پذیرش WP06 هستند.

## CR-006 — اجرا و نصب مستقل WP05

- نسخه: p24-userid-deployment-1 پوشش جدا روی RuntimeConfig مرکزیِ تغییرنکرده است؛ schema، مثال مصنوعی، validator و CLI با هم تحویل می‌شوند. v3، model WP03، HTTP v1 و SQL 001 تا 003 ثابت‌اند؛ migration تازه لازم نیست.
- مالکیت: code/data/venv و endpoint و instance/scope مشخص؛ advisory lease برای نقش، controller محدود به PID/creation/argv/token و Taskهای نام‌دار همان نصب است. حالت پیش‌فرض فرمان‌های مدیریتی PLAN_ONLY است.
- منبع: ingest پیوسته و اتمیک، recheck محدود و ثبت تلاش پیش از IO؛ history صریح، محدود و روی بازهٔ پوشش‌داده‌شده است. خرابی پنجره cursor را جلو نمی‌برد؛ retry دستی دورهٔ تازهٔ قابل مشاهده است.
- قدیمی: code و manifest ثابت، Taskهای قدیمی با Action/XML کنترل‌شده، توقف با token و آرشیو SELECT-only روی پورت قبلی؛ تاریخ پیش‌فرض از دادهٔ ذخیره‌شده و عدم نوشتن بررسی می‌شوند.
- backup/recovery: snapshot مشترک pg_dump و fingerprint، restore فقط DB تازه، بررسی جدول/sequence و حفظ دادهٔ اصلی. rollback جدید Writer قدیمی را روشن نمی‌کند و آرشیو را متوقف نمی‌کند.
- gate: نصب واقعی پس از inventory و برنامهٔ مشخص و native/browser/recovery/capacity/restore تأییدشده است. qualification مصنوعی پذیرش ظرفیت تولید نیست. [OPERATIONS_FA](OPERATIONS_FA.md) مرجع کد، فرمان و محدودیت و تحویل WP06 است.

## CR-007 — اصلاح R01–R03 پس از ارزیابی

- مرز تغییر: هسته p24-userid-3 و HTTP v1 با فیلد اختیاری نسخه‌دار numeric_paths_v1 و metric_display تکمیل می‌شوند؛ schema، validator، مثال مصنوعی و تولیدکننده/مصرف‌کننده با هم تغییر می‌کنند. identity و SQL 001 تا 003 و byteهای Compact ثابت‌اند.
- مسیر: شناسهٔ np1 برابر hash از userid-numeric-paths-1 و سگمنت‌های key/array است؛ نام نمایشی JSON bracket حداکثر ۵۱۲ نویسه دارد. مسیر خالی، کلید خالی، نقطه و [] معنای متفاوت دارند. نام کوتاه شناسه در dimension/metric قرار می‌گیرد؛ نمایش در جزئیات پرونده است. numeric قدیمی به‌صورت حدسی تبدیل نمی‌شود.
- استخراج: parser خالصِ pinشده با وابستگی packing مستقل فراخوانی می‌شود؛ ماژول یا global قدیمی عوض نمی‌شود. encoding پیش از کنارگذاشتن raw payload بزرگ ساخته می‌شود؛ محدودیت node/depth/array/path/bytes صریح است و محور numeric نامعلوم می‌شود. شکل و سایر روش‌ها ادامه می‌یابند.
- ثبت: manifest دقیق Behaviorهای خوانده‌شده داخل AnalysisSnapshot و شمار/fingerprint در analysis_history است. commit با DB زیر قفل دوباره تطبیق می‌دهد؛ نامنطبق بودن مانع همهٔ خروجی‌ها و ACK است. اعتبارسنجی نتیجه کلید canonical، پنجرهٔ پنج‌دقیقه‌ای و eligible≤total را نیز کنترل می‌کند.
- سازگاری: شماره مدل از کد تازه، از جمله numeric و extraction، مشتق می‌شود؛ نسخه‌های مرجع قبلی همچنان INCOMPATIBLE هستند. رفع زمان‌بندی بازسازی مدل قدیمی R15 است و در این بسته انجام نشده است. migration افزایشی لازم نیست؛ بازتحلیل/استقرار خودکار صورت نمی‌گیرد.
- آزمون: بازتولید قبل از اصلاح در commit مبنا، سپس رگرسیون portable، PG16/18 در CI، صف واقعی/اتصال مجدد، دو پنجرهٔ عددی، عدم ACK روی mutation، Chromium، crash/restart و backup/restore مصنوعی. نتیجهٔ واقعی هر اجرا در PR و سند مشترک مالک ثبت می‌شود.

## CR-008 — تکمیل اصلاحات R04 تا R17 برای ارزیابی مجدد

- مرز: core v3 با جزئیات اختیاری reference_counts، service_role، coverage_evidence و inquiry_values_v1 تکمیل می‌شود. basis جدید REQUESTED_DISPATCH فقط ورودی هدفِ ردشدهٔ دارای مقصد اثبات‌شده را واجد شمارش می‌کند؛ flags اجرا/نتیجه خاموش می‌مانند. schema، validator و repair-examples.json همراه تولیدکننده/مصرف‌کننده تغییر می‌کنند. نصب مخلوط با consumer قدیمی مجاز نیست.
- تصمیم: منبع کاملاً قرنطینه با صفر واقعی یکی نیست؛ پوشش مشترک با اشتراک شروط همان درخواست سنجیده می‌شود. شاهد دقیقِ روش/خدمت/محور/افق/نسخه الزامی است. گواه صفر به گواه جاری و نبود درخواست مؤثر متصل است؛ hash-only به مقدار اصلی تبدیل نمی‌شود.
- مدل: encoding و کد تازه fingerprint تازه دارند. صف ارتقای مدل در DB و تک‌پنجره‌ای/قدیمی‌ترین اول ادامه‌پذیر است. افق پیش‌فرض ۲۸ روز و شرط مستقل دورهٔ بلند سه دوره/سه درخواست است؛ نتایج واقعی و ظرفیت هنوز پذیرفته نیستند. peer_rates شناسهٔ actor دارد تا کاربر از cohort خودش کنار گذاشته شود.
- storage: migration 004 فقط UserID را توسعه می‌دهد؛ dirty_since_ns، projection_version و commit_observations را اضافه می‌کند. ACK با پنجره/مرجع مؤثر fence می‌شود؛ epoch سراسری تشخیصی است. تغییر certificate دریافت، حتی بدون تغییر Behavior منطقی، همان پنجره را برای تازه‌سازی پوشش dirty می‌کند. snapshot تحت سقف صفحه/ردیف/بایت و entityهای مرجع با یک query خوانده می‌شوند. hash محتوای مراجع پیش از قفل و hash DB زیر قفل تطبیق می‌یابد؛ SQL 001 تا 003 ثابت است.
- مشاهده: receipt پس از commit جدا ثبت می‌شود؛ نبود آن، latency نامعلوم است. p95 فقط از جفت receipt همان پنجره و source revision و حداکثر ۱۰۰۰ جفت اخیر ساخته می‌شود. زمان heartbeat یا تحلیلِ قبل از commit به‌جای ACK استفاده نمی‌شود. شکست telemetry، ACK موفق قبلی را به شکست محصول تبدیل نمی‌کند.
- runtime: history کامل‌شدن پیمایش را از correction/replay/discard/unknown جدا می‌کند. freeze پیش از mutation همهٔ مالکیت‌ها را بررسی می‌کند و journal پایدار دارد؛ resume Writer قدیمی را روشن نمی‌کند. رشد دادهٔ طبیعی inventory مالکیت را باطل نمی‌کند.
- سازگاری: prepare/migrate جدید و rebuild صریح projection پس از بررسی نصب لازم است؛ HTTP دادهٔ projection نسخهٔ ۱ را آماده نشان نمی‌دهد. نصب جدید و همهٔ عملیات تولید هنوز اجرا نشده‌اند. Compact و manifest قدیمی ثابت‌اند. دفتر روش‌ها، شواهد مصنوعی و حدود NOT_RUN در مرجع ۱٫۱۱ ثبت شدند؛ بازبینی نهایی مستندات و رسیدهای قطعی پس از ادغام PR 99 در [مرجع ۱٫۱۲](MASTER_PLAN_FA.md) است. این بازبینی قرارداد یا runtime را تغییر نمی‌دهد.

## CR-009 — اصلاح پس از بازگشت ارزیابی 6315917

- مرز: core v3 با subject_token و signal_start_ns/signal_end_ns در details تکمیل می‌شود؛ schema، validator، نمونه‌های repair و مصرف‌کنندهٔ شاهد با هم تغییر می‌کنند. مدل fingerprint تازه دارد؛ مرجع قدیمی relabel نمی‌شود. migration 005 فقط ایندکس (source_scope,entity_id,start_ns) را اضافه می‌کند؛ SQL 001 تا 004 حفظ شده‌اند.
- پایان تحلیل: engine رسید input/output را از ورودی واقعی، تمام summary/entities/findings و مرجع صادر می‌کند. ذخیره‌ساز دادهٔ DB و این رسید را پیش از ACK کنترل می‌کند. projection انتخابی، رسید opaque همان پردازه دارد؛ تغییر tensor مرجع و تولید دوبارهٔ hash عمومی، آن را معتبر نمی‌کند. پس از restart باید snapshot تازه گرفت. رسید محاسبه از hash آماری مرجع کنار گذاشته شده است.
- انتساب و شاهد: shared_targets فقط هویت معلوم تا زمان همان عملیات را می‌شمارد. تلاش ردشده با REQUESTED_DISPATCH و هدف ورودی معتبر، اجرای عادی خدمت نیست؛ applicability و ذخیره‌ساز آن را یکسان می‌پذیرند. شاهد تکرار و اشتراک به token برنده وصل است؛ hash به مقدار واقعی تبدیل نمی‌شود و UI فقط مقدار ورودیِ منطبق را نشان می‌دهد.
- زمان: دو پنجره فقط دامنهٔ خواندن‌اند؛ شمار هدف و تکرار، بیشینهٔ یک بازهٔ واقعی نیمه‌باز ۳۰۰ثانیه‌ای است. مرجع نیز همین اندازه‌گیری را دارد. interval دقیق به DTO و جزئیات پرونده می‌رود؛ محدودیت رخداد، ناکافی است و صفر فرض نمی‌شود.
- صف: request_reanalysis فقط هدف را dirty می‌کند؛ مصرف‌کنندگان بعد از تغییر مؤثر summary در commit بازتحلیل می‌شوند. تغییر واقعی منبع همچنان وابستگی را بی‌اعتبار می‌کند.
- ظرفیت: metadata کل افق، projection مدل‌های کوتاه و سهم‌های بلندِ فقط actorهای موردنیاز خوانده می‌شوند. سهم‌ها به‌ترتیب actor و زمان تجمیع و فقط fitted scalarها نگهداری می‌شوند؛ سقف بایت و صحت دورهٔ کامل حفظ می‌شوند. این تجمیع جریانی است و rollup پایدار روزانه نیست. آزمون ۸٬۰۶۴ مرجع با دو actor فعال، جای سنجش همهٔ کاربران یا پایلوت تولید را نمی‌گیرد.
- پذیرش: چهار ایراد و دو مرز گزارش‌شده مستقل از متن گزارش بازتولید شدند؛ فایل ZIP ارزیاب در دسترس نبود. نتیجهٔ قطعی local/CI و محدودیت دادهٔ واقعی در مرجع ۱٫۱۳ و PR ثبت می‌شود. سرور کاربر تغییر نکرده است.

افزودهٔ qualification در همین CR-009: راه‌اندازی کلاستر آزمایشی پس از SIGKILL، فقط برای خطای شناخته‌شدهٔ اشغال shared memory توسط فرزندان قبلی، انتظار محدود دارد. پنج تلاش/۳۰ثانیه سقف قطعی است و خطای دائمی همچنان شکست است. هر یک از recovery-rounds باید fingerprint برابر داشته باشد؛ این کد در runtime تولید قرار ندارد.

## CR-010 — چهار اصلاح بازبینی مستقل 7d6c5d9

- مرز: core v3 فیلد اختیاری operation_counts با requests، target_inputs، executed، reported_success، access_denied، rate_limited و other_attempts می‌گیرد. schema، validator، نمونه‌های repair و نمایش جزئیات با هم تغییر می‌کنند؛ نصب با consumer قدیمی مجاز نیست. جمع نقش‌ها باید تعداد عملیات و نقش اعلام‌شدهٔ همان بازه را تأیید کند.
- ظرفیت: snapshot ریشهٔ محتوای actorها را تثبیت می‌کند. دسته‌های ۳۲تایی با همان ریشه خوانده می‌شوند؛ cache قبلی پیش از بعدی کنار می‌رود. گواه هر دسته، همهٔ actorها، گراف مرجع اصلی و hash نهایی DB لازم‌اند. هیچ نتیجه/ACK میان دسته‌ها منتشر نمی‌شود. قطع واقعی worker، تغییر ردیف خوانده‌شده، cache و گراف کپی‌شده در آزمون بومی پوشش دارند. سقف مرجع بالا نرفته و rollup پایدار اضافه نشده است.
- پوشش: تلاش ردشده با هویت علّی و مقصد معلوم، حتی بدون ورودی، در total همان هدف می‌ماند. اجرا و موفقیت شمرده نمی‌شود. پوشش ناکافیِ بیرون بخش دارای بیشترین هدف نیز نمی‌تواند جست‌وجوی غلتان را NORMAL کند؛ شاهد مثبت و تعداد نمایش‌داده‌شده به بازهٔ واقعی خودش وصل‌اند.
- نمایندگی: اشتراک هدف ابتدا یک شاهد از هر actor مؤثر دارد؛ تنوع ابتدا یک شاهد از هر token. گروه شاهد تاریخی به خلاصه اضافه می‌شود تا تکرار جاری، همهٔ ظرفیت شاهد دورهٔ بلند را نگیرد. شاهد قدیمی فقط برای دورهٔ جاریِ روش خوانده می‌شود، نه برای fitting دوره‌های قدیمی‌تر. تعداد شاهد همچنان حداکثر ۶۴ است.
- سازگاری: code fingerprint مدل تازه می‌سازد و کنترل بازسازی مرجع نسخهٔ قبل حفظ است. migration جدید لازم نیست؛ SQL 001 تا 005، parser و detector و UI قدیمی ثابت‌اند. اثبات ظرفیت با الگوی واقعیِ تکرار کاربران و پذیرش دقت، نیازمند داده و برچسب مستقل است؛ پایلوت سرور اجرا نشده است.

## CR-011؛ بازبینی 9058b65

- RC05: انتخاب بهترین بازهٔ دارای پوشش کافی برای تنوع و تکرار هدف؛ fit تاریخی و شاهد و نقش عملیات همان بازه. شمارنده‌ها با حرکت پنجره به‌روز می‌شوند؛ NORMAL بدون پوشش کل جست‌وجو مجاز نیست.
- RC06: فقط NETWORKهای لازم جاری و تمام SERVICEهای مرجع خوانده می‌شوند؛ شاهد بازگشت IP، برابری مرجع کامل و افت خدمت غایب حفظ است. سقف مرجع افزایش ندارد؛ schema و migration لازم نیست.
- پروفایل آفلاین عضویت نهایی کاربران، شکاف، اشتراک و بازگشت را در DB محلی آزمایشی می‌سنجد. مالک فعلاً تاریخچهٔ بلندتر ندارد؛ پذیرش ظرفیت ۲۸روزه، برچسب‌ها، پایلوت و سرور NOT_RUN هستند.

## قالب گزارش جاری

```yaml
document: P24-USERID-REBUILD-MASTER
document_version: "1.15"
work_package: WPxx
agent: assigned-by-owner
base_commit: exact-sha
result_commit: exact-sha-or-NOT_CREATED
contract_versions: p24-userid-3 / userid-identity-2 / userid-features-3
status: READY | IN_PROGRESS | BLOCKED | REVIEW | VERIFIED | INTEGRATED
files_changed: paths
contract_changes: NONE-or-CR-id
tests_run: commands-and-environment-and-results
tests_not_run: NOT_RUN-with-reason
legacy_effect: exact-effect-or-NONE
dependencies: exact-WP-or-Q
handoff: PR-or-commit-or-delivered-file
next_action: next-independent-or-dependent-action
```

مسئول هر بسته و اختیار پیام‌رسانی جدا تعیین می‌شوند. دسترسی خودکار به چت یا فایل ایجنت دیگر فرض نمی‌شود؛ مالک می‌تواند همین گزارش و commit واقعی را منتقل کند. انتشار این سند، پیامی برای ایجنت‌های دیگر ارسال نکرده است.

## پایان WP00 و کارهای بعدی

معیار پایان تحویل اولیهٔ WP00 در PR 91: معماری و قرارداد v1 قابل دریافت، schema/مثال/semantic conformance بررسی‌شده، مرز بسته‌ها و نقاط ادغام مشخص و تغییر روی main ادغام شود. اجرای WP01 تا WP06، نصب، migration، توقف Writer قدیمی، آزمون بومی DB/مرورگر، پایلوت و حذف DB در این تحویل انجام نمی‌شوند.

راهنماهای عملیاتی DETECTORS، OPERATIONS و TESTING همراه پیاده‌سازی اجزای مربوط کامل می‌شوند. این اسناد جایگزین روش و کد واقعی آن اجزا نیستند.
