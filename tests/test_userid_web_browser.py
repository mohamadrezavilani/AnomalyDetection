"""Actual Chromium against the WP04 app and disposable PostgreSQL.

This dedicated suite fails if the DSN or browser is missing; it never reports a
skipped browser run as acceptance. All displayed data is synthetic.
"""
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import threading
import unittest
from werkzeug.serving import make_server
from playwright.sync_api import sync_playwright,expect
from .userid_web_fixtures import WebFixture,UID,DATE
from .userid_storage_fixtures import hit,T,FIVE
from userid_product.analysis.runner import run_one


class BrowserWeb(WebFixture,unittest.TestCase):
    @contextmanager
    def browser(self):
        executable=os.environ.get("P24_USERID_BROWSER") or shutil.which("chromium") or shutil.which("google-chrome")
        if not executable:raise RuntimeError("ACTUAL_CHROMIUM_REQUIRED_NO_SKIP")
        server=make_server("127.0.0.1",0,self.app,threaded=True)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            with sync_playwright() as p:
                args=["--no-sandbox","--disable-dev-shm-usage"]
                if os.environ.get("P24_USERID_BROWSER_SINGLE_PROCESS")=="1":args += ["--single-process","--no-zygote"]
                browser=p.chromium.launch(executable_path=executable,headless=True,args=args)
                try:
                    page=browser.new_page(viewport={"width":1440,"height":1000},base_url=f"http://127.0.0.1:{server.server_port}")
                    yield page
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()

    def screenshot(self,page,name):
        path=os.environ.get("P24_USERID_SCREENSHOTS")
        if path:
            dest=Path(path);dest.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(dest/(name+".png")),full_page=True)

    def test_familiar_behaviors_user_search_signals_and_status_navigation(self):
        self.seed()
        with self.browser() as page:
            errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
            response=page.goto('/')
            self.assertEqual(response.status,200)
            expect(page.locator('h1')).to_have_text('رفتارهای ثبت‌شده')
            expect(page.locator('nav[aria-label="ناوبری اصلی"] a[aria-current="page"]')).to_have_text('رفتارها')
            # HTML normalizes a zero-seconds datetime-local value to minutes.
            expect(page.locator('input[name="from"]')).to_have_value('1405/09/07 00:00:00')
            expect(page.locator('tbody')).to_contain_text(UID)
            self.screenshot(page,'behaviors-desktop')
            page.set_viewport_size({'width':390,'height':844})
            self.screenshot(page,'behaviors-mobile')
            self.assertLessEqual(page.evaluate('document.documentElement.scrollWidth'),390)
            page.set_viewport_size({'width':1440,'height':1000})
            page.get_by_role('link',name='جست‌وجوی رفتارهای یک کاربر ←',exact=True).click()
            page.locator('[name="user_id"]').fill(UID)
            page.get_by_role('button',name='جست‌وجو',exact=True).click()
            expect(page.locator('tbody')).to_contain_text(UID)
            self.screenshot(page,'user-behaviors')
            page.get_by_role('link',name='مشاهدهٔ رفتار ←',exact=True).first.click()
            expect(page.locator('main')).to_contain_text('نوع حساب یا مهمان بدون شاهد نامشخص است')
            detail=page.locator('details').filter(has=page.locator('summary').filter(has_text='ورودی ثبت‌شده')).first
            detail.locator('summary').click()
            expect(detail).to_have_attribute('open','')
            expect(detail).to_contain_text('شناسه‌های هدف موجود در شواهد')
            self.screenshot(page,'behavior-input')
            page.get_by_role('link',name='آنومالی‌ها',exact=True).click()
            expect(page.locator('tbody')).to_contain_text(UID)
            page.get_by_role('link',name='سیگنال‌ها',exact=True).click()
            expect(page.locator('h1')).to_have_text('سیگنال‌های آنومالی')
            expect(page.locator('tbody')).to_contain_text(UID)
            self.screenshot(page,'signals')
            page.get_by_role('link',name='بررسی پرونده و شاهدها ←',exact=True).first.click()
            expect(page.locator('h1')).to_have_text('بررسی پرونده')
            page.get_by_role('link',name='وضعیت پردازش',exact=True).click()
            expect(page.locator('main')).to_contain_text('پوشش اندازه‌گیری')
            self.assertEqual(errors,[])

    def test_rtl_filters_case_witness_exact_userid_review_and_history(self):
        self.seed()
        with self.browser() as page:
            errors=[];page.on("pageerror",lambda error:errors.append(str(error)))
            response=page.goto("/cases?date="+DATE+"&user_id="+UID)
            self.assertEqual(response.status,200)
            expect(page.locator("html")).to_have_attribute("dir","rtl")
            expect(page.locator('input[name="user_id"]')).to_have_value(UID)
            expect(page.locator("tbody")).to_contain_text(UID)
            self.assertTrue(page.evaluate("document.fonts.check('14px Vazir')"))
            self.screenshot(page,"cases-desktop")
            page.set_viewport_size({"width":390,"height":844});self.screenshot(page,"cases-mobile")
            page.set_viewport_size({"width":1440,"height":1000})
            page.goto("/cases/"+self.case_key)
            expect(page.locator("h2").first).to_contain_text(UID)
            detail=page.locator("article.finding").filter(has=page.locator('input[value="'+self.finding["finding_key"]+'"]'))
            detail.locator("summary").click()
            expect(detail.locator("details")).to_have_attribute("open","")
            self.screenshot(page,"case-detail")
            detail.locator('a[href*="/witnesses"]').click()
            expect(page.locator("main")).to_contain_text(UID)
            expect(page.locator("main")).to_contain_text("نسخهٔ شاهد")
            page.locator('a[href^="/behaviors/"]').first.click()
            expect(page.locator("main")).to_contain_text(UID)
            page.goto("/cases/"+self.case_key)
            form=page.locator("form.review-form").filter(has=page.locator('input[value="'+self.finding["finding_key"]+'"]'))
            form.locator('select[name="verdict"]').select_option("CONFIRMED")
            form.locator('textarea[name="note"]').fill('<script>window.syntheticXSS=1</script> synthetic browser review')
            form.locator("button").click()
            expect(page.locator(".review-note")).to_contain_text("synthetic browser review")
            self.assertIsNone(page.evaluate("window.syntheticXSS"))
            page.get_by_role("link",name="تاریخچهٔ بازخورد",exact=True).click()
            expect(page.locator("main")).to_contain_text("synthetic-operator")
            expect(page.locator("main")).to_contain_text("synthetic browser review")
            self.assertEqual(errors,[])

    def test_r11_requested_water_service_filter_shows_access_refusal(self):
        from . import test_userid_web_pg as native
        native.NativeWeb.test_r11_refusal_destination_is_visible_with_service_filter_and_rebuild(self)
        with self.browser() as page:
            page.goto("/cases?date="+DATE+"&service=Services.v1/WaterBills")
            expect(page.locator('[name="service"]')).to_have_value("Services.v1/WaterBills")
            expect(page.locator("tbody")).to_contain_text(UID)
            expect(page.locator("tbody")).to_contain_text("رد دسترسی")

    def test_stale_browser_form_is_rejected_after_late_publication(self):
        self.seed()
        with self.browser() as page:
            page.goto("/cases/"+self.case_key)
            self.publish(self.final_rows+[hit(UID,rid=9000,doc="browser-late",start=self.at)],start=self.at)
            form=page.locator("form.review-form").filter(has=page.locator('input[value="'+self.finding["finding_key"]+'"]'))
            form.locator("button").click()
            expect(page.locator("main")).to_contain_text("نظر ثبت نشد")
            self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.feedback WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)

    def test_three_views_preserve_filters_and_open_exact_primary_witness_in_one_click(self):
        self.seed()
        self.assertEqual(self.post(self.payload()).status_code,201)
        with self.browser() as page:
            page.goto('/incidents?tab=services&date='+DATE+'&days=7&user_id='+UID)
            nav=page.get_by_role('navigation',name='نماهای آنومالی')
            expect(nav.locator('a[aria-current="page"]')).to_have_text('خدمت‌ها')
            expect(page.locator('main')).to_contain_text('Services.v1/WaterBills')
            self.assertNotIn('استعلام قبض آب',page.locator('main').inner_text())
            self.screenshot(page,'anomalies-services')
            nav.get_by_role('link',name='کاربران (UserID)',exact=True).click()
            expect(page).to_have_url(__import__('re').compile('view=users'))
            expect(page.locator('[name="date"]')).to_have_value('1405/09/07')
            expect(page.locator('[name="days"]')).to_have_value('7')
            expect(page.locator('[name="user_id"]')).to_have_value(UID)
            self.screenshot(page,'anomalies-users')
            nav.get_by_role('link',name='همهٔ پرونده‌ها',exact=True).click()
            self.screenshot(page,'anomalies-all')
            link=page.locator('tr[data-case="'+self.case_key+'"] .primary-witness')
            href=link.get_attribute('href')
            self.assertIn('/findings/',href);self.assertIn('revision=',href)
            link.click()
            expect(page.locator('main')).to_contain_text('هدف تأییدشده در ورودی')
            expect(page.locator('main')).to_contain_text('نسخهٔ شاهد')
            expect(page.locator('main')).to_contain_text('کد گزارش‌شدهٔ API')
            self.screenshot(page,'primary-pinned-witnesses')

    def test_repeated_bill_card_opens_repeated_target_and_requestids(self):
        self.warm();self.at=T+12*FIVE;rows=[]
        for n in range(104):
            rid=5000+n;value='repeat-bill-0040' if n<40 else 'single-bill-'+str(n)
            rows += [hit(UID,rid=rid,doc=str(rid)+'-root',start=self.at),
                     hit(UID,rid=rid,doc=str(rid)+'-input',start=self.at,message='Input:{"Parameters":{"Identifier":"'+value+'"}}')]
        self.publish(rows,start=self.at);run_one(self.repo,self.scope)
        cases=self.client.get('/api/v1/cases?date='+DATE+'&user_id='+UID).get_json()['data']['items']
        found=None
        for c in cases:
            detail=self.client.get('/api/v1/cases/'+c['case_key']).get_json()['data']
            for item in detail['findings']:
                if item['finding']['method']=='repeated_target':found=(c,item['finding']);break
            if found:break
        self.assertIsNotNone(found);c,f=found
        self.case_key=c['case_key'];self.finding=f
        self.assertEqual(self.post({**self.payload(),'finding_key':f['finding_key'],'finding_revision':f['finding_revision']}).status_code,201)
        with self.browser() as page:
            page.goto('/cases?view=all&date='+DATE+'&user_id='+UID)
            row=page.locator('tr[data-case="'+self.case_key+'"]')
            expect(row).to_contain_text('تکرار یک هدف')
            expect(row).to_contain_text('40')
            row.locator('.primary-witness').click()
            expect(page.locator('main')).to_contain_text('repeat-bill-0040')
            expect(page.locator('main')).to_contain_text('000000000000000000000000000013')
            self.screenshot(page,'repeated-target-pinned-witnesses')

    def test_dismissed_primary_is_replaced_by_valid_reason_through_its_witness(self):
        self.seed()
        self.assertEqual(self.post({**self.payload(),'verdict':'DISMISSED'}).status_code,201)
        with self.browser() as page:
            page.goto('/cases?view=all&date='+DATE+'&user_id='+UID)
            row=page.locator('tr[data-case="'+self.case_key+'"]')
            witness=row.locator('.primary-witness')
            self.assertNotIn(self.finding['finding_key'],witness.get_attribute('href'))
            reason=row.locator('td').nth(1).locator('strong').inner_text()
            self.screenshot(page,'dismissed-reason-replaced')
            witness.click()
            expect(page.locator('h2').first).to_have_text(reason)
            expect(page.locator('main')).to_contain_text('نسخهٔ شاهد')
            expect(page.locator('main')).to_contain_text('G00000')
            self.screenshot(page,'replacement-reason-pinned-witnesses')

    def test_solar_dates_display_and_submit_without_changing_request_range(self):
        self.seed()
        with self.browser() as page:
            page.goto('/cases?date='+DATE+'&user_id='+UID)
            expect(page.locator('[name="date"]')).to_have_value('1405/09/07')
            page.locator('[name="date"]').fill('۱۴۰۵/۰۹/۰۷')
            page.get_by_role('button',name='نمایش',exact=True).click()
            expect(page.locator('tbody')).to_contain_text(UID)
            expect(page.locator('tbody')).to_contain_text('۱۴۰۵/۰۹/۰۷')
            self.screenshot(page,'jalali-cases')
            page.goto('/?scope=all')
            page.locator('[name="from"]').fill('۱۴۰۵/۰۹/۰۷ ۰۰:۰۰:۰۰')
            page.locator('[name="to"]').fill('۱۴۰۵/۰۹/۰۸ ۰۰:۰۰:۰۰')
            page.get_by_role('button',name='جست‌وجو',exact=True).click()
            expect(page.locator('tbody')).to_contain_text(UID)
            expect(page.locator('[name="from"]')).to_have_value('1405/09/07 00:00:00')
            self.screenshot(page,'jalali-behavior-filter')
