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
from .userid_storage_fixtures import hit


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
