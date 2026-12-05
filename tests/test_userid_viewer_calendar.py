"""Solar Hijri dates, leap boundaries, Persian digits and unchanged query instants."""
from datetime import date,timedelta
import json
import shutil
import subprocess
import unittest
from userid_product.web.calendar import solar_day,iso_day,solar_local,iso_local
from userid_product.web.explorer import behavior_filters
from .userid_storage_fixtures import T


class SolarCalendar(unittest.TestCase):
    def test_nowruz_leap_day_and_persian_input(self):
        for iso,j in [('2026-11-26','1405/09/05'),('2026-11-28','1405/09/07'),('2025-03-20','1403/12/30'),('2025-03-21','1404/01/01'),('2024-03-20','1403/01/01')]:
            self.assertEqual(solar_day(iso),j);self.assertEqual(iso_day(j),iso)
        self.assertEqual(iso_day('۱۴۰۵/۰۹/۰۵'),'2026-11-26')
        self.assertEqual(iso_local('۱۴۰۵/۰۹/۰۵ ۱۳:۱۰:۰۰'),'2026-11-26T13:10:00')
        for bad in ['1404/12/30','1405/07/31','1405/13/01','1405/00/01']:
            with self.assertRaises(ValueError):iso_day(bad)

    def test_solar_and_old_iso_filters_select_identical_instants(self):
        a=behavior_filters({'from':'2026-11-26T00:00:00','to':'2026-11-27T00:00:00'},'p24:synthetic',T)
        b=behavior_filters({'from':'1405/09/05 00:00:00','to':'1405/09/06 00:00:00'},'p24:synthetic',T)
        self.assertEqual(a,b);self.assertEqual(solar_local(a.start),'1405/09/05 00:00:00')

    def test_against_independent_icu_calendar_for_1970_through_2100(self):
        # Node/ICU is a test oracle only; the product adds no runtime dependency.
        node=shutil.which('node')
        if not node:raise RuntimeError('ICU_CALENDAR_ORACLE_REQUIRED')
        values=[];day=date(1970,1,1)
        while day<date(2101,1,1):values.append(day.isoformat());day+=timedelta(days=19)
        script="""let x='';process.stdin.on('data',d=>x+=d);process.stdin.on('end',()=>{
            const f=new Intl.DateTimeFormat('en-US-u-ca-persian',{timeZone:'UTC',year:'numeric',month:'2-digit',day:'2-digit'});
            process.stdout.write(JSON.stringify(JSON.parse(x).map(s=>{let p=Object.fromEntries(f.formatToParts(new Date(s+'T12:00:00Z')).map(x=>[x.type,x.value]));return p.year.padStart(4,'0')+'/'+p.month+'/'+p.day})))})"""
        result=subprocess.run([node,'-e',script],input=json.dumps(values),text=True,capture_output=True,check=True)
        self.assertEqual([solar_day(x) for x in values],json.loads(result.stdout))
        self.assertEqual([iso_day(solar_day(x)) for x in values],values)
