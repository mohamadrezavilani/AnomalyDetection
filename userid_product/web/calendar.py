"""Solar Hijri presentation/input; persisted instants and HTTP dates stay UTC/ISO.

New-year arithmetic follows the Borkowski break-year calendar used by Jalaali:
https://github.com/jalaali/jalaali-js . Gregorian arithmetic uses datetime.date.
The conversion is verified against ICU/Intl, including Nowruz and leap days.
"""
from datetime import date,datetime,timedelta
import re

BREAKS=(-61,9,38,199,426,686,756,818,1111,1181,1210,1635,2060,2097,2192,2262,2324,2394,2456,3178)
DIGITS=str.maketrans('۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩','01234567890123456789')
PERSIAN=str.maketrans('0123456789','۰۱۲۳۴۵۶۷۸۹')


def new_year(year):
    if not 1<=year<3177:raise ValueError('JALALI_YEAR_INVALID')
    gregorian=year+621;leaps=-14;previous=BREAKS[0]
    for boundary in BREAKS[1:]:
        span=boundary-previous
        if year<boundary:break
        leaps+=8*(span//33)+(span%33)//4;previous=boundary
    elapsed=year-previous
    leaps+=8*(elapsed//33)+(elapsed%33+3)//4
    if span%33==4 and span-elapsed==4:leaps+=1
    gregorian_leaps=gregorian//4-3*(gregorian//100+1)//4-150
    return date(gregorian,3,20+leaps-gregorian_leaps)


def solar_day(day):
    if isinstance(day,str):day=date.fromisoformat(day[:10])
    year=day.year-621;start=new_year(year)
    if day<start:year-=1;start=new_year(year)
    offset=(day-start).days
    month,within=(offset//31+1,offset%31) if offset<186 else ((offset-186)//30+7,(offset-186)%30)
    return f'{year:04d}/{month:02d}/{within+1:02d}'


def iso_day(value):
    value=value.strip().translate(DIGITS)
    if not re.fullmatch(r'\d{4}[-/]\d{2}[-/]\d{2}',value):raise ValueError('DATE_INVALID')
    year,month,day=map(int,re.split('[-/]',value))
    if year>=1700:return date(year,month,day).isoformat()
    if not 1<=month<=12 or day<1:raise ValueError('DATE_INVALID')
    start=new_year(year)
    length=31 if month<=6 else 30 if month<12 else (new_year(year+1)-start).days-336
    if day>length:raise ValueError('DATE_INVALID')
    offset=(month-1)*31 if month<=6 else 186+(month-7)*30
    return (start+timedelta(days=offset+day-1)).isoformat()


def iso_local(value):
    value=value.strip().translate(DIGITS)
    match=re.fullmatch(r'(\d{4}[-/]\d{2}[-/]\d{2})[ T](\d{2}:\d{2}(?::\d{2})?)',value)
    if not match:raise ValueError('DATE_INVALID')
    return iso_day(match[1])+'T'+match[2]


def solar_local(value):
    if not value:return ''
    local=datetime.fromisoformat(value)
    return solar_day(local.date())+' '+local.strftime('%H:%M:%S')
