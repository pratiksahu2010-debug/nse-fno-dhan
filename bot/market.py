from datetime import datetime, time, date
from zoneinfo import ZoneInfo
import os
IST = ZoneInfo('Asia/Kolkata')

def _holiday_set():
    # Configure comma-separated YYYY-MM-DD dates from the official NSE holiday calendar.
    return {date.fromisoformat(x.strip()) for x in os.getenv('NSE_HOLIDAYS','').split(',') if x.strip()}

def in_session(now=None):
    now = (now or datetime.now(IST)).astimezone(IST)
    return now.weekday() < 5 and now.date() not in _holiday_set() and time(9,15) <= now.time() <= time(15,30)

def entry_cutoff_passed(now=None):
    now = (now or datetime.now(IST)).astimezone(IST)
    return now.time() >= time(15,0)
