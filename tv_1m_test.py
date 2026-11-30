#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
تست tvdatafeed بدون هیچ سایت دیگری (Binance لازم نیست):
آیا در تایم‌فریم ۱ دقیقه، ردیف آخر «کندل در حال تشکیل» است یا «کندل بستهٔ دقیقهٔ قبل»؟
هر دور در ثانیهٔ ۱۰ از یک دقیقه داده می‌گیرد (۵ دور ≈ ۶ دقیقه).
"""
import time
from datetime import datetime, timezone

from tvDatafeed import TvDatafeed, Interval

SYMBOL, EXCHANGE, ROUNDS, AT_SECOND = "BTCUSDT", "BINANCE", 5, 10
tv = TvDatafeed()  # بدون لاگین


def wait_until_second(sec):
    while datetime.now().second != sec:
        time.sleep(0.2)


def minutes_between(a, b):
    return (a - b).total_seconds() / 60.0


results = []
for i in range(ROUNDS):
    wait_until_second(AT_SECOND)
    now_local = datetime.now().replace(second=0, microsecond=0)
    now_utc = datetime.now(timezone.utc).replace(second=0, microsecond=0, tzinfo=None)
    df = None
    for _ in range(3):
        df = tv.get_hist(symbol=SYMBOL, exchange=EXCHANGE, interval=Interval.in_1_minute, n_bars=4)
        if df is not None and len(df):
            break
        time.sleep(3)
    if df is None or not len(df):
        print("[%d] TradingView چیزی برنگرداند" % (i + 1))
        continue
    last = df.index[-1]
    if getattr(last, "tzinfo", None) is not None:
        last = last.tz_convert("UTC").tz_localize(None)
    d_local = minutes_between(now_local, last.to_pydatetime())
    d_utc = minutes_between(now_utc, last.to_pydatetime())
    if d_local == 0 or d_utc == 0:
        verdict = "OPEN"      # ردیف آخر = دقیقهٔ جاری (در حال تشکیل)
    elif d_local == 1 or d_utc == 1:
        verdict = "CLOSED"    # ردیف آخر = دقیقهٔ قبل (بسته)
    else:
        verdict = "UNKNOWN"
    print("-" * 60)
    print("[%d] now local %s | now UTC %s" % (i + 1, now_local.strftime("%H:%M"), now_utc.strftime("%H:%M")))
    print(df.tail(3)[["open", "high", "low", "close", "volume"]])
    print("آخرین ردیف:", df.index[-1], "| اختلاف با زمان محلی: %.0f دقیقه | با UTC: %.0f دقیقه" % (d_local, d_utc))
    print("VERDICT:", verdict)
    results.append(verdict)
    time.sleep(2)

print("=" * 60)
print("نتیجه:", {v: results.count(v) for v in set(results)})
print("اگر همه OPEN بودند: در کد همیشه  df = df.iloc[:-1]  بگذارید (فقط کندل‌های بسته).")
