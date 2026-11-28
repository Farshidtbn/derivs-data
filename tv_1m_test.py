#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
تست: آیا get_hist در تایم‌فریم ۱ دقیقه ردیف آخر را «کندل در حال تشکیل» می‌دهد یا «کندل بستهٔ دقیقهٔ قبل»؟
اجرا روی کامپیوتر خودتان (نه روی GitHub):
  pip install --upgrade --no-cache-dir git+https://github.com/rongardF/tvdatafeed.git requests
  python tv_1m_test.py
هر دقیقه در ثانیهٔ ۱۰ یک بار دادهٔ TradingView و Binance را می‌گیرد و با هم مقایسه می‌کند (۵ دور).
"""
import time
from datetime import datetime, timezone

import requests
from tvDatafeed import TvDatafeed, Interval

SYMBOL, EXCHANGE, ROUNDS, AT_SECOND = "BTCUSDT", "BINANCE", 5, 10
tv = TvDatafeed()  # بدون لاگین


def binance_klines():
    r = requests.get("https://data-api.binance.vision/api/v3/klines",
                     params={"symbol": SYMBOL, "interval": "1m", "limit": 4}, timeout=20)
    r.raise_for_status()
    return r.json()  # [openTime, open, high, low, close, volume, closeTime, ...]


def wait_until_second(sec):
    while True:
        n = datetime.now(timezone.utc)
        if n.second == sec:
            return n
        time.sleep(0.2)


results = []
for i in range(ROUNDS):
    now = wait_until_second(AT_SECOND)
    df = tv.get_hist(symbol=SYMBOL, exchange=EXCHANGE, interval=Interval.in_1_minute, n_bars=4)
    kl = binance_klines()
    if df is None or len(df) == 0:
        print("TV returned nothing"); time.sleep(5); continue
    last = df.iloc[-1]
    forming, closed = kl[-1], kl[-2]   # آخرین کندل Binance در حال تشکیل است، یکی قبلی بسته

    def same(k):
        return (abs(float(k[1]) - last["open"]) < 1e-6 and abs(float(k[2]) - last["high"]) < 1e-6
                and abs(float(k[3]) - last["low"]) < 1e-6)

    if same(forming) and not same(closed):
        verdict = "OPEN (کندل در حال تشکیل)"
    elif same(closed) and not same(forming):
        verdict = "CLOSED (کندل بستهٔ دقیقهٔ قبل)"
    else:
        verdict = "UNKNOWN (تطبیق نشد؛ خروجی را بررسی کنید)"
    b_open = datetime.fromtimestamp(forming[0] / 1000, timezone.utc)
    print("-" * 70)
    print("now UTC           :", now.strftime("%H:%M:%S"))
    print("TV last index     :", df.index[-1], "| close", last["close"], "| vol", last["volume"])
    print("TV prev index     :", df.index[-2])
    print("Binance forming   : open_time(UTC)", b_open.strftime("%H:%M"), "| close", forming[4], "| vol", forming[5])
    print("Binance closed    : open_time(UTC)",
          datetime.fromtimestamp(closed[0] / 1000, timezone.utc).strftime("%H:%M"), "| close", closed[4])
    print("VERDICT           :", verdict)
    results.append(verdict.split()[0])
    time.sleep(2)

print("=" * 70)
print("نتیجه:", {v: results.count(v) for v in set(results)})
print("اگر همه OPEN بودند، در کد همیشه ردیف آخر را حذف کنید:  df = df.iloc[:-1]")
print("اگر زمان TV با UTC تفاوت ثابتی داشت، همان اختلاف منطقهٔ زمانی است (TV index معمولاً زمان محلی سیستم شماست).")
