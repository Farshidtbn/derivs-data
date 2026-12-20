#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
collector.py  --  یک فایل یکپارچه برای جمع‌آوری دادهٔ مشتقات و آنچین کریپتو (خروجی JSONL؛ بدون CSV)

حالت‌ها (python collector.py <mode>):
  coinalyze          OI / Funding / Predicted funding / Liquidation / Long-Short / OHLCV  (کلید رایگان Coinalyze)
  coinalyze-markets  چاپ نمادهای Coinalyze:  python collector.py coinalyze-markets BTCUSDT
  vision             بک‌فیل metrics پنج‌دقیقه‌ای (OI، Long/Short، taker) + fundingRate از data.binance.vision
  binance            دادهٔ اخیر (~۳۰ روز) از fapi.binance.com + fundingRate کامل  (ممکن است از IP آمریکا بلاک باشد)
  liq                لیکویدیشن زندهٔ Binance با وب‌سوکت (روی VPS/کامپیوتر خودتان)
  coinmetrics        متریک‌های آنچین روزانه، Coin Metrics Community (بدون کلید)
  bgeometrics        متریک‌های آنچین بیت‌کوین، BGeometrics (بدون کلید؛ ۸ درخواست در ساعت، ۱۵ در روز)
  ccdata             کندل اسپات CoinDesk Data / CryptoCompare (کلید رایگان)
  coinglass          Coinglass API رسمی و پولی (کلید لازم)
  kote               آنچین بیت‌کوین از Kote Charts (کلید رایگان؛ جریان صرافی/نهنگ، روزانه و ۵ دقیقه‌ای ۳۰ روز اخیر)
  okx                OKX رایگان: Long/Short، OI+حجم، Taker (۵m/۱H/۱D) برای همهٔ ارزها + فاندینگ + لیکویدیشن اخیر
  webhtml <URL,...>  HTML صفحه (بدون مرورگر): JSON داخلی صفحه + جدول‌ها، به‌صورت روزانه
  webocr <URL,...>   اسکرین‌شات + OCR صفحه (کم‌دقت؛ آخرین راه)
  mempool            دادهٔ هر بلوک بیت‌کوین (کارمزد، اندازه، تراکنش، استخر) از mempool.space + عکس لحظه‌ای mempool
  defillama          Stablecoin و TVL زنجیره‌ها از DefiLlama (رایگان، بدون کلید)
  fred               ماکرو/M2 از FRED (کلید رایگان) — جایگزین رایگان M2 پولی BGeometrics
  cryptoquant        دادهٔ بازار روزانه (فاندینگ/OI/لیکویدیشن/Taker) از CryptoQuant پلن Basic رایگان (۳۰ روز تاریخچه)
  dune               خواندن نتیجهٔ Query های Dune (دستی؛ DUNE_API_KEY و DUNE_QUERY_IDS)
  bigquery           آمار ساعتی بلوک‌های بیت‌کوین از BigQuery (GCP_SA_JSON)
  webchart <URL,...> اسکن کامل صفحهٔ وب: چارت‌ها + جدول‌ها (عکس لحظه‌ای) + JSON شبکه + فایل diag (Playwright)
  tvdemo <SYM> <EXCH> <TF>   نمونهٔ دریافت کندل بستهٔ TradingView با تلاش مجدد خودکار (تابع tv_closed_candles برای ربات)
  retry              فقط منبع‌های دارای حفرهٔ باز (data/_gaps.json) را دوباره امتحان می‌کند
  report             گزارش سلامت دادهٔ ذخیره‌شده (تعداد ردیف، آخرین زمان، حفره‌ها)
  probe              آزمون اینکه از سرور GitHub کدام سایت/صرافی در دسترس است (برای اجرای زمان‌بندی‌شده)
  probe-report       خلاصهٔ نتیجهٔ probe به تفکیک ساعت UTC
  webprobe <URL>     بررسی چارت‌های یک صفحهٔ وب با مرورگر بدون‌سر (Playwright)
  fast               (هر ۱۲ ساعت) coinalyze 1min/5min + binance + okx + bybit + report
  daily              (روزانه) coinalyze 15min..2hour (همهٔ ارزها) + vision + coinmetrics + kote + fred + cryptoquant + defillama + mempool + ... + report
  slow               (هفتگی) coinalyze 4hour..daily برای همهٔ ارزها
  vision-bulk        نمادهای Binance Vision خارج از VISION_GIT_SYMBOLS → فایل ماهانهٔ فشرده در GitHub Release
  watchdog           پایش انقضای دادهٔ منبع‌ها و دریافت فوری دیتاست‌های نزدیک به انقضا + data/_alerts.txt
  coinalyze-exchanges  فهرست صرافی‌ها و کدشان در Coinalyze
  all                همه + bgeometrics (بگومتریکس به‌خاطر سقف ۸ درخواست/ساعت حدود ۴۷ دقیقه طول می‌کشد)
  bybit              OI، نسبت Long/Short و فاندینگ Bybit (با پروکسی خودکار)
  snowflake          اجرای SQL های snowflake_queries.json (مثلاً Dune Datashare)

خروجی: data/<منبع>/<دیتاست>/<نماد>/<تایم‌فریم>/<YYYY-MM>.jsonl   (فقط خط‌های جدید اضافه می‌شود)
وضعیت بک‌فیل و چرخش: data/_state.json

متغیرهای محیطی (اختیاری مگر کلیدها):
  COINALYZE_API_KEY, COINALYZE_SYMBOLS ("BTCUSDT_PERP.A,..." یا "auto"), COINALYZE_MAX_SYMBOLS=50 (برای همه 1000)، COINALYZE_FAST_MAX=60,
  COINALYZE_AUTO_SUFFIXES=".A", COINALYZE_INTERVALS, COINALYZE_ENDPOINTS, COINALYZE_USD=true, COINALYZE_MAX_MINUTES=270
  BINANCE_SYMBOLS="BTCUSDT,ETHUSDT" (یا auto با BINANCE_MAX_SYMBOLS=30)، BINANCE_FAPI_SYMBOLS، BINANCE_PERIODS، BINANCE_DATASETS
  BINANCE_FAPI_MAX، BINANCE_WORKERS=8، BINANCE_MAX_MINUTES=90، VISION_GIT_SYMBOLS=30، VISION_MAX_MINUTES=240
  WATCHDOG_URGENCY=0.35، WATCHDOG_DANGER=0.8، WATCHDOG_MAX_MINUTES=40
  BYBIT_SYMBOLS="BTCUSDT,ETHUSDT"
  VISION_START=2020-01-01, VISION_MAX_DAYS=800, VISION_LIQ=false
  CM_ASSETS="btc,eth", CM_METRICS (خالی = همهٔ متریک‌های روزانهٔ Community)
  KOTE_API_KEY, KOTE_GRANULARITIES="day,5m", KOTE_CHARTS (خالی = همهٔ چارت‌ها)
  BG_ENDPOINTS (خالی = فهرست پیش‌فرض), BG_MAX_REQ=7
  CCDATA_API_KEY, CC_MARKET=binance, CC_INSTRUMENTS="BTC-USDT,ETH-USDT", CC_UNITS="days,hours,minutes"
  COINGLASS_API_KEY, COINGLASS_SYMBOLS="BTC,ETH", COINGLASS_INTERVALS="4h,6h,8h,12h,1d", COINGLASS_EXCHANGES="Binance,OKX,Bybit"
  LIQ_DURATION (ثانیه؛ 0 = بی‌نهایت), LIQ_SYMBOLS
  پروکسی (فقط برای fapi/fstream Binance؛ اول مستقیم، اگر ۴۵۱/۴۰۳ شد خودکار از فهرست‌های عمومی پروکسی می‌آزماید):
    PROXY_URL / PROXY_LIST / PROXY_LIST_URL (اختیاری؛ فهرست خودتان)، PROXY_FALLBACK=0 (خاموش)، PROXY_ALWAYS=1
  OKX_COINS="auto" (یا BTC,ETH,...)، OKX_MAX_COINS=30، OKX_PERIODS="5m,1H,1D"   WEB_URLS="url1,url2" (برای webhtml روزانه)
  MEMPOOL_START_HEIGHT=630000 (≈ می ۲۰۲۰)، MEMPOOL_MAX_CALLS=1500   DL_CHAINS="Ethereum,Solana,Tron,BSC,Arbitrum,Base"   REPORT_STALE_HOURS=60   DATA_DIR=data

نیازمندی‌ها: pip install requests websockets
"""
import os, sys, io, csv, json, time, zipfile, asyncio, random, threading, gzip, subprocess, shutil, re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta, date

import requests

DATA_DIR = os.environ.get("DATA_DIR", "data")
STATE_PATH = os.path.join(DATA_DIR, "_state.json")
UA = {"User-Agent": "derivs-collector/1.0"}
UTC = timezone.utc


LOG_BUF = []


def log(*a):
    line = " ".join(str(x) for x in (datetime.now(UTC).strftime("%H:%M:%S"),) + a)
    print(line, flush=True)
    LOG_BUF.append(line)
    if len(LOG_BUF) > 3000:
        del LOG_BUF[:1000]


def env_list(name, default=""):
    v = os.environ.get(name, default)
    return [x.strip() for x in v.split(",") if x.strip()]


# ----------------------------------------------------------------- ذخیره‌سازی
def load_state():
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(st):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, indent=1, sort_keys=True)
    os.replace(tmp, STATE_PATH)



GAPS_PATH = os.path.join(DATA_DIR, "_gaps.json")


def gap_load():
    try:
        with open(GAPS_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _gap_save(g):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = GAPS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(g, f, indent=1, sort_keys=True, ensure_ascii=False)
    os.replace(tmp, GAPS_PATH)


_GAP_LOCK = threading.Lock()


def gap_add(source, key, detail=""):
    """ثبت «حفره»: دریافت این دیتاست در این اجرا شکست خورد؛ اجرای retry دوباره تلاش می‌کند."""
    with _GAP_LOCK:
        _gap_add(source, key, detail)


def _gap_add(source, key, detail=""):
    g = gap_load()
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
    e = g.get(key) or {"source": source, "first_seen": now, "attempts": 0}
    e.update(source=source, last_seen=now, attempts=e.get("attempts", 0) + 1, detail=str(detail)[:200])
    g[key] = e
    _gap_save(g)


def gap_ok(key):
    with _GAP_LOCK:
        g = gap_load()
        if key in g:
            del g[key]
            _gap_save(g)


# ------------------------------------------------ ذخیرهٔ فشرده (Bulk → GitHub Release)
# ارزهای پرحجم (هر نماد جز BULK_GIT_COINS) در git ذخیره نمی‌شوند؛ ردیف‌ها خط‌به‌خط در فایل gz زیر bulk/<منبع>/<روز>/ نوشته می‌شوند
# و workflow آن‌ها را به GitHub Release با برچسب <منبع>-<YYYY-MM-DD> می‌فرستد (هر اجرا یک فایل جدا، هیچ فایلی بازنویسی نمی‌شود).
# «آخرین زمان» هر دیتاست در data/_lt/<منبع>.json نگه داشته می‌شود تا اجرای بعدی از همان‌جا ادامه دهد.
BULK_ON = os.environ.get("BULK", "1") != "0"
BULK_DIR = os.environ.get("BULK_DIR", "bulk")
BULK_SOURCES = ("coinalyze", "coinalyze_alt", "binance_fapi", "binance_ws", "okx", "bybit", "gate", "defillama", "okx_poll", "deribit", "deribit_trades")
BULK_GIT_COINS = set(c.upper() for c in env_list("BULK_GIT_COINS", "BTC,ETH"))
LT_DIR = os.path.join(DATA_DIR, "_lt")
_LT = {}
_BULK_LOCK = threading.RLock()
_CKPT_N = [0]
_CKPT_LOCK = threading.Lock()
_LT_DIRTY = [0]
_RUN_TAG = "%s-%s" % (os.environ.get("GITHUB_RUN_ID") or datetime.now(UTC).strftime("%Y%m%dT%H%M%S"),
                      (os.environ.get("MODE") or "local").replace("/", "_"))


def _coin_of(sym):
    s = str(sym).upper().split("_")[0].split("-")[0]
    for suf in ("USDT", "USDC", "USD"):
        if s.endswith(suf) and len(s) > len(suf):
            return s[:-len(suf)]
    return s


def _bulk_parts(base):
    """اگر این دیتاست باید به Bulk برود: (منبع، مسیر نسبی)؛ وگرنه None."""
    if not BULK_ON:
        return None
    rel = os.path.relpath(base, DATA_DIR)
    if rel.startswith(".."):
        return None
    parts = rel.replace(os.sep, "/").split("/")
    if len(parts) != 4 or not (parts[0] in BULK_SOURCES or parts[0].startswith("spot_")):
        return None
    if _coin_of(parts[2]) in BULK_GIT_COINS and not parts[0].startswith("spot_"):
        return None
    return parts[0], "/".join(parts)


def _lt_key(src, rel):
    return "%s.%s" % (src, rel.split("/")[3])


SPOT_STATE_FILE = os.path.join(os.environ.get("BULK_STATE_DIR", "bulk_state"), "spot_lt.json.gz")
_SPOT_LT = {}
_SPOT_LOADED = [False]


def _spot_state_load():
    """وضعیت «آخرین زمان» دادهٔ Spot (حجیم) بیرون از git و در Release با برچسب state نگه‌داری می‌شود."""
    if _SPOT_LOADED[0]:
        return
    _SPOT_LOADED[0] = True
    blob = None
    if os.path.exists(SPOT_STATE_FILE):
        blob = open(SPOT_STATE_FILE, "rb").read()
    else:
        repo = os.environ.get("GITHUB_REPOSITORY", "Farshidtbn/derivs-data")
        try:
            r = requests.get("https://github.com/%s/releases/download/state/spot_lt.json.gz" % repo, timeout=120, headers=UA)
            if r.status_code == 200:
                blob = r.content
        except Exception as e:
            log("spot state download failed:", str(e)[:100])
    if blob:
        try:
            _SPOT_LT.update(json.loads(gzip.decompress(blob).decode("utf-8")))
            log("spot state loaded:", len(_SPOT_LT), "keys")
        except Exception as e:
            log("spot state corrupt:", str(e)[:100])


def _lt_map(src):
    with _BULK_LOCK:
        if src.startswith("spot_"):
            _spot_state_load()
            return _SPOT_LT.setdefault(src, {})
        if src not in _LT:
            try:
                with open(os.path.join(LT_DIR, src + ".json"), encoding="utf-8") as f:
                    _LT[src] = json.load(f)
            except Exception:
                _LT[src] = {}
        return _LT[src]


def lt_all(include_spot=False):
    """همهٔ رجیستری‌های lt، به‌تفکیک منبع (برای report/watchdog). فایل‌ها به‌ازای (منبع، تایم‌فریم) جدا هستند تا اجراهای هم‌زمان روی هم ننویسند."""
    out = {}
    keys = set(_LT)
    if os.path.isdir(LT_DIR):
        keys |= set(fn[:-5] for fn in os.listdir(LT_DIR) if fn.endswith(".json"))
    for k in sorted(keys):
        out.setdefault(k.split(".")[0], {}).update(_lt_map(k))
    if include_spot:
        _spot_state_load()
        for k in sorted(_SPOT_LT):
            out.setdefault(k.split(".")[0], {}).update(_SPOT_LT[k])
    return out


def lt_save():
    with _BULK_LOCK:
        if _LT:
            os.makedirs(LT_DIR, exist_ok=True)
            for src, m in _LT.items():
                tmp = os.path.join(LT_DIR, src + ".json.tmp")
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(m, f, separators=(",", ":"), sort_keys=True)
                os.replace(tmp, os.path.join(LT_DIR, src + ".json"))
        if _SPOT_LT and _SPOT_LOADED[0]:
            os.makedirs(os.path.dirname(SPOT_STATE_FILE), exist_ok=True)
            tmp = SPOT_STATE_FILE + ".tmp"
            with open(tmp, "wb") as f:
                f.write(gzip.compress(json.dumps(_SPOT_LT, separators=(",", ":")).encode("utf-8"), 6))
            os.replace(tmp, SPOT_STATE_FILE)
        _LT_DIRTY[0] = 0


def _sh(args, timeout=300):
    try:
        r = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout + r.stderr)[-300:]
    except Exception as e:
        return 99, repr(e)[:200]


def checkpoint():
    """
    میان‌راه (هر CHECKPOINT_MINUTES): Bulk تا این لحظه را به Release می‌فرستد، وضعیت Spot را آپلود و داده/_lt را commit می‌کند.
    اگر لینکِ ۵ ساعته کشته یا لغو شود، فقط آخرین بازه از دست می‌رود، نه کل لینک. فقط وقتی CHECKPOINT=1 و GH_TOKEN هست کار می‌کند.
    """
    if os.environ.get("CHECKPOINT", "0") != "1" or not os.environ.get("GH_TOKEN"):
        return False
    with _CKPT_LOCK:
        moved = None
        with _BULK_LOCK:
            lt_save()
            if os.path.isdir(BULK_DIR) and any(fs for _r, _d, fs in os.walk(BULK_DIR)):
                moved = "bulk_ckpt_%s_%d" % (_RUN_TAG.replace("-", "_"), _CKPT_N[0])
                os.rename(BULK_DIR, moved)
                _CKPT_N[0] += 1
        ok = True
        if moved:
            for kind in sorted(os.listdir(moved)):
                for mdir in sorted(os.listdir(os.path.join(moved, kind))):
                    tag = "%s-%s" % (kind, mdir)
                    files = [os.path.join(moved, kind, mdir, f) for f in os.listdir(os.path.join(moved, kind, mdir))]
                    if _sh(["gh", "release", "view", tag])[0] != 0:
                        if _sh(["gh", "release", "create", tag, "--title", tag, "--notes", "auto-generated archive"])[0] != 0 and _sh(["gh", "release", "view", tag])[0] != 0:
                            ok = False
                            continue
                    up = False
                    for i in range(4):
                        if _sh(["gh", "release", "upload", tag] + files + ["--clobber"], 600)[0] == 0:
                            up = True
                            break
                        time.sleep(15 * (i + 1))
                    ok = ok and up
            if ok:
                shutil.rmtree(moved, ignore_errors=True)
            else:   # شکست: فایل‌ها را به bulk/ برمی‌گردانیم تا گام نهایی workflow یا checkpoint بعدی دوباره بفرستد (نام‌ها یکتا هستند)
                with _BULK_LOCK:
                    for root, _d, fs in os.walk(moved):
                        for f in fs:
                            rel = os.path.relpath(root, moved)
                            dst = os.path.join(BULK_DIR, rel)
                            os.makedirs(dst, exist_ok=True)
                            os.replace(os.path.join(root, f), os.path.join(dst, f))
                shutil.rmtree(moved, ignore_errors=True)
        if ok and os.path.exists(SPOT_STATE_FILE):
            if _sh(["gh", "release", "view", "state"])[0] != 0:
                _sh(["gh", "release", "create", "state", "--title", "state", "--notes", "internal state for spot collector"])
            if _sh(["gh", "release", "upload", "state", SPOT_STATE_FILE, "--clobber"], 600)[0] != 0:
                ok = False
        _sh(["git", "config", "user.name", "data-bot"])
        _sh(["git", "config", "user.email", "data-bot@users.noreply.github.com"])
        _sh(["git", "add", "data"])
        if not ok:
            _sh(["git", "reset", "-q", "data/_lt"])   # «آخرین زمان» جلو نرود تا آپلود ناقص دوباره گرفته شود
        if _sh(["git", "diff", "--cached", "--quiet"])[0] != 0:
            _sh(["git", "commit", "-m", "data checkpoint %s" % datetime.now(UTC).strftime("%F_%H%M")])
            for _i in range(5):
                if _sh(["git", "pull", "--rebase", "-X", "theirs"], 300)[0] == 0 and _sh(["git", "push"], 300)[0] == 0:
                    break
                _sh(["git", "rebase", "--abort"])
                time.sleep(random.randint(5, 25))
        log("checkpoint:", "ok" if ok else "ناقص (بعداً دوباره)")
        return ok


def checkpoint_loop():
    period = 60 * float(os.environ.get("CHECKPOINT_MINUTES", "45"))
    while True:
        time.sleep(period)
        try:
            checkpoint()
        except Exception as e:
            log("checkpoint error:", repr(e)[:150])


def month_key(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m")


def last_ts(base):
    """آخرین زمان (ms) ذخیره‌شده برای دیتاست (فایل‌های git و/یا رجیستری Bulk)؛ 0 اگر چیزی نیست."""
    best = 0
    bp = _bulk_parts(base)
    if bp:
        e = _lt_map(_lt_key(*bp)).get(bp[1])
        if e:
            best = int(e[0])
    if not os.path.isdir(base):
        return best
    files = sorted(fn for fn in os.listdir(base) if fn.endswith(".jsonl"))
    for fn in reversed(files):
        last = None
        with open(os.path.join(base, fn), "rb") as f:
            for line in f:
                if line.strip():
                    last = line
        if last:
            try:
                return max(best, int(json.loads(last)["t"]))
            except Exception:
                continue
    return best


def merge_rows(base, rows):
    """ردیف‌هایی را که t آن‌ها در فایل‌ها نیست «در جای درست» اضافه می‌کند (حتی قدیمی‌تر از آخرین زمان). برای ترمیم حفره‌های تاریخچه. تعداد ردیف جدید را برمی‌گرداند."""
    if not rows:
        return 0
    if _bulk_parts(base):
        return append_rows(base, rows)
    by = {}
    for r in rows:
        by.setdefault(month_key(r["t"]), {})[r["t"]] = r
    added = 0
    os.makedirs(base, exist_ok=True)
    for mk, new in by.items():
        fp = os.path.join(base, mk + ".jsonl")
        cur = {}
        if os.path.exists(fp):
            with open(fp, encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        try:
                            d = json.loads(line)
                            cur[int(d["t"])] = d
                        except Exception:
                            pass
        miss = {t: r for t, r in new.items() if t not in cur}
        if not miss:
            continue
        cur.update(miss)
        tmp = fp + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for t in sorted(cur):
                f.write(json.dumps(cur[t], separators=(",", ":")) + "\n")
        os.replace(tmp, fp)
        added += len(miss)
    return added


def _bulk_write_multi(src, pairs):
    """pairs = [(rel, rows)]: همهٔ ردیف‌ها به‌ازای هر روز در «یک» عضو gzip نوشته می‌شود (فشرده‌سازی بهتر برای فلاش‌های پرتکرار)."""
    by_day = {}
    cutoff = (time.time() - 7 * 86400) * 1000   # ردیف‌های قدیمی (بک‌فیل) ماهانه، ردیف‌های ۷ روز اخیر روزانه: تعداد Releaseها کم می‌ماند
    for rel, rows in pairs:
        for r in rows:
            dt = datetime.fromtimestamp(r["t"] / 1000, UTC)
            by_day.setdefault(dt.strftime("%Y-%m-%d") if r["t"] >= cutoff else dt.strftime("%Y-%m"), []).append((rel, r))
    with _BULK_LOCK:
        for day, items in by_day.items():
            d = os.path.join(BULK_DIR, src, day)
            os.makedirs(d, exist_ok=True)
            blob = "".join(json.dumps(dict(r, _p=rel), separators=(",", ":")) + "\n" for rel, r in items).encode("utf-8")
            with gzip.open(os.path.join(d, "%s-c%d.jsonl.gz" % (_RUN_TAG, _CKPT_N[0])), "ab") as f:  # هر append یک «عضو gzip» کامل است؛ قطع شدن وسط کار فایل را خراب نمی‌کند
                f.write(blob)
        for rel, rows in pairs:
            if not rows:
                continue
            m = _lt_map(_lt_key(src, rel))
            e = m.get(rel)
            ts = [r["t"] for r in rows]
            if e:
                e[0], e[1], e[2] = max(e[0], max(ts)), min(e[1], min(ts)), e[2] + len(rows)
            else:
                m[rel] = [max(ts), min(ts), len(rows)]
        _LT_DIRTY[0] += 1
        if _LT_DIRTY[0] >= 400:
            lt_save()


def _bulk_write(src, rel, rows):
    _bulk_write_multi(src, [(rel, rows)])


def append_rows(base, rows, dedupe=True):
    """ردیف‌ها (هرکدام با کلید t به میلی‌ثانیه) را به فایل ماهانه (یا برای ارزهای پرحجم به Bulk) اضافه می‌کند."""
    if not rows:
        return 0
    rows = sorted(rows, key=lambda r: r["t"])
    if dedupe:
        lt = last_ts(base)
        seen, out = set(), []
        for r in rows:
            if r["t"] <= lt or r["t"] in seen:
                continue
            seen.add(r["t"])
            out.append(r)
        rows = out
    if not rows:
        return 0
    bp = _bulk_parts(base)
    if bp:
        _bulk_write(bp[0], bp[1], rows)
        return len(rows)
    os.makedirs(base, exist_ok=True)
    by = {}
    for r in rows:
        by.setdefault(month_key(r["t"]), []).append(r)
    for mk, rs in by.items():
        with open(os.path.join(base, mk + ".jsonl"), "a", encoding="utf-8") as f:
            for r in rs:
                f.write(json.dumps(r, separators=(",", ":")) + "\n")
    return len(rows)


# ----------------------------------------------------------------------- HTTP
class Blocked(Exception):
    pass


PROXY = os.environ.get("PROXY_URL", "").strip()
PROXY_HOSTS = env_list("PROXY_HOSTS", "fapi.binance.com,fstream.binance.com,api.bybit.com")
PROXY_FALLBACK = os.environ.get("PROXY_FALLBACK", "1") != "0"   # اگر Binance مستقیم بلاک بود، پروکسی را امتحان کن
PROXY_ALWAYS = os.environ.get("PROXY_ALWAYS", "0") == "1"       # از همان اول فقط با پروکسی
DEFAULT_PROXY_LISTS = [
    "https://cdn.jsdelivr.net/gh/proxyscrape/free-proxy-list@main/proxies/protocols/http/data.txt",
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
    "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt",
    "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/http.txt",
]
_POOL = None      # None = هنوز ساخته نشده
_POOL_LOCK = threading.Lock()
_USE_PROXY = False  # بعد از اولین ۴۵۱/۴۰۳ روشن می‌شود


PROXY_STORE = os.path.join(DATA_DIR, "_proxies.json")


def _load_saved_proxies():
    try:
        with open(PROXY_STORE, encoding="utf-8") as f:
            return list(json.load(f).get("working", []))
    except Exception:
        return []


def _save_proxy_pool():
    """پروکسی‌های سالم را برای اجرای بعد نگه می‌دارد (تا هر بار از صفر آزمایش نشوند)."""
    if _POOL:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(PROXY_STORE, "w", encoding="utf-8") as f:
                json.dump({"utc": datetime.now(UTC).strftime("%Y-%m-%d %H:%M"), "working": _POOL[:100]}, f, indent=1)
        except Exception:
            pass


def _build_pool():
    """پروکسی‌های خودتان (PROXY_URL / PROXY_LIST / PROXY_LIST_URL) را می‌آزماید و فقط سالم‌ها را نگه می‌دارد."""
    cands = [PROXY] if PROXY else []
    cands += _load_saved_proxies()
    cands += env_list("PROXY_LIST", "")
    urls = env_list("PROXY_LIST_URL", "")
    if not urls and os.environ.get("PROXY_DEFAULT", "1") != "0":
        urls = list(DEFAULT_PROXY_LISTS)
    for purl in urls:
        try:
            for ln in requests.get(purl, timeout=30, headers=UA).text.splitlines():
                ln = ln.strip()
                if ln and not ln.startswith("#"):
                    cands.append(ln)
        except Exception as e:
            log("proxy list error:", purl, e)
    cands = [c if "://" in c else "http://" + c for c in cands]
    seen, uniq = set(), []
    for c in cands:
        if c not in seen:
            seen.add(c)
            uniq.append(c)
    first, rest = uniq[:1], uniq[1:]
    random.shuffle(rest)
    uniq = (first + rest)[:int(os.environ.get("PROXY_TEST_MAX", "700"))]

    def test(p):
        try:
            r = requests.get("https://fapi.binance.com/fapi/v1/time", headers=UA, timeout=7,
                             proxies={"http": p, "https": p})
            # بررسی سلامت: پاسخ باید JSON درست باشد و زمان سرور با ساعت ما نزدیک باشد (ضد دست‌کاری ساده)
            if r.status_code == 200 and abs(int(r.json()["serverTime"]) / 1000 - time.time()) < 90:
                return p
        except Exception:
            pass
        return None

    with ThreadPoolExecutor(50) as ex:
        ok = [p for p in ex.map(test, uniq) if p]
    log("proxy pool: %d/%d usable" % (len(ok), len(uniq)))
    return ok[:int(os.environ.get("PROXY_KEEP", "40"))]


_PROXY_STAT = {}      # proxy -> [موفق، ناموفق، میانگین تأخیر ثانیه]
_POOL_BUILT_AT = [0.0]


def _proxy_score(p):
    ok, bad, lat = _PROXY_STAT.get(p, [0, 0, 3.0])
    return (ok + 1.0) / (ok + bad + 2.0) / (0.5 + lat)


def _proxy_note(p, ok, lat=None):
    if not p:
        return
    st = _PROXY_STAT.setdefault(p, [0, 0, 3.0])
    if ok:
        st[0] += 1
        if lat is not None:
            st[2] = 0.7 * st[2] + 0.3 * lat
    else:
        st[1] += 1


def _proxy_for(url):
    global _POOL
    if not any(h in url for h in PROXY_HOSTS):
        return None
    if not (_USE_PROXY or PROXY_ALWAYS):
        return None
    with _POOL_LOCK:
        # استخر ساخته نشده یا خالی/کم شده: دوباره می‌سازد (حداکثر هر PROXY_REFILL_MIN دقیقه)
        low = int(os.environ.get("PROXY_MIN", "8"))
        gap = 60 * float(os.environ.get("PROXY_REFILL_MIN", "10"))
        if _POOL is None or (len(_POOL) < low and time.time() - _POOL_BUILT_AT[0] > gap):
            old = list(_POOL or [])
            fresh = _build_pool()
            _POOL = list(dict.fromkeys(old + fresh))
            _POOL_BUILT_AT[0] = time.time()
    try:
        picks = random.sample(_POOL, min(4, len(_POOL)))   # از چند نامزد، بهترین (سالم‌ترین و سریع‌ترین) انتخاب می‌شود
        return max(picks, key=_proxy_score) if picks else None
    except ValueError:
        return None


def _drop_proxy(px):
    if px:
        _proxy_note(px, False)
        st = _PROXY_STAT.get(px, [0, 0, 3.0])
        if _POOL and px in _POOL and st[1] >= 2 and st[1] > st[0]:   # فقط وقتی واقعاً بد بود حذف می‌شود
            _POOL.remove(px)


def http_get(url, params=None, headers=None, tries=None, timeout=40):
    global _USE_PROXY
    tries = tries or int(os.environ.get("HTTP_TRIES", "10"))
    if any(h_ in url for h_ in PROXY_HOSTS) and (PROXY_ALWAYS or PROXY_FALLBACK):
        tries = max(tries, int(os.environ.get("PROXY_TRIES", "30")))   # هر تلاش با پروکسی دیگری؛ پروکسی مرده خیلی سریع کنار می‌رود
    h = dict(UA)
    h.update(headers or {})
    r = None
    for i in range(tries):
        px = _proxy_for(url)
        _t0 = time.time()
        try:
            r = requests.get(url, params=params, headers=h, timeout=timeout,
                             proxies={"http": px, "https": px} if px else None)
        except requests.RequestException as e:
            log("network error:", str(e)[:100])
            _drop_proxy(px)
            time.sleep(0.3 if px else min(5 * 2 ** i, 60))
            continue
        if r.status_code in (451, 403) and ("binance.com" in url or "bybit.com" in url):
            if px:
                _drop_proxy(px)
                continue
            if PROXY_FALLBACK and not _USE_PROXY:
                _USE_PROXY = True
                log("Binance مستقیم بلاک است (HTTP %s)؛ تلاش با پروکسی..." % r.status_code)
                continue
            raise Blocked("HTTP %s from %s (احتمالاً IP آمریکا/محدودیت منطقه‌ای)" % (r.status_code, url))
        if r.status_code in (418, 429):
            try:
                wait = int(float(r.headers.get("Retry-After", "60")))
            except ValueError:
                wait = 60
            log("rate limited, sleeping", wait, "s")
            time.sleep(min(max(wait, 5), 300))
            continue
        if r.status_code >= 500:
            if px:
                _drop_proxy(px)
            time.sleep(0.5 if px else min(5 * 2 ** i, 60))
            continue
        _proxy_note(px, True, time.time() - _t0)
        return r
    return r


class Resp:  # جایگزین وقتی همهٔ تلاش‌ها شکست خورد
    status_code = 599
    text = "no response"
    content = b""

    def json(self):
        return []


def safe_get(*a, **k):
    r = http_get(*a, **k)
    return r if r is not None else Resp()


# ------------------------------------------------------------------ Coinalyze
AUTO_PRIORITY = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "TRX", "DOT", "LTC", "BCH",
                 "SUI", "TON", "NEAR", "APT", "ARB", "OP", "SHIB", "1000SHIB", "1000PEPE", "PEPE", "UNI", "ATOM",
                 "FIL", "ETC", "INJ", "AAVE", "HBAR", "ICP", "TIA", "SEI", "WLD", "RUNE", "FET", "ENA", "WIF", "1000BONK"]
CZ_BASE = "https://api.coinalyze.net/v1"
CZ_INTERVALS = {"1min": 60, "5min": 300, "15min": 900, "30min": 1800, "1hour": 3600,
                "2hour": 7200, "4hour": 14400, "6hour": 21600, "12hour": 43200, "daily": 86400}
CZ_ENDPOINTS = ["open-interest-history", "funding-rate-history", "predicted-funding-rate-history",
                "liquidation-history", "long-short-ratio-history", "ohlcv-history"]


def cz_markets(key):
    r = safe_get(CZ_BASE + "/future-markets", headers={"api_key": key})
    if r.status_code != 200:
        log("future-markets failed", r.status_code, r.text[:200])
        return []
    return r.json()


def coinalyze_exchanges(_argv=None):
    """فهرست صرافی‌ها و کد هرکدام در Coinalyze (برای COINALYZE_AUTO_SUFFIXES مثل ".A,.6")."""
    key = os.environ.get("COINALYZE_API_KEY")
    if not key:
        log("COINALYZE_API_KEY تنظیم نشده")
        return
    r = safe_get(CZ_BASE + "/exchanges", headers={"api_key": key})
    if r.status_code != 200:
        log("FAIL exchanges", r.status_code, r.text[:160])
        return
    for e in r.json():
        print(e.get("code"), "=", e.get("name"))


def coinalyze_markets(argv):
    key = os.environ.get("COINALYZE_API_KEY")
    if not key:
        log("COINALYZE_API_KEY تنظیم نشده")
        return
    flt = (argv[0].upper() if argv else "")
    for m in cz_markets(key):
        s = m.get("symbol", "")
        if flt in s.upper() or flt in str(m.get("symbol_on_exchange", "")).upper():
            print(s, "|", m.get("exchange"), "|", m.get("symbol_on_exchange"), "|", m.get("base_asset"), m.get("quote_asset"))


CZ_GROUPS = {"fast": ["1min", "5min"],
             "mid": ["15min", "30min", "1hour", "2hour"],
             "slow": ["4hour", "6hour", "12hour", "daily"]}


def _size_guard(name):
    """اگر حجم پوشهٔ data (روی runner) از DATA_LIMIT_MB بیشتر شد، مرحله‌های سنگین را رد می‌کند تا دیسک runner پر نشود."""
    try:
        cur = float(os.environ.get("DATA_SIZE_MB", "0") or 0)
        lim = float(os.environ.get("DATA_LIMIT_MB", "8000") or 8000)
    except ValueError:
        return False
    if cur > lim:
        log("SIZE GUARD: حجم data=%.0fMB از سقف %.0fMB بیشتر است؛ %s رد شد (ذخیرهٔ فشرده/Release لازم است)" % (cur, lim, name))
        return True
    return False


def _cz_symbols(key, mx, group=None):
    symbols = env_list("COINALYZE_SYMBOLS", "BTCUSDT_PERP.A,ETHUSDT_PERP.A")
    if symbols != ["auto"]:
        return symbols[:mx] if mx else symbols
    suff_cfg = env_list("COINALYZE_%s_SUFFIXES" % (group or "all").upper(), "") or env_list("COINALYZE_AUTO_SUFFIXES", ".A")
    allx = suff_cfg == ["all"]
    suff = tuple(suff_cfg)
    mk = [m for m in cz_markets(key) if m.get("is_perpetual") and str(m.get("symbol", ""))]
    if allx:   # همهٔ صرافی‌های Coinalyze (هم USDT/USDC‌مارجین هم کوین‌مارجین)
        cand = sorted(m["symbol"] for m in mk)
    else:
        cand = sorted(m["symbol"] for m in mk if m.get("margined") == "STABLE" and str(m["symbol"]).endswith(suff))
    prio = env_list("COINALYZE_PRIORITY", ",".join(AUTO_PRIORITY))
    first = []
    for base in prio:  # اول ارزهای مهم Binance، بعد بقیهٔ Binance، بعد بقیهٔ صرافی‌ها
        for s_ in cand:
            if s_.endswith(".A") and s_.startswith(base + "USDT_PERP.") and s_ not in first:
                first.append(s_)
    rest_a = [s_ for s_ in cand if s_.endswith(".A") and s_ not in first]
    others = [s_ for s_ in cand if not s_.endswith(".A")]
    return (first + rest_a + others)[:mx] if mx else (first + rest_a + others)


_CZ_BATCH = [None]


def _cz_batch_size(key):
    """COINALYZE_BATCH=auto|عدد. در حالت auto یک بار آزمایش می‌کند که API چند نماد در یک درخواست می‌دهد یا نه (حداکثر ۲۰)."""
    if _CZ_BATCH[0] is not None:
        return _CZ_BATCH[0]
    cfg = os.environ.get("COINALYZE_BATCH", "auto")
    n = 1
    if cfg != "auto":
        n = max(1, min(20, int(cfg)))
    else:
        try:
            now = int(time.time())
            r = safe_get(CZ_BASE + "/ohlcv-history", {"symbols": "BTCUSDT_PERP.A,ETHUSDT_PERP.A", "interval": "daily", "from": now - 5 * 86400, "to": now}, {"api_key": key})
            time.sleep(1.6)
            if r.status_code == 200 and isinstance(r.json(), list) and len({it.get("symbol") for it in r.json()}) >= 2:
                n = 20
        except Exception as e:
            log("batch test failed:", repr(e)[:100])
    _CZ_BATCH[0] = n
    log("coinalyze batch size:", n)
    try:
        os.makedirs(os.path.join(DATA_DIR, "coinalyze"), exist_ok=True)
        with open(os.path.join(DATA_DIR, "coinalyze", "_batch_diag.json"), "w", encoding="utf-8") as f:
            json.dump({"batch": n, "config": cfg, "utc": datetime.now(UTC).strftime("%Y-%m-%d %H:%M")}, f)
    except Exception:
        pass
    return n


def _cz_fetch_batch(key, ep, syms, iv, now, usd="true"):
    """چند نماد در یک درخواست. اگر درخواست شکست بخورد، همان نمادها یکی‌یکی (برای جدا کردن نماد خراب) گرفته می‌شوند."""
    sec = CZ_INTERVALS[iv]
    bases = {s_: os.path.join(DATA_DIR, "coinalyze", ep.replace("-history", ""), s_, iv) for s_ in syms}
    starts = []
    for s_, base in bases.items():
        lt = last_ts(base) // 1000
        starts.append(lt - sec if lt else (int(datetime(2019, 1, 1, tzinfo=UTC).timestamp()) if iv == "daily" else now - 2000 * sec))
    start = min(starts)
    span = 1500 * sec
    got = {s_: [] for s_ in syms}
    t0, failed = start, False
    while t0 < now:
        t1 = min(t0 + span, now)
        params = {"symbols": ",".join(syms), "interval": iv, "from": t0, "to": t1}
        if usd == "true" and ep in ("open-interest-history", "liquidation-history"):
            params["convert_to_usd"] = "true"
        r = safe_get(CZ_BASE + "/" + ep, params, {"api_key": key})
        time.sleep(1.6)
        if r.status_code != 200:
            failed = True
            break
        for item in r.json():
            sy = item.get("symbol")
            if sy in got:
                for h in item.get("history", []):
                    h = dict(h)
                    h["t"] = int(h["t"]) * 1000
                    got[sy].append(h)
        t0 = t1
    if failed:
        total = 0
        for s_ in syms:
            n_, _f = _cz_fetch(key, ep, s_, iv, now, usd)
            total += n_
        return total
    total = 0
    for s_, rows in got.items():
        total += append_rows(bases[s_], rows)
        gap_ok("coinalyze:%s:%s:%s" % (ep, s_, iv))
    return total


def _cz_fetch(key, ep, sym, iv, now, usd="true"):
    """یک دیتاست (endpoint, نماد, تایم‌فریم) را از آخرین زمان ذخیره‌شده ادامه می‌دهد. برمی‌گرداند (ردیف جدید، شکست؟)."""
    sec = CZ_INTERVALS[iv]
    base = os.path.join(DATA_DIR, "coinalyze", ep.replace("-history", ""), sym, iv)
    lt = last_ts(base) // 1000
    if lt:
        start = lt - sec
    elif iv == "daily":
        start = int(datetime(2019, 1, 1, tzinfo=UTC).timestamp())
    else:
        start = now - 2000 * sec
    span = 1500 * sec
    got, t0, failed = [], start, False
    gkey = "coinalyze:%s:%s:%s" % (ep, sym, iv)
    while t0 < now:
        t1 = min(t0 + span, now)
        params = {"symbols": sym, "interval": iv, "from": t0, "to": t1}
        if usd == "true" and ep in ("open-interest-history", "liquidation-history"):
            params["convert_to_usd"] = "true"
        r = safe_get(CZ_BASE + "/" + ep, params, {"api_key": key})
        time.sleep(1.6)  # سقف ۴۰ درخواست در دقیقه
        if r.status_code != 200:
            log("FAIL", ep, sym, iv, r.status_code, r.text[:160])
            failed = True
            gap_add("coinalyze", gkey, "HTTP %s %s" % (r.status_code, r.text[:100]))
            break
        for item in r.json():
            for h in item.get("history", []):
                h = dict(h)
                h["t"] = int(h["t"]) * 1000
                got.append(h)
        t0 = t1
    n = append_rows(base, got)
    if not failed:
        gap_ok(gkey)
    return n, failed


def coinalyze(_argv=None, group=None):
    """
    group: fast (1min,5min) | mid (15min..2hour) | slow (4hour..daily) | None = همه.
    نمادها به‌صورت چرخشی پردازش می‌شوند و اگر زمان تمام شد، اجرای بعدی از همان‌جا ادامه می‌دهد (مکان‌نما در _state.json).
    """
    key = os.environ.get("COINALYZE_API_KEY")
    if not key:
        log("COINALYZE_API_KEY تنظیم نشده؛ coinalyze رد شد")
        return
    mx = int(os.environ.get("COINALYZE_FAST_MAX", "60")) if group == "fast" else int(os.environ.get("COINALYZE_MAX_SYMBOLS", "50"))
    batch = _cz_batch_size(key)
    if group == "fast" and batch > 1 and not os.environ.get("COINALYZE_FAST_SUFFIXES") and os.environ.get("COINALYZE_FAST_ALL_IF_BATCH", "1") == "1":
        os.environ["COINALYZE_FAST_SUFFIXES"] = "all"   # با batch، ۱ و ۵ دقیقه برای همهٔ صرافی‌ها در سقف نرخ جا می‌شود
    symbols = _cz_symbols(key, mx, group)
    if not symbols:
        log("coinalyze: فهرست نماد خالی")
        return
    if _size_guard("coinalyze"):
        return
    intervals = env_list("COINALYZE_INTERVALS", "") or (CZ_GROUPS[group] if group else list(CZ_INTERVALS))
    endpoints = env_list("COINALYZE_ENDPOINTS", ",".join(CZ_ENDPOINTS))
    usd = os.environ.get("COINALYZE_USD", "true")
    deadline = time.time() + 60 * float(os.environ.get("COINALYZE_MAX_MINUTES", "270"))
    now = int(time.time())
    st = load_state()
    ckey = "cz_cursor:%s" % (group or "all")
    start_idx = int(st.get(ckey, 0)) % len(symbols)
    order = symbols[start_idx:] + symbols[:start_idx]
    log("coinalyze group=%s symbols=%d intervals=%s start_idx=%d" % (group, len(symbols), ",".join(intervals), start_idx))
    total = 0
    if batch > 1:
        # اولویت با کوتاه‌ترین ماند، ولی هر تایم‌فریم سهم زمان خودش را دارد تا ۵ دقیقه‌ای (و بعدی‌ها) گرسنه نماند
        ivs = sorted([iv for iv in intervals if iv in CZ_INTERVALS], key=lambda x: CZ_INTERVALS[x])
        hot = int(os.environ.get("COINALYZE_HOT_CHUNKS", "2"))   # چند دستهٔ اول (مهم‌ترین نمادها) در هر دور برای هر تایم‌فریم دوباره گرفته می‌شود
        for k_, iv in enumerate(ivs):
            ikey = "%s:%s" % (ckey, iv)
            share = (deadline - time.time()) / max(1, len(ivs) - k_)
            iv_deadline = min(deadline, time.time() + share)
            i0 = int(st.get(ikey, 0)) % max(len(order), 1)
            idxs = list(range(0, min(hot * batch, len(order)), batch))
            idxs += [x for x in list(range(i0, len(order), batch)) + list(range(0, i0, batch)) if x not in idxs]
            stopped = False
            for pos, ci in enumerate(idxs):
                chunk = order[ci:ci + batch]
                for ep in endpoints:
                    if time.time() > iv_deadline:
                        stopped = True
                        break
                    n = _cz_fetch_batch(key, ep, chunk, iv, now, usd)
                    total += n
                    if n:
                        log("coinalyze batch", ep, iv, "%d symbols" % len(chunk), "+%d" % n)
                if stopped:
                    if ci >= hot * batch:
                        st[ikey] = ci
                    log("زمان سهم %s تمام شد؛ از نماد شمارهٔ %d ادامه می‌دهد" % (iv, st.get(ikey, 0)))
                    break
                if ci >= hot * batch:
                    st[ikey] = (ci + batch) % max(len(order), 1)
                if pos % 10 == 9:
                    save_state(st)
            else:
                st[ikey] = 0
            save_state(st)
        log("coinalyze done (batch=%d), new rows:" % batch, total)
        return
    for si, sym in enumerate(order):
        for ep in endpoints:
            for iv in intervals:
                if iv not in CZ_INTERVALS:
                    continue
                if time.time() > deadline:
                    st[ckey] = (start_idx + si) % len(symbols)
                    save_state(st)
                    log("زمان تمام شد؛ اجرای بعدی از نماد شمارهٔ %d ادامه می‌دهد" % st[ckey])
                    return
                n, _failed = _cz_fetch(key, ep, sym, iv, now, usd)
                total += n
                if n:
                    log("coinalyze", ep, sym, iv, "+%d" % n)
        st[ckey] = (start_idx + si + 1) % len(symbols)
        if si % 5 == 4:
            save_state(st)
    save_state(st)
    log("coinalyze done, new rows:", total)


def coinalyze_fast(_a=None):
    coinalyze(group="fast")


def coinalyze_mid(_a=None):
    coinalyze(group="mid")


def coinalyze_slow(_a=None):
    coinalyze(group="slow")


# ----------------------------------------------------------- data.binance.vision
VISION = "https://data.binance.vision/data/futures/um"
METRICS_LABEL_CHANGE_MS = int(datetime(2026, 6, 25, tzinfo=UTC).timestamp() * 1000)


def to_ms(v):
    s = str(v).strip()
    try:
        x = float(s)
        return int(x * 1000 if x < 1e11 else x)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return int(datetime.strptime(s, fmt).replace(tzinfo=UTC).timestamp() * 1000)
        except ValueError:
            pass
    raise ValueError("bad time: %r" % s)


def parse_zip_csv(content):
    z = zipfile.ZipFile(io.BytesIO(content))
    out = []
    for name in z.namelist():
        with z.open(name) as f:
            for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8")):
                tf = next((k for k in ("create_time", "calc_time", "open_time", "time") if k in row), None)
                if tf is None:
                    continue
                d = {}
                for k, v in row.items():
                    if k is None:
                        continue
                    if k in (tf, "symbol"):
                        d[k] = v
                    else:
                        try:
                            d[k] = float(v)
                        except (ValueError, TypeError):
                            d[k] = v
                d["t"] = to_ms(row[tf])
                out.append(d)
    return out


def _binance_symbols(env_name="BINANCE_SYMBOLS", max_env="BINANCE_MAX_SYMBOLS", default="BTCUSDT,ETHUSDT"):
    """auto = همهٔ USDT-پرپ‌های Binance (از فهرست Coinalyze) با اولویت ارزهای مهم، تا سقف max_env."""
    want = env_list(env_name, default)
    if want != ["auto"]:
        return want
    key = os.environ.get("COINALYZE_API_KEY")
    if not key:
        log("BINANCE auto نیاز به COINALYZE_API_KEY دارد؛ فقط BTC/ETH")
        return ["BTCUSDT", "ETHUSDT"]
    names = []
    for m in cz_markets(key):
        if m.get("is_perpetual") and m.get("margined") == "STABLE" and str(m.get("symbol", "")).endswith(".A"):
            soe = str(m.get("symbol_on_exchange", ""))
            if soe.endswith("USDT"):
                names.append(soe)
    names = sorted(set(names))
    first = [p + "USDT" for p in AUTO_PRIORITY if (p + "USDT") in names]
    mx = int(os.environ.get(max_env, "30"))
    return (first + [n for n in names if n not in first])[:mx]


def _month_end(d):
    return (d.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def _vision_release(syms, start, end, budget_s):
    """
    نمادهایی که در git جا نمی‌شوند: برای هر ماه یک فایل فشردهٔ bulk/vision-metrics/<YYYY-MM>/<SYM>.jsonl.gz ساخته می‌شود
    (ماه جاری هر بار از نو ساخته می‌شود). workflow بعد از اجرا آن‌ها را به GitHub Release با برچسب vision-metrics-<YYYY-MM> می‌فرستد.
    """
    st = load_state()
    deadline = time.time() + budget_s
    idx = int(st.get("vision_rel_cursor", 0)) % len(syms)
    order = syms[idx:] + syms[:idx]
    first_month = start.replace(day=1)
    last_month = end.replace(day=1)
    for si, sym in enumerate(order):
        key = "vision_rel:" + sym
        m = date.fromisoformat(st[key]) if key in st else first_month
        while m <= last_month:
            if time.time() > deadline:
                st["vision_rel_cursor"] = (idx + si) % len(syms)
                save_state(st)
                log("vision-release: زمان تمام شد؛ ادامه از نماد %d" % st["vision_rel_cursor"])
                return
            me = _month_end(m)
            d, rows, bad = max(m, start), [], False
            while d <= min(me, end):
                url = "%s/daily/metrics/%s/%s-metrics-%s.zip" % (VISION, sym, sym, d.isoformat())
                r = safe_get(url)
                if r.status_code == 200:
                    try:
                        part = parse_zip_csv(r.content)
                        for x in part:
                            x["lbl"] = "end" if x["t"] < METRICS_LABEL_CHANGE_MS else "start"
                        rows += part
                    except Exception as e:
                        log("parse error", sym, d, e)
                elif r.status_code != 404:
                    log("vision-release HTTP", r.status_code, url)
                    gap_add("vision", "vision_rel:" + sym, "HTTP %s %s" % (r.status_code, d))
                    bad = True
                    break
                d += timedelta(days=1)
                time.sleep(0.1)
            if bad:
                break
            if rows:
                seen, uniq = set(), []
                for x in sorted(rows, key=lambda z: z["t"]):
                    if x["t"] not in seen:
                        seen.add(x["t"])
                        uniq.append(x)
                out_dir = os.path.join("bulk", "vision-metrics", m.strftime("%Y-%m"))
                os.makedirs(out_dir, exist_ok=True)
                with gzip.open(os.path.join(out_dir, sym + ".jsonl.gz"), "wt", encoding="utf-8") as f:
                    for x in uniq:
                        f.write(json.dumps(x, separators=(",", ":")) + "\n")
            gap_ok("vision_rel:" + sym)
            if me <= end:  # ماه کامل شد
                m = (me + timedelta(days=1))
                st[key] = m.isoformat()
            else:  # ماه جاری: دفعهٔ بعد دوباره ساخته می‌شود
                st[key] = m.isoformat()
                break
        save_state(st)
        log("vision-release", sym, "next month:", st.get(key))
    st["vision_rel_cursor"] = 0
    save_state(st)


def vision_bulk(_argv=None):
    """بقیهٔ نمادها (بعد از VISION_GIT_SYMBOLS تای اول) به‌صورت فایل ماهانهٔ فشرده در GitHub Release."""
    symbols = _binance_symbols()
    git_n = int(os.environ.get("VISION_GIT_SYMBOLS", "0") or 0)
    if not git_n or len(symbols) <= git_n:
        log("vision-bulk: چیزی برای انجام نیست (VISION_GIT_SYMBOLS و تعداد نمادها را ببینید)")
        return
    _s = date.fromisoformat(os.environ.get("VISION_START", "2020-01-01"))
    _vision_release(symbols[git_n:], _s, datetime.now(UTC).date() - timedelta(days=1),
                    60 * float(os.environ.get("VISION_MAX_MINUTES", "240")))


def vision(_argv=None):
    if _size_guard("vision"):
        return
    symbols = _binance_symbols()
    git_n = int(os.environ.get("VISION_GIT_SYMBOLS", "0") or 0)
    if git_n:
        symbols = symbols[:git_n]
    start = date.fromisoformat(os.environ.get("VISION_START", "2020-01-01"))
    maxd = int(os.environ.get("VISION_MAX_DAYS", "800"))
    st = load_state()
    today = datetime.now(UTC).date()
    end = today - timedelta(days=1)
    for sym in symbols:
        # --- metrics روزانه (OI، نسبت‌های Long/Short، taker) ---
        key = "vision_metrics:" + sym
        cur = date.fromisoformat(st[key]) if key in st else start
        base = os.path.join(DATA_DIR, "binance_vision", "metrics", sym, "5m")
        n_req = added = 0
        while cur <= end and n_req < maxd:
            url = "%s/daily/metrics/%s/%s-metrics-%s.zip" % (VISION, sym, sym, cur.isoformat())
            r = safe_get(url)
            n_req += 1
            if r.status_code == 200:
                try:
                    rows = parse_zip_csv(r.content)
                    for d in rows:  # برچسب زمان از 2026-06-25 از «پایان دوره» به «ابتدای دوره» عوض شده (binance-public-data #491)
                        d["lbl"] = "end" if d["t"] < METRICS_LABEL_CHANGE_MS else "start"
                    added += append_rows(base, rows)
                except Exception as e:
                    log("parse error", sym, cur, e)
            elif r.status_code == 404:
                if cur >= end - timedelta(days=1):
                    break  # فایل دیروز هنوز آپلود نشده؛ بعداً دوباره
            else:
                log("vision metrics HTTP", r.status_code, url)
                gap_add("vision", "vision:" + sym, "HTTP %s %s" % (r.status_code, cur))
                break
            cur += timedelta(days=1)
            st[key] = cur.isoformat()
            time.sleep(0.15)
        if "vision:" + sym in gap_load() and n_req and cur > end - timedelta(days=1):
            gap_ok("vision:" + sym)
        log("vision metrics", sym, "requests=%d new_rows=%d next=%s" % (n_req, added, st.get(key)))
        save_state(st)
        # --- fundingRate ماهانه ---
        key = "vision_funding:" + sym
        m = date.fromisoformat(st[key]) if key in st else date(start.year, start.month, 1)
        last_full = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
        base = os.path.join(DATA_DIR, "binance_vision", "fundingRate", sym, "8h")
        _lt = last_ts(base)
        if _lt:  # ترمیم مکان‌نما: اگر ماهی (مثلاً ماه آخر که هنوز منتشر نشده بود) رد شده، از ماه بعد از آخرین دادهٔ ذخیره‌شده ادامه بده
            _d = datetime.fromtimestamp(_lt / 1000, UTC).date()
            _heal = (_d.replace(day=28) + timedelta(days=4)).replace(day=1)
            if _heal < m:
                m = _heal
        added = 0
        while m <= last_full:
            url = "%s/monthly/fundingRate/%s/%s-fundingRate-%s.zip" % (VISION, sym, sym, m.strftime("%Y-%m"))
            r = safe_get(url)
            if r.status_code == 200:
                try:
                    added += append_rows(base, parse_zip_csv(r.content))
                except Exception as e:
                    log("parse error", sym, m, e)
            elif r.status_code == 404:
                if m >= last_full:
                    break  # فایل ماه آخر هنوز منتشر نشده؛ بعداً دوباره
            else:
                log("vision funding HTTP", r.status_code, url)
                break
            m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
            st[key] = m.isoformat()
            time.sleep(0.15)
        log("vision funding", sym, "new_rows=%d" % added)
        save_state(st)


# ------------------------------------------------------------- Binance fapi
FAPI = "https://fapi.binance.com"
PERIOD_MS = {"5m": 300000, "15m": 900000, "30m": 1800000, "1h": 3600000, "2h": 7200000,
             "4h": 14400000, "6h": 21600000, "12h": 43200000, "1d": 86400000}


_FAPI_DEADLINE = [1e18]


def _fapi_symbol(sym, dsets, periods, now_ms, oldest):
    """همهٔ دیتاست‌ها/تایم‌فریم‌های یک نماد (۳۰ روز اخیر) + فاندینگ کامل. در یک رشته (thread) اجرا می‌شود."""
    if time.time() > _FAPI_DEADLINE[0]:
        return True  # زمان این مرحله تمام شده؛ اجرای بعدی (نمادها چرخشی‌اند) ادامه می‌دهد
    try:
        for ds in dsets:
            for p in periods:
                if p not in PERIOD_MS:
                    continue
                base = os.path.join(DATA_DIR, "binance_fapi", ds, sym, p)
                gkey = "binance:%s:%s:%s" % (ds, sym, p)
                lt = last_ts(base)
                start = max(lt + 1, oldest) if lt else oldest
                if lt and lt + 1 < oldest:
                    log("GAP:", ds, sym, p, "فاصلهٔ بیش از ۲۹ روز بین اجراها")
                span = 500 * PERIOD_MS[p]
                added, failed = 0, False
                while start < now_ms:
                    end = min(start + span - 1, now_ms)
                    r = safe_get("%s/futures/data/%s" % (FAPI, ds),
                                 {"symbol": sym, "period": p, "limit": 500, "startTime": start, "endTime": end})
                    if r.status_code != 200:
                        log("FAIL", ds, sym, p, r.status_code, r.text[:120])
                        gap_add("binance", gkey, "HTTP %s" % r.status_code)
                        failed = True
                        break
                    rows = r.json()
                    for d in rows:
                        d["t"] = int(d["timestamp"])
                    added += append_rows(base, rows)
                    start = end + 1
                    time.sleep(0.2)
                if not failed:
                    gap_ok(gkey)
                if added:
                    log("binance", ds, sym, p, "+%d" % added)
        # --- fundingRate کامل ---
        base = os.path.join(DATA_DIR, "binance_fapi", "fundingRate", sym, "8h")
        lt = last_ts(base)
        start = lt + 1 if lt else 1567296000000
        added, failed = 0, False
        while True:
            r = safe_get(FAPI + "/fapi/v1/fundingRate", {"symbol": sym, "startTime": start, "limit": 1000})
            if r.status_code != 200:
                log("FAIL fundingRate", sym, r.status_code, r.text[:120])
                gap_add("binance", "binance:fundingRate:" + sym, "HTTP %s" % r.status_code)
                failed = True
                break
            rows = r.json()
            if not rows:
                break
            for d in rows:
                d["t"] = int(d["fundingTime"])
            added += append_rows(base, rows)
            start = rows[-1]["fundingTime"] + 1
            if len(rows) < 1000:
                break
            time.sleep(0.2)
        if not failed:
            gap_ok("binance:fundingRate:" + sym)
        if added:
            log("binance fundingRate", sym, "+%d" % added)
        return True
    except Blocked as e:
        return str(e)


def binance(_argv=None):
    if _size_guard("binance"):
        return
    symbols = _binance_symbols("BINANCE_FAPI_SYMBOLS", "BINANCE_FAPI_MAX", "BTCUSDT,ETHUSDT")
    periods = env_list("BINANCE_PERIODS", ",".join(PERIOD_MS))
    dsets = env_list("BINANCE_DATASETS",
                     "globalLongShortAccountRatio,topLongShortAccountRatio,"
                     "topLongShortPositionRatio,takerlongshortRatio,openInterestHist")
    now_ms = int(time.time() * 1000)
    oldest = now_ms - 29 * 86400000  # تاریخچهٔ این endpointها حدود ۳۰ روز است
    workers = max(1, int(os.environ.get("BINANCE_WORKERS", "8")))
    if symbols:  # چرخش نمادها: هر ۱۲ ساعت از جای دیگری شروع شود تا دم فهرست گرسنه نماند
        k = int(time.time() // 43200) % len(symbols)
        symbols = symbols[k:] + symbols[:k]
    _FAPI_DEADLINE[0] = time.time() + 60 * float(os.environ.get("BINANCE_MAX_MINUTES", "90"))
    log("binance fapi symbols=%d workers=%d" % (len(symbols), workers))
    blocked = None
    with ThreadPoolExecutor(workers) as ex:
        for res in ex.map(lambda s: _fapi_symbol(s, dsets, periods, now_ms, oldest), symbols):
            if res is not True:
                blocked = res
    if blocked:
        log("BLOCKED:", blocked)
        gap_add("binance", "binance:blocked", blocked)
    else:
        gap_ok("binance:blocked")
    _save_proxy_pool()


# --------------------------------------------------- لیکویدیشن زنده (WebSocket)
def _ws_kwargs(url):
    px = _proxy_for(url)
    if not px:
        return {}
    try:
        import websockets
        if int(websockets.__version__.split(".")[0]) >= 15:
            return {"proxy": px}  # برای SOCKS: pip install python-socks
    except Exception:
        pass
    log("برای پروکسی وب‌سوکت: pip install -U websockets (نسخهٔ 15 به بالا)")
    return {}


async def _liq_main(duration):
    try:
        import websockets
    except ImportError:
        log("pip install websockets")
        return
    syms = set(s.upper() for s in env_list("LIQ_SYMBOLS", ""))
    url = "wss://fstream.binance.com/ws/!forceOrder@arr"
    global _USE_PROXY
    deadline = time.time() + duration if duration > 0 else None
    base = os.path.join(DATA_DIR, "binance_ws", "liquidations", "ALL", "event")
    buf, last_flush, backoff, total = [], time.time(), 2, 0

    def flush():
        nonlocal buf, total
        if buf:
            total += append_rows(base, buf, dedupe=False)
            buf = []

    try:
        while deadline is None or time.time() < deadline:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, **_ws_kwargs(url)) as ws:
                    log("liq websocket connected")
                    backoff = 2
                    while deadline is None or time.time() < deadline:
                        wait = 30 if deadline is None else max(1, min(30, deadline - time.time()))
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=wait)
                        except asyncio.TimeoutError:
                            msg = None
                        if msg:
                            d = json.loads(msg)
                            for ev in (d if isinstance(d, list) else [d]):
                                if ev.get("e") != "forceOrder":
                                    continue
                                o = dict(ev["o"])
                                if syms and o.get("s") not in syms:
                                    continue
                                o["t"] = int(o["T"])
                                o["E"] = ev.get("E")
                                buf.append(o)
                        if time.time() - last_flush > 60 or len(buf) >= 500:
                            flush()
                            last_flush = time.time()
            except Exception as e:
                flush()
                if ("451" in repr(e) or "403" in repr(e)) and PROXY_FALLBACK and not _USE_PROXY:
                    _USE_PROXY = True
                    log("وب‌سوکت مستقیم بلاک است؛ تلاش با پروکسی...")
                log("liq error:", repr(e), "-> reconnect in", backoff, "s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
    finally:
        flush()
        log("liq finished, rows saved:", total)


def liq(_argv=None):
    asyncio.run(_liq_main(int(float(os.environ.get("LIQ_DURATION") or 0))))



# ------------------------------------------------------------- Coin Metrics (Community)
CM_BASE = "https://community-api.coinmetrics.io/v4"


def iso_to_ms(s):
    return int(datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp() * 1000)


def _walk_metrics(obj, out, freq="1d"):
    """از هر شکل کاتالوگ، نام متریک‌هایی را که فرکانس freq دارند بیرون می‌کشد."""
    if isinstance(obj, dict):
        if "metric" in obj and isinstance(obj.get("frequencies"), list):
            fr = [f.get("frequency") if isinstance(f, dict) else f for f in obj["frequencies"]]
            if freq in fr:
                out.append(obj["metric"])
        for v in obj.values():
            _walk_metrics(v, out, freq)
    elif isinstance(obj, list):
        for v in obj:
            _walk_metrics(v, out, freq)


def _cm_assets():
    assets = env_list("CM_ASSETS", "btc,eth")
    if assets != ["auto"]:
        return assets
    found = []
    for path in ("/catalog/assets", "/catalog-v2/assets"):
        r = safe_get(CM_BASE + path, {})
        time.sleep(0.7)
        if r.status_code == 200:
            try:
                for it in r.json().get("data", []):
                    a_ = it.get("asset") if isinstance(it, dict) else None
                    if a_ and it.get("metrics", True):
                        found.append(a_)
            except Exception:
                pass
            if found:
                break
    mx = int(os.environ.get("CM_MAX_ASSETS", "400"))
    pri = [a_ for a_ in ("btc", "eth", "usdt", "usdc", "bnb", "sol", "xrp", "ada", "doge", "trx") if a_ in found]
    found = pri + sorted(a_ for a_ in set(found) if a_ not in pri)
    log("coinmetrics: دارایی‌های کاتالوگ:", len(found))
    return (found or ["btc", "eth"])[:mx]


def coinmetrics(_argv=None):
    chunk_n = 40
    dl = time.time() + 60 * float(os.environ.get("CM_MAX_MINUTES", "150"))
    for asset in _cm_assets():
        if time.time() > dl:
            log("coinmetrics: زمان تمام شد؛ اجرای بعدی ادامه می‌دهد")
            break
        cat_json = None
        for freq in env_list("CM_FREQS", "1d,1h"):
            metrics = env_list("CM_METRICS", "")
            if not metrics:
                found = []
                for path in ("/catalog-v2/asset-metrics", "/catalog/asset-metrics"):
                    r = safe_get(CM_BASE + path, {"assets": asset})
                    time.sleep(0.7)
                    if r.status_code == 200:
                        cat_json = r.json()
                        _walk_metrics(cat_json, found, freq)
                        if found:
                            break
                metrics = sorted(set(found))
            if freq == "1d" and cat_json is not None:
                try:  # کاتالوگ خام (شامل min_time/max_time هر متریک)
                    os.makedirs(os.path.join(DATA_DIR, "coinmetrics"), exist_ok=True)
                    with open(os.path.join(DATA_DIR, "coinmetrics", "_catalog_%s.json" % asset), "w", encoding="utf-8") as f:
                        json.dump(cat_json, f)
                except Exception:
                    pass
            if not metrics:
                continue
            base = os.path.join(DATA_DIR, "coinmetrics", "asset-metrics", asset, freq)
            lt = last_ts(base)
            start = (datetime.fromtimestamp(lt / 1000, UTC) - timedelta(days=1)).strftime("%Y-%m-%d") if lt else None
            merged = {}
            for i in range(0, len(metrics), chunk_n):
                params = {"assets": asset, "metrics": ",".join(metrics[i:i + chunk_n]), "frequency": freq, "page_size": 10000}
                if start:
                    params["start_time"] = start
                url, first = CM_BASE + "/timeseries/asset-metrics", True
                while url:
                    r = safe_get(url, params if first else None)
                    first = False
                    time.sleep(0.7)  # سقف: ۱۰ درخواست در ۶ ثانیه برای هر IP
                    if r.status_code != 200:
                        log("FAIL coinmetrics", asset, freq, r.status_code, r.text[:160])
                        gap_add("coinmetrics", "coinmetrics:%s:%s" % (asset, freq), "HTTP %s" % r.status_code)
                        break
                    j = r.json()
                    for row in j.get("data", []):
                        t = iso_to_ms(row["time"])
                        d = merged.setdefault(t, {"t": t})
                        for k, v in row.items():
                            if k in ("time", "asset"):
                                continue
                            try:
                                d[k] = float(v)
                            except (ValueError, TypeError):
                                d[k] = v
                    url = j.get("next_page_url")
            n = append_rows(base, list(merged.values()))
            log("coinmetrics", asset, freq, "metrics=%d new_rows=%d" % (len(metrics), n))


# --------------------------------------------------------------- BGeometrics (آنچین BTC)
BG_BASE = "https://bitcoin-data.com/v1"
BG_DEFAULT = [
    "funding-rate", "open-interest-futures", "btc-liquidations-1d", "fear-greed", "btc-ohlc",
    "mvrv", "mvrv-zscore", "sth-mvrv", "lth-mvrv", "sopr", "sth-sopr", "lth-sopr", "asopr",
    "nupl", "nupl-sth", "nupl-lth", "puell-multiple", "hashrate", "realized-price",
    "sth-realized-price", "lth-realized-price", "realized-cap", "market-cap", "supply-current",
    "profit-loss", "supply-profit", "supply-loss", "realized-profit", "realized-loss",
    "realized_profit_lth", "realized_loss_lth", "realized_profit_sth", "realized_loss_sth",
    "nrpl-btc", "nrpl-usd", "cdd", "cdd-90dma", "vdd", "vdd-multiple", "supply-adjusted-cdd",
    "hodl-waves-supply", "realized-cap-hodl-waves", "aviv", "asol", "nvts", "hashprice",
    "hashribbons", "difficulty-BTC", "btc-issued", "iss-cont-pct-ann", "utxo-count",
    "utxos-in-profit-count", "utxos-in-profit-pct", "utxos-in-loss-count", "utxos-in-loss-pct",
    "balance-addr-1-BTC", "balance-addr-10-1-BTC", "balance-addr-100-10-BTC",
    "balance-addr-1K-100-BTC", "balance-addr-10K-1K-BTC", "balance-addr-10K-BTC",
    "coins-addr-1-BTC", "coins-addr-10-1-BTC", "coins-addr-100-10-BTC",
    "coins-addr-1K-100-BTC", "coins-addr-10K-1K-BTC", "coins-addr-10K-BTC",
    "bitcoin-dominance", "stablecoin-supply", "etf-btc-total", "etf-flow-btc",
    "technical-indicators", "btc-price", "delta-price-usd", "delta-price-pct", "true-market-mean",
    "cap-real-usd", "realized-price-delta", "delta-cap", "investor-price", "investor-cap",
    "thermo-cap", "thermo-price", "terminal-price"]


def bgeometrics(_argv=None):
    eps = env_list("BG_ENDPOINTS", "") or BG_DEFAULT
    per_run = int(os.environ.get("BG_MAX_REQ", "7"))
    st = load_state()
    cur = int(st.get("bg_cursor", 0)) % len(eps)
    done = 0
    for k in range(min(per_run, len(eps))):
        ep = eps[(cur + k) % len(eps)]
        base = os.path.join(DATA_DIR, "bgeometrics", ep, "1d")
        lt = last_ts(base)
        params = {}
        if lt and os.environ.get("BG_REPAIR", "0") != "1":   # BG_REPAIR=1: کل تاریخچه برای پر کردن حفره‌های قدیمی
            params["startday"] = (datetime.fromtimestamp(lt / 1000, UTC) - timedelta(days=30)).strftime("%Y-%m-%d")
        r = safe_get(BG_BASE + "/" + ep, params)
        if r.status_code == 429:
            log("BGeometrics: سقف ساعتی/روزانه پر شد؛ بقیه در اجرای بعدی")
            break
        if r.status_code != 200:
            log("FAIL bgeometrics", ep, r.status_code, r.text[:160])
            gap_add("bgeometrics", "bgeometrics:" + ep, "HTTP %s" % r.status_code)
        else:
            rows = []
            for d in r.json():
                if not isinstance(d, dict):
                    continue
                d = dict(d)
                try:
                    d["t"] = int(d["unixTs"]) * 1000 if "unixTs" in d else \
                        int(datetime.strptime(d["d"], "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1000)
                except Exception:
                    continue
                rows.append(d)
            n = merge_rows(base, rows)   # حفره‌های قدیمی هم پر می‌شوند، نه فقط ردیف‌های جدید
            log("bgeometrics", ep, "+%d" % n)
        done += 1
        st["bg_cursor"] = (cur + k + 1) % len(eps)
        save_state(st)
        if k < per_run - 1:
            time.sleep(465)  # سقف رایگان: ۸ درخواست در ساعت
    log("bgeometrics finished, requests:", done)


# ------------------------------------------------------- CoinDesk Data (CryptoCompare)
CC_BASE = "https://data-api.coindesk.com"


def ccdata(_argv=None):
    key = os.environ.get("CCDATA_API_KEY")
    if not key:
        log("CCDATA_API_KEY تنظیم نشده؛ ccdata رد شد")
        return
    market = os.environ.get("CC_MARKET", "binance")
    insts = env_list("CC_INSTRUMENTS", "BTC-USDT,ETH-USDT")
    units = env_list("CC_UNITS", "days,hours,minutes")
    max_pages = int(os.environ.get("CC_MAX_PAGES", "60"))
    for inst in insts:
        for unit in units:
            base = os.path.join(DATA_DIR, "ccdata", market, inst, unit)
            lt = last_ts(base)
            to_ts, got, pages = int(time.time()), [], 0
            while pages < max_pages:
                r = safe_get("%s/spot/v1/historical/%s" % (CC_BASE, unit),
                             {"market": market, "instrument": inst, "limit": 2000, "aggregate": 1,
                              "fill": "true", "apply_mapping": "true", "to_ts": to_ts, "api_key": key})
                pages += 1
                time.sleep(0.3)
                if r.status_code != 200:
                    log("ccdata", inst, unit, "HTTP", r.status_code, r.text[:120])
                    break
                j = r.json()
                data = j.get("Data") if isinstance(j, dict) else None
                if not data:
                    break
                for d in data:
                    d = {k.lower(): v for k, v in d.items()}
                    if "timestamp" not in d:
                        continue
                    d["t"] = int(d["timestamp"]) * 1000
                    got.append(d)
                oldest = min(int(d["timestamp"]) for d in (({k.lower(): v for k, v in x.items()}) for x in data))
                if oldest * 1000 <= lt or len(data) < 2:
                    break
                to_ts = oldest - 1
            n = append_rows(base, got)
            log("ccdata", inst, unit, "+%d" % n)


# --------------------------------------------------------------- Coinglass (رسمی، پولی)
CG_BASE = "https://open-api-v4.coinglass.com"
CG_IV_MS = {"1m": 60000, "3m": 180000, "5m": 300000, "15m": 900000, "30m": 1800000, "1h": 3600000,
            "2h": 7200000, "4h": 14400000, "6h": 21600000, "8h": 28800000, "12h": 43200000,
            "1d": 86400000, "1w": 604800000}


def coinglass(_argv=None):
    key = os.environ.get("COINGLASS_API_KEY")
    if not key:
        log("COINGLASS_API_KEY تنظیم نشده؛ coinglass رد شد (API پولی است: https://www.coinglass.com/pricing)")
        return
    symbols = env_list("COINGLASS_SYMBOLS", "BTC,ETH")
    ivs = env_list("COINGLASS_INTERVALS", "4h,6h,8h,12h,1d")
    exch = os.environ.get("COINGLASS_EXCHANGES", "Binance,OKX,Bybit")
    now_ms = int(time.time() * 1000)
    for sym in symbols:
        for iv in ivs:
            if iv not in CG_IV_MS:
                continue
            base = os.path.join(DATA_DIR, "coinglass", "liquidation_aggregated", sym, iv)
            lt = last_ts(base)
            start = lt + 1 if lt else now_ms - 999 * CG_IV_MS[iv]
            got = []
            while start < now_ms:
                end = min(start + 999 * CG_IV_MS[iv], now_ms)
                r = safe_get(CG_BASE + "/api/futures/liquidation/aggregated-history",
                             {"exchange_list": exch, "symbol": sym, "interval": iv, "limit": 1000,
                              "start_time": start, "end_time": end}, {"CG-API-KEY": key})
                time.sleep(2.2)  # پلن Hobbyist: ۳۰ درخواست در دقیقه
                if r.status_code != 200:
                    log("FAIL coinglass", sym, iv, r.status_code, r.text[:160])
                    gap_add("coinglass", "coinglass:%s:%s" % (sym, iv), "HTTP %s" % r.status_code)
                    break
                j = r.json()
                if str(j.get("code")) != "0":
                    log("coinglass code", j.get("code"), j.get("msg"))
                    break
                for d in j.get("data", []):
                    d = dict(d)
                    d["t"] = int(d["time"])
                    got.append(d)
                start = end
            n = append_rows(base, got)
            log("coinglass", sym, iv, "+%d" % n)


# ------------------------------------------------------------------- گزارش سلامت
STEP_MS = {"day": 86400000, "1min": 60000, "5min": 300000, "15min": 900000, "30min": 1800000, "1hour": 3600000,
           "2hour": 7200000, "4hour": 14400000, "6hour": 21600000, "12hour": 43200000, "daily": 86400000,
           "1m": 60000, "3m": 180000, "5m": 300000, "15m": 900000, "30m": 1800000, "1h": 3600000,
           "2h": 7200000, "4h": 14400000, "6h": 21600000, "8h": 28800000, "12h": 43200000,
           "1d": 86400000, "days": 86400000, "hours": 3600000, "minutes": 60000}


def fmt_ms(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M")


def report(_argv=None):
    stale_h = float(os.environ.get("REPORT_STALE_HOURS", "60"))
    now_ms = int(time.time() * 1000)
    out = []
    for root, _dirs, files in sorted(os.walk(DATA_DIR)):
        js = sorted(f for f in files if f.endswith(".jsonl"))
        if not js:
            continue
        ts = []
        for fn in js:
            with open(os.path.join(root, fn), encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        try:
                            ts.append(int(json.loads(line)["t"]))
                        except Exception:
                            pass
        if not ts:
            continue
        ts.sort()
        step = STEP_MS.get(os.path.basename(root))
        rel = os.path.relpath(root, DATA_DIR)
        if "liquidation" in rel or rel.startswith(("binance_ws", "web", "mempool", "dune", "probe")):
            step = None  # دادهٔ پراکنده (بدون رویداد = بدون ردیف)؛ «حفره» معنی ندارد
        gaps, missing, first_gaps = 0, 0, []
        if step:
            for a, b in zip(ts, ts[1:]):
                if b - a > 1.5 * step:
                    gaps += 1
                    missing += int(round((b - a) / step)) - 1
                    if len(first_gaps) < 3:
                        first_gaps.append(fmt_ms(a))
        age_h = (now_ms - ts[-1]) / 3600000.0
        top = os.path.relpath(root, DATA_DIR).split(os.sep)[0]
        limit_h = {"bgeometrics": 24 * 14, "fred": 24 * 45, "dune": 1e9, "web": 1e9, "probe": 1e9,
                   "binance_ws": 24 * 3}.get(top, stale_h)
        if "fundingRate" in rel and top == "binance_vision":
            limit_h = 24 * 45
        if rel.startswith("mempool" + os.sep + "blocks"):
            limit_h = 1e9  # تا وقتی بک‌فیل به سر بلوک نرسیده «STALE» معنی ندارد  # فایل ماهانه است و بعد از پایان ماه منتشر می‌شود
        status = "STALE" if age_h > limit_h else ("GAPS" if gaps else "OK")
        if status != "OK" and _bulk_parts(root):
            e_ = _lt_map(_lt_key(*_bulk_parts(root))).get(_bulk_parts(root)[1])
            if e_ and (now_ms - e_[0]) / 3600000.0 <= limit_h:
                status = "FROZEN"   # تاریخچهٔ قدیمی در git؛ ادامه‌اش در Bulk (Release) تازه است
        out.append({"path": os.path.relpath(root, DATA_DIR), "rows": len(ts), "first": fmt_ms(ts[0]),
                    "last": fmt_ms(ts[-1]), "age_hours": round(age_h, 1), "gaps": gaps,
                    "missing_points": missing, "first_gaps": first_gaps, "status": status})
    for src, m in sorted(lt_all(include_spot=True).items()):   # دیتاست‌های Bulk (در Release)؛ آخرین زمان از رجیستری data/_lt
        if src.startswith("spot_"):   # Spot: خلاصهٔ هر (صرافی، تایم‌فریم) به‌جای هزاران ردیف
            agg = {}
            for rel, (l_, f_, n_) in m.items():
                a_ = agg.setdefault(rel.split("/")[3], [0, 0, 0, 1e18, 0])
                a_[0] += 1
                a_[1] += n_
                a_[3] = min(a_[3], f_)
                a_[4] = max(a_[4], l_)
            for tf_, (cnt, rows_, _x, f_, l_) in sorted(agg.items()):
                age_h = (now_ms - l_) / 3600000.0
                out.append({"path": "%s/ohlcv/*/%s  [bulk, %d pairs]" % (src, tf_, cnt), "rows": rows_, "first": fmt_ms(f_), "last": fmt_ms(l_),
                            "age_hours": round(age_h, 1), "gaps": 0, "missing_points": 0, "first_gaps": [],
                            "status": "STALE" if age_h > max(stale_h, 24 * 3) else "OK"})
            continue
        for rel, (l_, f_, n_) in sorted(m.items()):
            age_h = (now_ms - l_) / 3600000.0
            out.append({"path": rel + "  [bulk]", "rows": n_, "first": fmt_ms(f_), "last": fmt_ms(l_),
                        "age_hours": round(age_h, 1), "gaps": 0, "missing_points": 0, "first_gaps": [],
                        "status": "ALT" if src.endswith("_alt") else ("EVENT" if "/liquidation/" in rel else ("STALE" if age_h > stale_h else "OK"))})
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(os.path.join(DATA_DIR, "_report.json"), "w", encoding="utf-8") as f:
        json.dump({"generated_utc": fmt_ms(now_ms), "datasets": out}, f, indent=1)
    # --- خلاصهٔ هر منبع (اول بخوانید) ---
    by = {}
    for o in out:
        s = by.setdefault(o["path"].split(os.sep)[0], {"n": 0, "OK": 0, "GAPS": 0, "STALE": 0, "rows": 0, "age": 1e9})
        s["n"] += 1
        s[o["status"]] = s.get(o["status"], 0) + 1
        s["rows"] += o["rows"]
        s["age"] = min(s["age"], o["age_hours"])
    sumlines = ["| source | datasets | rows | OK | GAPS | STALE | newest row age (h) |", "|---|---|---|---|---|---|---|"]
    for k, s in sorted(by.items()):
        sumlines.append("| %s | %d | %d | %d | %d | %d | %s |" % (k, s["n"], s["rows"], s["OK"], s["GAPS"], s["STALE"], round(s["age"], 1)))
    print("\n".join(sumlines) + "\n")
    lines = ["| dataset | rows | first | last (UTC) | age h | gaps | status |", "|---|---|---|---|---|---|---|"]
    for o in out:
        lines.append("| %s | %d | %s | %s | %s | %d (%d pts) | %s |" % (
            o["path"], o["rows"], o["first"], o["last"], o["age_hours"], o["gaps"], o["missing_points"], o["status"]))
    text = "\n".join(lines)
    print(text)
    print("\ndatasets: %d | OK: %d | GAPS: %d | STALE: %d" % (
        len(out), sum(o["status"] == "OK" for o in out), sum(o["status"] == "GAPS" for o in out),
        sum(o["status"] == "STALE" for o in out)))
    gaps = gap_load()
    gtxt = ""
    if gaps:
        gtxt = "\n\nopen gaps (%d):\n" % len(gaps) + "\n".join(
            "- %s | attempts=%s | first=%s | last=%s | %s" % (k, v.get("attempts"), v.get("first_seen"), v.get("last_seen"), v.get("detail"))
            for k, v in sorted(gaps.items()))
        print(gtxt)
    sp = os.environ.get("GITHUB_STEP_SUMMARY")
    if sp:
        with open(sp, "a", encoding="utf-8") as f:
            body = "## Data report (UTC %s)\n\n### Sources\n\n%s\n%s\n\n### Datasets (فقط مشکل‌دارها؛ همه در data/_report.json)\n\n%s\n" % (
                fmt_ms(now_ms), "\n".join(sumlines), gtxt, "\n".join(l for l in text.splitlines() if "| OK |" not in l and "[bulk]" not in l))
            f.write(body[:900000])   # سقف GitHub برای خلاصهٔ هر مرحله ۱ مگابایت است



# ------------------------------------------------------------------ Kote Charts (آنچین BTC)
KOTE = "https://kotecharts.com"


def any_to_ms(v):
    if isinstance(v, (int, float)):
        x = float(v)
        return int(x * 1000 if x < 1e11 else x)
    s = str(v).strip()
    try:  # رشتهٔ عددی مثل "1764583200000"
        x = float(s)
        return int(x * 1000 if x < 1e11 else x)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
                "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y/%m/%d", "%Y-%m-%d"):
        try:
            return int(datetime.strptime(s, fmt).replace(tzinfo=UTC).timestamp() * 1000)
        except ValueError:
            pass
    return iso_to_ms(s)


def _kote_get(path, key, params=None):
    r = safe_get(KOTE + path, params, {"X-API-Key": key, "Authorization": "Bearer " + key, "Accept": "application/json"})
    if r.status_code != 200:
        return r.status_code, r.text[:160]
    j = r.json()
    if isinstance(j, dict) and "success" in j and "data" in j:
        j = j["data"]
    return 200, j


def _find_ids(obj, out):
    if isinstance(obj, dict):
        if isinstance(obj.get("id"), str):
            out.append(obj["id"])
        for v in obj.values():
            _find_ids(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _find_ids(v, out)


def kote(_argv=None):
    key = os.environ.get("KOTE_API_KEY")
    if not key:
        log("KOTE_API_KEY تنظیم نشده؛ kote رد شد (کلید رایگان: https://kotecharts.com/account)")
        return
    code, cat = _kote_get("/api/v1/public/charts", key)
    os.makedirs(os.path.join(DATA_DIR, "kote"), exist_ok=True)
    _kdiag = {"utc": datetime.now(UTC).strftime("%Y-%m-%d %H:%M"), "catalog_status": code,
              "catalog_sample": (cat if isinstance(cat, str) else json.dumps(cat)[:600]), "errors": []}
    with open(os.path.join(DATA_DIR, "kote", "_diag.json"), "w", encoding="utf-8") as _f:
        json.dump(_kdiag, _f, ensure_ascii=False, indent=1)
    if code != 200:
        log("FAIL kote catalog", code, cat)
        gap_add("kote", "kote:catalog", "HTTP %s" % code)
        return
    gap_ok("kote:catalog")
    os.makedirs(os.path.join(DATA_DIR, "kote"), exist_ok=True)
    with open(os.path.join(DATA_DIR, "kote", "ATTRIBUTION.txt"), "w", encoding="utf-8") as f:
        f.write("Data: Kote Charts — kotecharts.com\nNon-commercial use only, with attribution (license: https://kotecharts.com/license).\n"
                "Chart pages: https://kotecharts.com/c/{chart_id}\n")
    with open(os.path.join(DATA_DIR, "kote", "_catalog.json"), "w", encoding="utf-8") as f:
        json.dump(cat, f)
    charts = cat.get("charts") if isinstance(cat, dict) else None
    avail = {}   # chart_id -> granularities که کاتالوگ خودش اعلام کرده
    if isinstance(charts, list):
        ids = []
        for c in charts:
            if isinstance(c, dict):
                cid_ = c.get("chart_id") or c.get("id")
                if isinstance(cid_, str):
                    ids.append(cid_)
                    avail[cid_] = [g for g in (c.get("available_granularities") or []) if isinstance(g, str)]
            elif isinstance(c, str):
                ids.append(c)
    else:
        ids = []
        _find_ids(cat, ids)
    ids = sorted(set(i for i in ids if isinstance(i, str) and i != "overview"))
    only = env_list("KOTE_CHARTS", "")
    if only:
        ids = [i for i in ids if i in only]
    grans_env = env_list("KOTE_GRANULARITIES", "day,5m")
    log("kote charts:", len(ids))
    _kdiag["charts_found"] = len(ids)
    _kdiag["ids_sample"] = ids[:8]
    _kdiag["attribution"] = "Data: Kote Charts — kotecharts.com (non-commercial use; cite and link https://kotecharts.com/c/{id})"
    for cid in ids:
        # فقط تایم‌فریم‌هایی که خود Kote برای این نمودار اعلام کرده؛ اگر فهرستش خالی بود (نمودار لحظه‌ای)، همان day را یک‌بار می‌گیریم
        grans = [g for g in grans_env if g in avail.get(cid, [])] if avail.get(cid) else (["day"] if cid in avail else grans_env)
        for gran in grans:
            base = os.path.join(DATA_DIR, "kote", cid, gran)
            for _page in range(int(os.environ.get("KOTE_MAX_PAGES", "12"))):   # اگر API تعداد ردیف را سقف بگذارد، از آخرین زمان ادامه می‌دهیم
                lt = last_ts(base)
                params = {"granularity": gran}
                if gran == "5m":
                    f0 = datetime.now(UTC) - timedelta(days=30)
                    if lt:
                        f0 = max(f0, datetime.fromtimestamp(lt / 1000, UTC) - timedelta(hours=1))
                    params["from"] = f0.strftime("%Y-%m-%dT%H:%M:%SZ")
                elif lt:
                    params["from"] = (datetime.fromtimestamp(lt / 1000, UTC) - timedelta(days=1)).strftime("%Y-%m-%d")
                code, j = _kote_get("/api/v1/public/charts/" + cid, key, params)
                time.sleep(0.4)  # سقف: ۳ درخواست در ثانیه
                if code != 200:
                    log("FAIL kote", cid, gran, code, j)
                    if len(_kdiag["errors"]) < 10:
                        _kdiag["errors"].append("%s/%s: %s %s" % (cid, gran, code, str(j)[:80]))
                    gap_add("kote", "kote:%s:%s" % (cid, gran), "HTTP %s" % code)
                    break
                gap_ok("kote:%s:%s" % (cid, gran))
                rows = []
                for d in (j.get("series") or []) if isinstance(j, dict) else []:
                    if not isinstance(d, dict) or d.get("partial") or "t" not in d:
                        continue
                    d = dict(d)
                    try:
                        d["t_label"] = d["t"]
                        d["t"] = any_to_ms(d["t"])
                    except Exception:
                        continue
                    rows.append(d)
                n = append_rows(base, rows)
                if n:
                    log("kote", cid, gran, "+%d" % n)
                if gran != "5m" or n == 0 or last_ts(base) > (time.time() - 900) * 1000:
                    break   # به آخر رسیدیم (یا چیز جدیدی نیست)
    with open(os.path.join(DATA_DIR, "kote", "_diag.json"), "w", encoding="utf-8") as _f:
        json.dump(_kdiag, _f, ensure_ascii=False, indent=1)
    if code != 200:
        log("FAIL kote catalog", code, cat)
        gap_add("kote", "kote:catalog", "HTTP %s" % code)
        return
    gap_ok("kote:catalog")
    os.makedirs(os.path.join(DATA_DIR, "kote"), exist_ok=True)
    with open(os.path.join(DATA_DIR, "kote", "ATTRIBUTION.txt"), "w", encoding="utf-8") as f:
        f.write("Data: Kote Charts — kotecharts.com\nNon-commercial use only, with attribution (license: https://kotecharts.com/license).\n"
                "Chart pages: https://kotecharts.com/c/{chart_id}\n")
    with open(os.path.join(DATA_DIR, "kote", "_catalog.json"), "w", encoding="utf-8") as f:
        json.dump(cat, f)
    charts = cat.get("charts") if isinstance(cat, dict) else None
    avail = {}   # chart_id -> granularities که کاتالوگ خودش اعلام کرده
    if isinstance(charts, list):
        ids = []
        for c in charts:
            if isinstance(c, dict):
                cid_ = c.get("chart_id") or c.get("id")
                if isinstance(cid_, str):
                    ids.append(cid_)
                    avail[cid_] = [g for g in (c.get("available_granularities") or []) if isinstance(g, str)]
            elif isinstance(c, str):
                ids.append(c)
    else:
        ids = []
        _find_ids(cat, ids)
    ids = sorted(set(i for i in ids if isinstance(i, str) and i != "overview"))
    only = env_list("KOTE_CHARTS", "")
    if only:
        ids = [i for i in ids if i in only]
    grans_env = env_list("KOTE_GRANULARITIES", "day,5m")
    log("kote charts:", len(ids))
    _kdiag["charts_found"] = len(ids)
    _kdiag["ids_sample"] = ids[:8]
    _kdiag["attribution"] = "Data: Kote Charts — kotecharts.com (non-commercial use; cite and link https://kotecharts.com/c/{id})"
    for cid in ids:
        # فقط تایم‌فریم‌هایی که خود Kote برای این نمودار اعلام کرده؛ اگر فهرستش خالی بود (نمودار لحظه‌ای)، همان day را یک‌بار می‌گیریم
        grans = [g for g in grans_env if g in avail.get(cid, [])] if avail.get(cid) else (["day"] if cid in avail else grans_env)
        for gran in grans:
            base = os.path.join(DATA_DIR, "kote", cid, gran)
            lt = last_ts(base)
            params = {"granularity": gran}
            if gran == "5m":
                params["from"] = (datetime.now(UTC) - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
            elif lt:
                params["from"] = (datetime.fromtimestamp(lt / 1000, UTC) - timedelta(days=1)).strftime("%Y-%m-%d")
            code, j = _kote_get("/api/v1/public/charts/" + cid, key, params)
            time.sleep(0.4)  # سقف: ۳ درخواست در ثانیه
            if code != 200:
                log("FAIL kote", cid, gran, code, j)
                if len(_kdiag["errors"]) < 10:
                    _kdiag["errors"].append("%s/%s: %s %s" % (cid, gran, code, str(j)[:80]))
                gap_add("kote", "kote:%s:%s" % (cid, gran), "HTTP %s" % code)
                continue
            gap_ok("kote:%s:%s" % (cid, gran))
            rows = []
            for d in (j.get("series") or []) if isinstance(j, dict) else []:
                if not isinstance(d, dict) or d.get("partial") or "t" not in d:
                    continue
                d = dict(d)
                try:
                    d["t_label"] = d["t"]
                    d["t"] = any_to_ms(d["t"])
                except Exception:
                    continue
                rows.append(d)
            n = append_rows(base, rows)
            if n:
                log("kote", cid, gran, "+%d" % n)
    with open(os.path.join(DATA_DIR, "kote", "_diag.json"), "w", encoding="utf-8") as _f:
        json.dump(_kdiag, _f, ensure_ascii=False, indent=1)


# ------------------------------------------- آزمون دسترسی از سرور GitHub (probe)
PROBE_TARGETS = [
    ("binance_fapi", "https://fapi.binance.com/fapi/v1/time"),
    ("binance_spot_api", "https://api.binance.com/api/v3/time"),
    ("binance_data_api", "https://data-api.binance.vision/api/v3/time"),
    ("binance_vision_file", "https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2024-01-02.zip"),
    ("bybit", "https://api.bybit.com/v5/market/time"),
    ("okx", "https://www.okx.com/api/v5/public/time"),
    ("bitget", "https://api.bitget.com/api/v2/public/time"),
    ("coinalyze", "https://api.coinalyze.net/v1/exchanges"),          # 401 یعنی در دسترس (کلید ندارد)
    ("coinmetrics", "https://community-api.coinmetrics.io/v4/reference-data/assets?assets=btc"),
    ("coingecko", "https://api.coingecko.com/api/v3/ping"),
    ("bybit_bytick", "https://api.bytick.com/v5/market/time"),
    ("bybit_public_files", "https://public.bybit.com/"),
    ("binance_vision_option", "https://data.binance.vision/?prefix=data/option/daily/"),
    ("aevo", "https://api.aevo.xyz/time"),
    ("okx_options", "https://www.okx.com/api/v5/public/instruments?instType=OPTION&uly=BTC-USD"),
    ("kraken_futures", "https://futures.kraken.com/derivatives/api/v3/instruments"),
    ("bitmex", "https://www.bitmex.com/api/v1/instrument/active"),
    ("htx_futures", "https://api.hbdm.com/linear-swap-api/v1/swap_contract_info"),
    ("mexc_futures", "https://contract.mexc.com/api/v1/contract/detail"),
    ("bitget_contracts", "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES"),
    ("kucoin_futures", "https://api-futures.kucoin.com/api/v1/contracts/active"),
    ("geckoterminal", "https://api.geckoterminal.com/api/v2/networks"),
    ("dexscreener", "https://api.dexscreener.com/latest/dex/search?q=WETH"),
    ("llama-dexs", "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true"),
    ("llama-fees", "https://api.llama.fi/overview/fees?excludeTotalDataChart=true"),
    ("llama-yields", "https://yields.llama.fi/pools"),
    ("llama-stables", "https://stablecoins.llama.fi/stablecoins?includePrices=false"),
    ("blockchain-info", "https://api.blockchain.info/charts/n-transactions?timespan=5days&format=json"),
    ("blockchair", "https://api.blockchair.com/stats"),
    ("hyperliquid", "https://api.hyperliquid.xyz/info"),
    ("bitget-oi", "https://api.bitget.com/api/v2/mix/market/open-interest?symbol=BTCUSDT&productType=USDT-FUTURES"),
    ("gate-futures", "https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract=BTC_USDT&interval=5m&limit=5"),
    ("deribit", "https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=future"),
    ("tradingview", "https://www.tradingview.com/"),
    ("coinglass_site", "https://www.coinglass.com/"),
]


def probe(_argv=None):
    now = datetime.now(UTC)
    row = {"t": int(now.timestamp() * 1000), "hour": now.hour}
    for name, url in PROBE_TARGETS:
        try:
            r = requests.get(url, headers=UA, timeout=12, stream=True)
            row[name] = r.status_code
            r.close()
        except Exception as e:
            row[name] = "ERR:" + type(e).__name__
    try:  # وب‌سوکت Binance Futures
        import websockets

        async def _ws():
            async with websockets.connect("wss://fstream.binance.com/ws/btcusdt@aggTrade", open_timeout=10):
                return 101
        row["binance_fstream_ws"] = asyncio.run(_ws())
    except Exception as e:
        row["binance_fstream_ws"] = "ERR:" + type(e).__name__ + (":" + str(getattr(e, "status_code", ""))[:3] if hasattr(e, "status_code") else "")
    append_rows(os.path.join(DATA_DIR, "probe", "github", "runs"), [row], dedupe=False)
    log("probe:", json.dumps(row))


def _probe_ok(name, v):
    if isinstance(v, int):
        return (v < 400) or (name == "coinalyze" and v == 401)
    return False


def probe_report(_argv=None):
    base = os.path.join(DATA_DIR, "probe", "github", "runs")
    rows = []
    if os.path.isdir(base):
        for fn in sorted(os.listdir(base)):
            with open(os.path.join(base, fn), encoding="utf-8") as f:
                rows += [json.loads(x) for x in f if x.strip()]
    if not rows:
        print("probe: هنوز دادهای نیست")
        return
    names = [k for k in rows[0].keys() if k not in ("t", "hour")]
    lines = ["probe runs: %d  (از %s تا %s UTC)" % (len(rows), fmt_ms(rows[0]["t"]), fmt_ms(rows[-1]["t"])), "",
             "| target | OK / total | ok % | وضعیت‌های دیده‌شده |", "|---|---|---|---|"]
    for n in names:
        vals = [r.get(n) for r in rows if n in r]
        ok = sum(_probe_ok(n, v) for v in vals)
        seen = {}
        for v in vals:
            seen[str(v)] = seen.get(str(v), 0) + 1
        lines.append("| %s | %d / %d | %.0f%% | %s |" % (n, ok, len(vals), 100.0 * ok / max(1, len(vals)),
                                                         ", ".join("%s×%d" % kv for kv in sorted(seen.items()))))
    lines += ["", "ساعت‌های UTC که هر مقصد کار کرده (فقط مقصدهایی که همیشه OK نبودند):", "",
              "| target | " + " | ".join("%02d" % h for h in range(24)) + " |", "|---|" + "---|" * 24]
    for n in names:
        vals = [(r["hour"], _probe_ok(n, r.get(n))) for r in rows if n in r]
        if all(ok for _h, ok in vals):
            continue
        cells = []
        for h in range(24):
            hv = [ok for hh, ok in vals if hh == h]
            cells.append("-" if not hv else "%d/%d" % (sum(hv), len(hv)))
        lines.append("| %s | " % n + " | ".join(cells) + " |")
    text = "\n".join(lines)
    print(text)
    sp = os.environ.get("GITHUB_STEP_SUMMARY")
    if sp:
        with open(sp, "a", encoding="utf-8") as f:
            f.write("## Probe report\n\n" + text + "\n")


# ---------------------------------- بررسی چارت یک صفحهٔ وب (برای دادهٔ نمایش‌داده‌شده در سایت)
WEBPROBE_JS = """() => {
  const out = {libs: {echarts: typeof window.echarts !== 'undefined', highcharts: typeof window.Highcharts !== 'undefined',
               plotly: typeof window.Plotly !== 'undefined'}, canvases: document.querySelectorAll('canvas').length, charts: []};
  const pick = (d) => Array.isArray(d) ? {n: d.length, first: d.slice(0, 2), last: d.slice(-2)} : {n: 0};
  if (window.echarts) {
    document.querySelectorAll('div,canvas').forEach(el => { try {
      const inst = window.echarts.getInstanceByDom(el);
      if (inst) { const o = inst.getOption();
        out.charts.push({lib: 'echarts', series: (o.series || []).map(s => Object.assign({name: s.name, type: s.type}, pick(s.data))),
                         x: pick(o.xAxis && o.xAxis[0] && o.xAxis[0].data)}); }
    } catch (e) {} });
  }
  if (window.Highcharts && window.Highcharts.charts) {
    window.Highcharts.charts.filter(Boolean).forEach(c => out.charts.push({lib: 'highcharts',
      series: c.series.map(s => ({name: s.name, n: (s.options.data || []).length}))}));
  }
  return out;
}"""


def webprobe(argv):
    if not argv:
        print("usage: python collector.py webprobe <URL>")
        return
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        log("pip install playwright && playwright install --with-deps chromium")
        return
    url = argv[0]
    reqs = []
    with sync_playwright() as p:
        b = p.chromium.launch()
        pg = b.new_page(viewport={"width": 1400, "height": 900})
        pg.on("response", lambda r: reqs.append((r.status, r.request.resource_type, r.url[:150]))
              if r.request.resource_type in ("xhr", "fetch") else None)
        pg.goto(url, wait_until="networkidle", timeout=90000)
        pg.wait_for_timeout(8000)
        info = pg.evaluate(WEBPROBE_JS)
        b.close()
    text = "URL: %s\nXHR/fetch responses: %d\n%s\n\nCHART OBJECTS:\n%s" % (
        url, len(reqs), "\n".join("%s %s %s" % r for r in reqs[:40]), json.dumps(info, indent=1)[:6000])
    print(text)
    sp = os.environ.get("GITHUB_STEP_SUMMARY")
    if sp:
        with open(sp, "a", encoding="utf-8") as f:
            f.write("## webprobe\n\n```\n%s\n```\n" % text)



# --------------------------------------------------------------- FRED (M2 و ماکرو، رایگان)
FRED = "https://api.stlouisfed.org/fred/series/observations"


def fred(_argv=None):
    key = os.environ.get("FRED_API_KEY")
    if not key:
        log("FRED_API_KEY تنظیم نشده؛ fred رد شد (کلید رایگان: https://fred.stlouisfed.org/docs/api/api_key.html)")
        return
    for sid in env_list("FRED_SERIES", "M2SL,WM2NS,WALCL"):
        base = os.path.join(DATA_DIR, "fred", sid, "obs")
        lt = last_ts(base)
        params = {"series_id": sid, "api_key": key, "file_type": "json"}
        if lt:
            params["observation_start"] = (datetime.fromtimestamp(lt / 1000, UTC) - timedelta(days=7)).strftime("%Y-%m-%d")
        r = safe_get(FRED, params)
        time.sleep(0.6)
        if r.status_code != 200:
            log("FAIL fred", sid, r.status_code, r.text[:120])
            gap_add("fred", "fred:" + sid, "HTTP %s" % r.status_code)
            continue
        rows = []
        for o in r.json().get("observations", []):
            try:
                rows.append({"t": any_to_ms(o["date"]), "value": float(o["value"])})
            except (ValueError, KeyError):
                continue  # "." = مقدار ناموجود
        n = append_rows(base, rows)
        gap_ok("fred:" + sid)
        log("fred", sid, "+%d" % n)


# ------------------------------------------------------- CryptoQuant (پلن Basic رایگان)
CQ = "https://api.cryptoquant.com"


def cryptoquant(_argv=None):
    key = os.environ.get("CQ_API_KEY")
    if not key:
        log("CQ_API_KEY تنظیم نشده؛ cryptoquant رد شد")
        return
    assets = env_list("CQ_ASSETS", "btc,eth")
    metrics = env_list("CQ_METRICS", "market-data/funding-rates,market-data/liquidations,market-data/open-interest,"
                       "market-data/taker-buy-sell-stats,market-data/price-ohlcv")
    exchanges = env_list("CQ_EXCHANGES", "binance,bybit,okx")
    for asset in assets:
        for m in metrics:
            needs_ex = not m.endswith(("price-ohlcv", "capitalization"))
            for ex in (exchanges if needs_ex else [None]):
                params = {"window": "day", "limit": 100}
                if ex:
                    params["exchange"] = ex
                gkey = "cryptoquant:%s:%s:%s" % (asset, m, ex)
                r = safe_get("%s/v1/%s/%s" % (CQ, asset, m), params, {"Authorization": "Bearer " + key})
                time.sleep(6.5)  # سقف Basic: ۱۰ درخواست در دقیقه
                if r.status_code != 200:
                    log("FAIL cryptoquant", asset, m, ex, r.status_code, r.text[:120])
                    gap_add("cryptoquant", gkey, "HTTP %s" % r.status_code)
                    continue
                data = ((r.json().get("result") or {}).get("data")) or []
                rows = []
                for d in data:
                    tk = next((k for k in ("datetime", "date", "start_time", "time") if k in d), None)
                    if tk:
                        d = dict(d)
                        try:
                            d["t"] = any_to_ms(d[tk])
                            rows.append(d)
                        except Exception:
                            pass
                base = os.path.join(DATA_DIR, "cryptoquant", asset, m.replace("/", "_"), ex or "all", "day")
                n = append_rows(base, rows)
                gap_ok(gkey)
                if n:
                    log("cryptoquant", asset, m, ex, "+%d" % n)


# ---------------------------------------------------------------------- Dune (دستی)
def dune(_argv=None):
    key = os.environ.get("DUNE_API_KEY")
    qids = env_list("DUNE_QUERY_IDS", "")
    if not key or not qids:
        log("DUNE_API_KEY و DUNE_QUERY_IDS لازم است؛ dune رد شد")
        return
    for qid in qids:
        offset, rows_all = 0, []
        while True:
            r = safe_get("https://api.dune.com/api/v1/query/%s/results" % qid,
                         {"limit": 1000, "offset": offset}, {"X-Dune-API-Key": key})
            if r.status_code != 200:
                log("FAIL dune", qid, r.status_code, r.text[:160])
                gap_add("dune", "dune:" + qid, "HTTP %s" % r.status_code)
                break
            j = r.json()
            rows = (j.get("result") or {}).get("rows") or []
            rows_all += rows
            nxt = j.get("next_offset")
            if nxt is None or not rows:
                gap_ok("dune:" + qid)
                break
            offset = nxt
        stamp = int(time.time() * 1000)
        base = os.path.join(DATA_DIR, "dune", qid, "snapshot")
        n = append_rows(base, [{"t": stamp, "row": r_} for r_ in rows_all], dedupe=False)
        log("dune", qid, "+%d rows (snapshot)" % n)


# ----------------------------------------------------- Google BigQuery (دادهٔ عمومی بلاک‌چین)
BQ_SQL = """
SELECT UNIX_MILLIS(TIMESTAMP_TRUNC(timestamp, HOUR)) AS t, COUNT(*) AS blocks,
       SUM(transaction_count) AS tx_count, SUM(size) AS bytes
FROM `bigquery-public-data.crypto_bitcoin.blocks`
WHERE timestamp >= TIMESTAMP_MILLIS(@since) AND timestamp < TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), HOUR)
GROUP BY t ORDER BY t
"""


EXCHANGE_NAMES = ["binance", "coinbase", "kraken", "kucoin", "okx", "okex", "bitfinex", "bitstamp", "huobi", "htx", "gate-io", "gate", "bybit", "crypto-com", "cryptocom",
                  "gemini", "bittrex", "poloniex", "mexc", "ftx", "bitget", "upbit", "bithumb", "coincheck", "liquid", "bitmex", "deribit", "whitebit", "lbank",
                  "bitmart", "bingx", "phemex", "probit", "hitbtc", "bitpanda", "bitso", "coinone", "korbit", "zb", "bkex", "digifinex", "ascendex"]


def labels(_argv=None):
    """
    برچسب آدرس‌ها (صرافی/نهنگ/...) از منابع مجازی که خودتان در labels_sources.json می‌گذارید (فقط منابع رایگان و قانونی: فهرست‌های رسمی Proof-of-Reserves
    صرافی‌ها، مجموعه‌های متن‌باز با مجوز روشن). هر ورودی: {"name","url","format":"json|csv","chain":"ethereum|bitcoin","category":"exchange","address_field","label_field","items_key"}
    خروجی: data/labels/<name>.json ← فهرست {address,label,chain,category}. بعد از آن BigQuery خودش جریان ورودی/خروجی صرافی‌ها را برای USDT/USDC/DAI/ETH می‌سازد.
    """
    path = os.environ.get("LABEL_SOURCES_FILE", "labels_sources.json")
    if not os.path.exists(path):
        log("labels: فایل", path, "نیست؛ رد شد")
        return
    with open(path, encoding="utf-8") as f:
        sources = json.load(f)
    os.makedirs(os.path.join(DATA_DIR, "labels"), exist_ok=True)
    for src in sources:
        try:
            r = safe_get(src["url"], {})
            time.sleep(1.0)
            if r.status_code != 200:
                gap_add("labels", "labels:%s" % src["name"], "HTTP %s" % r.status_code)
                continue
            items = []
            if src.get("format", "json") == "csv":
                items = list(csv.DictReader(io.StringIO(r.text)))
            else:
                j = r.json()
                if src.get("items_key"):
                    j = j[src["items_key"]]
                if isinstance(j, dict):
                    items = [dict(v, **{src.get("address_field", "address"): k}) if isinstance(v, dict) else {src.get("address_field", "address"): k, src.get("label_field", "label"): v} for k, v in j.items()]
                else:
                    items = j
            ex_names = set(x.lower() for x in (src.get("exchange_names") or EXCHANGE_NAMES))
            out = []
            for it in items:
                a_ = str(it.get(src.get("address_field", "address"), "")).strip()
                if not a_:
                    continue
                labs_ = [str(x).lower() for x in (it.get("labels") or [])] if isinstance(it.get("labels"), list) else []
                name_ = str(it.get(src.get("label_field", "label")) or it.get("name") or (labs_[0] if labs_ else src["name"]))
                cat = src.get("category") or "other"
                if cat == "auto":
                    low = name_.lower()
                    cat = "exchange" if (any(l in ex_names for l in labs_) or any(low.startswith(n) for n in ex_names)) else (labs_[0] if labs_ else "other")
                out.append({"address": a_.lower() if src.get("chain", "ethereum") == "ethereum" else a_, "label": name_[:80],
                            "chain": src.get("chain", "ethereum"), "category": cat})
            with open(os.path.join(DATA_DIR, "labels", src["name"] + ".json"), "w", encoding="utf-8") as f:
                json.dump(out, f, separators=(",", ":"))
            gap_ok("labels:%s" % src["name"])
            log("labels", src["name"], len(out))
        except Exception as e:
            log("labels FAIL", src.get("name"), repr(e)[:120])


def _bq_label_queries():
    """از فهرست آدرس‌های صرافی (data/labels/*.json با chain=ethereum و category=exchange) کوئری ساعتی ورودی/خروجی/جریان خالص می‌سازد."""
    ld = os.path.join(DATA_DIR, "labels")
    addrs = set()
    if os.path.isdir(ld):
        for fn in os.listdir(ld):
            if fn.endswith(".json"):
                try:
                    for it in json.load(open(os.path.join(ld, fn), encoding="utf-8")):
                        if it.get("chain") == "ethereum" and it.get("category") == "exchange" and str(it.get("address", "")).startswith("0x"):
                            addrs.add(it["address"].lower())
                except Exception:
                    pass
    if not addrs:
        return []
    addrs = sorted(addrs)[:5000]
    qs = []
    for nm, tok, dec in (("usdt", "0xdac17f958d2ee523a2206206994597c13d831ec7", 6), ("usdc", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 6), ("dai", "0x6b175474e89094c44da98b954eedeac495271d0f", 18)):
        qs.append({"name": "eth_exchange_flow_%s" % nm, "label": "1h", "step_ms": 3600000, "start_days": 30, "max_gb": 200, "array_params": {"addrs": addrs},
                   "sql": ("SELECT UNIX_MILLIS(TIMESTAMP_TRUNC(block_timestamp, HOUR)) AS t, "
                           "SUM(IF(to_address IN UNNEST(@addrs) AND from_address NOT IN UNNEST(@addrs), SAFE_CAST(value AS NUMERIC), 0)) / %d AS inflow, "
                           "SUM(IF(from_address IN UNNEST(@addrs) AND to_address NOT IN UNNEST(@addrs), SAFE_CAST(value AS NUMERIC), 0)) / %d AS outflow "
                           "FROM `bigquery-public-data.crypto_ethereum.token_transfers` WHERE block_timestamp >= TIMESTAMP_MILLIS(@since) "
                           "AND block_timestamp < TIMESTAMP_TRUNC(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 48 HOUR), HOUR) AND token_address = '%s' "
                           "AND (to_address IN UNNEST(@addrs) OR from_address IN UNNEST(@addrs)) GROUP BY t ORDER BY t") % (10 ** dec, 10 ** dec, tok)})
    return qs


def _bq_discover(client, bq):
    """
    همهٔ دیتاست‌های crypto_* و goog_blockchain_* در bigquery-public-data را پیدا می‌کند، «تازگی» هر جدول را (metadata رایگان) در
    data/bigquery/_catalog.json می‌نویسد و برای جدول‌های پارتیشن‌شده با block_timestamp که در ۴۰۰ روز اخیر به‌روز شده‌اند، کوئری شمارش
    روزانه و ساعتی می‌سازد. (کپی خام همهٔ جدول‌ها ده‌ها ترابایت است و عملی نیست؛ برای یک جدول خاص کوئری دلخواه به bq_queries.json اضافه کنید.)
    """
    if os.environ.get("BQ_DISCOVER", "1") != "1":
        return []
    cat, qs = {}, []
    now = datetime.now(UTC)
    for ds in client.list_datasets(project="bigquery-public-data"):
        did = ds.dataset_id
        if not (did.startswith("crypto_") or did.startswith("goog_blockchain_")):
            continue
        try:
            tbs = list(client.list_tables("bigquery-public-data.%s" % did))
        except Exception as e:   # یک دیتاست خراب (مثلاً بدون دسترسی) نباید کل کشف را متوقف کند
            cat.setdefault(did, {})["_error"] = repr(e)[:120]
            continue
        for tb in tbs:
            try:
                t = client.get_table(tb.reference)
            except Exception as e:
                cat.setdefault(did, {})[tb.table_id] = {"error": repr(e)[:80]}
                continue
            cols = [f.name for f in t.schema]
            part = getattr(getattr(t, "time_partitioning", None), "field", None)
            age_d = (now - t.modified).days if t.modified else None
            cat.setdefault(did, {})[t.table_id] = {"rows": t.num_rows, "gb": round((t.num_bytes or 0) / 1e9, 2),
                                                  "modified": t.modified.isoformat() if t.modified else None, "age_days": age_d,
                                                  "has_block_timestamp": "block_timestamp" in cols, "partition_field": part, "columns": cols[:60]}
            if "block_timestamp" in cols and part == "block_timestamp" and age_d is not None and age_d <= 400:
                for label, unit, step, sd in (("day", "DAY", 86400000, 365), ("1h", "HOUR", 3600000, 30)):
                    qs.append({"name": "%s__%s" % (did, t.table_id), "label": label, "step_ms": step, "start_days": sd, "max_gb": float(os.environ.get("BQ_DISCOVER_MAX_GB", "30")),
                               "sql": "SELECT UNIX_MILLIS(TIMESTAMP_TRUNC(block_timestamp, %s)) AS t, COUNT(*) AS n FROM `bigquery-public-data.%s.%s` WHERE block_timestamp >= TIMESTAMP_MILLIS(@since) AND block_timestamp < TIMESTAMP_TRUNC(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 48 HOUR), %s) GROUP BY t ORDER BY t" % (unit, did, t.table_id, unit)})
    os.makedirs(os.path.join(DATA_DIR, "bigquery"), exist_ok=True)
    with open(os.path.join(DATA_DIR, "bigquery", "_catalog.json"), "w", encoding="utf-8") as f:
        json.dump({"utc": now.strftime("%Y-%m-%d %H:%M"), "datasets": cat}, f, indent=1)
    log("bigquery discover: %d دیتاست، %d کوئری خودکار" % (len(cat), len(qs)))
    return qs


def _bq_usage(client):
    """
    مصرف ماه جاری BigQuery (بایت‌های «billed» همهٔ کوئری‌ها در این پروژه) را از INFORMATION_SCHEMA می‌خواند.
    سهمیهٔ رایگان: ۱ ترابایت پردازش کوئری در ماه (هر ماه تقویمی تجدید می‌شود، نه یک‌بار برای همیشه؛ ذخیره‌سازی ۱۰ گیگ جدا).
    خروجی: data/bigquery/_usage.json؛ اگر ≥ BQ_ALERT_PCT (۸۰٪) باشد Issue باز می‌کند؛ اگر ≥ BQ_STOP_PCT (۹۰٪) باشد کوئری‌ها اجرا نمی‌شوند.
    """
    limit_tb = float(os.environ.get("BQ_MONTHLY_TB", "1"))
    loc = os.environ.get("BQ_REGION", "us")
    sql = ("SELECT IFNULL(SUM(total_bytes_billed), 0) AS b, COUNT(*) AS n FROM `region-%s`.INFORMATION_SCHEMA.JOBS_BY_PROJECT "
           "WHERE creation_time >= TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MONTH) AND job_type = 'QUERY' AND state = 'DONE'" % loc)
    try:
        r = list(client.query(sql).result())[0]
        used_tb = float(r["b"]) / 1024 ** 4
        rec = {"utc": datetime.now(UTC).strftime("%Y-%m-%d %H:%M"), "month": datetime.now(UTC).strftime("%Y-%m"), "queries": int(r["n"]),
               "billed_tb": round(used_tb, 4), "limit_tb": limit_tb, "percent": round(100.0 * used_tb / limit_tb, 1)}
    except Exception as e:
        log("bq usage unavailable:", repr(e)[:160])
        return None
    os.makedirs(os.path.join(DATA_DIR, "bigquery"), exist_ok=True)
    with open(os.path.join(DATA_DIR, "bigquery", "_usage.json"), "w", encoding="utf-8") as f:
        json.dump(rec, f, indent=1)
    log("bigquery usage:", rec)
    if rec["percent"] >= float(os.environ.get("BQ_ALERT_PCT", "80")) and os.environ.get("GH_TOKEN"):
        title = "bigquery: مصرف سهمیهٔ ماه %s به %.0f٪ رسید" % (rec["month"], rec["percent"])
        code, out = _sh(["gh", "issue", "list", "--state", "open", "--search", "bigquery: مصرف in:title", "--json", "title"])
        if title not in out:
            _sh(["gh", "issue", "create", "--title", title, "--body", json.dumps(rec, ensure_ascii=False, indent=1)])
    return rec


def _bq_run_queries(client, bq):
    """
    کوئری‌های دلخواه از bq_queries.json (BQ_QUERIES_FILE): لیست {name, sql, step_ms=86400000, label="day", start_days=365}.
    SQL باید ستون t (میلی‌ثانیه) بدهد و از پارامتر @since (میلی‌ثانیه) برای فیلتر زمان استفاده کند. سقف هزینه: BQ_MAX_GB (پیش‌فرض ۵۰ گیگ اسکن).
    خروجی: data/bigquery/<name>/<label>/ .  دادهٔ عمومی BigQuery برای هر ماه ۱ ترابایت کوئری رایگان دارد.
    """
    path = os.environ.get("BQ_QUERIES_FILE", "bq_queries.json")
    rec = _bq_usage(client)
    if rec and rec["percent"] >= float(os.environ.get("BQ_STOP_PCT", "90")):
        log("bigquery: سهمیهٔ ماه %.0f٪ مصرف شده؛ این دور اجرا نمی‌شود" % rec["percent"])
        return
    run_budget = float(os.environ.get("BQ_RUN_MAX_GB", "300")) * 1e9
    spent = 0.0
    queries = []
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            queries = json.load(f)
    queries += _bq_label_queries()
    try:
        queries += _bq_discover(client, bq)
    except Exception as e:
        log("FAIL bigquery discover:", repr(e)[:200])
    dl = time.time() + 60 * float(os.environ.get("BQ_MAX_MINUTES", "60"))
    for q in queries:
        if time.time() > dl:
            log("bigquery: زمان تمام شد؛ اجرای بعدی ادامه می‌دهد")
            break
        try:
            name, label = q["name"], q.get("label", "day")
            step = int(q.get("step_ms", 86400000))
            base = os.path.join(DATA_DIR, "bigquery", name, label)
            lt = last_ts(base)
            since = lt + step if lt else int((time.time() - 86400 * float(q.get("start_days", 365))) * 1000) // step * step
            if since + step > time.time() * 1000:
                continue   # هنوز دورهٔ کاملی نگذشته
            qparams = [bq.ScalarQueryParameter("since", "INT64", since)]
            for pn, pv in (q.get("array_params") or {}).items():
                qparams.append(bq.ArrayQueryParameter(pn, "STRING", pv))
            cfg = bq.QueryJobConfig(query_parameters=qparams,
                                    maximum_bytes_billed=int(float(q.get("max_gb", os.environ.get("BQ_MAX_GB", "50"))) * 1e9))
            job = client.query(q["sql"], job_config=cfg)
            rows = [dict(r) for r in job.result()]
            spent += float(getattr(job, "total_bytes_billed", 0) or 0)
            if spent > run_budget:
                log("bigquery: سقف مصرف این دور (%.0f GB) رسید؛ ادامه در اجرای بعدی" % (run_budget / 1e9))
                break
            for r in rows:
                r["t"] = int(r["t"])
                for k, v in list(r.items()):
                    if hasattr(v, "is_integer") or type(v).__name__ == "Decimal":
                        r[k] = float(v)
            n = append_rows(base, rows)
            gap_ok("bigquery:" + name)
            log("bigquery", name, "+%d" % n)
        except Exception as e:
            log("FAIL bigquery", q.get("name"), repr(e)[:200])
            gap_add("bigquery", "bigquery:%s" % q.get("name"), repr(e))


def bigquery(_argv=None):
    sa = os.environ.get("GCP_SA_JSON")
    if not sa:
        log("GCP_SA_JSON (کلید Service Account) تنظیم نشده؛ bigquery رد شد")
        return
    try:
        from google.cloud import bigquery as bq
        from google.oauth2 import service_account
    except ImportError:
        log("pip install google-cloud-bigquery")
        return
    creds = service_account.Credentials.from_service_account_info(json.loads(sa))
    client = bq.Client(credentials=creds, project=creds.project_id)
    _bq_run_queries(client, bq)
    base = os.path.join(DATA_DIR, "bigquery", "crypto_bitcoin_blocks", "1h")
    lt = last_ts(base)
    cfg = bq.QueryJobConfig(query_parameters=[bq.ScalarQueryParameter("since", "INT64", lt + 3600000 if lt else 0)])
    try:
        rows = [dict(r) for r in client.query(os.environ.get("BQ_SQL") or BQ_SQL, job_config=cfg).result()]
    except Exception as e:
        log("FAIL bigquery", repr(e)[:200])
        gap_add("bigquery", "bigquery:blocks", repr(e))
        return
    for r in rows:
        r["t"] = int(r["t"])
    n = append_rows(base, rows)
    gap_ok("bigquery:blocks")
    log("bigquery +%d" % n)


# --------------------------------- خواندن عددهای چارت ECharts از یک صفحهٔ وب (webchart)
WEBCHART_JS = """() => {
  if (!window.echarts) return {error: 'echarts not found', highcharts: typeof window.Highcharts !== 'undefined'};
  const out = [], seen = new Set();
  document.querySelectorAll('div,canvas').forEach(el => { try {
    const inst = window.echarts.getInstanceByDom(el);
    if (inst && !seen.has(inst)) { seen.add(inst); const o = inst.getOption();
      out.push({title: (o.title && o.title[0] && o.title[0].text) || '',
                x: (o.xAxis && o.xAxis[0] && o.xAxis[0].data) || null,
                series: (o.series || []).map(s => ({name: s.name || '', type: s.type || '', data: s.data || []}))}); }
  } catch (e) {} });
  return {charts: out};
}"""


def _resolve_urls(args):
    """آدرس‌ها: آرگومان‌ها یا WEB_URLS؛ جداشده با کاما. ورودی‌های @مسیر = فایل متنی (هر خط یک آدرس)."""
    toks = []
    for a in (args or []):
        toks += [u.strip() for u in str(a).split(",") if u.strip()]
    if not toks:
        toks = env_list("WEB_URLS", "")
    out = []
    for t in toks:
        if t.startswith("@"):
            try:
                with open(t[1:], encoding="utf-8") as f:
                    out += [ln.strip() for ln in f if ln.strip() and not ln.startswith("#")]
            except OSError:
                log("فایل فهرست آدرس پیدا نشد:", t[1:])
        else:
            out.append(t)
    seen, res = set(), []
    for u in out:
        if u not in seen:
            seen.add(u)
            res.append(u)
    return res


def _slug(s):
    import re
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(s)).strip("_")[:60] or "x"


WEBTABLE_JS = """() => {
  const out = [];
  document.querySelectorAll('table').forEach((tb, i) => {
    const rows = [...tb.querySelectorAll('tr')].map(tr => [...tr.querySelectorAll('th,td')].map(c => (c.innerText || '').trim()));
    if (rows.length) out.push({i: i, rows: rows.slice(0, 3000)});
  });
  return out;
}"""

TIME_KEYS = ("t", "time", "timestamp", "createTime", "date", "ts", "ctime", "tm", "added")


def _json_series(obj, found, path="$", depth=0):
    """در یک JSON دنبال لیست‌های سری زمانی (دیکشنری‌هایی با کلید زمان) می‌گردد."""
    if depth > 6:
        return
    if isinstance(obj, list):
        if len(obj) >= 3 and all(isinstance(x, dict) for x in obj[:3]) and any(k in obj[0] for k in TIME_KEYS):
            found.append((path, obj))
        elif len(obj) >= 3 and all(isinstance(x, (list, tuple)) and len(x) >= 2 and isinstance(x[0], (int, float)) for x in obj[:3]):
            found.append((path, [{"t": x[0], "v": list(x[1:])} for x in obj]))
        else:
            for i, v in enumerate(obj[:50]):
                _json_series(v, found, "%s[%d]" % (path, i), depth + 1)
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _json_series(v, found, "%s.%s" % (path, k), depth + 1)


def _tables_to_records(tables):
    """جدول‌های صفحه را به رکوردهای {ستون: مقدار} تبدیل می‌کند (جدول سرستون جدا از بدنه هم پشتیبانی می‌شود)."""
    out, pending = [], None
    for tb in tables:
        rows = [r for r in tb["rows"] if any(c for c in r)]
        if not rows:
            continue
        if len(rows) == 1:
            pending = rows[0]  # احتمالاً فقط سرستون
            continue
        if pending and len(pending) == len(rows[0]):
            head, body = pending, rows
        else:
            head, body = rows[0], rows[1:]
        pending = None
        names, seen = [], {}
        for j, h in enumerate(head):
            h = (h or "col%d" % j).replace("\n", " ").strip()
            seen[h] = seen.get(h, 0) + 1
            names.append(h if seen[h] == 1 else "%s_%d" % (h, seen[h]))
        for r in body:
            if len(r) == len(names):
                out.append((tb["i"], dict(zip(names, r))))
    return out


def webscan(argv):
    """
    باز کردن یک یا چند صفحهٔ وب (آدرس‌ها با کاما یا چند آرگومان؛ یا WEB_URLS) با مرورگر بدون‌سر و ذخیرهٔ هرچه خواندنی است:
      ۱) نمودارهای ECharts/Highcharts (عدد خود سری، نه تصویر)
      ۲) جدول‌های صفحه (مثلاً جدول همهٔ ارزها) به‌صورت عکس لحظه‌ای با زمان
      ۳) پاسخ‌های JSON سادهٔ شبکه که سری زمانی دارند (پاسخ رمزگذاری‌شده فقط ثبت می‌شود، رمزگشایی نمی‌شود)
    همیشه data/web/<site>/diag_latest.json را هم می‌نویسد تا ببینیم صفحه چه ساختاری دارد.
    ⚠️ قبل از استفاده، شرایط استفادهٔ سایت را بخوانید. Coinglass («scrape, crawl, or extract data in bulk without permission» ممنوع)
    و Dune (ربات/اسکرپر ممنوع) این کار را منع کرده‌اند؛ این ابزار را فقط روی سایت‌هایی استفاده کنید که اجازه داده‌اند.
    """
    urls = _resolve_urls(argv)
    if not urls:
        print("usage: python collector.py webchart <URL[,URL2,...]>   یا WEB_URLS")
        return
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        log("pip install playwright && playwright install --with-deps chromium")
        return
    for url in urls:
        try:
            _webscan_one(sync_playwright, url)
        except Exception as e:
            log("FAIL webscan", url, repr(e)[:200])
            gap_add("web", "web:" + _slug(url), repr(e))


def _webscan_one(sync_playwright, url):
    site = _slug(url.split("://", 1)[-1])
    xhr = []
    with sync_playwright() as p:
        b = p.chromium.launch()
        ctx = b.new_context(viewport={"width": 1600, "height": 1200},
                            user_agent="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")
        pg = ctx.new_page()

        def on_resp(r):
            try:
                if r.request.resource_type in ("xhr", "fetch"):
                    ct = r.headers.get("content-type", "")
                    body = None
                    if "json" in ct or "text" in ct:
                        try:
                            body = r.text()
                        except Exception:
                            body = None
                    xhr.append({"url": r.url, "status": r.status, "ct": ct[:40], "body": body})
            except Exception:
                pass
        pg.on("response", on_resp)
        pg.goto(url, wait_until="networkidle", timeout=90000)
        pg.wait_for_timeout(6000)
        for label in ("Decline", "Reject", "Accept"):  # بستن پنجرهٔ کوکی تا روی محتوا را نپوشاند
            try:
                pg.get_by_role("button", name=label).first.click(timeout=2500)
                break
            except Exception:
                pass
        pg.wait_for_timeout(2000)
        try:  # تصویر بالای صفحه (قبل از اسکرول) برای تشخیص بلاک/چالش؛ در GitHub به‌صورت Artifact قابل‌دانلود است
            os.makedirs("webshots", exist_ok=True)
            pg.screenshot(path=os.path.join("webshots", site + ".png"), full_page=False)
            if os.environ.get("WEB_SHOT_KEEP") == "1":  # یک تصویر JPEG فشرده در روز داخل مخزن
                sd = os.path.join(DATA_DIR, "web", site, "shots")
                os.makedirs(sd, exist_ok=True)
                day = datetime.now(UTC).strftime("%Y%m%d")
                if not any(fn.startswith(day) for fn in os.listdir(sd)):
                    pg.screenshot(path=os.path.join(sd, datetime.now(UTC).strftime("%Y%m%d_%H%M") + ".jpg"),
                                  type="jpeg", quality=55, full_page=True)
        except Exception:
            pass
        pg.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        pg.wait_for_timeout(4000)
        charts = pg.evaluate(WEBCHART_JS)
        tables = pg.evaluate(WEBTABLE_JS)
        title = pg.title()
        b.close()
    now_ms = int(time.time() * 1000)
    new = {"echarts": 0, "tables": 0, "xhr": 0}
    # --- ۱) چارت‌ها ---
    chart_list = charts.get("charts", []) if isinstance(charts, dict) else []
    for ci, ch in enumerate(chart_list):
        xs = ch.get("x")
        for s in ch.get("series", []):
            rows = []
            for i, d in enumerate(s.get("data", [])):
                if isinstance(d, dict) and "value" in d:
                    d = d["value"]
                try:
                    if isinstance(d, (list, tuple)) and len(d) >= 2:
                        t, v = any_to_ms(d[0]), (d[1:] if len(d) > 2 else d[1])
                    elif xs and i < len(xs):
                        t, v = any_to_ms(xs[i]), d
                    else:
                        continue
                except Exception:
                    continue
                rows.append({"t": t, "v": v})
            base = os.path.join(DATA_DIR, "web", site, "chart%d_%s" % (ci, _slug(ch.get("title"))), _slug(s.get("name") or s.get("type")))
            new["echarts"] += append_rows(base, rows)
    # --- ۲) جدول‌ها ---
    recs = _tables_to_records(tables if isinstance(tables, list) else [])
    by_t = {}
    for ti, rec in recs:
        by_t.setdefault(ti, []).append({"t": now_ms, "cells": rec})
    for ti, rows in by_t.items():
        new["tables"] += append_rows(os.path.join(DATA_DIR, "web", site, "table%d" % ti, "snap"), rows, dedupe=False)
    # --- ۳) پاسخ‌های JSON ---
    xhr_diag = []
    for x in xhr:
        enc = False
        body = x.get("body")
        info = {"url": x["url"][:200], "status": x["status"], "ct": x["ct"], "len": len(body) if body else 0}
        if body and "/_next/data/" in x["url"]:  # JSON ساده‌ی خود صفحه (SSR)؛ فقط برای همین صفحه نگه‌دار
            leaf = url.rstrip("/").rsplit("/", 1)[-1].lower() + ".json"
            if x["url"].split("?")[0].lower().endswith("/" + leaf) and len(body) < 3_000_000:
                nd = os.path.join(DATA_DIR, "web", site, "nextdata")
                os.makedirs(nd, exist_ok=True)
                hh = hashlib.sha1(body.encode("utf-8", "ignore")).hexdigest()[:10]
                if not any(fn.endswith(hh + ".json") for fn in os.listdir(nd)):
                    with open(os.path.join(nd, datetime.now(UTC).strftime("%Y%m%d_%H%M") + "_" + hh + ".json"), "w", encoding="utf-8") as f:
                        f.write(body)
                    new["xhr"] += 1
        if body:
            try:
                j = json.loads(body)
                if isinstance(j, dict) and isinstance(j.get("data"), str) and len(j["data"]) > 40:
                    enc = True  # داده رمزگذاری‌شده؛ فقط ثبت می‌شود
                found = []
                _json_series(j, found)
                for pth, lst in found[:5]:
                    rows = []
                    for d in lst:
                        tk = next((k for k in TIME_KEYS if k in d), None)
                        if tk is None:
                            continue
                        try:
                            dd = dict(d)
                            dd["t"] = any_to_ms(d[tk])
                            rows.append(dd)
                        except Exception:
                            pass
                    base = os.path.join(DATA_DIR, "web", site, "xhr", _slug(x["url"].split("?")[0].split("//", 1)[-1])[-50:] + "_" + _slug(pth)[-20:])
                    new["xhr"] += append_rows(base, rows)
                info["series_found"] = len(found)
            except Exception:
                info["json"] = False
        info["encrypted"] = enc
        xhr_diag.append(info)
    diag = {"url": url, "title": title, "utc": datetime.now(UTC).strftime("%Y-%m-%d %H:%M"),
            "echarts_found": bool(chart_list), "charts": len(chart_list),
            "charts_raw": charts if not chart_list else "ok",
            "tables": len(tables) if isinstance(tables, list) else 0, "table_records": len(recs),
            "xhr_count": len(xhr), "xhr": xhr_diag[:60], "new_rows": new}
    os.makedirs(os.path.join(DATA_DIR, "web", site), exist_ok=True)
    with open(os.path.join(DATA_DIR, "web", site, "diag_latest.json"), "w", encoding="utf-8") as f:
        json.dump(diag, f, ensure_ascii=False, indent=1)
    log("webscan", url, "charts=%d tables=%d(records %d) xhr=%d new=%s" % (
        len(chart_list), diag["tables"], len(recs), len(xhr), new))


webchart = webscan  # نام قدیمی (در run-mode.txt و data.yml)


# --------------------------------------------------------------------- retry
# ------------------------------------------------ Pollerهای دقیقه‌ای/۵ دقیقه‌ای: OI همهٔ قراردادهای OKX و خلاصهٔ آپشن‌های Deribit
_POLL_LAST = {}


def _poll_write(src, items):
    """items: [(rel, row)]؛ هر rel در هر t فقط یک بار نوشته می‌شود."""
    pairs = []
    for rel, row in items:
        if _POLL_LAST.get(rel, 0) < row["t"]:
            _POLL_LAST[rel] = row["t"]
            pairs.append((rel, [row]))
    if pairs:
        _bulk_write_multi(src, pairs)
    return len(pairs)


def _poll_okx_oi():
    r = safe_get("https://www.okx.com/api/v5/public/open-interest", {"instType": "SWAP"})
    if r.status_code != 200:
        return 0
    items = []
    for d in r.json().get("data", []):
        try:
            t = int(d["ts"]) // 60000 * 60000
            row = {"t": t, "oi": float(d["oi"]), "oi_ccy": float(d["oiCcy"])}
            if d.get("oiUsd") not in (None, ""):
                row["oi_usd"] = float(d["oiUsd"])
            items.append(("okx_poll/open_interest/%s/1m" % d["instId"], row))
        except Exception:
            pass
    return _poll_write("okx_poll", items)


def _poll_deribit():
    n = 0
    for cur in env_list("DERIBIT_CURRENCIES", "BTC,ETH,SOL,XRP"):
        r = safe_get("https://www.deribit.com/api/v2/public/get_book_summary_by_currency", {"currency": cur, "kind": "option"})
        time.sleep(0.3)
        if r.status_code != 200:
            continue
        items = []
        t = int(time.time()) // 300 * 300 * 1000
        for d in r.json().get("result", []):
            try:
                row = {"t": t}
                for k in ("mark_price", "mark_iv", "open_interest", "volume", "volume_usd", "underlying_price", "bid_price", "ask_price", "interest_rate"):
                    if d.get(k) is not None:
                        row[k] = float(d[k])
                items.append(("deribit/option_%s/%s/5m" % (cur.lower(), d["instrument_name"]), row))
            except Exception:
                pass
        n += _poll_write("deribit", items)
    return n


def deribit_history_loop(t_end):
    """
    تاریخچهٔ کامل معاملات آپشن Deribit (API عمومی رایگان) از DERIBIT_START (پیش‌فرض ۲۰۱۶-۰۳-۰۱) تا امروز و ادامه تا آینده.
    مسیر: deribit_trades/option_<cur>/<ابزار>/trade ؛ مکان‌نما (آخرین timestamp هر ارز) در data/_lt/deribit_trades.cur.json
    """
    cur_m = _lt_map("deribit_trades.cur")
    start_default = int(datetime.strptime(os.environ.get("DERIBIT_START", "2016-03-01"), "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1000)
    window = int(float(os.environ.get("DERIBIT_WINDOW_HOURS", "24")) * 3600 * 1000)
    total = 0
    while time.time() < t_end:
        progressed = False
        for cur in env_list("DERIBIT_CURRENCIES", "BTC,ETH,SOL,XRP"):
            if time.time() > t_end:
                break
            e = cur_m.get(cur)
            frm = (int(e[0]) + 1) if e else start_default
            now_ms = int(time.time() * 1000)
            if frm >= now_ms - 60000:
                continue
            to = min(frm + window, now_ms)
            r = safe_get("https://www.deribit.com/api/v2/public/get_last_trades_by_currency_and_time",
                         {"currency": cur, "kind": "option", "start_timestamp": frm, "end_timestamp": to, "count": 1000, "sorting": "asc", "include_old": "true"})
            time.sleep(0.15)
            if r.status_code != 200:
                continue
            res = r.json().get("result") or {}
            trades = res.get("trades") or []
            pairs = {}
            for d in trades:
                try:
                    row = {"t": int(d["timestamp"]), "trade_id": d["trade_id"], "p": float(d["price"]), "amt": float(d["amount"]), "dir": d["direction"]}
                    for k in ("iv", "index_price", "mark_price", "underlying_price"):
                        if d.get(k) is not None:
                            row[k] = float(d[k])
                    pairs.setdefault("deribit_trades/option_%s/%s/trade" % (cur.lower(), d["instrument_name"]), []).append(row)
                except Exception:
                    pass
            if pairs:
                _bulk_write_multi("deribit_trades", list(pairs.items()))
                total += sum(len(v) for v in pairs.values())
            last = max((int(d["timestamp"]) for d in trades), default=None)
            if res.get("has_more") and last is not None:
                new_last = last - 1 if last > frm else last   # ادامه از همان میلی‌ثانیه؛ تکراری‌ها با trade_id هنگام ادغام حذف می‌شوند
            else:
                new_last = to
            with _BULK_LOCK:
                m = cur_m.get(cur)
                cur_m[cur] = [new_last, m[1] if m else frm, (m[2] if m else 0) + len(trades)]
                _LT_DIRTY[0] += 1
            progressed = True
        if not progressed:
            time.sleep(60)
    log("deribit-history تمام شد، ردیف:", total)


def poll_loop(t_end):
    """هر ۶۰ ثانیه OI همهٔ SWAPهای OKX؛ هر ۵ دقیقه خلاصهٔ همهٔ آپشن‌های Deribit. (ساختار پاسخ‌ها فقط با ماک تست شده؛ خطاها در لاگ.)"""
    next_okx = next_der = next_bc = 0.0
    cnt = {"okx": 0, "deribit": 0, "blockchair": 0, "errors": 0}
    while time.time() < t_end:
        now = time.time()
        try:
            if now >= next_okx:
                cnt["okx"] += _poll_okx_oi()
                next_okx = now // 60 * 60 + 60
            if now >= next_der:
                cnt["deribit"] += _poll_deribit()
                next_der = now // 300 * 300 + 300
            if now >= next_bc and os.environ.get("BLOCKCHAIR_POLL", "1") == "1":
                cnt["blockchair"] += blockchair() or 0
                next_bc = now // 600 * 600 + 600
        except Exception as e:
            cnt["errors"] += 1
            log("poll error:", repr(e)[:120])
        time.sleep(2)
    log("poll-loop تمام شد:", cnt)


# ------------------------------------------------ وب‌سوکت Binance Futures (بدون پروکسی؛ از GitHub باز است)
# کندل ۱ دقیقه‌ای بسته‌شدهٔ همهٔ نمادهای USDT، نمونهٔ دقیقه‌ای mark price/funding، و لیکویدیشن‌ها (!forceOrder@arr).
# مسیرها: binance_ws/kline/<SYM>/1m ، binance_ws/mark/<SYM>/1m ، binance_ws/liquidation/<SYM>/event
WS_URL = os.environ.get("WS_URL", "wss://fstream.binance.com/market/stream?streams=!markPrice@arr/!forceOrder@arr")   # از ۲۰۲۶-۰۴-۲۳ آدرس قدیمی (/stream) داده نمی‌فرستد؛ مسیر /market لازم است


def _ws_flush(buf):
    """بافر {rel: rows} را (با حذف تکراری برای کندل/mark) روی دیسک/Bulk می‌نویسد."""
    pairs, git_pairs = [], []
    for rel, rows in buf.items():
        if not rows:
            continue
        base = os.path.join(DATA_DIR, rel)
        if "/liquidation/" not in rel:
            lt = last_ts(base)
            seen, out = set(), []
            for r in sorted(rows, key=lambda x: x["t"]):
                if r["t"] > lt and r["t"] not in seen:
                    seen.add(r["t"])
                    out.append(r)
            rows = out
        if rows:
            (pairs if _bulk_parts(base) else git_pairs).append((rel, rows))
    if pairs:
        _bulk_write_multi("binance_ws", pairs)
    for rel, rows in git_pairs:
        append_rows(os.path.join(DATA_DIR, rel), rows, dedupe="/liquidation/" not in rel)
    buf.clear()


async def _ws_session(t_end, buf, state):
    import websockets
    async with websockets.connect(WS_URL, open_timeout=20, ping_interval=20, max_size=None) as ws:
        log("ws: متصل شد")
        subscribed = state.setdefault("subscribed", set())
        last_flush = time.time()
        last_msg = time.time()
        sub_id = 1
        while time.time() < t_end:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=30)
            except asyncio.TimeoutError:
                raw = None
            if raw:
                last_msg = time.time()
            elif time.time() - last_msg > float(os.environ.get("WS_NODATA_SECONDS", "90")):
                raise RuntimeError("اتصال برقرار است ولی %ss داده نیامد (آدرس/مسیر وب‌سوکت را بررسی کنید)" % os.environ.get("WS_NODATA_SECONDS", "90"))
            if raw:
                msg = json.loads(raw)
                stream, d = msg.get("stream", ""), msg.get("data")
                st = state.setdefault("stats", {"messages": 0, "mark_arrays": 0, "kline_closed": 0, "liquidations": 0, "reconnects": 0, "errors": []})
                st["messages"] += 1
                st["mark_arrays"] += stream.startswith("!markPrice")
                st["liquidations"] += stream.startswith("!forceOrder")
                st["kline_closed"] += stream.endswith("@kline_1m") and isinstance(d, dict) and bool(d.get("k", {}).get("x"))
                if stream.startswith("!markPrice@arr") and isinstance(d, list):
                    for it in d:
                        sym = it.get("s", "")
                        if not sym.endswith("USDT"):
                            continue
                        minute = int(it["E"]) // 60000 * 60000
                        if state["mark_min"].get(sym, 0) < minute:
                            state["mark_min"][sym] = minute
                            buf.setdefault("binance_ws/mark/%s/1m" % sym, []).append(
                                {"t": minute, "p": float(it["p"]), "i": float(it["i"]), "r": float(it["r"]) if it.get("r") not in (None, "") else None, "T": int(it["T"])})
                        if sym not in subscribed and len(subscribed) < int(os.environ.get("WS_MAX_SYMBOLS", "1000")):
                            subscribed.add(sym)
                            state.setdefault("pending", []).append(sym.lower() + "@kline_1m")
                elif stream.startswith("!forceOrder") and isinstance(d, dict):
                    o = d.get("o", {})
                    if o.get("s"):
                        buf.setdefault("binance_ws/liquidation/%s/event" % o["s"], []).append(
                            {"t": int(o["T"]), "S": o["S"], "q": float(o["q"]), "p": float(o["p"]), "ap": float(o["ap"]), "z": float(o["z"]), "X": o.get("X")})
                elif stream.endswith("@kline_1m") and isinstance(d, dict) and d.get("k", {}).get("x"):
                    k = d["k"]
                    buf.setdefault("binance_ws/kline/%s/1m" % k["s"], []).append(
                        {"t": int(k["t"]), "o": float(k["o"]), "h": float(k["h"]), "l": float(k["l"]), "c": float(k["c"]),
                         "v": float(k["v"]), "bv": float(k["V"]), "q": float(k["q"]), "tx": int(k["n"])})
            pend = state.get("pending") or []
            while pend:   # حداکثر ۵ پیام در ثانیه؛ هر بار ۸۰ stream
                chunk, state["pending"] = pend[:80], pend[80:]
                pend = state["pending"]
                sub_id += 1
                await ws.send(json.dumps({"method": "SUBSCRIBE", "params": chunk, "id": sub_id}))
                await asyncio.sleep(0.4)
            if time.time() - last_flush >= float(os.environ.get("WS_FLUSH_SECONDS", "120")):
                _ws_flush(buf)
                last_flush = time.time()


def ws_collect(argv=None, t_end=None):
    """python collector.py ws-collect <دقیقه>   (در حلقهٔ fast به‌صورت خودکار در یک thread اجرا می‌شود)"""
    if t_end is None:
        t_end = time.time() + 60 * float((argv or ["10"])[0])
    buf, state = {}, {"mark_min": {}, "stats": {"messages": 0, "mark_arrays": 0, "kline_closed": 0, "liquidations": 0, "reconnects": 0, "errors": []}}
    backoff = 2
    while time.time() < t_end:
        try:
            asyncio.run(_ws_session(t_end, buf, state))
            backoff = 2
        except Exception as e:
            log("ws error:", repr(e)[:150])
            st = state.setdefault("stats", {"messages": 0, "mark_arrays": 0, "kline_closed": 0, "liquidations": 0, "reconnects": 0, "errors": []})
            st["reconnects"] += 1
            if len(st["errors"]) < 10:
                st["errors"].append(repr(e)[:150])
            state["subscribed"] = set()   # بعد از قطع اتصال، دوباره همه subscribe می‌شوند
            state["pending"] = []
            time.sleep(min(backoff, 60))
            backoff *= 2
        _ws_flush(buf)
    _ws_flush(buf)
    try:
        diag = dict(state.get("stats", {}), symbols_subscribed=len(state.get("subscribed", ())), utc=datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S"))
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(os.path.join(DATA_DIR, "_ws_diag_%s.json" % (os.environ.get("MODE") or "local")), "w", encoding="utf-8") as f:
            json.dump(diag, f, indent=1)
        log("ws diag:", diag)
    except Exception:
        pass
    log("ws-collect تمام شد")


def run_ws(_argv=None):
    """
    زنجیرهٔ وب‌سوکت (mode=wsa یا wsb). هر لینک تا «مرز زمانی» خودش اجرا می‌شود: مرزها هر WS_PERIOD_MINUTES (۳۰۰) دقیقه‌اند؛
    مرز wsa روی ضریب‌های دوره و مرز wsb نیمه‌دوره جلوتر است؛ پس همیشه حداقل یکی از دو زنجیره در حال اجراست و بین لینک‌ها حفره نمی‌ماند
    (داده‌های تکراری هنگام ادغام حذف می‌شوند). هر زمان که شروع شوند، خودشان هم‌فاز می‌شوند.
    """
    mode = os.environ.get("MODE", "wsa")
    period = float(os.environ.get("WS_PERIOD_MINUTES", "300"))
    phase = 0.0 if mode != "wsb" else period / 2
    now_m = time.time() / 60.0
    k = int((now_m + 20 - phase) // period) + 1
    t_end = (k * period + phase) * 60 - 30
    log("ws link تا", datetime.fromtimestamp(t_end, UTC).strftime("%H:%M:%S UTC"), "(%.0f دقیقه)" % ((t_end - time.time()) / 60))
    ws_collect(t_end=t_end)


# ------------------------------------------------ منبع جایگزین (Alt): Binance fapi برای حفره‌های Coinalyze (نمادهای USDT_PERP.A)
# ردیف‌ها در data/coinalyze_alt/... (همان ساختار) با برچسب "_alt" ذخیره می‌شوند؛ دادهٔ اصلی Coinalyze هیچ‌وقت با آن جایگزین/آلوده نمی‌شود.
# bulk-download هنگام ادغام، ردیف اصلی را ترجیح می‌دهد و فقط جاهای خالی را با Alt پر می‌کند.
ALT_IV = {"1min": "1m", "5min": "5m", "15min": "15m", "30min": "30m", "1hour": "1h", "2hour": "2h", "4hour": "4h", "6hour": "6h", "12hour": "12h", "daily": "1d"}
ALT_FUTDATA_IV = ("5min", "15min", "30min", "1hour", "2hour", "4hour", "6hour", "12hour", "daily")


def alt_fill(ep, sym, iv, now_ms):
    """حفرهٔ Coinalyze را از Binance fapi پر می‌کند (کندل، OI، Long/Short). برمی‌گرداند: تعداد ردیف جدید."""
    if not sym.endswith("_PERP.A") or not sym[:-7].endswith("USDT") or iv not in ALT_IV:
        return 0
    bs = sym[:-7]
    base = os.path.join(DATA_DIR, "coinalyze_alt", ep.replace("-history", ""), sym, iv)
    step = CZ_INTERVALS[iv] * 1000
    lt = last_ts(base)
    prim = last_ts(os.path.join(DATA_DIR, "coinalyze", ep.replace("-history", ""), sym, iv))
    start = max(lt, prim) + 1 if max(lt, prim) else now_ms - 1000 * step
    if ep == "ohlcv-history":
        path, label = "/fapi/v1/klines", "binance_fapi_klines"
        lim = 1500
    elif ep == "open-interest-history" and iv in ALT_FUTDATA_IV:
        path, label = "/futures/data/openInterestHist", "binance_fapi_openInterestHist"
        lim = 500
    elif ep == "long-short-ratio-history" and iv in ALT_FUTDATA_IV:
        path, label = "/futures/data/globalLongShortAccountRatio", "binance_fapi_globalLongShortAccountRatio"
        lim = 500
    else:
        return 0
    total = 0
    try:
        while start < now_ms:
            if path == "/fapi/v1/klines":
                prm = {"symbol": bs, "interval": ALT_IV[iv], "startTime": start, "limit": lim}
            else:
                prm = {"symbol": bs, "period": ALT_IV[iv], "startTime": start, "endTime": min(start + lim * step, now_ms), "limit": lim}
            r = safe_get(FAPI + path, prm)
            if r.status_code != 200:
                log("ALT FAIL", label, sym, iv, r.status_code)
                break
            data = r.json()
            rows = []
            for d in data:
                if path == "/fapi/v1/klines":
                    if int(d[6]) >= now_ms:      # کندل هنوز بسته نشده
                        continue
                    rows.append({"t": int(d[0]), "o": float(d[1]), "h": float(d[2]), "l": float(d[3]), "c": float(d[4]),
                                 "v": float(d[5]), "bv": float(d[9]), "tx": int(d[8]), "_alt": label})
                elif "openInterest" in path:
                    rows.append({"t": int(d["timestamp"]), "c": float(d["sumOpenInterestValue"]), "coin": float(d["sumOpenInterest"]), "_alt": label})
                else:
                    rows.append({"t": int(d["timestamp"]), "r": float(d["longShortRatio"]), "l": float(d["longAccount"]),
                                 "s": float(d["shortAccount"]), "_alt": label})
            total += append_rows(base, rows)
            if not data:
                break
            last_t = int(data[-1][0]) if path == "/fapi/v1/klines" else int(data[-1]["timestamp"])
            if last_t < start:
                break
            start = last_t + 1
            time.sleep(0.3)
    except Blocked as e:
        log("ALT blocked:", e)
    if total:
        log("ALT +%d" % total, label, sym, iv)
    return total


def _read_ts(base):
    out = set()
    if os.path.isdir(base):
        for fn in os.listdir(base):
            if fn.endswith(".jsonl"):
                with open(os.path.join(base, fn), "rb") as f:
                    for line in f:
                        if line.strip():
                            try:
                                out.add(int(json.loads(line)["t"]))
                            except Exception:
                                pass
    return out


def fill_gaps_vision(_argv=None):
    """
    حفره‌های قدیمی (خارج از مدت نگه‌داری Coinalyze) را در کندل‌های git از Binance Vision (فایل روزانهٔ klines فیوچرز USDT) پر می‌کند.
    خروجی جدا و برچسب‌دار: coinalyze_alt/ohlcv/<نماد>/<تایم‌فریم> با "_alt": "binance_vision_klines"؛ دادهٔ اصلی دست نمی‌خورد.
    """
    root = os.path.join(DATA_DIR, "coinalyze", "ohlcv")
    if not os.path.isdir(root):
        return
    today = int(time.time()) // 86400 * 86400
    dl = time.time() + 60 * float(os.environ.get("FILL_MAX_MINUTES", "40"))
    total = 0
    for sym in sorted(os.listdir(root)):
        if not sym.endswith("_PERP.A") or not sym[:-7].endswith("USDT"):
            continue
        bs = sym[:-7]
        for iv in ("1min", "5min", "15min", "30min", "1hour"):
            base = os.path.join(root, sym, iv)
            if not os.path.isdir(base) or time.time() > dl:
                continue
            step = CZ_INTERVALS[iv] * 1000
            ts = sorted(_read_ts(base))
            holes = set()
            for a_, b_ in zip(ts, ts[1:]):
                if b_ - a_ > 1.5 * step:
                    t = a_ + step
                    while t < b_ and len(holes) < 2000000:
                        holes.add(t)
                        t += step
            if not holes:
                continue
            alt_base = os.path.join(DATA_DIR, "coinalyze_alt", "ohlcv", sym, iv)
            have = _read_ts(alt_base) if _bulk_parts(alt_base) is None else set()
            days = sorted(set(t // 86400000 * 86400 for t in holes if t // 86400000 * 86400 < today - 86400))
            for dsec in days:
                day = datetime.fromtimestamp(dsec, UTC).strftime("%Y-%m-%d")
                url = "https://data.binance.vision/data/futures/um/daily/klines/%s/%s/%s-%s-%s.zip" % (bs, ALT_IV[iv], bs, ALT_IV[iv], day)
                r = safe_get(url, {})
                time.sleep(0.15)
                if r.status_code != 200:
                    continue
                try:
                    z = zipfile.ZipFile(io.BytesIO(r.content))
                    text = z.read(z.namelist()[0]).decode("utf-8")
                except Exception:
                    continue
                rows = []
                for ln in text.splitlines():
                    p = ln.split(",")
                    try:
                        t = int(p[0])
                    except ValueError:
                        continue
                    if t in holes and t not in have:
                        rows.append({"t": t, "o": float(p[1]), "h": float(p[2]), "l": float(p[3]), "c": float(p[4]), "v": float(p[5]),
                                     "bv": float(p[9]), "tx": int(p[8]), "_alt": "binance_vision_klines"})
                if rows:
                    total += append_rows(alt_base, rows, dedupe=False)
                    have.update(r_["t"] for r_ in rows)
            log("fill-gaps", sym, iv, "holes=%d" % len(holes))
    log("fill-gaps: %d ردیف Alt اضافه شد" % total)


def coingecko(_argv=None):
    """
    CoinGecko (API عمومی رایگان؛ اختیاری: COINGECKO_API_KEY از نوع Demo): عرضهٔ در گردش/کل/حداکثر، قیمت، ارزش بازار، حجم، FDV
    ← coingecko_markets/<id>/1d (عکس روزانه) و تاریخچهٔ ۳۶۵ روزه ← coingecko_chart/<id>/1d (price, mcap, volume, supply_implied=mcap/price).
    برای استنتاج آن‌لاک توکن (unlock-infer) و داده‌ی عرضه‌ی هزاران سکه استفاده می‌شود. ساختار پاسخ با ماک تست شده؛ خطاها در لاگ.
    """
    base = "https://api.coingecko.com/api/v3"
    hdr = {"x-cg-demo-api-key": os.environ["COINGECKO_API_KEY"]} if os.environ.get("COINGECKO_API_KEY") else None
    slp = float(os.environ.get("COINGECKO_SLEEP", "6"))
    dl = time.time() + 60 * float(os.environ.get("COINGECKO_MAX_MINUTES", "120"))
    today = int(time.time()) // 86400 * 86400 * 1000
    ids = []
    for pg in range(1, int(os.environ.get("COINGECKO_PAGES", "8")) + 1):
        r = safe_get(base + "/coins/markets", {"vs_currency": "usd", "order": "market_cap_desc", "per_page": 250, "page": pg, "sparkline": "false"}, hdr)
        time.sleep(slp)
        if r.status_code != 200:
            gap_add("coingecko", "coingecko:markets:%d" % pg, "HTTP %s" % r.status_code)
            break
        for c_ in r.json():
            try:
                cid = str(c_["id"]).replace("/", "-")
                ids.append(cid)
                row = {"t": today}
                for k in ("current_price", "market_cap", "fully_diluted_valuation", "total_volume", "circulating_supply", "total_supply", "max_supply", "ath", "market_cap_rank"):
                    if c_.get(k) is not None:
                        row[k] = float(c_[k])
                append_rows(os.path.join(DATA_DIR, "coingecko_markets", cid, "1d"), [row])
            except Exception:
                pass
    log("coingecko markets: %d coins" % len(ids))
    top = ids[:int(os.environ.get("COINGECKO_HISTORY_TOP", "500"))]
    if top:
        k = int(time.time() // 43200) % len(top)
        top = top[k:] + top[:k]
    n_done = 0
    for cid in top:
        if time.time() > dl:
            break
        base_dir = os.path.join(DATA_DIR, "coingecko_chart", cid, "1d")
        lt = last_ts(base_dir)
        days = 365 if not lt else min(365, int((time.time() * 1000 - lt) / 86400000) + 3)
        if lt and days <= 3:
            continue
        r = safe_get(base + "/coins/%s/market_chart" % cid, {"vs_currency": "usd", "days": days, "interval": "daily"}, hdr)
        time.sleep(slp)
        if r.status_code != 200:
            gap_add("coingecko", "coingecko:chart:%s" % cid, "HTTP %s" % r.status_code)
            if r.status_code == 429:
                time.sleep(60)
            continue
        j = r.json()
        by = {}
        for key_, name in (("prices", "price"), ("market_caps", "mcap"), ("total_volumes", "volume")):
            for p in j.get(key_, []):
                if isinstance(p, list) and len(p) == 2 and p[1] is not None:
                    t = int(p[0]) // 86400000 * 86400000
                    by.setdefault(t, {"t": t})[name] = float(p[1])
        rows = []
        for t, d in by.items():
            if d.get("price") and d.get("mcap"):
                d["supply_implied"] = d["mcap"] / d["price"]
            rows.append(d)
        n_done += 1 if append_rows(base_dir, rows) else 0
    log("coingecko charts updated:", n_done)


def _flat_numeric(d, prefix="", out=None, depth=0):
    out = {} if out is None else out
    if isinstance(d, dict) and depth < 3:
        for k, v in d.items():
            _flat_numeric(v, prefix + str(k) + "_", out, depth + 1)
    elif isinstance(d, bool):
        pass
    elif isinstance(d, (int, float)):
        out[prefix.rstrip("_")] = float(d)
    return out


def blockchair(_argv=None):
    """
    Blockchair stats (API عمومی بدون کلید؛ ~۳۰ درخواست در دقیقه): عکس لحظه‌ای آمار هر زنجیره (بلوک، تراکنش، mempool، کارمزد، سختی، عرضه، قیمت ...)
    ← blockchair_stats/<زنجیره>/10m  (هر ۱۰ دقیقه یک ردیف؛ تاریخچه از لحظهٔ شروع ساخته می‌شود). ساختار پاسخ با ماک تست شده.
    """
    chains = env_list("BLOCKCHAIR_CHAINS", "bitcoin,ethereum,bitcoin-cash,litecoin,bitcoin-sv,dogecoin,dash,groestlcoin,zcash,ecash,ripple,stellar,monero,cardano,tezos,eos,polkadot,solana,tron")
    t = int(time.time()) // 600 * 600 * 1000
    n = 0
    for ch in chains:
        r = safe_get("https://api.blockchair.com/%s/stats" % ch, {})
        time.sleep(2.2)
        if r.status_code != 200:
            gap_add("blockchair", "blockchair:%s" % ch, "HTTP %s" % r.status_code)
            continue
        try:
            row = _flat_numeric(r.json().get("data", {}))
            row["t"] = t
            n += append_rows(os.path.join(DATA_DIR, "blockchair_stats", ch, "10m"), [row])
            gap_ok("blockchair:%s" % ch)
        except Exception as e:
            log("blockchair parse", ch, repr(e)[:80])
    return n


BLOCKCHAIN_INFO_CHARTS = ["total-bitcoins", "market-price", "market-cap", "trade-volume", "avg-block-size", "blocks-size", "n-transactions-per-block",
                          "median-confirmation-time", "avg-confirmation-time", "difficulty", "hash-rate", "miners-revenue", "transaction-fees", "transaction-fees-usd",
                          "cost-per-transaction", "cost-per-transaction-percent", "n-unique-addresses", "n-transactions", "n-transactions-total",
                          "output-volume", "estimated-transaction-volume", "estimated-transaction-volume-usd", "mempool-count", "mempool-growth", "mempool-size",
                          "utxo-count", "n-payments", "n-orphaned-blocks"]


def blockchain_info(_argv=None):
    """Blockchain.com charts (API عمومی رایگان): ~۲۸ سری بیت‌کوین از آغاز ← blockchain_info/<chart>/1d  (حفره‌ها هم پر می‌شوند)."""
    for ch in BLOCKCHAIN_INFO_CHARTS:
        r = safe_get("https://api.blockchain.info/charts/%s" % ch, {"timespan": "all", "sampled": "false", "metadata": "false", "cors": "true", "format": "json"})
        time.sleep(1.5)
        if r.status_code != 200:
            gap_add("blockchain_info", "blockchain_info:%s" % ch, "HTTP %s" % r.status_code)
            continue
        try:
            rows = [{"t": int(p["x"]) * 1000, "v": float(p["y"])} for p in r.json().get("values", []) if p.get("y") is not None]
            n = merge_rows(os.path.join(DATA_DIR, "blockchain_info", ch, "1d"), rows)
            gap_ok("blockchain_info:%s" % ch)
            if n:
                log("blockchain_info", ch, "+%d" % n)
        except Exception as e:
            log("blockchain_info parse", ch, repr(e)[:80])


def _repo_btc_1m_last(repo):
    """آخرین زمان ۱ دقیقه‌ای BTC در ریپوی عمومی (بدون توکن؛ فقط انتهای فایل)."""
    now = datetime.now(UTC)
    for back in (0, 1):
        m = datetime(now.year, now.month, 1, tzinfo=UTC) - timedelta(days=back * 3)
        url = "https://raw.githubusercontent.com/%s/main/data/coinalyze/ohlcv/BTCUSDT_PERP.A/1min/%s.jsonl" % (repo, m.strftime("%Y-%m"))
        try:
            r = requests.get(url, headers=dict(UA, Range="bytes=-4096"), timeout=60)
            if r.status_code in (200, 206):
                lines = [x for x in r.text.splitlines() if x.strip().startswith("{")]
                if lines:
                    return int(json.loads(lines[-1])["t"])
        except Exception as e:
            log("standby read failed:", str(e)[:100])
    return 0


def standby(_argv=None):
    """
    حالت «آماده‌باش» برای یک منبع دوم مستقل از صف GitHub (مثلاً Hugging Face Space): هر ۵ دقیقه تازگی دادهٔ ۱ دقیقه‌ای BTC را در ریپو می‌خواند؛
    اگر بیشتر از STANDBY_STALE_MIN (پیش‌فرض ۱۲۰) دقیقه کهنه بود، خودش یک لینک `fast` به طول STANDBY_LINK_MINUTES (۶۰) اجرا می‌کند
    (همراه checkpoint که داده را به Release و git می‌فرستد). وقتی زنجیرهٔ GitHub سالم است، کاری نمی‌کند (درخواست مضاعف به Coinalyze نمی‌زند).
    یک سرور HTTP کوچک روی PORT (۷۸۶۰) هم دارد تا cron-job.org بتواند Space را بیدار نگه دارد.
    """
    import http.server
    repo = os.environ.get("GITHUB_REPOSITORY", "Farshidtbn/derivs-data")
    stale = float(os.environ.get("STANDBY_STALE_MIN", "120"))
    link = float(os.environ.get("STANDBY_LINK_MINUTES", "60"))

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"standby ok")

        def log_message(self, *a):
            pass
    threading.Thread(target=lambda: http.server.ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "7860"))), H).serve_forever(), daemon=True).start()
    while True:
        last = _repo_btc_1m_last(repo)
        age = (time.time() * 1000 - last) / 60000 if last else 1e9
        if age > stale:
            log("standby: داده %.0f دقیقه کهنه است؛ یک لینک fast اجرا می‌شود" % age)
            _sh(["git", "pull", "--rebase", "-X", "theirs"], 300)
            env = dict(os.environ, FAST_LOOP_MINUTES=str(link), CHECKPOINT="1", CHECKPOINT_MINUTES="15", MODE="fast")
            try:
                subprocess.run([sys.executable, "collector.py", "fast"], env=env, timeout=int((link + 25) * 60))
            except Exception as e:
                log("standby link error:", repr(e)[:120])
        else:
            log("standby: داده %.0f دقیقه کهنه (سالم)" % age)
        time.sleep(300)


def unlock_infer(_argv=None):
    """
    استنتاج آن‌لاک توکن‌ها از تغییر عرضهٔ در گردش (Coin Metrics: SplyCur) برای همهٔ دارایی‌هایی که این سری را دارند.
    خروجی: data/derived/unlocks_inferred/<asset>/1d : t، supply، delta_pct، event (جهش غیرعادی)، و برای رویدادهای تکرارشونده next_expected.
    «تخمینی» است، نه جدول رسمی vesting.
    """
    sources = []
    cm = os.path.join(DATA_DIR, "coinmetrics", "asset-metrics")
    if os.path.isdir(cm):
        sources += [("cm_" + a_, os.path.join(cm, a_, "1d"), "SplyCur") for a_ in sorted(os.listdir(cm))]
    cgd = os.path.join(DATA_DIR, "coingecko_chart")
    if os.path.isdir(cgd):
        sources += [("cg_" + a_, os.path.join(cgd, a_, "1d"), "supply_implied") for a_ in sorted(os.listdir(cgd))]
    n_assets = 0
    for asset, base_in, field in sources:
        if not os.path.isdir(base_in):
            continue
        ser = {}
        for fn in sorted(os.listdir(base_in)):
            if fn.endswith(".jsonl"):
                with open(os.path.join(base_in, fn), encoding="utf-8") as f:
                    for line in f:
                        try:
                            d = json.loads(line)
                            if isinstance(d.get(field), (int, float)) and d[field] > 0:
                                ser[int(d["t"])] = float(d[field])
                        except Exception:
                            pass
        ts = sorted(ser)
        if len(ts) < 60:
            continue
        deltas = [(ser[b] - ser[a_]) / ser[a_] * 100.0 for a_, b in zip(ts, ts[1:])]
        absd = sorted(abs(x) for x in deltas)
        med = absd[len(absd) // 2] or 1e-9
        thr = max(0.2, 8 * med)    # جهش: حداقل ۰٫۲٪ و ۸ برابر تغییر معمول روزانه
        rows, ev_t = [], []
        for (a_, b), dp in zip(zip(ts, ts[1:]), deltas):
            ev = dp >= thr
            if ev:
                ev_t.append(b)
            row = {"t": b, "supply": ser[b], "delta_pct": round(dp, 5), "event": ev}
            if ev and len(ev_t) >= 4:
                gaps = [(y - x) / 86400000 for x, y in zip(ev_t[-4:], ev_t[-3:])] + [(ev_t[-1] - ev_t[-2]) / 86400000]
                g = sorted(gaps)[len(gaps) // 2]
                if g >= 25 and max(gaps) - min(gaps) <= max(4, 0.15 * g):
                    row["recurrence_days"] = round(g, 1)
                    row["next_expected"] = datetime.fromtimestamp((b + g * 86400000) / 1000, UTC).strftime("%Y-%m-%d")
            rows.append(row)
        n_assets += 1
        out = os.path.join(DATA_DIR, "derived", "unlocks_inferred", asset, "1d")
        merge_rows(out, rows)
    log("unlock-infer: %d دارایی" % n_assets)


def gap_sweep(max_req=80):
    """
    تلاش مجدد کوتاه‌فاصله برای حفره‌های باز Coinalyze؛ اولویت با «زمان باقی‌ماندهٔ تا پاک شدن از منبع» (کمترین باقی‌مانده اول).
    اگر حفره هنوز باز بود و کمتر از ALT_FRACTION (پیش‌فرض ۰٫۵) از مدت نگه‌داری منبع مانده باشد، از Binance fapi پر می‌شود (برچسب Alt).
    """
    key = os.environ.get("COINALYZE_API_KEY")
    if not key:
        return 0
    cz = [k for k, v in gap_load().items() if v.get("source") == "coinalyze" and k.count(":") >= 3]
    if not cz:
        return 0
    now_ms, now_s = int(time.time() * 1000), int(time.time())
    alt_frac = float(os.environ.get("ALT_FRACTION", "0.5"))

    def remaining(k):
        _p, ep, sym, iv = k.split(":", 3)
        ret = _retention_s("coinalyze", iv)
        lt = last_ts(os.path.join(DATA_DIR, "coinalyze", ep.replace("-history", ""), sym, iv))
        if not ret or not lt:
            return 1e12, ret or 0
        return ret - (now_ms - lt) / 1000.0, ret

    cz.sort(key=lambda k: remaining(k)[0])     # کمترین زمان باقی‌مانده اول
    done = alt = 0
    for k in cz[:max_req]:
        _p, ep, sym, iv = k.split(":", 3)
        if iv not in CZ_INTERVALS:
            continue
        _cz_fetch(key, ep, sym, iv, now_s, os.environ.get("COINALYZE_USD", "true"))
        done += 1
        if k in gap_load():
            rem, ret = remaining(k)
            if ret and rem < alt_frac * ret:
                alt += 1 if alt_fill(ep, sym, iv, now_ms) else 0
    left = len([1 for k in cz if k in gap_load()])
    log("gap-sweep: %d حفره امتحان شد، %d با Alt پر شد، %d هنوز باز" % (done, alt, left))
    return done


def retry(_argv=None):
    """فقط منبع‌هایی را دوباره اجرا می‌کند که در data/_gaps.json حفرهٔ باز دارند."""
    g = gap_load()
    srcs = sorted({v.get("source") for v in g.values()})
    if not srcs:
        log("retry: حفرهٔ بازی وجود ندارد")
        return
    log("retry: %d حفرهٔ باز، منبع‌ها: %s" % (len(g), ", ".join(srcs)))
    cz_keys = [k for k, v in g.items() if v.get("source") == "coinalyze" and k.count(":") >= 3]
    if cz_keys and os.environ.get("COINALYZE_API_KEY"):
        now = int(time.time())
        for k in cz_keys:
            _p, ep, sym, iv = k.split(":", 3)
            if iv in CZ_INTERVALS:
                _cz_fetch(os.environ["COINALYZE_API_KEY"], ep, sym, iv, now, os.environ.get("COINALYZE_USD", "true"))
        srcs = [s for s in srcs if s != "coinalyze"]
    fns = {"coinalyze": coinalyze, "vision": vision, "binance": binance, "coinmetrics": coinmetrics, "kote": kote,
           "bgeometrics": bgeometrics, "ccdata": ccdata, "coinglass": coinglass, "fred": fred,
           "cryptoquant": cryptoquant, "dune": dune, "bigquery": bigquery, "defillama": defillama, "mempool": mempool,
           "okx": okx, "bybit": bybit, "gate": gate, "snowflake": snowflake}
    _run_list([fns[s] for s in srcs if s in fns] + [report])



# ------------------------------------------------- mempool.space (دادهٔ هر بلوک بیت‌کوین)
MP = "https://mempool.space/api"


def mempool(_argv=None):
    st = load_state()
    max_calls = int(os.environ.get("MEMPOOL_MAX_CALLS", "1500"))
    r = safe_get(MP + "/blocks/tip/height")
    if r.status_code != 200:
        log("FAIL mempool tip", r.status_code, r.text[:120])
        gap_add("mempool", "mempool:tip", "HTTP %s" % r.status_code)
        return
    safe_tip = int(r.text.strip()) - 6  # بلوک‌های خیلی تازه ممکن است reorg شوند
    cur = int(st.get("mempool_next_height", os.environ.get("MEMPOOL_START_HEIGHT", "630000")))
    base = os.path.join(DATA_DIR, "mempool", "blocks", "BTC", "block")
    calls = added = 0
    ok = True
    while cur <= safe_tip and calls < max_calls:
        top = min(cur + 14, safe_tip)
        r = safe_get("%s/v1/blocks/%d" % (MP, top))
        calls += 1
        time.sleep(1.0)
        if r.status_code != 200:
            log("FAIL mempool blocks", top, r.status_code, r.text[:120])
            gap_add("mempool", "mempool:blocks", "HTTP %s at height %d" % (r.status_code, top))
            ok = False
            break
        blocks = [b for b in r.json() if isinstance(b, dict) and b.get("height", -1) >= cur]
        if not blocks:
            break
        rows = []
        for b in blocks:
            ex = b.get("extras") or {}
            rows.append({"t": int(b["timestamp"]) * 1000, "height": b["height"], "tx_count": b.get("tx_count"),
                         "size": b.get("size"), "weight": b.get("weight"), "difficulty": b.get("difficulty"),
                         "total_fees": ex.get("totalFees"), "median_fee": ex.get("medianFee"),
                         "avg_fee": ex.get("avgFee"), "avg_fee_rate": ex.get("avgFeeRate"),
                         "reward": ex.get("reward"), "total_inputs": ex.get("totalInputs"),
                         "total_outputs": ex.get("totalOutputs"), "pool": (ex.get("pool") or {}).get("slug")})
        added += append_rows(base, rows, dedupe=False)
        cur = max(b["height"] for b in blocks) + 1
        st["mempool_next_height"] = cur
        if calls % 20 == 0:
            save_state(st)
    save_state(st)
    if ok:
        gap_ok("mempool:blocks")
        gap_ok("mempool:tip")
    log("mempool blocks +%d, next height %d, tip %d, calls %d" % (added, cur, safe_tip + 6, calls))
    # عکس لحظه‌ای از mempool و کارمزد پیشنهادی
    r1, r2 = safe_get(MP + "/mempool"), safe_get(MP + "/v1/fees/recommended")
    if r1.status_code == 200:
        snap = {"t": int(time.time() * 1000), "count": r1.json().get("count"), "vsize": r1.json().get("vsize"),
                "total_fee": r1.json().get("total_fee"), "fees": r2.json() if r2.status_code == 200 else None}
        append_rows(os.path.join(DATA_DIR, "mempool", "snapshot", "BTC", "snap"), [snap], dedupe=False)
    try:
        mempool_extra()
    except Exception as e:
        log("mempool_extra error", repr(e)[:150])



def _mp_series(name, url_variants, base_dir):
    for url in url_variants:
        r = safe_get(url)
        time.sleep(1.0)
        if r.status_code != 200:
            continue
        try:
            j = r.json()
        except Exception:
            continue
        found = []
        _json_series(j, found)
        total = 0
        for pth, lst in found[:6]:
            rows = []
            for d in lst:
                if not isinstance(d, dict):
                    continue
                tk = next((k for k in TIME_KEYS if k in d), None)
                if tk is None:
                    continue
                try:
                    dd = dict(d)
                    dd["t"] = any_to_ms(d[tk])
                    rows.append(dd)
                except Exception:
                    pass
            total += append_rows(os.path.join(base_dir, name, _slug(pth)[-30:], "1d"), rows)
        gap_ok("mempool:" + name)
        log("mempool", name, "+%d" % total)
        return j
    gap_add("mempool", "mempool:" + name, "no variant returned 200")
    return None


def mempool_extra(_argv=None):
    """شاخص‌های شبکه از mempool.space: هش‌ریت و سختی، کارمزد/پاداش میانگین، اندازهٔ بلوک، لایتنینگ، سهم استخرها."""
    base = os.path.join(DATA_DIR, "mempool_extra")
    sets = {
        "hashrate": [MP + "/v1/mining/hashrate/all", MP + "/v1/mining/hashrate/3y"],
        "difficulty_adjustments": [MP + "/v1/mining/difficulty-adjustments"],
        "block_fees": [MP + "/v1/mining/blocks/fees/all", MP + "/v1/mining/blocks/fees/3y"],
        "block_rewards": [MP + "/v1/mining/blocks/rewards/all", MP + "/v1/mining/blocks/rewards/3y"],
        "block_fee_rates": [MP + "/v1/mining/blocks/fee-rates/all", MP + "/v1/mining/blocks/fee-rates/3y"],
        "block_sizes_weights": [MP + "/v1/mining/blocks/sizes-weights/all", MP + "/v1/mining/blocks/sizes-weights/3y"],
        "lightning": [MP + "/v1/lightning/statistics/all", MP + "/v1/lightning/statistics/3y"],
    }
    for name, urls in sets.items():
        _mp_series(name, urls, base)
    # سهم استخرها (عکس لحظه‌ای)
    r = safe_get(MP + "/v1/mining/pools/1w")
    if r.status_code == 200:
        try:
            pools = r.json().get("pools", [])
            rows = [{"t": int(time.time() * 1000), "pool": p.get("slug") or p.get("name"), "blocks": p.get("blockCount"),
                     "share": p.get("share")} for p in pools]
            append_rows(os.path.join(base, "pools_1w", "snap"), rows, dedupe=False)
        except Exception:
            pass


# -------------------------------------------------------------- DefiLlama (رایگان، بدون کلید)
# ------------------------------------------------ Spot: همهٔ جفت‌ارزها × همهٔ تایم‌فریم‌ها از چند صرافی (Binance مستقیم از data-api.binance.vision، بقیه با ccxt)
SPOT_TF_MS = {"1m": 60000, "3m": 180000, "5m": 300000, "15m": 900000, "30m": 1800000, "1h": 3600000, "2h": 7200000, "4h": 14400000,
              "6h": 21600000, "8h": 28800000, "12h": 43200000, "1d": 86400000, "3d": 259200000, "1w": 604800000, "1M": 2592000000}
SPOT_DEFAULT_BACKFILL = "1m:36500,3m:36500,5m:36500,15m:36500,30m:36500,1h:36500,2h:36500,4h:36500,6h:36500,8h:36500,12h:36500,1d:36500,3d:36500,1w:36500,1M:36500"


def _spot_backfill_days(tf):
    cfg = dict(x.split(":") for x in os.environ.get("SPOT_BACKFILL_DAYS", SPOT_DEFAULT_BACKFILL).split(",") if ":" in x)
    return float(cfg.get(tf, 365))


SPOT_EARLIEST_MS = 1230768000000   # ۲۰۰۹-۰۱-۰۱؛ since منفی/خیلی قدیمی را صرافی‌ها رد می‌کنند یا خالی برمی‌گردانند


def _spot_pull(exid, markets, fetch, tfs, deadline, st, limit_hint):
    """markets: [(نماد نمایشی, شناسهٔ صرافی)]، fetch(شناسه, tf, since_ms) -> [[t,o,h,l,c,v,...]]"""
    now_ms = int(time.time() * 1000)
    fails_in_row = 0
    max_pages = int(os.environ.get("SPOT_MAX_PAGES", "40"))
    bad_tf = set()
    for shown, mid in markets:
        if time.time() > deadline:
            st["stopped_by_deadline"] = True
            return
        for tf in tfs:
            if tf in bad_tf:
                continue
            base = os.path.join(DATA_DIR, "spot_" + exid, "ohlcv", shown.replace("/", "-").replace(" ", ""), tf)
            lt = last_ts(base)
            since = lt + 1 if lt else max(SPOT_EARLIEST_MS, now_ms - int(_spot_backfill_days(tf) * 86400000))
            retries = 0
            pages = 0
            while pages < max_pages:
                if since + SPOT_TF_MS[tf] > now_ms or time.time() > deadline:
                    break
                try:
                    rows = fetch(mid, tf, since)
                    fails_in_row = 0
                except Exception as e:
                    msg = str(e)
                    st["errors_n"] = st.get("errors_n", 0) + 1
                    if len(st["errors"]) < 5:
                        st["errors"].append("%s %s: %s" % (shown, tf, msg[:100]))
                    low = msg.lower()
                    if re.search(r"invalid interval|unsupported (interval|timeframe)|granularity|invalid.*period|timeframe", low) and "rate" not in low:
                        bad_tf.add(tf)          # این تایم‌فریم را این صرافی نمی‌پذیرد؛ بقیهٔ اجرا نادیده گرفته می‌شود
                        st.setdefault("bad_timeframes", []).append(tf)
                        break
                    if ("429" in low or "rate" in low or "too many" in low) and retries < 2:
                        retries += 1
                        time.sleep(15 * retries)
                        continue
                    fails_in_row += 1
                    if fails_in_row >= 12 and not st["rows"]:
                        st["dead"] = True
                        return
                    break
                pages += 1
                st["calls"] += 1
                good = [{"t": int(r[0]), "o": float(r[1]), "h": float(r[2]), "l": float(r[3]), "c": float(r[4]), "v": float(r[5])}
                        for r in rows if r and r[0] is not None and int(r[0]) + SPOT_TF_MS[tf] <= now_ms and None not in r[1:6]]
                st["rows"] += append_rows(base, good)
                if not rows:
                    break
                nxt = int(rows[-1][0]) + 1
                if nxt <= since or len(rows) < 2:   # پیشرفتی نیست (به آخر رسیدیم)
                    break
                since = nxt


def _spot_binance(deadline, st):
    base_url = "https://data-api.binance.vision/api/v3"
    r = safe_get(base_url + "/exchangeInfo", {})
    if r.status_code != 200:
        raise RuntimeError("exchangeInfo HTTP %s" % r.status_code)
    syms = [x["symbol"] for x in r.json().get("symbols", []) if x.get("status") == "TRADING"]
    quotes = env_list("SPOT_QUOTES", "")
    if quotes:
        syms = [x for x in syms if any(x.endswith(q) for q in quotes)]
    st["markets"] = len(syms)
    tfs = [t for t in env_list("SPOT_TIMEFRAMES", ",".join(SPOT_TF_MS)) if t in SPOT_TF_MS]
    k = int(time.time() // 3600) % max(len(syms), 1)
    syms = syms[k:] + syms[:k]

    def fetch(mid, tf, since):
        rr = safe_get(base_url + "/klines", {"symbol": mid, "interval": tf, "startTime": since, "limit": 1000})
        time.sleep(0.05)
        if rr.status_code != 200:
            raise RuntimeError("HTTP %s" % rr.status_code)
        return rr.json()
    _spot_pull("binance", [(x, x) for x in syms], fetch, tfs, deadline, st, 1000)


def _spot_ccxt(exid, deadline, st):
    import ccxt
    cls = getattr(ccxt, exid, None) or getattr(ccxt, {"gateio": "gate", "gate": "gateio", "huobi": "htx", "htx": "huobi"}.get(exid, exid), None)
    if cls is None:
        raise RuntimeError("ccxt این صرافی را ندارد (نسخهٔ ccxt را به‌روز کنید): %s" % exid)
    ex = cls({"enableRateLimit": True, "timeout": 25000})
    ex.load_markets()
    mk = [m for m in ex.markets.values() if m.get("spot") and m.get("active") is not False]
    quotes = env_list("SPOT_QUOTES", "")
    if quotes:
        mk = [m for m in mk if m.get("quote") in quotes]
    st["markets"] = len(mk)
    tfs = [t for t in env_list("SPOT_TIMEFRAMES", ",".join(SPOT_TF_MS)) if t in SPOT_TF_MS and t in (ex.timeframes or {})]
    st["timeframes"] = tfs
    if not tfs:
        raise RuntimeError("fetchOHLCV/timeframes پشتیبانی نمی‌شود")
    k = int(time.time() // 3600) % max(len(mk), 1)
    mk = mk[k:] + mk[:k]

    def fetch(mid, tf, since):
        return ex.fetch_ohlcv(mid, tf, since)   # limit پیش‌فرض خود صرافی (هر صرافی سقف متفاوتی دارد؛ مثلاً Bitget ≤۲۰۰)
    _spot_pull(exid, [(m["symbol"], m["symbol"]) for m in mk], fetch, tfs, deadline, st, 100)


def spot(_argv=None):
    """
    Spot همهٔ جفت‌ارزها و تایم‌فریم‌ها. صرافی‌ها: SPOT_EXCHANGES (پیش‌فرض: binance, okx, bitget, gateio, kucoin, kraken, coinbase, bitstamp, htx, mexc, cryptocom, bitfinex, gemini, whitebit, poloniex, bingx, lbank, bitmart).
    هر صرافی در thread جدا؛ صرافی‌ای که از GitHub بلاک باشد در data/_spot_diag.json با علت ثبت و رد می‌شود. خروجی در Bulk: spot_<صرافی>/ohlcv/<جفت>/<تایم‌فریم>.
    """
    exs = env_list("SPOT_EXCHANGES", "binance,okx,bitget,gateio,kucoin,kraken,coinbase,bitstamp,htx,mexc,cryptocom,bitfinex,gemini,whitebit,poloniex,bingx,lbank,bitmart")
    deadline = time.time() + 60 * float(os.environ.get("SPOT_MAX_MINUTES", "100"))
    diag = {}

    def work(exid):
        st = diag.setdefault(exid, {"markets": 0, "calls": 0, "rows": 0, "errors": []})
        try:
            if exid == "binance":
                _spot_binance(deadline, st)
            else:
                _spot_ccxt(exid, deadline, st)
        except Exception as e:
            st["errors"].append("fatal: %s" % str(e)[:160])
            log("spot", exid, "FAIL", str(e)[:120])
        log("spot", exid, {k: v for k, v in st.items() if k != "errors"})
    with ThreadPoolExecutor(max_workers=max(1, len(exs))) as pool:
        list(pool.map(work, exs))
    diag["utc"] = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(os.path.join(DATA_DIR, "_spot_diag.json"), "w", encoding="utf-8") as f:
        json.dump(diag, f, indent=1, ensure_ascii=False)


def gate(_argv=None):
    """
    Gate.io Futures (USDT): آمار قرارداد (OI، نسبت Long/Short، لیکویدیشن‌ها) — منبع جایگزین/مکمل Coinglass؛ API عمومی و رایگان.
    مسیر: gate/contract_stats/<CONTRACT>/<interval>. ساختار پاسخ تأییدنشده است؛ هر خطا در gaps و لاگ ثبت می‌شود.
    """
    base_url = "https://api.gateio.ws/api/v4/futures/usdt"
    r = safe_get(base_url + "/contracts", {})
    if r.status_code != 200:
        log("FAIL gate contracts", r.status_code, r.text[:120])
        gap_add("gate", "gate:contracts", "HTTP %s" % r.status_code)
        return
    names = [c["name"] for c in r.json() if isinstance(c, dict) and c.get("name")]
    mx = int(os.environ.get("GATE_MAX_CONTRACTS", "1000"))
    names = names[:mx]
    if names:
        k = int(time.time() // 43200) % len(names)
        names = names[k:] + names[:k]
    dl = time.time() + 60 * float(os.environ.get("GATE_MAX_MINUTES", "90"))
    ivs = env_list("GATE_INTERVALS", "5m,15m,30m,1h,4h,1d")
    step = {"5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}
    for nm in names:
        if time.time() > dl:
            log("gate: زمان تمام شد؛ اجرای بعدی ادامه می‌دهد")
            break
        for iv in ivs:
            base = os.path.join(DATA_DIR, "gate", "contract_stats", nm, iv)
            lt = last_ts(base)
            now = int(time.time())
            frm = int(lt / 1000) - step[iv] if lt else now - 100 * step[iv]
            rr = safe_get(base_url + "/contract_stats", {"contract": nm, "interval": iv, "from": max(frm, 0), "limit": 100})
            time.sleep(0.25)
            if rr.status_code != 200:
                gap_add("gate", "gate:%s:%s" % (nm, iv), "HTTP %s" % rr.status_code)
                continue
            rows = []
            for d in rr.json():
                if isinstance(d, dict) and "time" in d:
                    d = dict(d)
                    d["t"] = int(d.pop("time")) * 1000
                    rows.append(d)
            n = append_rows(base, rows)
            gap_ok("gate:%s:%s" % (nm, iv))
            if n:
                log("gate", nm, iv, "+%d" % n)


# ------------------------------------------------ DefiLlama (API رسمی و رایگان؛ تمام بخش‌های سری‌زمانی)
DL_KEY = os.environ.get("DEFILLAMA_API_KEY", "")


def _dl_url(url):
    """با کلید Pro (DEFILLAMA_API_KEY)، مسیرهای api.llama.fi از pro-api.llama.fi/<کلید>/api/... می‌روند (سقف نرخ بالاتر + بخش‌های فقط‌Pro)."""
    if DL_KEY and url.startswith("https://api.llama.fi/"):
        return "https://pro-api.llama.fi/%s/api/%s" % (DL_KEY, url[len("https://api.llama.fi/"):])
    return url


def _dl_get(url, params=None):
    r = safe_get(_dl_url(url), params or {})
    time.sleep(float(os.environ.get("DL_SLEEP", "0.25")))
    return r


def _dl_put(diag, group, base, rows):
    n = append_rows(base, rows)
    diag[group] = diag.get(group, 0) + n
    return n


def defillama(_argv=None):
    """
    همهٔ سری‌های زمانی DefiLlama از API رسمی: TVL زنجیره‌ها و پروتکل‌ها، استیبل‌کوین‌ها، حجم DEX، کارمزد، آپشن، مشتقه، Yield، پل‌ها.
    (وب‌سایت اسکرپ/OCR نمی‌شود؛ همین داده‌ها دقیقاً از همین API می‌آیند.) خروجی: data/defillama/<نوع>/<شناسه>/1d ؛ تشخیص: data/defillama/_diag.json
    اگر از این داده منتشر می‌کنید، منبع را ذکر کنید: DefiLlama.
    """
    dl = time.time() + 60 * float(os.environ.get("DL_MAX_MINUTES", "120"))
    diag, errors = {}, []

    def ok(r, what):
        if r.status_code != 200:
            if len(errors) < 15:
                errors.append("%s: HTTP %s" % (what, r.status_code))
            gap_add("defillama", "defillama:" + what, "HTTP %s" % r.status_code)
            return False
        gap_ok("defillama:" + what)
        return True

    def rot(lst):
        if lst:
            k = int(time.time() // 43200) % len(lst)
            return lst[k:] + lst[:k]
        return lst

    # ۱) مجموع و زنجیره‌ها (مسیرهای قدیمی ۳‌بخشی حفظ شد)
    base_sets = [("stablecoins_total", "https://stablecoins.llama.fi/stablecoincharts/all"),
                 ("tvl_all", "https://api.llama.fi/v2/historicalChainTvl")]
    chains = env_list("DL_CHAINS", "auto")
    if chains == ["auto"]:
        r = _dl_get("https://api.llama.fi/v2/chains")
        chains = [c["name"] for c in r.json() if isinstance(c, dict) and c.get("name")] if ok(r, "chains") else ["Ethereum", "Solana", "Tron", "BSC", "Arbitrum", "Base"]
    diag["chains"] = len(chains)
    for name, url in base_sets + [("tvl_" + c, "https://api.llama.fi/v2/historicalChainTvl/" + c) for c in chains]:
        r = _dl_get(url)
        if not ok(r, name):
            continue
        rows = []
        for d in r.json():
            if isinstance(d, dict) and "date" in d:
                try:
                    rows.append(dict(d, t=int(float(d["date"])) * 1000))
                except ValueError:
                    pass
        _dl_put(diag, "chains_tvl", os.path.join(DATA_DIR, "defillama", name, "1d"), rows)

    # ۲) استیبل‌کوین‌ها: کل هر زنجیره + تک‌تک استیبل‌ها
    r = _dl_get("https://stablecoins.llama.fi/stablecoinchains")
    if ok(r, "stablecoinchains"):
        for c in rot([x["name"] for x in r.json() if isinstance(x, dict) and x.get("name")]):
            if time.time() > dl:
                break
            rr = _dl_get("https://stablecoins.llama.fi/stablecoincharts/" + c)
            if ok(rr, "stablecoincharts:" + c):
                rows = []
                for d in rr.json():
                    try:
                        v = d.get("totalCirculatingUSD") or {}
                        rows.append({"t": int(float(d["date"])) * 1000, "usd": float(sum(v.values())) if v else None})
                    except Exception:
                        pass
                _dl_put(diag, "stablecoin_chain", os.path.join(DATA_DIR, "defillama", "stablecoin_chain", c, "1d"), rows)
    r = _dl_get("https://stablecoins.llama.fi/stablecoins", {"includePrices": "false"})
    if ok(r, "stablecoins"):
        assets = [x for x in r.json().get("peggedAssets", []) if isinstance(x, dict) and x.get("id") is not None]
        for x in rot(assets):
            if time.time() > dl:
                break
            rr = _dl_get("https://stablecoins.llama.fi/stablecoin/%s" % x["id"])
            if not ok(rr, "stablecoin:%s" % x["id"]):
                continue
            for chain, cb in (rr.json().get("chainBalances") or {}).items():
                rows = []
                for tk in (cb.get("tokens") or []):
                    try:
                        circ = tk.get("circulating") or {}
                        rows.append({"t": int(float(tk["date"])) * 1000, "circ": float(sum(circ.values())) if circ else None})
                    except Exception:
                        pass
                sid = "%s_%s" % (str(x.get("symbol") or x["id"]).replace("/", "-"), chain.replace("/", "-").replace(" ", "-"))
                _dl_put(diag, "stablecoin_asset", os.path.join(DATA_DIR, "defillama", "stablecoin", sid, "1d"), rows)

    # ۳) TVL تک‌تک پروتکل‌ها
    r = _dl_get("https://api.llama.fi/protocols")
    if ok(r, "protocols"):
        slugs = [p["slug"] for p in r.json() if isinstance(p, dict) and p.get("slug")]
        diag["protocols_listed"] = len(slugs)
        for sl in rot(slugs):
            if time.time() > dl:
                log("defillama: زمان تمام شد؛ اجرای بعدی از جای دیگری ادامه می‌دهد")
                break
            rr = _dl_get("https://api.llama.fi/protocol/" + sl)
            if not ok(rr, "protocol:" + sl):
                continue
            rows = []
            for d in (rr.json().get("tvl") or []):
                try:
                    rows.append({"t": int(float(d["date"])) * 1000, "tvl": float(d["totalLiquidityUSD"])})
                except Exception:
                    pass
            _dl_put(diag, "protocol_tvl", os.path.join(DATA_DIR, "defillama", "protocol_tvl", sl, "1d"), rows)

    # ۴) حجم DEX، کارمزد، آپشن، مشتقه، open-interest: مجموع + هر پروتکل
    for kind, dtype in (("dexs", "dailyVolume"), ("fees", "dailyFees"), ("options", "dailyNotionalVolume"), ("derivatives", "dailyVolume"), ("open-interest", "openInterestAtEnd")):
        if kind == "derivatives" and not DL_KEY:
            continue   # فقط API پولی
        r = _dl_get("https://api.llama.fi/overview/" + kind, {"excludeTotalDataChart": "false", "excludeTotalDataChartBreakdown": "true"})
        if not ok(r, "overview:" + kind):
            continue
        j = r.json()
        rows = [{"t": int(p[0]) * 1000, "v": float(p[1])} for p in (j.get("totalDataChart") or []) if isinstance(p, list) and len(p) >= 2 and p[1] is not None]
        _dl_put(diag, "overview_" + kind, os.path.join(DATA_DIR, "defillama", "overview", kind, "1d"), rows)
        for sl in rot([p.get("slug") or p.get("module") for p in (j.get("protocols") or []) if isinstance(p, dict) and (p.get("slug") or p.get("module"))]):
            if time.time() > dl:
                break
            rr = _dl_get("https://api.llama.fi/summary/%s/%s" % (kind, sl), {"excludeTotalDataChart": "false", "excludeTotalDataChartBreakdown": "true", "dataType": dtype})
            if not ok(rr, "summary:%s:%s" % (kind, sl)):
                continue
            rows = [{"t": int(p[0]) * 1000, "v": float(p[1])} for p in (rr.json().get("totalDataChart") or []) if isinstance(p, list) and len(p) >= 2 and p[1] is not None]
            _dl_put(diag, "summary_" + kind, os.path.join(DATA_DIR, "defillama", kind.replace("-", "_"), str(sl).replace("/", "-"), "1d"), rows)

    # ۵) Yield (بزرگ‌ترین استخرها از نظر TVL)
    r = _dl_get("https://yields.llama.fi/pools")
    if ok(r, "yields:pools"):
        pools = sorted([p for p in r.json().get("data", []) if isinstance(p, dict) and p.get("pool")], key=lambda p: -(p.get("tvlUsd") or 0))
        pools = pools[:int(os.environ.get("DL_YIELD_TOP", "3000"))]
        diag["yield_pools"] = len(pools)
        for p in rot(pools):
            if time.time() > dl:
                break
            rr = _dl_get("https://yields.llama.fi/chart/" + p["pool"])
            if not ok(rr, "yield:" + p["pool"]):
                continue
            rows = []
            for d in rr.json().get("data", []):
                try:
                    row = {"t": iso_to_ms(d["timestamp"])}
                    for k in ("tvlUsd", "apy", "apyBase", "apyReward", "il7d"):
                        if d.get(k) is not None:
                            row[k] = float(d[k])
                    rows.append(row)
                except Exception:
                    pass
            _dl_put(diag, "yield", os.path.join(DATA_DIR, "defillama", "yield", p["pool"], "1d"), rows)

    # ۶) حجم پل‌ها
    for name, url in [("all", "https://bridges.llama.fi/bridgevolume/all")] + [(c, "https://bridges.llama.fi/bridgevolume/" + c) for c in rot(chains)[:60]]:
        if time.time() > dl:
            break
        rr = _dl_get(url)
        if ok(rr, "bridgevolume:" + name):
            rows = []
            for d in rr.json():
                try:
                    rows.append({"t": int(float(d["date"])) * 1000, "deposit": float(d.get("depositUSD") or 0), "withdraw": float(d.get("withdrawUSD") or 0)})
                except Exception:
                    pass
            _dl_put(diag, "bridge_volume", os.path.join(DATA_DIR, "defillama", "bridge_volume", str(name).replace(" ", "-"), "1d"), rows)

    # ۷) فهرست‌های رویدادی (کوچک): کامل بازنویسی می‌شوند
    os.makedirs(os.path.join(DATA_DIR, "defillama", "_snapshots"), exist_ok=True)
    snaps = [("raises", "https://api.llama.fi/raises"), ("hacks", "https://api.llama.fi/hacks"), ("oracles", "https://api.llama.fi/oracles"),
             ("categories", "https://api.llama.fi/categories"), ("treasuries", "https://api.llama.fi/treasuries"), ("emissions", "https://api.llama.fi/emissions")] if DL_KEY else []
    if DL_KEY:
        snaps.append(("etfs", "https://pro-api.llama.fi/%s/etfs/snapshot" % DL_KEY))
    for name, url in snaps:
        rr = _dl_get(url)
        if ok(rr, "snapshot:" + name):
            with open(os.path.join(DATA_DIR, "defillama", "_snapshots", name + ".json"), "w", encoding="utf-8") as f:
                json.dump(rr.json(), f, separators=(",", ":"))
    diag["errors"] = errors
    diag["utc"] = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
    with open(os.path.join(DATA_DIR, "defillama", "_diag.json"), "w", encoding="utf-8") as f:
        json.dump(diag, f, indent=1)
    log("defillama diag:", diag)


def probe_count(_argv=None):
    """تعداد نتیجه‌ها. چون GitHub اجرای زمان‌بندی‌شده را کم می‌کند، اگر حداقل ۶ نتیجه در بازهٔ ≥۴۸ ساعت
    جمع شده باشد عدد ۹۶ برمی‌گرداند تا probe.yml همان‌جا گزارش را بسازد و خودش را غیرفعال کند."""
    base = os.path.join(DATA_DIR, "probe", "github", "runs")
    ts = []
    if os.path.isdir(base):
        for fn in os.listdir(base):
            with open(os.path.join(base, fn), encoding="utf-8") as f:
                for x in f:
                    if x.strip():
                        try:
                            ts.append(int(json.loads(x)["t"]))
                        except Exception:
                            pass
    n = len(ts)
    if n >= 6 and (max(ts) - min(ts)) >= 48 * 3600 * 1000:
        n = max(n, 96)
    print(n)



# ------------------------------------------------- TradingView (tvdatafeed): دریافت کندل‌های بسته با تلاش مجدد
_TV_INTERVALS = {"1m": "in_1_minute", "3m": "in_3_minute", "5m": "in_5_minute", "15m": "in_15_minute",
                 "30m": "in_30_minute", "45m": "in_45_minute", "1h": "in_1_hour", "2h": "in_2_hour",
                 "3h": "in_3_hour", "4h": "in_4_hour", "1d": "in_daily", "1w": "in_weekly", "1M": "in_monthly"}


def tv_closed_candles(symbol, exchange, interval="1m", n_bars=300, retries=4, tv=None, to_utc=True):
    """
    کندل‌های «بسته‌شده» را از tvdatafeed برمی‌گرداند (DataFrame) و خودکار:
      - اگر اتصال قطع شد یا خروجی خالی/None بود، تا `retries` بار با فاصلهٔ ۲،۴،۸،... ثانیه دوباره تلاش می‌کند
        و بین تلاش‌ها اتصال را از نو می‌سازد؛
      - ردیف آخر (کندل در حال تشکیل) را حذف می‌کند؛
      - اگر to_utc=True ساعت ردیف‌ها را از ساعت محلی دستگاه به UTC تبدیل می‌کند (tvdatafeed زمان محلی می‌دهد).
    مثال:  df = tv_closed_candles("BTCUSDT", "BINANCE", "15m", 500)
    """
    from tvDatafeed import TvDatafeed, Interval
    iv = getattr(Interval, _TV_INTERVALS[interval])
    last_err = None
    for i in range(retries):
        try:
            tv = tv or TvDatafeed()
            df = tv.get_hist(symbol=symbol, exchange=exchange, interval=iv, n_bars=n_bars + 1)
            if df is not None and len(df) > 1 and df.index.is_monotonic_increasing:
                df = df.iloc[:-1]
                if to_utc:
                    off = datetime.now().astimezone().utcoffset()
                    df = df.copy()
                    df.index = df.index - off
                return df
            last_err = "empty or invalid result"
        except Exception as e:  # noqa
            last_err = repr(e)
        log("tvdatafeed attempt %d/%d failed: %s" % (i + 1, retries, last_err))
        tv = None  # اتصال جدید
        time.sleep(min(2 ** (i + 1), 30))
    raise RuntimeError("tvdatafeed failed after %d attempts: %s" % (retries, last_err))


def tvdemo(argv):
    """python collector.py tvdemo BTCUSDT BINANCE 15m   (نیاز: pip install tvdatafeed از گیت‌هاب rongardF)"""
    sym, exch, iv = (argv + ["BTCUSDT", "BINANCE", "15m"][len(argv):])[:3]
    print(tv_closed_candles(sym, exch, iv, 10).tail(5))



# ----------------------------------------------------------- OKX (عمومی، بدون کلید؛ از GitHub باز است)
OKX = "https://www.okx.com"
OKX_PERIODS = {"5m": 300000, "1H": 3600000, "1D": 86400000}


def _okx_get(path, params):
    r = safe_get(OKX + path, params)
    time.sleep(0.45)  # سقف: ۵ درخواست در ۲ ثانیه برای هر IP
    if r.status_code != 200:
        return r.status_code, None
    try:
        j = r.json()
    except Exception:
        return 599, None
    if str(j.get("code")) != "0":
        return 400, j.get("msg")
    return 200, j.get("data")


def okx(_argv=None):
    """
    OKX rubik (نسبت Long/Short، OI+حجم، Taker) برای همهٔ ارزهای قرارداد، + فاندینگ تاریخی + لیکویدیشن اخیر.
    نگه‌داری OKX: ۵ دقیقه ≈ ۲ روز اخیر، ۱ ساعت ≈ ۳۰ روز، ۱ روز ≈ ۱۸۰ روز؛ پس باید دست‌کم روزی یک بار اجرا شود.
    """
    if _size_guard("okx"):
        return
    code, data = _okx_get("/api/v5/rubik/stat/trading-data/support-coin", {})
    coins = []
    if code == 200 and isinstance(data, dict):
        coins = list(data.get("contract") or [])
    if not coins:
        coins = ["BTC", "ETH"]
        log("okx: فهرست ارزها گرفته نشد؛ فقط BTC/ETH")
    want = env_list("OKX_COINS", "auto")
    if want != ["auto"]:
        coins = [c for c in coins if c in want] or want
    else:
        mx = int(os.environ.get("OKX_MAX_COINS", "30"))
        pri = [c for c in AUTO_PRIORITY if c in coins]
        coins = (pri + [c for c in coins if c not in pri])[:mx]
    if coins:  # چرخش: هر ۱۲ ساعت از جای دیگری شروع، تا دم فهرست گرسنه نماند
        k = int(time.time() // 43200) % len(coins)
        coins = coins[k:] + coins[:k]
    _okx_dl = time.time() + 60 * float(os.environ.get("OKX_MAX_MINUTES", "120"))
    periods = env_list("OKX_PERIODS", "5m,1H,1D")
    log("okx coins:", len(coins))
    kinds = [("long-short-account-ratio", "/api/v5/rubik/stat/contracts/long-short-account-ratio", ("ratio",)),
             ("open-interest-volume", "/api/v5/rubik/stat/contracts/open-interest-volume", ("oi", "vol")),
             ("taker-volume", "/api/v5/rubik/stat/taker-volume", ("sell", "buy"))]
    for coin in coins:
        if time.time() > _okx_dl:
            log("okx: زمان تمام شد؛ اجرای بعدی از جای دیگری ادامه می‌دهد")
            break
        for per in periods:
            for name, path, cols in kinds:
                base = os.path.join(DATA_DIR, "okx", name, coin, per)
                gkey = "okx:%s:%s:%s" % (name, coin, per)
                params = {"ccy": coin, "period": per}
                if name == "taker-volume":
                    params["instType"] = "CONTRACTS"
                code, data = _okx_get(path, params)
                if code != 200 or data is None:
                    gap_add("okx", gkey, "HTTP/code %s %s" % (code, str(data)[:80]))
                    continue
                rows = []
                for row in data:
                    try:
                        d = {"t": int(row[0])}
                        for i, c in enumerate(cols):
                            d[c] = float(row[i + 1])
                        rows.append(d)
                    except (ValueError, IndexError):
                        continue
                n = append_rows(base, rows)
                gap_ok(gkey)
                if n:
                    log("okx", name, coin, per, "+%d" % n)
        # --- فاندینگ تاریخی (OKX حدود ۳ ماه نگه می‌دارد) ---
        inst = "%s-USDT-SWAP" % coin
        base = os.path.join(DATA_DIR, "okx", "funding-rate", coin, "8h")
        lt, after, got, pages = last_ts(base), None, [], 0
        while pages < 10:
            params = {"instId": inst, "limit": 100}
            if after:
                params["after"] = after
            code, data = _okx_get("/api/v5/public/funding-rate-history", params)
            pages += 1
            if code != 200 or not data:
                if code != 200:
                    gap_add("okx", "okx:funding:" + coin, "code %s" % code)
                break
            for d in data:
                try:
                    got.append({"t": int(d["fundingTime"]), "rate": float(d["fundingRate"]),
                                "realized": float(d["realizedRate"]) if d.get("realizedRate") not in (None, "") else None})
                except (ValueError, KeyError):
                    pass
            oldest = min(int(d["fundingTime"]) for d in data)
            if oldest <= lt or len(data) < 100:
                break
            after = str(oldest)
        n = append_rows(base, got)
        if n:
            log("okx funding", coin, "+%d" % n)
        # --- لیکویدیشن‌های اخیر ---
        base = os.path.join(DATA_DIR, "okx", "liquidation", coin, "event")
        code, data = _okx_get("/api/v5/public/liquidation-orders",
                              {"instType": "SWAP", "uly": "%s-USDT" % coin, "state": "filled", "limit": 100})
        if code == 200 and data:
            rows = []
            for blk in data:
                for d in blk.get("details", []):
                    try:
                        dd = dict(d)
                        dd["t"] = int(d["ts"])
                        dd["instId"] = blk.get("instId")
                        rows.append(dd)
                    except (ValueError, KeyError):
                        pass
            n = append_rows(base, rows)
            if n:
                log("okx liquidation", coin, "+%d" % n)



# --------------------------------------------- خواندن HTML صفحه (سبک، بدون مرورگر) و OCR تصویر صفحه
from html.parser import HTMLParser
import re as _re
import hashlib


class _TableParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tables, self._cur, self._row, self._cell, self._depth = [], None, None, None, 0

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self._cur = {"i": len(self.tables), "rows": []}
        elif tag == "tr" and self._cur is not None:
            self._row = []
        elif tag in ("td", "th") and self._row is not None:
            self._cell = []

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self._row is not None and self._cell is not None:
            self._row.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._cur is not None and self._row is not None:
            self._cur["rows"].append(self._row)
            self._row = None
        elif tag == "table" and self._cur is not None:
            self.tables.append(self._cur)
            self._cur = None

    def handle_data(self, data):
        if self._cell is not None:
            self._cell.append(data)


BROWSER_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/124.0 Safari/537.36")


def webhtml(argv):
    """
    ساده‌ترین روش: HTML صفحه را مثل مرورگر می‌گیرد (بدون Playwright) و
      - JSON داخلی صفحه (__NEXT_DATA__ و script های application/json) را با تاریخ ذخیره می‌کند (فقط وقتی تغییر کرده)،
      - سری‌های زمانی داخل آن JSON را استخراج می‌کند،
      - جدول‌های <table> را به‌صورت عکس لحظه‌ای ذخیره می‌کند.
    صفحه‌هایی که با جاوااسکریپت ساخته می‌شوند ممکن است در HTML خام چیزی نداشته باشند؛ آن‌ها برای webchart (مرورگر) هستند.
    """
    urls = _resolve_urls(argv)
    st = load_state()
    for url in urls:
        site = _slug(url.split("://", 1)[-1])
        r = safe_get(url, headers={"User-Agent": BROWSER_UA, "Accept": "text/html,application/xhtml+xml"})
        if r.status_code != 200:
            log("FAIL webhtml", url, r.status_code)
            gap_add("web", "webhtml:" + site, "HTTP %s" % r.status_code)
            continue
        html = r.text
        now_ms = int(time.time() * 1000)
        info = {"url": url, "bytes": len(html), "utc": fmt_ms(now_ms)}
        blobs = []
        for m in _re.finditer(r'<script[^>]*?(?:id="__NEXT_DATA__"|type="application/(?:ld\+)?json")[^>]*>(.*?)</script>', html, _re.S):
            blobs.append(m.group(1))
        info["json_blobs"] = len(blobs)
        new = {"json_series": 0, "tables": 0}
        base = os.path.join(DATA_DIR, "web", site, "html")
        for i, b in enumerate(blobs):
            h = hashlib.sha1(b.encode("utf-8", "ignore")).hexdigest()
            key = "webhtml:%s:%d" % (site, i)
            try:
                j = json.loads(b)
            except Exception:
                continue
            if st.get(key) != h and len(b) < 3_000_000:
                os.makedirs(base, exist_ok=True)
                with open(os.path.join(base, "blob%d_%s.json" % (i, datetime.now(UTC).strftime("%Y%m%d_%H%M"))), "w", encoding="utf-8") as f:
                    f.write(b)
                st[key] = h
            found = []
            _json_series(j, found)
            for pth, lst in found[:8]:
                rows = []
                for d in lst:
                    if not isinstance(d, dict):
                        continue
                    tk = next((k for k in TIME_KEYS if k in d), None)
                    if tk:
                        try:
                            dd = dict(d)
                            dd["t"] = any_to_ms(d[tk])
                            rows.append(dd)
                        except Exception:
                            pass
                new["json_series"] += append_rows(os.path.join(DATA_DIR, "web", site, "htmljson", _slug(pth)[-40:]), rows)
        tp = _TableParser()
        try:
            tp.feed(html)
        except Exception:
            pass
        info["tables"] = len(tp.tables)
        by_t = {}
        for ti, rec in _tables_to_records(tp.tables):
            by_t.setdefault(ti, []).append({"t": now_ms, "cells": rec})
        for ti, rows in by_t.items():
            new["tables"] += append_rows(os.path.join(DATA_DIR, "web", site, "htmltable%d" % ti, "snap"), rows, dedupe=False)
        info["new_rows"] = new
        os.makedirs(os.path.join(DATA_DIR, "web", site), exist_ok=True)
        with open(os.path.join(DATA_DIR, "web", site, "diag_html_latest.json"), "w", encoding="utf-8") as f:
            json.dump(info, f, ensure_ascii=False, indent=1)
        log("webhtml", url, info)
    save_state(st)


def webocr(argv):
    """اسکرین‌شات کل صفحه با Playwright + OCR (Tesseract). متن خوانده‌شده با زمان ذخیره می‌شود. دقت پایین است؛ آخرین راه."""
    urls = _resolve_urls(argv)
    try:
        from playwright.sync_api import sync_playwright
        import pytesseract
        from PIL import Image
    except ImportError:
        log("نیاز: pip install playwright pytesseract pillow  و  apt-get install tesseract-ocr")
        return
    os.makedirs("webshots", exist_ok=True)
    for url in urls:
        site = _slug(url.split("://", 1)[-1])
        with sync_playwright() as p:
            b = p.chromium.launch()
            pg = b.new_context(viewport={"width": 1600, "height": 1200}, user_agent=BROWSER_UA,
                               device_scale_factor=2).new_page()
            pg.goto(url, wait_until="networkidle", timeout=90000)
            pg.wait_for_timeout(10000)
            path = os.path.join("webshots", site + "_ocr.png")
            pg.screenshot(path=path, full_page=True)
            b.close()
        text = pytesseract.image_to_string(Image.open(path), config="--psm 6")
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        append_rows(os.path.join(DATA_DIR, "web", site, "ocr", "snap"),
                    [{"t": int(time.time() * 1000), "lines": lines[:3000]}], dedupe=False)
        log("webocr", url, "lines=%d" % len(lines))



# ------------------------------------------------ Bybit (از GitHub ۴۰۳ می‌دهد؛ فقط با پروکسی خودکار)
BYBIT = "https://api.bybit.com"


def _bybit_get(path, params):
    r = safe_get(BYBIT + path, params)
    time.sleep(0.25)
    if r.status_code != 200:
        return r.status_code, None
    try:
        j = r.json()
    except Exception:
        return 599, None
    if j.get("retCode") != 0:
        return 400, j.get("retMsg")
    return 200, j.get("result") or {}


def bybit(_argv=None):
    """OI تاریخی، نسبت Long/Short حساب‌ها و فاندینگ از Bybit v5 (نام پارامترها از حافظه؛ تست نشده با سرور واقعی)."""
    symbols = _binance_symbols("BYBIT_SYMBOLS", "BYBIT_MAX_SYMBOLS", "BTCUSDT,ETHUSDT")
    if symbols:
        k = int(time.time() // 43200) % len(symbols)
        symbols = symbols[k:] + symbols[:k]
    _by_dl = time.time() + 60 * float(os.environ.get("BYBIT_MAX_MINUTES", "120"))
    try:
        for sym in symbols:
            if time.time() > _by_dl:
                log("bybit: زمان تمام شد؛ اجرای بعدی از جای دیگری ادامه می‌دهد")
                break
            # --- open interest ---
            for per in env_list("BYBIT_OI_PERIODS", "5min,15min,30min,1h,4h,1d"):
                base = os.path.join(DATA_DIR, "bybit", "open-interest", sym, per)
                lt, cursor, got, pages = last_ts(base), None, [], 0
                gkey = "bybit:oi:%s:%s" % (sym, per)
                while pages < 40:
                    params = {"category": "linear", "symbol": sym, "intervalTime": per, "limit": 200}
                    if lt:
                        params["startTime"] = lt + 1
                    if cursor:
                        params["cursor"] = cursor
                    code, res = _bybit_get("/v5/market/open-interest", params)
                    pages += 1
                    if code != 200:
                        gap_add("bybit", gkey, "code %s %s" % (code, str(res)[:80]))
                        break
                    for d in res.get("list", []):
                        try:
                            got.append({"t": int(d["timestamp"]), "oi": float(d["openInterest"])})
                        except (ValueError, KeyError):
                            pass
                    cursor = res.get("nextPageCursor")
                    if not cursor:
                        gap_ok(gkey)
                        break
                n = append_rows(base, got)
                if n:
                    log("bybit oi", sym, per, "+%d" % n)
            # --- account ratio ---
            for per in env_list("BYBIT_LS_PERIODS", "5min,15min,30min,1h,4h,1d"):
                base = os.path.join(DATA_DIR, "bybit", "account-ratio", sym, per)
                lt = last_ts(base)
                params = {"category": "linear", "symbol": sym, "period": per, "limit": 500}
                if lt:
                    params["startTime"] = lt + 1
                code, res = _bybit_get("/v5/market/account-ratio", params)
                gkey = "bybit:ls:%s:%s" % (sym, per)
                if code != 200:
                    gap_add("bybit", gkey, "code %s %s" % (code, str(res)[:80]))
                    continue
                rows = []
                for d in res.get("list", []):
                    try:
                        rows.append({"t": int(d["timestamp"]), "buy": float(d["buyRatio"]), "sell": float(d["sellRatio"])})
                    except (ValueError, KeyError):
                        pass
                gap_ok(gkey)
                n = append_rows(base, rows)
                if n:
                    log("bybit ls", sym, per, "+%d" % n)
            # --- funding history ---
            base = os.path.join(DATA_DIR, "bybit", "funding-rate", sym, "8h")
            lt, end, got, pages = last_ts(base), None, [], 0
            while pages < 15:
                params = {"category": "linear", "symbol": sym, "limit": 200}
                if end:
                    params["endTime"] = end
                code, res = _bybit_get("/v5/market/funding/history", params)
                pages += 1
                if code != 200:
                    gap_add("bybit", "bybit:funding:" + sym, "code %s" % code)
                    break
                lst = res.get("list", [])
                for d in lst:
                    try:
                        got.append({"t": int(d["fundingRateTimestamp"]), "rate": float(d["fundingRate"])})
                    except (ValueError, KeyError):
                        pass
                if not lst:
                    break
                oldest = min(int(d["fundingRateTimestamp"]) for d in lst)
                if oldest <= lt or len(lst) < 200:
                    break
                end = oldest - 1
            n = append_rows(base, got)
            if n:
                log("bybit funding", sym, "+%d" % n)
    except Blocked as e:
        log("BLOCKED (bybit):", e)
        gap_add("bybit", "bybit:blocked", str(e))



# --------------------------------------------------------- Snowflake (اجرای SQL های شما، مثلاً Dune Datashare)
def snowflake(_argv=None):
    """
    فایل snowflake_queries.json در ریشهٔ ریپو: لیستی از {"name": "...", "sql": "...", "time_col": "block_date" (اختیاری)}.
    در sql می‌توانید {since} بگذارید (آخرین زمان ذخیره‌شده، یا 1970-01-01). خروجی: data/snowflake/<name>/query/*.jsonl
    متغیرها: SNOWFLAKE_ACCOUNT (org-account)، SNOWFLAKE_USER، SNOWFLAKE_WAREHOUSE، و یکی از:
      SNOWFLAKE_PASSWORD | SNOWFLAKE_TOKEN (Programmatic Access Token) | SNOWFLAKE_PRIVATE_KEY (PEM)
    اختیاری: SNOWFLAKE_ROLE، SNOWFLAKE_DATABASE
    """
    acct, user = os.environ.get("SNOWFLAKE_ACCOUNT"), os.environ.get("SNOWFLAKE_USER")
    if not acct or not user:
        log("SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER تنظیم نشده؛ snowflake رد شد")
        return
    try:
        import snowflake.connector as sf
    except ImportError:
        log("pip install snowflake-connector-python")
        return
    try:
        with open("snowflake_queries.json", encoding="utf-8") as f:
            queries = json.load(f)
    except Exception as e:
        log("snowflake_queries.json خوانده نشد:", e)
        return
    kw = {"account": acct, "user": user}
    for env, k in (("SNOWFLAKE_WAREHOUSE", "warehouse"), ("SNOWFLAKE_ROLE", "role"), ("SNOWFLAKE_DATABASE", "database")):
        if os.environ.get(env):
            kw[k] = os.environ[env]
    if os.environ.get("SNOWFLAKE_PRIVATE_KEY"):
        from cryptography.hazmat.primitives import serialization
        pk = serialization.load_pem_private_key(os.environ["SNOWFLAKE_PRIVATE_KEY"].encode(), password=None)
        kw["private_key"] = pk.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption())
    elif os.environ.get("SNOWFLAKE_TOKEN"):
        kw["authenticator"] = "PROGRAMMATIC_ACCESS_TOKEN"
        kw["token"] = os.environ["SNOWFLAKE_TOKEN"]
    else:
        kw["password"] = os.environ.get("SNOWFLAKE_PASSWORD", "")
    try:
        con = sf.connect(**kw)
    except Exception as e:
        log("FAIL snowflake connect:", repr(e)[:200])
        gap_add("snowflake", "snowflake:connect", repr(e))
        return
    from decimal import Decimal
    for q in queries:
        name, sql, tcol = q.get("name"), q.get("sql"), q.get("time_col")
        if not name or not sql:
            continue
        base = os.path.join(DATA_DIR, "snowflake", _slug(name), "query")
        lt = last_ts(base)
        since = datetime.fromtimestamp(lt / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S") if lt else "1970-01-01 00:00:00"
        try:
            cur = con.cursor()
            cur.execute(sql.replace("{since}", since))
            cols = [c[0].lower() for c in cur.description]
            rows = []
            while True:
                batch = cur.fetchmany(5000)
                if not batch:
                    break
                for r in batch:
                    d = {}
                    for c, v in zip(cols, r):
                        if isinstance(v, Decimal):
                            v = float(v)
                        elif isinstance(v, (bytes, bytearray)):
                            v = bytes(v).hex()
                        elif hasattr(v, "isoformat"):
                            v = v.isoformat()
                        d[c] = v
                    rows.append(d)
            gap_ok("snowflake:" + name)
        except Exception as e:
            log("FAIL snowflake", name, repr(e)[:200])
            gap_add("snowflake", "snowflake:" + name, repr(e))
            continue
        tc = (tcol or "").lower()
        if tc and rows and tc in rows[0]:
            for d in rows:
                d["t"] = any_to_ms(d[tc])
            n = append_rows(base, rows)
        else:
            n = append_rows(base, [{"t": int(time.time() * 1000), "row": d} for d in rows], dedupe=False)
        log("snowflake", name, "+%d" % n)
    con.close()



# ------------------------------------------------------- نگهبان انقضا (retention-aware watchdog)
def _retention_s(source, label):
    """چند ثانیه این منبع، دادهٔ قدیمی را نگه می‌دارد (None = نامحدود/نامعلوم)."""
    if source == "coinalyze":
        return None if label == "daily" else 1500 * CZ_INTERVALS.get(label, 10 ** 9)
    if source == "binance_fapi":
        return 30 * 86400
    if source == "okx":
        return {"5m": 2 * 86400, "1H": 30 * 86400, "1D": 180 * 86400}.get(label)
    if source == "kote":
        return 30 * 86400 if label == "5m" else None
    return None


def watchdog(_argv=None):
    """
    برای هر دیتاست «سن آخرین ردیف ÷ مدت نگه‌داری منبع» (urgency) را حساب می‌کند. هرچه به ۱ نزدیک‌تر باشد، یعنی دادهٔ جاافتاده
    دارد از منبع پاک می‌شود. دیتاست‌هایی که urgency ≥ WATCHDOG_URGENCY (پیش‌فرض ۰٫۳۵) دارند فوراً، به ترتیب فوریت، دوباره گرفته می‌شوند.
    urgency ≥ 0.8 در data/_alerts.txt می‌آید (workflow از آن Issue می‌سازد).
    """
    thr = float(os.environ.get("WATCHDOG_URGENCY", "0.35"))
    danger = float(os.environ.get("WATCHDOG_DANGER", "0.8"))
    now_ms = int(time.time() * 1000)
    items = []  # (urgency, source, parts)
    for source in ("coinalyze", "binance_fapi", "okx", "kote"):
        root = os.path.join(DATA_DIR, source)
        if not os.path.isdir(root):
            continue
        for ds in sorted(os.listdir(root)):
            p1 = os.path.join(root, ds)
            if not os.path.isdir(p1) or ds.startswith("_") or "liquidation" in ds:
                continue
            for sym in sorted(os.listdir(p1)):
                p2 = os.path.join(p1, sym)
                if not os.path.isdir(p2):
                    continue
                for label in sorted(os.listdir(p2)):
                    ret = _retention_s(source, label)
                    if not ret:
                        continue
                    lt = last_ts(os.path.join(p2, label))
                    if not lt:
                        continue
                    items.append(((now_ms - lt) / 1000.0 / ret, source, (ds, sym, label)))
    have = set((it[1],) + tuple(it[2]) for it in items)
    for src, m in lt_all().items():
        if src not in ("coinalyze", "binance_fapi", "okx", "kote"):
            continue
        for rel, v in m.items():
            try:
                _s, ds, sym, label = rel.split("/")
            except ValueError:
                continue
            ret = _retention_s(src, label)
            if "liquidation" in ds or not ret or not v[0] or (src, ds, sym, label) in have:
                continue
            items.append(((now_ms - v[0]) / 1000.0 / ret, src, (ds, sym, label)))
    items.sort(key=lambda x: -x[0])
    urgent = [x for x in items if x[0] >= thr]
    alerts = ["%s | %s | urgency %.2f | آخرین داده %s UTC" % (s, "/".join(p), u, fmt_ms(now_ms - int(u * (_retention_s(s, p[2]) or 0) * 1000)))
              for u, s, p in urgent if u >= danger]
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(os.path.join(DATA_DIR, "_alerts.txt"), "w", encoding="utf-8") as f:
        if alerts:
            f.write("دیتاست‌هایی که نزدیک انقضای دادهٔ منبع‌اند (باید فوراً گرفته شوند):\n\n" + "\n".join(alerts) + "\n")
    log("watchdog: %d دیتاست پایش شد، %d فوری (≥%.2f)، %d خطرناک (≥%.2f)" % (len(items), len(urgent), thr, len(alerts), danger))
    if not urgent:
        return
    deadline = time.time() + 60 * float(os.environ.get("WATCHDOG_MAX_MINUTES", "40"))
    key = os.environ.get("COINALYZE_API_KEY")
    now_s = int(time.time())
    srcs = set()
    for u, source, (ds, sym, label) in urgent:
        if source == "coinalyze" and key:
            if time.time() > deadline:
                break
            n, _f = _cz_fetch(key, ds + "-history", sym, label, now_s, os.environ.get("COINALYZE_USD", "true"))
            log("watchdog coinalyze", ds, sym, label, "u=%.2f" % u, "+%d" % n)
        else:
            srcs.add(source)
    for s in srcs:
        if time.time() > deadline:
            break
        log("watchdog: اجرای مجدد منبع", s)
        try:
            {"binance_fapi": binance, "okx": okx, "kote": kote}[s]()
        except Exception as e:
            log("watchdog error", s, repr(e)[:150])


# ------------------------------------------------ دانلود و ادغام دادهٔ Bulk (برای بک‌تست؛ روی گوشی/کامپیوتر)
def bulk_download(argv):
    """
    استفاده:  python collector.py bulk-download <منبع> <پوشهٔ مقصد> [ارزها با کاما یا all] [از-روز] [تا-روز]
    مثال:    python collector.py bulk-download coinalyze out SOL,XRP 2026-12-01 2026-12-31
    فایل‌های Release (برچسب <منبع>-<YYYY-MM-DD>) را از ریپو می‌گیرد، تکراری‌ها را حذف می‌کند و همان قالب data/ را می‌سازد:
    <مقصد>/<منبع>/<دیتاست>/<نماد>/<تایم‌فریم>/<YYYY-MM>.jsonl . (حافظه: فقط یک روز در هر لحظه)
    """
    if len(argv) < 2:
        print(bulk_download.__doc__)
        return
    src, dest = argv[0], argv[1]
    coins = None if len(argv) < 3 or argv[2].lower() == "all" else set(c.upper() for c in argv[2].split(","))
    d_from = argv[3] if len(argv) > 3 else "0000-00-00"
    d_to = argv[4] if len(argv) > 4 else "9999-99-99"
    repo = os.environ.get("GITHUB_REPO", "Farshidtbn/derivs-data")
    hdr = dict(UA)
    if os.environ.get("GITHUB_TOKEN"):
        hdr["Authorization"] = "Bearer " + os.environ["GITHUB_TOKEN"]
    rels, page = [], 1
    while True:
        r = requests.get("https://api.github.com/repos/%s/releases" % repo, params={"per_page": 100, "page": page}, headers=hdr, timeout=60)
        if r.status_code != 200:
            print("GitHub API:", r.status_code, r.text[:200])
            break
        part = r.json()
        if not part:
            break
        rels += part
        page += 1
    months = {}
    for x in rels:
        for pre in (src + "-", src + "_alt-"):
            if x["tag_name"].startswith(pre):
                tag = x["tag_name"][len(pre):]
                if d_from[:len(tag)] <= tag <= d_to[:len(tag)] or (len(tag) == 10 and d_from <= tag <= d_to) or (len(tag) == 7 and d_from[:7] <= tag <= d_to[:7]):
                    months.setdefault(tag[:7], []).append(x)
    print("months:", len(months))
    for mon, rel_list in sorted(months.items()):
        rows = {}
        for rel in rel_list:
            for a in rel.get("assets", []):
                if not a["name"].endswith(".jsonl.gz"):
                    continue
                blob = requests.get(a["browser_download_url"], headers=UA, timeout=300).content
                for line in gzip.decompress(blob).decode("utf-8").splitlines():
                    if not line.strip():
                        continue
                    d = json.loads(line)
                    p = d.pop("_p")
                    if p.startswith(src + "_alt/"):
                        p = src + p[len(src + "_alt"):]
                    if coins and _coin_of(p.split("/")[2]) not in coins:
                        continue
                    if month_key(d["t"]) != mon:
                        continue
                    key = (d["t"], str(d.get("trade_id", "")))
                    cur = rows.setdefault(p, {}).get(key)
                    if cur is None or ("_alt" in cur and "_alt" not in d):   # دادهٔ اصلی بر Alt ارجحیت دارد
                        rows[p][key] = d
        n = 0
        for p, byt in rows.items():
            base = os.path.join(dest, p)
            os.makedirs(base, exist_ok=True)
            with open(os.path.join(base, mon + ".jsonl"), "w", encoding="utf-8") as f:   # هر ماه از نو نوشته می‌شود؛ اجرای دوباره بی‌خطر است
                for t in sorted(byt):
                    f.write(json.dumps(byt[t], separators=(",", ":")) + "\n")
            n += len(byt)
        print(mon, "rows written:", n)


# ----------------------------------------------------------------------- main
def _run_list(fns):
    for fn in fns:
        try:
            fn()
        except Exception as e:
            log("ERROR in", fn.__name__, repr(e))


def _web_if_configured(_argv=None):
    if env_list("WEB_URLS", ""):
        webhtml([])


def run_fast(_argv=None):
    """
    Coinalyze ۱ و ۵ دقیقه (همهٔ ارزها)، Binance fapi، OKX، Bybit.
    FAST_LOOP_MINUTES=0 (پیش‌فرض): یک دور. FAST_LOOP_MINUTES>0 (در workflow = ۳۲۵): تا آن مدت دور را تکرار می‌کند
    (هر دور حداقل FAST_CYCLE_MINUTES دقیقه فاصله) و workflow در پایان خودش را دوباره صدا می‌زند (زنجیرهٔ پیوسته).
    """
    loop_s = 60 * float(os.environ.get("FAST_LOOP_MINUTES", "0") or 0)
    period_s = 60 * float(os.environ.get("FAST_CYCLE_MINUTES", "120"))
    t_end = time.time() + loop_s
    cap_cz = float(os.environ.get("COINALYZE_MAX_MINUTES", "200"))
    cap_bn = float(os.environ.get("BINANCE_MAX_MINUTES", "90"))
    cap_ok = float(os.environ.get("OKX_MAX_MINUTES", "120"))
    cap_by = float(os.environ.get("BYBIT_MAX_MINUTES", "120"))
    cycle = 0
    spot_thread = None
    if loop_s and os.environ.get("SPOT_ENABLE", "1") != "0":
        def _spot_loop():
            cap = float(os.environ.get("SPOT_MAX_MINUTES", "100"))
            while time.time() < t_end - 120:
                os.environ["SPOT_MAX_MINUTES"] = str(max(1.0, min(cap, (t_end - time.time()) / 60.0 - 1)))
                try:
                    spot()
                except Exception as e:
                    log("spot loop error:", repr(e)[:150])
                time.sleep(120)
            os.environ["SPOT_MAX_MINUTES"] = str(cap)
        spot_thread = threading.Thread(target=_spot_loop, daemon=True)
        spot_thread.start()
    poll_thread = None
    if loop_s and os.environ.get("POLL_ENABLE", "1") != "0":
        poll_thread = threading.Thread(target=poll_loop, args=(t_end,), daemon=True)
        poll_thread.start()
    deribit_thread = None
    if loop_s and os.environ.get("DERIBIT_HISTORY", "1") != "0":
        deribit_thread = threading.Thread(target=deribit_history_loop, args=(t_end,), daemon=True)
        deribit_thread.start()
    ws_thread = None
    if loop_s and os.environ.get("WS_COLLECT", "0") == "1":
        ws_thread = threading.Thread(target=ws_collect, kwargs={"t_end": t_end}, daemon=True)
        ws_thread.start()
    while True:
        cycle += 1
        t0 = time.time()
        if loop_s:
            rem = max(1.0, (t_end - t0) / 60.0)
            os.environ["COINALYZE_MAX_MINUTES"] = str(min(cap_cz, rem))
            os.environ["BINANCE_MAX_MINUTES"] = str(min(cap_bn, rem))
            os.environ["OKX_MAX_MINUTES"] = str(min(cap_ok, rem))
            os.environ["BYBIT_MAX_MINUTES"] = str(min(cap_by, rem))
        log("fast cycle %d" % cycle)
        _run_list((coinalyze_fast, binance, okx, bybit, gate, gap_sweep))
        lt_save()
        if not loop_s:
            break
        wait = t0 + period_s - time.time()
        if time.time() + max(wait, 0) + 0.25 * period_s >= t_end:   # برای دور بعدی وقت کافی نیست
            break
        sweep_s = 60 * float(os.environ.get("GAP_SWEEP_MINUTES", "5"))
        while time.time() < t0 + period_s:   # در فاصلهٔ دورها: هر ۵ دقیقه حفره‌های باز دوباره امتحان می‌شوند
            time.sleep(max(1.0, min(sweep_s, t0 + period_s - time.time())))
            _run_list((gap_sweep,))
            lt_save()
    if ws_thread:
        ws_thread.join(timeout=120)
    if spot_thread:
        spot_thread.join(timeout=240)
    if poll_thread:
        poll_thread.join(timeout=120)
    if deribit_thread:
        deribit_thread.join(timeout=120)
    _run_list((report,))


def run_daily(_argv=None):
    """روزانه: تایم‌فریم ۱۵ دقیقه تا ۲ ساعت Coinalyze (همهٔ ارزها) + منبع‌های روزانه."""
    _run_list((coinalyze_mid, vision, fill_gaps_vision, coinmetrics, coingecko, blockchain_info, labels, unlock_infer, kote, fred, cryptoquant, defillama, mempool, ccdata,
               bigquery, snowflake, _web_if_configured, report))


def run_slow(_argv=None):
    """هفتگی: ۴ ساعت تا روزانهٔ Coinalyze برای همهٔ ارزها."""
    _run_list((coinalyze_slow, report))


def run_all(_argv=None):
    _run_list((coinalyze_fast, coinalyze_mid, coinalyze_slow, vision, vision_bulk, binance, okx, bybit, coinmetrics, kote,
               bgeometrics, fred, cryptoquant, defillama, mempool, ccdata, bigquery, snowflake,
               _web_if_configured, report))


MODES = {"coinalyze": coinalyze, "coinalyze-markets": coinalyze_markets, "vision": vision,
         "binance": binance, "liq": liq, "coinmetrics": coinmetrics, "bgeometrics": bgeometrics,
         "ccdata": ccdata, "coinglass": coinglass, "kote": kote, "report": report,
         "probe": probe, "probe-report": probe_report, "webprobe": webprobe, "webchart": webscan, "webscan": webscan,
         "fred": fred, "cryptoquant": cryptoquant, "dune": dune, "bigquery": bigquery, "retry": retry,
         "mempool": mempool, "defillama": defillama, "probe-count": probe_count, "tvdemo": tvdemo,
         "okx": okx, "webhtml": webhtml, "webocr": webocr, "mempool-extra": mempool_extra,
         "bybit": bybit, "snowflake": snowflake, "coinalyze-exchanges": coinalyze_exchanges,
         "watchdog": watchdog, "labels": labels, "standby": standby, "blockchair": blockchair, "blockchain-info": blockchain_info, "coingecko": coingecko, "unlock-infer": unlock_infer, "fill-gaps": fill_gaps_vision, "gate": gate, "spot": spot, "gap-sweep": gap_sweep, "ws-collect": ws_collect, "wsa": run_ws, "wsb": run_ws, "wstest": lambda _a=None: ws_collect(["3"]), "vision-bulk": vision_bulk, "bulk-download": bulk_download,
         "coinalyze-fast": coinalyze_fast, "coinalyze-mid": coinalyze_mid, "coinalyze-slow": coinalyze_slow,
         "fast": run_fast, "slow": run_slow,
         "daily": run_daily, "all": run_all}

def _write_run_log(mode):
    """آخرین ۶۰۰ خط لاگ این mode در data/_logs/<mode>.log (برای خواندن از گوشی بدون باز کردن لاگ Actions)."""
    try:
        d = os.path.join(DATA_DIR, "_logs")
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, _slug(mode) + ".log"), "w", encoding="utf-8") as f:
            f.write("\n".join(LOG_BUF[-600:]) + "\n")
    except Exception:
        pass


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode not in MODES:
        print(__doc__)
        sys.exit(1)
    err = None
    if mode in ("fast", "wsa", "wsb") and os.environ.get("CHECKPOINT", "0") == "1":
        threading.Thread(target=checkpoint_loop, daemon=True).start()
    try:
        MODES[mode](sys.argv[2:])
    except BaseException as e:   # خطا را نگه می‌داریم تا بعد از ذخیرهٔ lt و لاگ دوباره بالا برود
        err = e
        import traceback
        traceback.print_exc()
    try:
        lt_save()
    except Exception as _e:
        print("lt_save error:", _e)
    if mode not in ("report", "probe", "probe-count", "probe-report"):
        _write_run_log(mode)
    if _CKPT_LOCK.acquire(timeout=600):   # اگر checkpoint در جریان است صبر کن تا نیمه‌کاره قطع نشود
        _CKPT_LOCK.release()
    if mode in ("fast", "wsa", "wsb", "spot"):   # threadهای پس‌زمینه نباید پایان اجرا را (تا ساعت‌ها) نگه دارند
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(1 if err else 0)
    if err is not None:
        raise err
