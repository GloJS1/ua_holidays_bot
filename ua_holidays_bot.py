from __future__ import annotations

"""
UA Holidays Bot — щоденні нагадування українською:
- Державні свята (UA, Nager.Date)
- Православні свята (юліанський/новий стиль)
- Свята/спостереження з uk.wikipedia.org (секція «Свята»)
- Професійні/пам’ятні дні (вбудовані + свої правила)
Команди: /today /next3 /week /on /off /status /settime /settz /setorthodox /setcal
         /setobs /addobs /listobs /delobs /help
PTB 20.x, без Updater/JobQueue (кастомний long polling).
"""

import asyncio
import os
import sqlite3
import time
import logging
import re
import calendar
from contextlib import closing
from typing import Optional, List, Tuple, Dict
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

import aiohttp
from aiohttp import ClientSession, ClientTimeout
from dotenv import load_dotenv

from bs4 import BeautifulSoup
import urllib.parse

from dateutil.easter import easter as _easter, EASTER_ORTHODOX

from telegram import Update, BotCommand, ReplyKeyboardMarkup, KeyboardButton
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters

from telegram import (
    Update, BotCommand, ReplyKeyboardMarkup, KeyboardButton,
    InlineKeyboardButton, InlineKeyboardMarkup,  # ← ДОДАНО
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler, ContextTypes, filters,
    CallbackQueryHandler,  # ← ДОДАНО
)


# -------- Config & logging --------
load_dotenv()

BOT_TOKEN       = os.environ.get("BOT_TOKEN", "")
DB_PATH         = os.environ.get("DB_PATH", "ua_holidays.sqlite3")
POLL_SECONDS    = int(os.environ.get("POLL_SECONDS", "20"))
DEFAULT_TZ      = os.environ.get("DEFAULT_TZ", "Europe/Kyiv")
SEND_TIME       = os.environ.get("SEND_TIME", "08:00")      # HH:MM в локальному TZ користувача

# православні налаштування за замовчуванням
DEFAULT_ORTHODOX_ENABLED  = os.environ.get("ENABLE_ORTHODOX", "1") == "1"
DEFAULT_ORTHODOX_CALENDAR = os.environ.get("ORTHODOX_CALENDAR", "revised").lower()  # 'revised' | 'julian'

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("ua_holidays_bot")

TIMEOUT = ClientTimeout(total=15)

# -------- DB --------
SCHEMA_SUBS = """
CREATE TABLE IF NOT EXISTS subs (
  user_id INTEGER PRIMARY KEY,
  chat_id INTEGER NOT NULL,
  tz TEXT NOT NULL,
  send_time TEXT NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  next_send_ts INTEGER NOT NULL DEFAULT 0,
  orthodox_enabled INTEGER NOT NULL DEFAULT 1,
  orthodox_calendar TEXT NOT NULL DEFAULT 'revised',
  obs_enabled INTEGER NOT NULL DEFAULT 1
);
"""

SCHEMA_USER_OBS = """
CREATE TABLE IF NOT EXISTS user_observances (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL,
  name TEXT NOT NULL,
  rule TEXT NOT NULL
);
"""

def db() -> sqlite3.Connection:
    return sqlite3.connect(DB_PATH)

def db_init():
    with closing(db()) as conn:
        conn.execute(SCHEMA_SUBS)
        conn.execute(SCHEMA_USER_OBS)
        conn.commit()
    # міграції
    with closing(db()) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(subs)")}
        if "orthodox_enabled" not in cols:
            conn.execute("ALTER TABLE subs ADD COLUMN orthodox_enabled INTEGER NOT NULL DEFAULT 1")
        if "orthodox_calendar" not in cols:
            conn.execute("ALTER TABLE subs ADD COLUMN orthodox_calendar TEXT NOT NULL DEFAULT 'revised'")
        if "obs_enabled" not in cols:
            conn.execute("ALTER TABLE subs ADD COLUMN obs_enabled INTEGER NOT NULL DEFAULT 1")
        conn.commit()

def db_get_sub(user_id:int) -> Optional[Tuple]:
    with closing(db()) as conn:
        cur = conn.execute(
            "SELECT user_id, chat_id, tz, send_time, enabled, next_send_ts, orthodox_enabled, orthodox_calendar, obs_enabled FROM subs WHERE user_id=?",
            (user_id,),
        )
        return cur.fetchone()

def db_upsert_sub(user_id:int, chat_id:int, tz:str, send_time:str, enabled:int, next_send_ts:int, ox_en:int, ox_cal:str, obs_en:int):
    with closing(db()) as conn:
        if db_get_sub(user_id):
            conn.execute(
                "UPDATE subs SET chat_id=?, tz=?, send_time=?, enabled=?, next_send_ts=?, orthodox_enabled=?, orthodox_calendar=?, obs_enabled=? WHERE user_id=?",
                (chat_id, tz, send_time, enabled, next_send_ts, ox_en, ox_cal, obs_en, user_id)
            )
        else:
            conn.execute(
                "INSERT INTO subs(user_id, chat_id, tz, send_time, enabled, next_send_ts, orthodox_enabled, orthodox_calendar, obs_enabled) VALUES (?,?,?,?,?,?,?,?,?)",
                (user_id, chat_id, tz, send_time, enabled, next_send_ts, ox_en, ox_cal, obs_en)
            )
        conn.commit()

def db_update_field(user_id:int, **fields):
    keys = ", ".join([f"{k}=?" for k in fields.keys()])
    vals = list(fields.values()) + [user_id]
    with closing(db()) as conn:
        conn.execute(f"UPDATE subs SET {keys} WHERE user_id=?", vals)
        conn.commit()

def db_all_enabled() -> List[Tuple]:
    with closing(db()) as conn:
        return list(conn.execute(
            "SELECT user_id, chat_id, tz, send_time, enabled, next_send_ts, orthodox_enabled, orthodox_calendar, obs_enabled FROM subs WHERE enabled=1"
        ))

# ---- user observances CRUD ----
def db_add_user_obs(user_id:int, name:str, rule:str) -> int:
    with closing(db()) as conn:
        cur = conn.execute("INSERT INTO user_observances(user_id,name,rule) VALUES(?,?,?)", (user_id, name, rule))
        conn.commit()
        return cur.lastrowid

def db_list_user_obs(user_id:int) -> List[Tuple]:
    with closing(db()) as conn:
        return list(conn.execute("SELECT id, name, rule FROM user_observances WHERE user_id=? ORDER BY id", (user_id,)))

def db_del_user_obs(user_id:int, obs_id:int) -> int:
    with closing(db()) as conn:
        cur = conn.execute("DELETE FROM user_observances WHERE user_id=? AND id=?", (user_id, obs_id))
        conn.commit()
        return cur.rowcount

# -------- Time helpers --------
def _safe_tz(tz_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz_name)
    except Exception:
        return ZoneInfo(DEFAULT_TZ)

def compute_next_send_dt(tz_name: str, send_time: str) -> datetime:
    tz = _safe_tz(tz_name)
    now = datetime.now(tz)
    try:
        hh, mm = (int(x) for x in send_time.split(":", 1))
    except Exception:
        hh, mm = 8, 0
    candidate = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if candidate <= now:
        candidate += timedelta(days=1)
    return candidate

def next_send_ts_utc(tz_name: str, send_time: str) -> int:
    dt = compute_next_send_dt(tz_name, send_time)
    return int(dt.timestamp())

def fmt_local(ts:int, tz_name:str) -> str:
    if not ts:
        return "—"
    dt = datetime.fromtimestamp(ts, _safe_tz(tz_name))
    return dt.strftime("%Y-%m-%d %H:%M %Z")

# -------- HTTP helpers --------
async def _http_json(session:ClientSession, url:str):
    try:
        async with session.get(url, timeout=TIMEOUT) as r:
            if r.status >= 400:
                return None
            if "application/json" in (r.headers.get("Content-Type") or "").lower():
                return await r.json()
            return None
    except Exception:
        return None

async def _http_text(session: ClientSession, url: str) -> Optional[str]:
    try:
        async with session.get(url, timeout=TIMEOUT) as r:
            if r.status >= 400:
                return None
            return await r.text()
    except Exception:
        return None

# -------- Public holidays (UA) via Nager.Date --------
_holidays_cache: Dict[int, List[dict]] = {}

async def get_public_holidays_ua(session:ClientSession, year:int) -> List[dict]:
    if year in _holidays_cache:
        return _holidays_cache[year]
    url = f"https://date.nager.at/api/v3/PublicHolidays/{year}/UA"
    data = await _http_json(session, url)
    if isinstance(data, list):
        _holidays_cache[year] = data
        return data
    return []

# -------- Wikipedia(uk): секція "Свята" --------
_wiki_cache: Dict[Tuple[int,int,int,str], List[str]] = {}
_months_uk = ["січня","лютого","березня","квітня","травня","червня","липня","серпня","вересня","жовтня","листопада","грудня"]
_wiki_ref_re = re.compile(r"\s*\[[^\]]+\]")

def _wiki_slug_uk(d: date) -> str:
    return f"{d.day} {_months_uk[d.month-1]}".replace(" ", "_")

def _clean_wiki_item(txt: str) -> str:
    s = txt.strip()
    s = _wiki_ref_re.sub("", s)    # прибираємо [1], [a] тощо
    s = re.sub(r"\s+", " ", s)
    return s

async def wiki_observances_uk(session: ClientSession, d: date) -> List[str]:
    key = (d.year, d.month, d.day, "uk")
    if key in _wiki_cache:
        return _wiki_cache[key]
    slug = _wiki_slug_uk(d)
    url  = f"https://uk.wikipedia.org/wiki/{urllib.parse.quote(slug)}"
    html = await _http_text(session, url)
    if not html:
        _wiki_cache[key] = []
        return []

    try:
        soup = BeautifulSoup(html, "html.parser")
    except Exception:
        _wiki_cache[key] = []
        return []

    header = None
    for h in soup.find_all(["h2", "h3"]):
        txt = h.get_text(" ", strip=True)
        if "Свята" in txt:  # секція
            header = h
            break
    if not header:
        _wiki_cache[key] = []
        return []

    items: List[str] = []
    for sib in header.next_siblings:
        nm = getattr(sib, "name", None)
        if nm in ("h2", "h3"):
            break
        if nm in ("ul", "ol"):
            for li in sib.find_all("li", recursive=False):
                txt = _clean_wiki_item(li.get_text(" ", strip=True))
                if txt:
                    items.append(txt)
    if not items:
        ul = header.find_next("ul")
        if ul:
            for li in ul.find_all("li"):
                txt = _clean_wiki_item(li.get_text(" ", strip=True))
                if txt:
                    items.append(txt)

    _wiki_cache[key] = items
    return items

# -------- Orthodox feasts --------
_FIXED_GREG = [
    ((1, 6),  "Богоявлення (Хрещення Господнє)"),
    ((2, 2),  "Стрітення Господнє"),
    ((3, 25), "Благовіщення Пресвятої Богородиці"),
    ((8, 6),  "Преображення Господнє"),
    ((8, 15), "Успіння Пресвятої Богородиці"),
    ((9, 8),  "Різдво Пресвятої Богородиці"),
    ((9, 14), "Воздвиження Чесного Хреста"),
    ((10, 1), "Покров Пресвятої Богородиці"),
    ((11, 21),"Введення в храм Пресвятої Богородиці"),
    ((12, 25),"Різдво Христове"),
]
def _greg_to_jul_offset(d: date) -> int:
    y = d.year - 1 if d.month < 3 else d.year
    return y // 100 - y // 400 - 2  # 13 днів у 1900–2099

def _fixed_feasts(d: date, cal: str, enabled: bool) -> List[str]:
    if not enabled: return []
    out = []
    if cal == "revised":
        for (mday, name) in _FIXED_GREG:
            if d.month == mday[0] and d.day == mday[1]:
                out.append(name)
    else:
        off = _greg_to_jul_offset(d)
        dj = d - timedelta(days=off)
        for (mday, name) in _FIXED_GREG:
            if dj.month == mday[0] and dj.day == mday[1]:
                out.append(name)
    return out

def _movable_feasts(d: date, enabled: bool) -> List[str]:
    if not enabled: return []
    pascha = _easter(d.year, method=EASTER_ORTHODOX)
    feats = [
        (-48, "Чистий понеділок (початок Великого посту)"),
        (-8,  "Лазарева субота"),
        (-7,  "Вербна неділя"),
        (-2,  "Страсна пʼятниця"),
        (0,   "Пасха (Воскресіння Христове)"),
        (39,  "Вознесіння Господнє"),
        (49,  "День Святої Трійці (П’ятидесятниця)"),
    ]
    out = []
    for delta, name in feats:
        if d == pascha + timedelta(days=delta):
            out.append(name)
    return out

def orthodox_feasts_on(d: date, enabled: bool, calendar_style: str) -> List[str]:
    return _fixed_feasts(d, calendar_style, enabled) + _movable_feasts(d, enabled)

# -------- Observances (вбудовані UA + користувацькі) --------
BUILTIN_OBS: List[Tuple[str, str]] = [
    ("День медичних працівників", "nth:06:6:3"),   # 3-я неділя червня
    ("День вчителя",              "nth:10:6:1"),   # 1-ша неділя жовтня
    ("День пасічника",            "nth:08:5:3"),   # 3-я субота серпня
    ("Чорна пʼятниця",            "last:11:4"),    # остання пʼятниця листопада
    ("День програміста",          "doy:256"),
]

def _obs_matches(d:date, rule:str) -> bool:
    try:
        r = rule.strip().lower()
        if r.startswith("fixed:"):
            mm, dd = r.split(":",1)[1].split("-",1)
            return d.month == int(mm) and d.day == int(dd)
        if r.startswith("nth:"):
            _, mm, wk, n = r.split(":")
            mm, wk, n = int(mm), int(wk), int(n)
            if d.month != mm:
                return False
            cal = calendar.Calendar(firstweekday=0)  # 0=Пн
            count = 0
            for x in cal.itermonthdates(d.year, mm):
                if x.month == mm and x.weekday() == wk:
                    count += 1
                    if count == n:
                        return x == d
            return False
        if r.startswith("last:"):
            _, mm, wk = r.split(":")
            mm, wk = int(mm), int(wk)
            if d.month != mm:
                return False
            cal = calendar.Calendar(firstweekday=0)
            last = None
            for x in cal.itermonthdates(d.year, mm):
                if x.month == mm and x.weekday() == wk:
                    last = x
            return d == last
        if r.startswith("doy:"):
            n = int(r.split(":",1)[1])
            daynum = (d - date(d.year,1,1)).days + 1
            return daynum == n
    except Exception:
        return False
    return False

def list_observances_for_date(d:date, user_id:int) -> List[str]:
    out: List[str] = []
    for name, rule in BUILTIN_OBS:
        if _obs_matches(d, rule):
            out.append(name)
    for _id, name, rule in db_list_user_obs(user_id):
        if _obs_matches(d, rule):
            out.append(name + " (моє)")
    return out

# -------- Builders --------
def _uk_weekday_short(d: date) -> str:
    return ["Пн","Вт","Ср","Чт","Пт","Сб","Нд"][d.weekday()]

async def build_text_for_date(session: ClientSession, d: date, ox_en: bool, ox_cal: str, obs_en: bool, user_id:int) -> str:
    parts: List[str] = []

    # Державні свята (UA)
    ph = await get_public_holidays_ua(session, d.year)
    today = [h for h in ph if h.get("date") == d.strftime("%Y-%m-%d")]
    if today:
        lines = ["Державні свята:"]
        for h in today:
            n1 = h.get("localName") or h.get("name") or "Свято"
            n2 = h.get("name")
            if n2 and n2 != n1:
                lines.append(f"• {n1} ({n2})")
            else:
                lines.append(f"• {n1}")
        parts.append("\n".join(lines))
    else:
        parts.append("Державних свят немає.")

    # Православні
    if ox_en:
        ox = orthodox_feasts_on(d, True, ox_cal)
        if ox:
            parts.append("⛪ Православні свята:\n" + "\n".join(f"• {x}" for x in ox))
        else:
            parts.append("⛪ Православних свят немає.")

    # Професійні/пам’ятні
    if obs_en:
        obs = list_observances_for_date(d, user_id)
        if obs:
            parts.append("📅 Професійні/пам’ятні дні:\n" + "\n".join(f"• {x}" for x in obs))
        else:
            parts.append("📅 Профільних свят немає.")

    # Вікіпедія (укр)
    wiki = await wiki_observances_uk(session, d)
    if wiki:
        parts.append("🌐 Свята (Вікіпедія):\n" + "\n".join(f"• {x}" for x in wiki[:20]))

    return "\n\n".join(parts)

async def build_range_text(session: ClientSession, tz_name: str, days: int, ox_en: bool, ox_cal: str, obs_en: bool, user_id:int) -> str:
    tz = _safe_tz(tz_name)
    start = datetime.now(tz).date()
    blocks = []
    for i in range(days):
        d = start + timedelta(days=i)
        head = f"📅 {d.strftime('%Y-%m-%d')} ({_uk_weekday_short(d)})"
        body = await build_text_for_date(session, d, ox_en, ox_cal, obs_en, user_id)
        blocks.append(head + "\n" + body)
    return "\n\n".join(blocks)

async def build_today_text(session: ClientSession, tz_name:str, ox_en: bool, ox_cal: str, obs_en: bool, user_id:int) -> str:
    tz = _safe_tz(tz_name)
    d = datetime.now(tz).date()
    return await build_text_for_date(session, d, ox_en, ox_cal, obs_en, user_id)

# -------- Commands --------
START_TEXT = (
    "👋 Вітаю! Це бот українських свят.\n\n"
    "Команди:\n"
    "/today — сьогоднішні свята\n"
    "/next3 — на 3 дні вперед\n"
    "/week — на тиждень вперед\n"
    "/on — увімкнути щоденне нагадування\n"
    "/off — вимкнути щоденне нагадування\n"
    "/status — стан підписки\n"
    "/settime <HH:MM> — час відправки (ваш TZ)\n"
    "/settz <IANA> — часовий пояс (наприклад Europe/Kyiv)\n"
    "/setorthodox <on|off> — православні свята\n"
    "/setcal <revised|julian> — стиль православних фіксованих свят\n"
    "/setobs <on|off> — професійні/пам’ятні дні\n"
    "/addobs <назва> ; <правило> — додати своє свято (напр. /addobs День QA ; fixed:09-09)\n"
    "/listobs — список моїх свят\n"
    "/delobs <id> — видалити своє свято\n"
    "/help — довідка\n\n"
    "Правила: fixed:MM-DD | nth:MM:WEEKDAY:N | last:MM:WEEKDAY | doy:DDD (WEEKDAY: 0=Пн..6=Нд)"
)

def keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("🗓️ Сьогодні"), KeyboardButton("📆 3 дні"), KeyboardButton("📅 Тиждень")],
            [KeyboardButton("⚙️ Налаштування")],
        ],
        resize_keyboard=True
    )


async def setup_bot_commands(bot):
    cmds = [
        BotCommand("today", "сьогоднішні свята"),
        BotCommand("next3", "свята на 3 дні вперед"),
        BotCommand("week", "свята на тиждень вперед"),
        BotCommand("on", "увімкнути щоденне нагадування"),
        BotCommand("off", "вимкнути щоденне нагадування"),
        BotCommand("status", "поточний стан"),
        BotCommand("settime", "встановити час (HH:MM)"),
        BotCommand("settz", "встановити часовий пояс"),
        BotCommand("setorthodox", "православні свята on/off"),
        BotCommand("setcal", "календар revised|julian"),
        BotCommand("setobs", "професійні дні on/off"),
        BotCommand("addobs", "додати своє свято"),
        BotCommand("listobs", "список моїх свят"),
        BotCommand("delobs", "видалити своє свято"),
        BotCommand("help", "довідка"),
        BotCommand("menu", "меню налаштувань"),

    ]
    await bot.set_my_commands(cmds)

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(START_TEXT, reply_markup=keyboard())

def _settings_inline_kb(ox_enabled: bool, obs_enabled: bool, curr_time: str) -> InlineKeyboardMarkup:
    ox_text  = f"Православні: {'ON' if ox_enabled else 'OFF'}"
    obs_text = f"Професійні/пам’ятні: {'ON' if obs_enabled else 'OFF'}"
    kb = [
        [InlineKeyboardButton(ox_text,  callback_data="set:ox:toggle")],
        [InlineKeyboardButton(obs_text, callback_data="set:obs:toggle")],
        [
            InlineKeyboardButton("⏰ 07:00", callback_data="set:time:07:00"),
            InlineKeyboardButton("08:00",    callback_data="set:time:08:00"),
            InlineKeyboardButton("09:00",    callback_data="set:time:09:00"),
        ],
        [InlineKeyboardButton("🔄 Оновити статус", callback_data="set:refresh")],
    ]
    return InlineKeyboardMarkup(kb)

async def cmd_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row:
        await update.message.reply_text("Немає підписки. Спочатку /start"); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    text = (
        "⚙️ *Налаштування бота*\n\n"
        f"Статус розсилки: *{'ON' if enabled else 'OFF'}*\n"
        f"Час відправки: *{send_time}* (TZ: {tz})\n"
        f"Православні свята: *{'ON' if ox_en else 'OFF'}* ({ox_cal})\n"
        f"Професійні/пам’ятні: *{'ON' if obs_en else 'OFF'}*\n"
        "\nНатисни кнопки нижче, щоб перемкнути або вибрати час."
    )
    await update.message.reply_text(
        text,
        reply_markup=_settings_inline_kb(bool(ox_en), bool(obs_en), send_time),
        parse_mode="Markdown"
    )
async def cb_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    uid = q.from_user.id
    row = db_get_sub(uid)
    if not row:
        await q.edit_message_text("Немає підписки. Спочатку /start")
        return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row

    data = q.data or ""
    try:
        _, key, val = data.split(":", 2)  # set:ox:toggle | set:time:08:00 | set:obs:toggle | set:refresh
    except ValueError:
        await q.answer("Невідомий запит"); return

    changed_msg = None

    if key == "ox" and val == "toggle":
        new_ox = 0 if ox_en else 1
        db_upsert_sub(uid, chat_id, tz, send_time, enabled, ns, new_ox, ox_cal, obs_en)
        ox_en = new_ox
        changed_msg = f"Православні свята: {'ON' if ox_en else 'OFF'}"

    elif key == "obs" and val == "toggle":
        new_obs = 0 if obs_en else 1
        db_upsert_sub(uid, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, new_obs)
        obs_en = new_obs
        changed_msg = f"Професійні/пам’ятні: {'ON' if obs_en else 'OFF'}"

    elif key == "time":
        # val = HH:MM
        hhmm = val
        try:
            hh, mm = (int(x) for x in hhmm.split(":", 1))
            assert 0 <= hh <= 23 and 0 <= mm <= 59
            ns_new = next_send_ts_utc(tz, hhmm)
            db_upsert_sub(uid, chat_id, tz, hhmm, enabled, ns_new, ox_en, ox_cal, obs_en)
            send_time = hhmm
            changed_msg = f"Час відправки змінено на {hhmm}. Наступна: {fmt_local(ns_new, tz)}"
        except Exception:
            await q.answer("Невірний час"); return

    elif key == "refresh":
        changed_msg = None  # просто оновимо відображення

    # оновлюємо повідомлення з меню
    text = (
        "⚙️ *Налаштування бота*\n\n"
        f"Статус розсилки: *{'ON' if enabled else 'OFF'}*\n"
        f"Час відправки: *{send_time}* (TZ: {tz})\n"
        f"Православні свята: *{'ON' if ox_en else 'OFF'}* ({ox_cal})\n"
        f"Професійні/пам’ятні: *{'ON' if obs_en else 'OFF'}*\n"
        + (f"\n_{changed_msg}_" if changed_msg else "")
    )
    try:
        await q.edit_message_text(
            text,
            reply_markup=_settings_inline_kb(bool(ox_en), bool(obs_en), send_time),
            parse_mode="Markdown"
        )
    except Exception:
        # якщо не можна редагувати (старе повідомлення) — надішлемо нове
        await q.message.reply_text(
            text,
            reply_markup=_settings_inline_kb(bool(ox_en), bool(obs_en), send_time),
            parse_mode="Markdown"
        )



async def cmd_start(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    cid = update.effective_chat.id
    row = db_get_sub(uid)
    if not row:
        ns = next_send_ts_utc(DEFAULT_TZ, SEND_TIME)
        db_upsert_sub(uid, cid, DEFAULT_TZ, SEND_TIME, 1, ns,
                      1 if DEFAULT_ORTHODOX_ENABLED else 0,
                      DEFAULT_ORTHODOX_CALENDAR,
                      1)  # obs_enabled
        msg = "Підписку створено за замовчуванням.\n"
    else:
        _, _, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
        if not ns or ns < int(time.time()) - 365*24*3600:
            ns = next_send_ts_utc(tz, send_time)
            db_update_field(uid, next_send_ts=ns)
        msg = "Підписка вже існує.\n"
    await update.message.reply_text(msg + START_TEXT, reply_markup=keyboard())
    await cmd_status(update, context)

async def cmd_on(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row:
        await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    if not ns:
        ns = next_send_ts_utc(tz, send_time)
    db_upsert_sub(uid, chat_id, tz, send_time, 1, ns, ox_en, ox_cal, obs_en)
    await update.message.reply_text("✅ Розсилку увімкнено.")
    await cmd_status(update, context)

async def cmd_off(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row:
        await update.message.reply_text("Немає підписки. Використайте /start.")
        return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    db_upsert_sub(uid, chat_id, tz, send_time, 0, ns, ox_en, ox_cal, obs_en)
    await update.message.reply_text("⏸️ Розсилку вимкнено.")
    await cmd_status(update, context)

async def cmd_status(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row:
        await update.message.reply_text("Немає підписки. Використайте /start.")
        return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    if not ns:
        ns = next_send_ts_utc(tz, send_time)
        db_update_field(uid, next_send_ts=ns)
    txt = (
        f"Статус: {'ON' if enabled else 'OFF'}\n"
        f"TZ: {tz}\n"
        f"Час: {send_time}\n"
        f"Православні: {'ON' if ox_en else 'OFF'} ({ox_cal})\n"
        f"Професійні/пам’ятні: {'ON' if obs_en else 'OFF'}\n"
        f"Наступна відправка: {fmt_local(ns, tz)}"
    )
    await update.message.reply_text(txt, reply_markup=keyboard())

async def cmd_settz(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Вкажіть IANA TZ: /settz Europe/Kyiv"); return
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    new_tz = context.args[0]
    _ = _safe_tz(new_tz)
    ns_new = next_send_ts_utc(new_tz, send_time)
    db_upsert_sub(uid, chat_id, new_tz, send_time, enabled, ns_new, ox_en, ox_cal, obs_en)
    await update.message.reply_text(f"✅ TZ змінено на {new_tz}.")
    await cmd_status(update, context)

async def cmd_settime(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Формат: /settime HH:MM (напр. 08:00)"); return
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    new_time = context.args[0]
    try:
        hh, mm = (int(x) for x in new_time.split(":", 1))
        assert 0 <= hh <= 23 and 0 <= mm <= 59
    except Exception:
        await update.message.reply_text("Невірний формат. Використовуйте HH:MM"); return
    ns_new = next_send_ts_utc(tz, new_time)
    db_upsert_sub(uid, chat_id, tz, new_time, enabled, ns_new, ox_en, ox_cal, obs_en)
    await update.message.reply_text(f"✅ Час відправки змінено на {new_time}.")
    await cmd_status(update, context)

async def cmd_setorthodox(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Формат: /setorthodox on|off"); return
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    val = (context.args[0] or "").lower()
    if val in ("on","1","true","yes","y"):
        new_en = 1
    elif val in ("off","0","false","no","n"):
        new_en = 0
    else:
        await update.message.reply_text("Вкажіть on або off."); return
    db_upsert_sub(uid, chat_id, tz, send_time, enabled, ns, new_en, ox_cal, obs_en)
    await update.message.reply_text(f"✅ Православні свята: {'ON' if new_en else 'OFF'}.")
    await cmd_status(update, context)

async def cmd_setcal(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Формат: /setcal revised|julian"); return
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    val = (context.args[0] or "").lower()
    if val not in ("revised","julian"):
        await update.message.reply_text("Доступно: revised або julian."); return
    db_upsert_sub(uid, chat_id, tz, send_time, enabled, ns, ox_en, val, obs_en)
    await update.message.reply_text(f"✅ Календар встановлено: {val}.")
    await cmd_status(update, context)

async def cmd_setobs(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Формат: /setobs on|off"); return
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await cmd_start(update, context); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    val = (context.args[0] or "").lower()
    if val in ("on","1","true","yes","y"):
        new_obs = 1
    elif val in ("off","0","false","no","n"):
        new_obs = 0
    else:
        await update.message.reply_text("Вкажіть on або off."); return
    db_upsert_sub(uid, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, new_obs)
    await update.message.reply_text(f"✅ Професійні/пам’ятні дні: {'ON' if new_obs else 'OFF'}.")
    await cmd_status(update, context)

async def cmd_addobs(update:Update, context:ContextTypes.DEFAULT_TYPE):
    """/addobs Назва ; правило   (приклад: /addobs День QA ; fixed:09-09)"""
    text = update.message.text or ""
    if " " not in text:
        await update.message.reply_text("Формат: /addobs <назва> ; <правило>\nНапр.: /addobs День QA ; fixed:09-09")
        return
    raw = text.split(" ", 1)[1]
    parts = [p.strip() for p in raw.split(";", 1)]
    if len(parts) < 2:
        await update.message.reply_text("Не знайдено ';' між назвою та правилом. Приклад: /addobs День QA ; fixed:09-09")
        return
    name, rule = parts[0], parts[1].lower()
    ok = rule.startswith(("fixed:","nth:","last:","doy:"))
    if not ok:
        await update.message.reply_text("Невідоме правило. Дозволено: fixed, nth, last, doy")
        return
    uid = update.effective_user.id
    oid = db_add_user_obs(uid, name, rule)
    await update.message.reply_text(f"✅ Додано свято #{oid}: {name} — {rule}")

async def cmd_listobs(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    rows = db_list_user_obs(uid)
    if not rows:
        await update.message.reply_text("Немає ваших свят. Додайте: /addobs Назва ; правило")
        return
    lines = [f"#{i}: {name} — {rule}" for (i,name,rule) in rows]
    await update.message.reply_text("\n".join(lines))

async def cmd_delobs(update:Update, context:ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Вкажіть id: /delobs 3"); return
    try:
        oid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("id має бути числом."); return
    uid = update.effective_user.id
    n = db_del_user_obs(uid, oid)
    if n:
        await update.message.reply_text(f"🗑️ Видалено #{oid}.")
    else:
        await update.message.reply_text("Не знайдено такого id.")

async def cmd_today(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await update.message.reply_text("Немає підписки. /start"); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    async with aiohttp.ClientSession() as session:
        txt = await build_today_text(session, tz, bool(ox_en), ox_cal, bool(obs_en), uid)
    await update.message.reply_text(txt)

async def cmd_next3(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await update.message.reply_text("Немає підписки. /start"); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    async with aiohttp.ClientSession() as session:
        txt = await build_range_text(session, tz, 3, bool(ox_en), ox_cal, bool(obs_en), uid)
    await update.message.reply_text(txt)

async def cmd_week(update:Update, context:ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    row = db_get_sub(uid)
    if not row: await update.message.reply_text("Немає підписки. /start"); return
    user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en = row
    async with aiohttp.ClientSession() as session:
        txt = await build_range_text(session, tz, 7, bool(ox_en), ox_cal, bool(obs_en), uid)
    await update.message.reply_text(txt)

# Клавіша-меню (текстові повідомлення)
async def on_text_buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = (update.message.text or "").strip()
    if txt == "🗓️ Сьогодні":
        await cmd_today(update, context)
    elif txt == "📆 3 дні":
        await cmd_next3(update, context)
    elif txt == "📅 Тиждень":
        await cmd_week(update, context)
    elif txt == "⚙️ Налаштування":
        await cmd_menu(update, context)


# -------- Background notify loop --------
async def notify_loop(app:Application):
    while True:
        try:
            rows = db_all_enabled()
            if rows:
                now = int(time.time())
                async with aiohttp.ClientSession() as session:
                    for (user_id, chat_id, tz, send_time, enabled, ns, ox_en, ox_cal, obs_en) in rows:
                        if not ns or ns <= now:
                            try:
                                txt = await build_today_text(session, tz, bool(ox_en), ox_cal, bool(obs_en), user_id)
                                await app.bot.send_message(chat_id, txt)
                            except Exception as e:
                                log.exception("send_message failed for %s: %s", user_id, e)
                            ns_new = next_send_ts_utc(tz, send_time)
                            db_update_field(user_id, next_send_ts=ns_new)
            await asyncio.sleep(POLL_SECONDS)
        except Exception:
            log.exception("notify_loop iteration failed")
            await asyncio.sleep(POLL_SECONDS)

# -------- Manual long polling (no Updater) --------
async def telegram_polling(app:Application):
    await app.initialize()
    await app.start()
    try:
        await setup_bot_commands(app.bot)
    except Exception:
        pass
    log.info("✅ UA Holidays bot running. Press Ctrl+C to stop.")
    offset = None
    try:
        while True:
            updates = await app.bot.get_updates(offset=offset, timeout=30)
            for upd in updates:
                offset = upd.update_id + 1
                await app.process_update(upd)
    finally:
        await app.stop(); await app.shutdown()

# -------- Main --------
async def main_async():
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN env var is required")
    db_init()
    app = (
        Application
        .builder()
        .token(BOT_TOKEN)
        .updater(None)
        .job_queue(None)
        .build()
    )

    app.add_handler(CommandHandler("start",      cmd_start))
    app.add_handler(CommandHandler("help",       cmd_help))
    app.add_handler(CommandHandler("today",      cmd_today))
    app.add_handler(CommandHandler("next3",      cmd_next3))
    app.add_handler(CommandHandler("week",       cmd_week))
    app.add_handler(CommandHandler("on",         cmd_on))
    app.add_handler(CommandHandler("off",        cmd_off))
    app.add_handler(CommandHandler("status",     cmd_status))
    app.add_handler(CommandHandler("settime",    cmd_settime))
    app.add_handler(CommandHandler("settz",      cmd_settz))
    app.add_handler(CommandHandler("setorthodox",cmd_setorthodox))
    app.add_handler(CommandHandler("setcal",     cmd_setcal))
    app.add_handler(CommandHandler("setobs",     cmd_setobs))
    app.add_handler(CommandHandler("addobs",     cmd_addobs))
    app.add_handler(CommandHandler("listobs",    cmd_listobs))
    app.add_handler(CommandHandler("delobs",     cmd_delobs))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text_buttons))
    app.add_handler(CommandHandler("menu", cmd_menu))
    app.add_handler(CallbackQueryHandler(cb_settings))


    await asyncio.gather(
        telegram_polling(app),
        notify_loop(app),
    )

def main():
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        log.info("👋 Stopped by user")

if __name__ == "__main__":
    main()
