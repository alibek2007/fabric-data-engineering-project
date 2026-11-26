"""Telegram bot — the user-friendly trigger for Great Expectations data-quality reports.

Commands
  /start, /help         what the bot can do (with buttons)
  /check [dataset …]    run checks now (all datasets when none given) → summary + HTML report
  /datasets             list datasets and how many expectations each has
  /last                 re-send the latest report
  /subscribe [HH:MM]    daily report in this chat (UTC, default DQ_DAILY_TIME); /unsubscribe

Environment
  TELEGRAM_BOT_TOKEN        token from @BotFather (required)
  TELEGRAM_ALLOWED_CHAT_IDS comma-separated chat ids allowed to use the bot (empty = anyone; not recommended)
  DQ_SOURCE                 sample | fabric       DQ_DAILY_TIME  default daily time, e.g. 07:00
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import time as dtime
from pathlib import Path

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes

from dq import loaders, service
from dq.suites import all_specs

log = logging.getLogger("dq.bot")
STATE_FILE = Path(os.getenv("DQ_BOT_STATE", Path(__file__).resolve().parent / "reports" / "bot_state.json"))
ALLOWED = {c.strip() for c in os.getenv("TELEGRAM_ALLOWED_CHAT_IDS", "").split(",") if c.strip()}
RUN_LOCK = asyncio.Lock()
LAST: dict[str, service.Outcome] = {}


# ------------------------------------------------------------------------------ helpers
def allowed(update: Update) -> bool:
    return not ALLOWED or str(update.effective_chat.id) in ALLOWED


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return {"subscriptions": {}}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def main_keyboard() -> InlineKeyboardMarkup:
    titles = {s.name: s.title for s in all_specs().values()}
    rows = [[InlineKeyboardButton("▶️ Run all checks", callback_data="check:all")]]
    names = loaders.DATASETS
    rows += [[InlineKeyboardButton(f"🔎 {titles[n]}", callback_data=f"check:{n}") for n in names[i:i + 2]]
             for i in range(0, len(names), 2)]
    rows.append([InlineKeyboardButton("📄 Last report", callback_data="last"),
                 InlineKeyboardButton("🗓 Daily report", callback_data="subscribe")])
    return InlineKeyboardMarkup(rows)


async def deny(update: Update) -> None:
    await update.effective_message.reply_text(
        f"⛔ This chat ({update.effective_chat.id}) is not allowed. Ask the admin to add it to TELEGRAM_ALLOWED_CHAT_IDS.")


async def send_outcome(bot, chat_id: int, out: service.Outcome) -> None:
    await bot.send_message(chat_id, out.summary, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    with open(out.report_path, "rb") as fh:
        await bot.send_document(chat_id, fh, filename=out.report_path.name,
                                caption="📄 Full report — open in a browser")


async def execute(bot, chat_id: int, datasets: list[str] | None, trigger: str) -> None:
    if RUN_LOCK.locked():
        await bot.send_message(chat_id, "⏳ A data-quality run is already in progress — I'll be free shortly.")
        return
    async with RUN_LOCK:
        n = sum(len(all_specs()[d].checks) for d in (datasets or loaders.DATASETS))
        progress = await bot.send_message(
            chat_id, f"⏳ Running {n} expectations on {', '.join(datasets or loaders.DATASETS)} …")
        try:
            out = await asyncio.to_thread(service.run_checks, datasets, trigger)
        except Exception as exc:
            log.exception("run failed")
            await progress.edit_text(f"💥 Run failed: {exc}")
            return
        LAST[str(chat_id)] = out
        LAST["_global"] = out
        await progress.edit_text("✅ Done." if out.run.success else "⚠️ Done — failures found.")
        await send_outcome(bot, chat_id, out)


# ----------------------------------------------------------------------------- handlers
async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    await update.effective_message.reply_text(
        "👋 I run <b>Great Expectations</b> data-quality checks on the Fabric project datasets "
        "(NYC taxi, OpenAQ, ECB FX, World Bank GDP, weather) and send you a report.\n\n"
        "• /check — run everything\n• /check taxi_trips fx_rates — run selected datasets\n"
        "• /datasets — what is checked\n• /last — latest report\n• /subscribe 07:30 — daily report (UTC)\n\n"
        f"Source: <b>{os.getenv('DQ_SOURCE', 'sample')}</b> · chat id: <code>{update.effective_chat.id}</code>",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard())


async def datasets_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    lines = ["<b>Datasets & checks</b>"]
    for spec in all_specs().values():
        cats = sorted({c.category for c in spec.checks})
        lines.append(f"• <code>{spec.name}</code> — {spec.title}: {len(spec.checks)} expectations ({', '.join(cats)})")
    await update.effective_message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def check_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    wanted = [a.lower() for a in ctx.args] or None
    bad = [a for a in wanted or [] if a not in loaders.DATASETS]
    if bad:
        await update.effective_message.reply_text(f"Unknown dataset {bad}. Choose from: {', '.join(loaders.DATASETS)}")
        return
    ctx.application.create_task(execute(ctx.bot, update.effective_chat.id, wanted, "telegram"))


async def last_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    out = LAST.get(str(update.effective_chat.id)) or LAST.get("_global")
    if not out:
        await update.effective_message.reply_text("No run yet in this session — press ▶️ or send /check.",
                                                  reply_markup=main_keyboard())
        return
    await send_outcome(ctx.bot, update.effective_chat.id, out)


def schedule_daily(app: Application, chat_id: str, hhmm: str) -> None:
    for job in app.job_queue.get_jobs_by_name(f"daily-{chat_id}"):
        job.schedule_removal()
    hh, mm = map(int, hhmm.split(":"))

    async def job_cb(ctx: ContextTypes.DEFAULT_TYPE) -> None:
        await execute(ctx.bot, int(chat_id), None, "schedule")

    app.job_queue.run_daily(job_cb, time=dtime(hh, mm), name=f"daily-{chat_id}")


async def subscribe_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    hhmm = (ctx.args[0] if ctx.args else os.getenv("DQ_DAILY_TIME", "07:00"))
    try:
        hh, mm = map(int, hhmm.split(":"))
        assert 0 <= hh < 24 and 0 <= mm < 60
    except (ValueError, AssertionError):
        await update.effective_message.reply_text("Use /subscribe HH:MM (UTC), e.g. /subscribe 07:30")
        return
    chat = str(update.effective_chat.id)
    state = load_state()
    state["subscriptions"][chat] = f"{hh:02d}:{mm:02d}"
    save_state(state)
    schedule_daily(ctx.application, chat, state["subscriptions"][chat])
    await update.effective_message.reply_text(f"🗓 Daily data-quality report scheduled at {hh:02d}:{mm:02d} UTC. "
                                              "Stop with /unsubscribe.")


async def unsubscribe_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not allowed(update):
        return await deny(update)
    chat = str(update.effective_chat.id)
    state = load_state()
    state["subscriptions"].pop(chat, None)
    save_state(state)
    for job in ctx.application.job_queue.get_jobs_by_name(f"daily-{chat}"):
        job.schedule_removal()
    await update.effective_message.reply_text("🔕 Daily report cancelled.")


async def on_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    if not allowed(update):
        return await deny(update)
    if query.data.startswith("check:"):
        target = query.data.split(":", 1)[1]
        ctx.application.create_task(
            execute(ctx.bot, update.effective_chat.id, None if target == "all" else [target], "telegram"))
    elif query.data == "last":
        await last_cmd(update, ctx)
    elif query.data == "subscribe":
        ctx.args = []
        await subscribe_cmd(update, ctx)


async def on_error(update: object, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    log.error("handler error", exc_info=ctx.error)


async def post_init(app: Application) -> None:
    await app.bot.set_my_commands([
        ("check", "Run data-quality checks (optionally: dataset names)"), ("datasets", "What is checked"),
        ("last", "Latest report"), ("subscribe", "Daily report at HH:MM UTC"), ("unsubscribe", "Stop daily report"),
        ("help", "How to use this bot")])
    for chat, hhmm in load_state()["subscriptions"].items():
        schedule_daily(app, chat, hhmm)
        log.info("restored daily subscription for chat %s at %s", chat, hhmm)


def build_app(token: str) -> Application:
    app = Application.builder().token(token).post_init(post_init).build()
    app.add_handler(CommandHandler(["start", "help"], start))
    app.add_handler(CommandHandler("datasets", datasets_cmd))
    app.add_handler(CommandHandler("check", check_cmd))
    app.add_handler(CommandHandler("last", last_cmd))
    app.add_handler(CommandHandler("subscribe", subscribe_cmd))
    app.add_handler(CommandHandler("unsubscribe", unsubscribe_cmd))
    app.add_handler(CallbackQueryHandler(on_button))
    app.add_error_handler(on_error)
    return app


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("httpx", "great_expectations", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise SystemExit("TELEGRAM_BOT_TOKEN is not set (create a bot with @BotFather)")
    if not ALLOWED:
        log.warning("TELEGRAM_ALLOWED_CHAT_IDS is empty – anyone who finds the bot can trigger runs")
    build_app(token).run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
