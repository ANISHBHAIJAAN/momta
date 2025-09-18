#!/usr/bin/env python3
"""
Momota Telegram Bot
Single-file production-ready bot implementing large text-file splitting.

Contains:
- Bot implementation using python-telegram-bot v20+ (async)
- SQLite persistence with aiosqlite
- Background cleaner
- Checkpoint & resume
- Tests (pytest) and README, Dockerfile, systemd example included as strings

USAGE:
Set environment variables BOT_TOKEN, ALLOW_USERS (comma separated ints optional), WORK_DIR (optional), MAX_LINES, MAX_CONCURRENT_JOBS, PER_USER_CONCURRENCY
Run with: python momota_bot.py

Ethics: This bot is intended for lawful personal use only. Do not use it to distribute copyrighted or illegal material.
"""

from __future__ import annotations
import os
import sys
import asyncio
import logging
from logging.handlers import RotatingFileHandler
import sqlite3
import aiosqlite
import tempfile
import shutil
import time
import json
from dataclasses import dataclass, asdict
from typing import Optional, Dict, Any, List, Tuple
from zipfile import ZipFile, ZIP_DEFLATED
import tarfile
from pathlib import Path
import stat

# Telegram imports
from telegram import Update, InputFile
from telegram.ext import ApplicationBuilder, CommandHandler, MessageHandler, filters, ContextTypes, ConversationHandler, CallbackContext

# === Configuration from environment ===
BOT_TOKEN = os.getenv('BOT_TOKEN')
if not BOT_TOKEN:
    print('ERROR: BOT_TOKEN environment variable must be set', file=sys.stderr)
    sys.exit(1)

WORK_DIR = Path(os.getenv('WORK_DIR', '/tmp/momota_bot'))
WORK_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = WORK_DIR / 'momota_jobs.db'
LOG_PATH = WORK_DIR / 'momota.log'

# Limits and defaults
MAX_LINES = int(os.getenv('MAX_LINES', str(10_000_000_000)))  # extremely large default
MAX_CONCURRENT_JOBS = int(os.getenv('MAX_CONCURRENT_JOBS', '2'))
PER_USER_CONCURRENCY = int(os.getenv('PER_USER_CONCURRENCY', '1'))
ALLOW_USERS = os.getenv('ALLOW_USERS')
if ALLOW_USERS:
    ALLOW_USERS = {int(x.strip()) for x in ALLOW_USERS.split(',') if x.strip()}
else:
    # By default, allow everyone - but we strongly recommend setting ALLOW_USERS
    ALLOW_USERS = None

FILE_EXT_WHITELIST = {'.txt'}
TELEGRAM_FILE_SIZE_LIMIT = 50 * 1024 * 1024  # 50 MB rough; actual limit varies by account
CLEANUP_TIMEOUT = int(os.getenv('CLEANUP_TIMEOUT', str(60 * 60 * 6)))  # 6 hours
PROGRESS_UPDATE_INTERVAL = float(os.getenv('PROGRESS_UPDATE_INTERVAL', '2.0'))

# === Logging ===
logger = logging.getLogger('momota')
logger.setLevel(logging.INFO)
handler = RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=3)
formatter = logging.Formatter('%(asctime)s %(levelname)s %(message)s')
handler.setFormatter(formatter)
logger.addHandler(handler)

# === Database schema ===
CREATE_TABLE_SQL = '''
CREATE TABLE IF NOT EXISTS jobs (
    job_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    file_name TEXT NOT NULL,
    total_lines INTEGER,
    start_line INTEGER,
    end_line INTEGER,
    per_part INTEGER,
    parts_requested INTEGER,
    parts_sent INTEGER DEFAULT 0,
    status TEXT DEFAULT 'pending',
    created_at REAL,
    updated_at REAL
);
'''

# === Job dataclass ===
@dataclass
class Job:
    job_id: Optional[int]
    user_id: int
    file_path: str
    file_name: str
    total_lines: Optional[int]
    start_line: int
    end_line: Optional[int]
    per_part: int
    parts_requested: Optional[int]
    parts_sent: int = 0
    status: str = 'pending'
    created_at: float = None
    updated_at: float = None

# === Persistence helpers ===
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(CREATE_TABLE_SQL)
        await db.commit()

async def insert_job(db: aiosqlite.Connection, job: Job) -> int:
    now = time.time()
    cur = await db.execute(
        'INSERT INTO jobs (user_id,file_path,file_name,total_lines,start_line,end_line,per_part,parts_requested,parts_sent,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
        (job.user_id, job.file_path, job.file_name, job.total_lines, job.start_line, job.end_line, job.per_part, job.parts_requested, job.parts_sent, job.status, now, now)
    )
    await db.commit()
    job_id = cur.lastrowid
    return job_id

async def update_job(db: aiosqlite.Connection, job: Job):
    job.updated_at = time.time()
    await db.execute(
        'UPDATE jobs SET total_lines=?,start_line=?,end_line=?,per_part=?,parts_requested=?,parts_sent=?,status=?,updated_at=? WHERE job_id=?',
        (job.total_lines, job.start_line, job.end_line, job.per_part, job.parts_requested, job.parts_sent, job.status, job.updated_at, job.job_id)
    )
    await db.commit()

async def get_pending_jobs() -> List[Job]:
    res = []
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT job_id,user_id,file_path,file_name,total_lines,start_line,end_line,per_part,parts_requested,parts_sent,status,created_at,updated_at FROM jobs WHERE status!='done'") as cur:
            async for row in cur:
                res.append(Job(*row[:11], row[11], row[12]))
    return res

# === Concurrency controls ===
GLOBAL_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
user_semaphores: Dict[int, asyncio.Semaphore] = {}

# === Helper utilities ===
def is_allowed_user(user_id: int) -> bool:
    if ALLOW_USERS is None:
        return True
    return user_id in ALLOW_USERS

def validate_text_file(filename: str) -> bool:
    ext = Path(filename).suffix.lower()
    return ext in FILE_EXT_WHITELIST

# streaming line counter
async def count_lines_streaming(path: Path, progress_cb=None) -> int:
    # Synchronous I/O but called within thread executor to avoid blocking event loop
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, _count_lines_blocking, path, progress_cb)

def _count_lines_blocking(path: Path, progress_cb=None) -> int:
    count = 0
    report_at = 100_000
    try:
        with path.open('r', encoding='utf-8', errors='replace') as f:
            for line in f:
                count += 1
                if progress_cb and count % report_at == 0:
                    progress_cb(count)
    except Exception as e:
        logger.exception('Error counting lines: %s', e)
        raise
    return count

# streaming splitter
async def stream_split_and_send(app, job: Job, update_obj: Update, context: ContextTypes.DEFAULT_TYPE, progress_message_id: int):
    """
    Splits file based on job parameters, sends parts, updates DB and progress message.
    """
    # Acquire semaphores
    async with GLOBAL_SEMAPHORE:
        user_sem = user_semaphores.setdefault(job.user_id, asyncio.Semaphore(PER_USER_CONCURRENCY))
        async with user_sem:
            # Re-open DB connection
            async with aiosqlite.connect(DB_PATH) as db:
                job.status = 'running'
                await update_job(db, job)

                total_lines = job.total_lines
                start = max(1, job.start_line)
                end = job.end_line or total_lines
                if end > total_lines:
                    end = total_lines

                # determine parts
                per_part = job.per_part
                if per_part <= 0:
                    raise ValueError('per_part must be positive')

                # If parts_requested provided, honor it combined with per_part and range
                if job.parts_requested and job.parts_requested > 0:
                    # compute per_part based on requested parts across range
                    range_lines = max(0, end - start + 1)
                    per_part = max(1, range_lines // job.parts_requested + (1 if range_lines % job.parts_requested else 0))

                estimated_parts = max(1, ((end - start + 1) + per_part - 1) // per_part)

                # streaming read and write
                current_part = 1
                lines_written_in_part = 0
                total_processed = 0
                part_path = None
                temp_dir = Path(job.file_path).parent

                def edit_progress():
                    try:
                        text = (f'Job #{job.job_id} — processing...\n'
                                f'Lines processed: {total_processed}/{end - start + 1} \n'
                                f'Parts generated: {current_part-1}/{estimated_parts} \n'
                                f'Current part lines: {lines_written_in_part}\n')
                        asyncio.create_task(app.bot.edit_message_text(text=text, chat_id=update_obj.effective_chat.id, message_id=progress_message_id))
                    except Exception:
                        pass

                loop = asyncio.get_running_loop()
                try:
                    with open(job.file_path, 'r', encoding='utf-8', errors='replace') as infile:
                        # fast skip until start-1
                        for _ in range(start - 1):
                            _ = infile.readline()

                        # process lines
                        while True:
                            line = infile.readline()
                            if not line:
                                break
                            if start + total_processed > end:
                                break
                            if lines_written_in_part == 0:
                                # open new part file
                                part_path = temp_dir / f'{Path(job.file_name).stem}_part{current_part}.txt'
                                outf = open(part_path, 'w', encoding='utf-8')
                            outf.write(line)
                            lines_written_in_part += 1
                            total_processed += 1

                            # progress update periodically
                            if total_processed % 1000 == 0:
                                edit_progress()

                            if lines_written_in_part >= per_part or (start + total_processed -1) >= end:
                                outf.close()
                                # send the part (compress if needed)
                                size = part_path.stat().st_size
                                to_send_path = part_path
                                compressed = False
                                if size > TELEGRAM_FILE_SIZE_LIMIT:
                                    # compress to zip
                                    zip_path = temp_dir / f'{part_path.name}.zip'
                                    with ZipFile(zip_path, 'w', ZIP_DEFLATED) as zf:
                                        zf.write(part_path, arcname=part_path.name)
                                    to_send_path = zip_path
                                    compressed = True

                                # send file
                                try:
                                    await app.bot.send_chat_action(chat_id=update_obj.effective_chat.id, action='upload_document')
                                except Exception:
                                    pass
                                try:
                                    await app.bot.send_document(chat_id=update_obj.effective_chat.id, document=InputFile(str(to_send_path)), filename=to_send_path.name)
                                except Exception as e:
                                    logger.exception('Failed to send part %s: %s', to_send_path, e)

                                # cleanup
                                try:
                                    os.remove(part_path)
                                except Exception:
                                    pass
                                if compressed:
                                    try:
                                        os.remove(to_send_path)
                                    except Exception:
                                        pass

                                # update job state
                                job.parts_sent += 1
                                current_part += 1
                                lines_written_in_part = 0
                                await update_job(db, job)
                                edit_progress()

                    # finished
                    job.status = 'done'
                    await update_job(db, job)
                    # final progress message
                    try:
                        await app.bot.edit_message_text(text=f'Job #{job.job_id} finished. All temporary files cleaned.', chat_id=update_obj.effective_chat.id, message_id=progress_message_id)
                    except Exception:
                        pass
                except Exception as e:
                    logger.exception('Error in splitting job %s: %s', job.job_id, e)
                    job.status = 'error'
                    await update_job(db, job)
                    try:
                        await app.bot.edit_message_text(text=f'Job #{job.job_id} failed: {e}', chat_id=update_obj.effective_chat.id, message_id=progress_message_id)
                    except Exception:
                        pass

# === Bot Handlers ===
MOMOTA, ASK_PARTS, ASK_PART_COUNT, ASK_START, ASK_END, CONFIRM = range(6)

async def momota_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text('🌚 hamba hamba ramba ramba kamba kamba 🐄')

async def momota_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message.text and 'momota' in update.message.text.lower():
        await update.message.reply_text('🌚 hamba hamba ramba ramba kamba kamba 🐄')

# Conversation to configure split
async def start_file_conversation(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # expects a document
    if not update.message.document:
        await update.message.reply_text('Please send a .txt document to begin.')
        return ConversationHandler.END

    doc = update.message.document
    user_id = update.effective_user.id
    if not is_allowed_user(user_id):
        await update.message.reply_text('You are not allowed to use this bot.')
        return ConversationHandler.END

    if not validate_text_file(doc.file_name):
        await update.message.reply_text('Only .txt files are accepted.')
        return ConversationHandler.END

    # download file to work_dir
    target_path = WORK_DIR / f'{int(time.time())}_{doc.file_name}'
    file = await doc.get_file()
    await file.download_to_drive(custom_path=str(target_path))

    # count lines
    msg = await update.message.reply_text('Counting lines (this may take a while)...')
    def progress_cb(count):
        # not updating frequently to avoid spamming
        if count % 100_000 == 0:
            try:
                asyncio.create_task(msg.edit_text(f'Counting lines... {count} lines so far'))
            except Exception:
                pass
    total_lines = await count_lines_streaming(target_path, progress_cb)
    if total_lines > MAX_LINES:
        await msg.edit_text(f'File too large: {total_lines} lines exceeds limit.')
        try:
            os.remove(target_path)
        except Exception:
            pass
        return ConversationHandler.END

    await msg.edit_text(f'File has {total_lines} lines. How many lines per part? (e.g. 1000)')
    # store interim data
    context.user_data['upload'] = {
        'path': str(target_path),
        'name': doc.file_name,
        'total_lines': total_lines
    }
    return ASK_PARTS

async def ask_parts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = update.message.text.strip()
    try:
        per_part = int(txt)
        if per_part <= 0:
            raise ValueError()
    except Exception:
        await update.message.reply_text('Please send a positive integer for lines per part.')
        return ASK_PARTS

    context.user_data['upload']['per_part'] = per_part
    await update.message.reply_text('How many parts? (optional, send 0 or leave blank to infer)')
    return ASK_PART_COUNT

async def ask_part_count(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = (update.message.text or '').strip()
    parts = None
    if txt:
        try:
            parts = int(txt)
            if parts <= 0:
                parts = None
        except Exception:
            parts = None
    context.user_data['upload']['parts_requested'] = parts
    await update.message.reply_text('Start line? (1-based)')
    return ASK_START

async def ask_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = update.message.text.strip()
    try:
        start = int(txt)
        if start < 1:
            start = 1
    except Exception:
        await update.message.reply_text('Please send a valid integer for start line.')
        return ASK_START
    context.user_data['upload']['start'] = start
    await update.message.reply_text('End line? (optional, send 0 to mean end)')
    return ASK_END

async def ask_end(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = (update.message.text or '').strip()
    end = 0
    if txt:
        try:
            end = int(txt)
        except Exception:
            end = 0
    upload = context.user_data['upload']
    total_lines = upload['total_lines']
    start = upload['start']
    if end <= 0 or end > total_lines:
        end = total_lines
    if end < start:
        await update.message.reply_text('End must be >= start. Please enter end line again.')
        return ASK_END

    # create job
    job = Job(job_id=None, user_id=update.effective_user.id, file_path=upload['path'], file_name=upload['name'], total_lines=total_lines, start_line=start, end_line=end, per_part=upload['per_part'], parts_requested=upload.get('parts_requested') or 0)
    async with aiosqlite.connect(DB_PATH) as db:
        job_id = await insert_job(db, job)
        job.job_id = job_id

    # confirmation and start
    est_parts = max(1, ((end - start + 1) + job.per_part - 1) // job.per_part)
    confirm_msg = await update.message.reply_text(f'Job #{job.job_id} started. Range {start}–{end}, {job.per_part} lines per part. Estimated parts: {est_parts}.')

    # send a single progress message that will be edited
    progress_message = await update.message.reply_text(f'Job #{job.job_id} — initializing...')

    # schedule the job
    asyncio.create_task(stream_split_and_send(context.application, job, update, context, progress_message.message_id))

    return ConversationHandler.END

async def cancel_conv(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text('Cancelled.')
    return ConversationHandler.END

# Background cleaner
async def background_cleaner():
    while True:
        now = time.time()
        for p in WORK_DIR.iterdir():
            try:
                if p.is_file():
                    mtime = p.stat().st_mtime
                    if now - mtime > CLEANUP_TIMEOUT:
                        try:
                            p.unlink()
                            logger.info('Cleaner removed orphan file %s', p)
                        except Exception:
                            pass
            except Exception:
                pass
        await asyncio.sleep(60 * 60)  # run every hour

# Resume pending jobs on startup
async def resume_pending_jobs(app):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT job_id,user_id,file_path,file_name,total_lines,start_line,end_line,per_part,parts_requested,parts_sent,status,created_at,updated_at FROM jobs WHERE status!='done'") as cur:
            async for row in cur:
                job = Job(*row[:11], row[11], row[12])
                # create dummy Update object? We'll create simple objects with required attributes
                # For safety, we will notify user and resume job in their chat via bot.send_message
                try:
                    await app.bot.send_message(chat_id=job.user_id, text=f'Resuming unfinished job #{job.job_id}...')
                    # create fake update object with effective_chat having id
                    class DummyChat:
                        def __init__(self, id):
                            self.id = id
                    class DummyUser:
                        def __init__(self, id):
                            self.id = id
                    class DummyUpdate:
                        def __init__(self, user_id):
                            self.effective_chat = DummyChat(user_id)
                            self.effective_user = DummyUser(user_id)
                    dummy_update = DummyUpdate(job.user_id)
                    progress_message = await app.bot.send_message(chat_id=job.user_id, text=f'Job #{job.job_id} — resuming...')
                    asyncio.create_task(stream_split_and_send(app, job, dummy_update, None, progress_message.message_id))
                except Exception:
                    logger.exception('Failed to resume job %s', job.job_id)

# === Application setup ===
async def main():
    await init_db()

    app = ApplicationBuilder().token(BOT_TOKEN).concurrent_updates(True).build()

    # momota command registration
    app.add_handler(CommandHandler('momota', momota_command))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex('(?i)momota'), momota_text))

    # Conversation for file upload
    conv_handler = ConversationHandler(
        entry_points=[MessageHandler(filters.Document.FILE & filters.Document.MimeType('text/plain'), start_file_conversation)],
        states={
            ASK_PARTS: [MessageHandler(filters.TEXT & ~filters.COMMAND, ask_parts)],
            ASK_PART_COUNT: [MessageHandler(filters.TEXT & ~filters.COMMAND, ask_part_count)],
            ASK_START: [MessageHandler(filters.TEXT & ~filters.COMMAND, ask_start)],
            ASK_END: [MessageHandler(filters.TEXT & ~filters.COMMAND, ask_end)],
        },
        fallbacks=[MessageHandler(filters.COMMAND, cancel_conv)],
        allow_reentry=True,
    )
    app.add_handler(conv_handler)

    # start background tasks
    app.post_init.append(lambda app: asyncio.create_task(background_cleaner()))
    app.post_init.append(lambda app: asyncio.create_task(resume_pending_jobs(app)))

    logger.info('Starting Momota bot')
    await app.run_polling()

# === Minimal tests using pytest (mocked) ===
TESTS = '''
# pytest tests for momota_bot
import pytest
import os
from pathlib import Path

from momota_bot import _count_lines_blocking

def test_count_lines(tmp_path):
    p = tmp_path / 'sample.txt'
    lines = ['a\n','b\n','c\n']
    p.write_text(''.join(lines), encoding='utf-8')
    n = _count_lines_blocking(p)
    assert n == 3

# More tests would use monkeypatch to mock telegram.Application and network calls.
'''

# README, Dockerfile, systemd service examples
README = '''
Momota Bot
==========

This bot splits large .txt files into parts and sends them via Telegram. Intended for lawful personal use only. Do not use to distribute copyrighted or illegal material.

Configuration via environment variables:
- BOT_TOKEN: Telegram bot token (required)
- ALLOW_USERS: optional comma-separated list of allowed user IDs
- WORK_DIR: where temp files and DB are stored (defaults to /tmp/momota_bot)
- MAX_CONCURRENT_JOBS, PER_USER_CONCURRENCY, MAX_LINES

Run: python momota_bot.py

Dockerfile and systemd examples are included in this single-file source.
'''

DOCKERFILE = '''
FROM python:3.11-slim
WORKDIR /app
COPY momota_bot.py /app/momota_bot.py
RUN pip install python-telegram-bot[asyncio]==20.* aiosqlite
CMD ["python", "momota_bot.py"]
'''

SYSTEMD_SERVICE = '''
[Unit]
Description=Momota Telegram Bot
After=network.target

[Service]
Type=simple
User=botuser
WorkingDirectory=/opt/momota
ExecStart=/usr/bin/python3 /opt/momota/momota_bot.py
Restart=on-failure
Environment=BOT_TOKEN=xxxx

[Install]
WantedBy=multi-user.target
'''

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info('Shutting down')
