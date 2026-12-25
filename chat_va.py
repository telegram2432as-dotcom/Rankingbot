import asyncio
import json
import os
import random
import re
from datetime import datetime
from io import BytesIO
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import aiohttp
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, ChatAdminRequiredError, UserAdminInvalidError
from telethon.sessions import StringSession
from telethon.tl.functions.channels import (
    EditBannedRequest,
    GetFullChannelRequest,
    GetParticipantsRequest,
)
from telethon.tl.functions.messages import GetCommonChatsRequest, GetFullChatRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import (
    ChannelParticipantsKicked,
    ChatBannedRights,
    User,
)

# Optional VC playback support via py-tgcalls
try:
    from pytgcalls import PyTgCalls
    from pytgcalls.types import MediaStream
    PYTGCALLS_AVAILABLE = True
except Exception:
    PYTGCALLS_AVAILABLE = False

# ─── CONFIG ─────────────────────────────────────────────────────────────────
API_ID = int(os.getenv('API_ID', '32541780'))
API_HASH = os.getenv('API_HASH', '0616c5abd85958e7b690fe77e91bfb75')
STRING_SESSION = os.getenv(
    'STRING_SESSION',
    '1BVtsOIIBu4bRz4iO805FHu3a4__FAcXjld70xeShWPpnoJP2qeYViOS7w53dsn0VGytLWIoSYK4ESzTumg602n0Vh_aLXHtC22uCLpftMpJNGRgCJOkQusbytj7rqR2edgs8SdM6YYogfzLRFTy7E7-kmWYZ-WnkdLx_pgQvuak4LnnCSUodf3QhV2QuFc3muMa0u29bqXF_BwEgOe0REWTVynoigIJQMsk69GAGwCa95IGaqnhSoeMa_su1Hgte0heNI9berpJtF3nJ2ZrbNMWily5y-xPf3PUus7N_Jg_r0m5Qx0QEInNEjb1JcYPfcnZmcOx6vO9An_ngTdV29JkHwuh_zYk=',
)

MUSIC_API = os.getenv('MUSIC_API', 'https://music-api-2-production-1d61.up.railway.app')
MAX_AUDIO_SIZE = 50 * 1024 * 1024

LINES_FILE = 'lines.txt'
NAME_HISTORY_FILE = 'name_history.json'

running_tasks = {}
tag_tasks = {}
tracking_chats = set()
http_session = None

# ─── CLIENT ─────────────────────────────────────────────────────────────────
client = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)
call_py = PyTgCalls(client) if PYTGCALLS_AVAILABLE else None

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36',
    'Accept': '*/*',
}

# ─── HELPERS ────────────────────────────────────────────────────────────────

async def get_http():
    global http_session
    if http_session is None or http_session.closed:
        http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=90, connect=10),
            headers=HEADERS,
        )
    return http_session

def extract_youtube_id(value):
    try:
        parsed = urlsplit(str(value).strip())
        host = (parsed.hostname or '').lower()
        if host == 'youtu.be':
            vid = parsed.path.strip('/').split('/', 1)[0]
        elif host in {'youtube.com', 'www.youtube.com', 'm.youtube.com', 'music.youtube.com'}:
            if parsed.path.rstrip('/') == '/watch':
                vid = parse_qs(parsed.query).get('v', [''])[0]
            else:
                parts = parsed.path.strip('/').split('/')
                vid = parts[1] if len(parts) > 1 and parts[0] in {'shorts', 'embed', 'live'} else ''
        else:
            return None
        return vid if re.fullmatch(r'[A-Za-z0-9_-]{11}', vid) else None
    except Exception:
        return None

def find_value(data, keys):
    if isinstance(data, dict):
        for k in keys:
            if k in data and data[k] is not None:
                return data[k]
        for v in data.values():
            found = find_value(v, keys)
            if found is not None:
                return found
    elif isinstance(data, list):
        for item in data:
            found = find_value(item, keys)
            if found is not None:
                return found
    return None

def result_list(data):
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for k in ('results', 'data', 'songs', 'items', 'result'):
            if isinstance(data.get(k), list):
                return data[k]
    return []

async def music_api_json(endpoint, params=None):
    session = await get_http()
    async with session.get(MUSIC_API + endpoint, params=params, allow_redirects=True) as resp:
        text = await resp.text(errors='replace')
        if resp.status >= 300:
            raise RuntimeError(f'Music API HTTP {resp.status}: {text[:200]}')
        return json.loads(text)

async def resolve_music_track(query):
    song_id = extract_youtube_id(query)
    title = query
    artist = None

    if not song_id:
        try:
            search_data = await music_api_json('/search', {'q': query, 'limit': 1})
            items = result_list(search_data)
            if items and isinstance(items[0], dict):
                item = items[0]
                song_id = str(find_value(item, ('id', 'song_id', 'video_id')) or '') or None
                title = str(find_value(item, ('title', 'name', 'song')) or query)
                artist = find_value(item, ('artist', 'artist_name', 'performer', 'channel'))
        except Exception:
            pass

    attempts = []
    if song_id:
        attempts.append(('/download', {'id': song_id}))
        attempts.append(('/stream', {'id': song_id}))
    attempts.append(('/download', {'q': query}))
    attempts.append(('/play', {'q': query}))

    session = await get_http()
    last_err = None

    for endpoint, params in attempts:
        try:
            async with session.get(MUSIC_API + endpoint, params=params, allow_redirects=True) as resp:
                if resp.status >= 300:
                    last_err = f'HTTP {resp.status}'
                    continue
                ctype = (resp.headers.get('Content-Type') or '').split(';', 1)[0].lower()
                if ctype == 'application/json' or ctype.endswith('+json'):
                    data = await resp.json(content_type=None)
                    audio_url = find_value(data, ('url', 'audio_url', 'download_url', 'stream_url', 'audio', 'download', 'stream', 'file', 'link'))
                    if audio_url:
                        title = str(find_value(data, ('title', 'name', 'song')) or title)
                        artist = find_value(data, ('artist', 'artist_name', 'performer', 'channel')) or artist
                        return {
                            'title': title,
                            'artist': str(artist) if artist else 'Unknown',
                            'id': song_id,
                            'url': str(audio_url),
                            'bytes': None,
                        }
                elif not ctype.startswith('text/'):
                    raw = bytearray()
                    async for chunk in resp.content.iter_chunked(64 * 1024):
                        raw.extend(chunk)
                        if len(raw) > MAX_AUDIO_SIZE:
                            raise RuntimeError('Audio exceeds 50 MB limit.')
                    if raw:
                        return {
                            'title': title,
                            'artist': str(artist) if artist else 'Unknown',
                            'id': song_id,
                            'url': str(resp.url),
                            'bytes': bytes(raw),
                        }
        except Exception as e:
            last_err = str(e)

    raise RuntimeError(f'No playable source found. Last error: {last_err}')

def load_lines():
    path = Path(LINES_FILE)
    if not path.exists():
        path.write_text('', encoding='utf-8')
    return [line.strip() for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]

def get_random_line():
    lines = load_lines()
    return random.choice(lines) if lines else 'Hello from userbot!'

def load_name_history():
    path = Path(NAME_HISTORY_FILE)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except Exception:
        return {}

def save_name_history(data):
    Path(NAME_HISTORY_FILE).write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')

def record_user_profile(user):
    if not isinstance(user, User) or user.bot or user.deleted:
        return
    uid = str(user.id)
    first = user.first_name or ''
    last = user.last_name or ''
    username = user.username or ''
    now = datetime.now().strftime('%Y-%m-%d %H:%M')

    history = load_name_history()
    entry = history.get(uid, {'names': [], 'usernames': []})
    full_name = f'{first} {last}'.strip() or 'Unknown'

    if not entry['names'] or entry['names'][-1]['value'] != full_name:
        entry['names'].append({'value': full_name, 'seen': now})
    if username and (not entry['usernames'] or entry['usernames'][-1]['value'] != username):
        entry['usernames'].append({'value': username, 'seen': now})

    history[uid] = entry
    save_name_history(history)

def format_user_mention(user):
    name = (user.first_name or 'User').replace('[', '').replace(']', '')
    return f'[{name}](tg://user?id={user.id})'

async def resolve_target_user(event):
    if event.is_reply:
        reply = await event.get_reply_message()
        if reply and reply.sender:
            return reply.sender
    parts = event.text.split(maxsplit=1)
    if len(parts) > 1:
        arg = parts[1].strip()
        try:
            if arg.isdigit() or (arg.startswith('-') and arg[1:].isdigit()):
                return await client.get_entity(int(arg))
            return await client.get_entity(arg)
        except Exception:
            return None
    if event.is_private:
        return await event.get_chat()
    return await event.get_sender()

# ─── SWEET TAG MESSAGES ────────────────────────────────────────────────────

SWEET_TAGS = [
    "You're literally the main character today ✨",
    "Just dropping by to say you're awesome 💫",
    "This group hits different because of you 🔥",
    "Your vibe attracts your tribe — and you're glowing 🌟",
    "Main character energy detected 🎬",
    "You're someone's favorite person and you don't even know it 💌",
    "Keep being unapologetically you 🦋",
    "The group chat is incomplete without you 💎",
    "You have the kind of energy that makes people feel safe 🌈",
    "Just a reminder: you're doing great 🏆",
    "Your presence is a gift and this group is richer for it 🎁",
    "You're the plot twist nobody saw coming — in the best way 🔥",
    "Sending good vibes straight to your soul ✨",
    "You're not accidentally here, you belong 💖",
    "The internet would be boring without you 🌍",
    "Certified cool human — no cap 🧢",
    "You make the world a little brighter just by being in it ☀️",
    "This is your sign to smile today 😊",
    "You're the reason good things happen 🌸",
    "Legends only — and you're right at the top 🏔️",
    "You're basically a walking green flag 🚩💚",
    "Just a quick reminder that you're loved ❤️",
    "The group chat glow-up? That's all you 🌟",
    "You're valid, you're valued, you're vital 💪",
    "Stay golden, always 🥇",
    "You light up every room you walk into 🕯️",
    "The world is better with you in it 🌍💕",
    "You're a whole vibe and I'm here for it 🎶",
    "You're the kind of person everyone feels lucky to know 🍀",
    "Don't ever dim your shine for anyone 🌟",
    "You're proof that good people still exist 💯",
    "You're the main reason this group is alive 🔥",
    "Just wanted to remind you that you matter 💖",
    "Your energy is contagious — in the best way possible 🎯",
    "You're doing amazing and I'm proud of you 🌸",
    "The internet is a better place with you in it 🌐✨",
]

# ─── GROUP RIGHTS PRESETS ──────────────────────────────────────────────────

BAN_RIGHTS = ChatBannedRights(until_date=None, view_messages=True)
UNBAN_RIGHTS = ChatBannedRights(until_date=None, view_messages=False)

# ─── MUSIC: .play / .vplay / .stop ─────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.play\s+(.+)$', outgoing=True))
async def play_music_cmd(event):
    query = event.pattern_match.group(1).strip()
    msg = await event.edit(f'🔎 Searching: `{query}`…')
    try:
        track = await resolve_music_track(query)
        audio_bytes = track['bytes']
        if not audio_bytes and track['url']:
            session = await get_http()
            async with session.get(track['url'], allow_redirects=True) as resp:
                if resp.status != 200:
                    raise RuntimeError(f'Audio download HTTP {resp.status}')
                audio_bytes = await resp.read()

        if not audio_bytes:
            raise RuntimeError('Empty audio received.')

        buf = BytesIO(audio_bytes)
        safe_title = re.sub(r'[^a-zA-Z0-9 ._-]', '_', str(track.get('title') or 'track'))[:60] or 'track'
        buf.name = f'{safe_title}.mp3'

        title = str(track.get('title') or 'Unknown Track')
        artist = str(track.get('artist') or 'Unknown')

        await client.send_file(
            event.chat_id,
            buf,
            caption=f'🎵 **{title}**\n👤 {artist}',
            force_document=False,
        )
        await msg.delete()
    except Exception as e:
        await msg.edit(f'❌ Play failed: `{e}`')

@client.on(events.NewMessage(pattern=r'^\.vplay\s+(.+)$', outgoing=True))
async def vplay_vc_cmd(event):
    if event.is_private:
        await event.edit('❌ `.vplay` sirf group voice chat mein kaam karta hai.')
        return
    if not PYTGCALLS_AVAILABLE or call_py is None:
        await event.edit('❌ VC playback ke liye `py-tgcalls` install karo:\n`pip install py-tgcalls`')
        return

    query = event.pattern_match.group(1).strip()
    msg = await event.edit(f'🔎 VC stream fetch ho raha hai: `{query}`…')
    try:
        track = await resolve_music_track(query)
        stream_source = track['url']
        if not stream_source and track['bytes']:
            tmp_path = f'vc_temp_{event.chat_id}.mp3'
            Path(tmp_path).write_bytes(track['bytes'])
            stream_source = tmp_path

        title = str(track.get('title') or 'Unknown Track')
        artist = str(track.get('artist') or 'Unknown')

        await call_py.play(event.chat_id, MediaStream(stream_source))
        await msg.edit(
            f'🔊 **Playing in VC:** `{title}`\n'
            f'👤 {artist}\n'
            f'Band karne ke liye `.stop` likho.'
        )
    except Exception as e:
        await msg.edit(f'❌ VC Play failed: `{e}`')

# ─── COMMAND: .s ────────────────────────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.s\s+(-?\d+)\s+(\d+(?:\.\d+)?)(?:\s+(\d+))?$', outgoing=True))
async def scheduled_sender(event):
    if not (event.is_private and event.chat_id == event.sender_id):
        await event.edit('❌ This command only works in Saved Messages.')
        return

    chat_id = int(event.pattern_match.group(1))
    interval = max(0.5, float(event.pattern_match.group(2)))
    count_str = event.pattern_match.group(3)
    batch_count = int(count_str) if count_str else None

    if chat_id in running_tasks:
        running_tasks[chat_id].cancel()
        await event.edit(
            f'🔄 Restarting {"cycle" if batch_count else ""} sender to `{chat_id}` every `{interval}s`…'
        )
    else:
        await event.edit(
            f'✅ {"Cycle mode ON" if batch_count else "Starting sender"} to `{chat_id}` every `{interval}s`…'
        )

    async def sender_loop():
        try:
            if batch_count:
                while True:
                    sent_messages = []
                    for i in range(batch_count):
                        msg = await client.send_message(chat_id, get_random_line())
                        sent_messages.append(msg)
                        if i < batch_count - 1:
                            await asyncio.sleep(interval)
                    if sent_messages:
                        await client.delete_messages(chat_id, sent_messages)
                    await asyncio.sleep(interval)
            else:
                while True:
                    await client.send_message(chat_id, get_random_line())
                    await asyncio.sleep(interval)
        except asyncio.CancelledError:
            pass
        finally:
            if running_tasks.get(chat_id) is asyncio.current_task():
                running_tasks.pop(chat_id, None)

    running_tasks[chat_id] = asyncio.create_task(sender_loop())

# ─── COMMAND: .delay ────────────────────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.delay\s+(\d+(?:\.\d+)?)\s+(.+)$', outgoing=True))
async def delay_cycle_sender(event):
    interval = max(0.5, float(event.pattern_match.group(1)))
    rest = event.pattern_match.group(2).strip()
    parts = [p.strip() for p in rest.split(',') if p.strip()]
    if len(parts) < 2:
        await event.edit('❌ Format: `.delay 8 kaise ho, kaha se ho, kiya kar rhe ho 4`')
        return

    count = None
    if parts[-1].isdigit():
        count = int(parts.pop(-1))

    if not parts:
        await event.edit('❌ Kam se kam 1 message do.')
        return

    batch_size = count if count and count > 0 else len(parts)
    chat_id = event.chat_id

    if chat_id in running_tasks:
        running_tasks[chat_id].cancel()

    await event.edit(f'⏱ Delay cycle ON: `{batch_size}` msgs every `{interval}s` → delete → repeat.')

    async def delay_loop():
        try:
            idx = 0
            while True:
                sent_messages = []
                for i in range(batch_size):
                    msg = await client.send_message(chat_id, parts[idx % len(parts)])
                    idx += 1
                    sent_messages.append(msg)
                    if i < batch_size - 1:
                        await asyncio.sleep(interval)
                if sent_messages:
                    await client.delete_messages(chat_id, sent_messages)
                await asyncio.sleep(interval)
        except asyncio.CancelledError:
            pass
        finally:
            if running_tasks.get(chat_id) is asyncio.current_task():
                running_tasks.pop(chat_id, None)

    running_tasks[chat_id] = asyncio.create_task(delay_loop())

# ─── COMMAND: .stop (Stops sender + VC stream) ─────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.stop(?:\s+(-?\d+))?$', outgoing=True))
async def stop_all_cmd(event):
    cid_str = event.pattern_match.group(1)
    chat_id = int(cid_str) if cid_str else event.chat_id
    stopped_parts = []

    task = running_tasks.pop(chat_id, None)
    if task:
        task.cancel()
        stopped_parts.append('message sender')

    if PYTGCALLS_AVAILABLE and call_py is not None:
        try:
            await call_py.leave_call(chat_id)
            stopped_parts.append('VC playback')
        except Exception:
            pass

    if stopped_parts:
        await event.edit(f'⏹ Stopped {", ".join(stopped_parts)} for `{chat_id}`.')
    else:
        await event.edit(f'⚠ Koi active sender ya VC playback nahi hai `{chat_id}` mein.')

# ─── COMMAND: .delall / .del ───────────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.delall$', outgoing=True))
async def delete_all(event):
    msg = await event.edit('🔍 Scanning messages…')
    chat = await event.get_chat()
    count = 0
    async for m in client.iter_messages(chat, from_user='me'):
        try:
            await m.delete()
            count += 1
        except Exception:
            pass
    await msg.edit(f'🗑 Deleted `{count}` of your messages in this chat.')

@client.on(events.NewMessage(pattern=r'^\.del\s+(\d+)$', outgoing=True))
async def delete_recent(event):
    count = int(event.pattern_match.group(1))
    if count < 1:
        await event.edit('❌ Count must be at least 1.')
        return
    msg = await event.edit(f'🗑 Deleting your last `{count}` messages…')
    deleted = 0
    async for m in client.iter_messages(await event.get_chat(), limit=count, from_user='me'):
        try:
            await m.delete()
            deleted += 1
        except Exception:
            pass
    await msg.edit(f'🗑 Deleted `{deleted}` of your last `{count}` messages.')

# ─── TAGGING: .tagall / .tag <message> / .tagstop ──────────────────────────
async def run_tag_loop(chat, custom_text=None, delay=2.0):
    chat_id = chat.id
    try:
        async for user in client.iter_participants(chat):
            if user.is_self or user.bot or user.deleted:
                continue
            mention = format_user_mention(user)
            text = custom_text if custom_text else random.choice(SWEET_TAGS)
            try:
                await client.send_message(chat, f'{mention}\n{text}')
                await asyncio.sleep(delay)
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 1)
            except Exception:
                pass
        await client.send_message(chat, '✅ Tagging complete.')
    except asyncio.CancelledError:
        pass
    finally:
        if tag_tasks.get(chat_id) is asyncio.current_task():
            tag_tasks.pop(chat_id, None)

@client.on(events.NewMessage(pattern=r'^\.tagall(?:\s+(\d+(?:\.\d+)?))?$', outgoing=True))
async def tag_all_random(event):
    if event.is_private:
        await event.edit('❌ `.tagall` sirf groups mein kaam karta hai.')
        return
    delay = max(1.0, float(event.pattern_match.group(1))) if event.pattern_match.group(1) else 2.0
    chat = await event.get_chat()
    if chat.id in tag_tasks:
        tag_tasks[chat.id].cancel()
    await event.edit(f'👥 **Random tagging started** (delay: `{delay}s`). Band karne ke liye `.tagstop` likho.')
    tag_tasks[chat.id] = asyncio.create_task(run_tag_loop(chat, custom_text=None, delay=delay))

@client.on(events.NewMessage(pattern=r'^\.tag\s+(.+)$', outgoing=True))
async def tag_custom_message(event):
    if event.is_private:
        await event.edit('❌ `.tag` sirf groups mein kaam karta hai.')
        return
    raw = event.pattern_match.group(1).strip()
    delay = 2.0
    custom_text = raw

    parts = raw.split(maxsplit=1)
    if len(parts) == 2:
        try:
            maybe_delay = float(parts[0])
            delay = max(1.0, maybe_delay)
            custom_text = parts[1].strip()
        except ValueError:
            pass

    chat = await event.get_chat()
    if chat.id in tag_tasks:
        tag_tasks[chat.id].cancel()
    await event.edit(f'📢 **Custom tagging started** (delay: `{delay}s`). Band karne ke liye `.tagstop` likho.')
    tag_tasks[chat.id] = asyncio.create_task(run_tag_loop(chat, custom_text=custom_text, delay=delay))

@client.on(events.NewMessage(pattern=r'^\.tagstop$', outgoing=True))
async def stop_tagging(event):
    task = tag_tasks.pop(event.chat_id, None)
    if task:
        task.cancel()
        await event.edit('⏹ Tagging rok di gayi hai.')
    else:
        await event.edit('⚠ Is chat mein koi tagging active nahi hai.')

# ─── GROUP MANAGEMENT++: .zombies / .banall / .unbanall ───────────────────
@client.on(events.NewMessage(pattern=r'^\.zombies$', outgoing=True))
async def clean_zombies(event):
    if event.is_private:
        await event.edit('❌ Ye command sirf groups mein kaam karta hai.')
        return
    chat = await event.get_chat()
    msg = await event.edit('🔍 Deleted accounts scan ho rahe hain…')
    zombies = []
    try:
        async for user in client.iter_participants(chat):
            if user.deleted:
                zombies.append(user)
    except Exception as e:
        await msg.edit(f'❌ Scan failed: `{e}`')
        return

    if not zombies:
        await msg.edit('✅ Koi deleted account (zombie) nahi mila.')
        return

    await msg.edit(f'👻 `{len(zombies)}` deleted accounts mile. Remove kar raha hoon…')
    removed = 0
    failed = 0
    for user in zombies:
        try:
            await client(EditBannedRequest(chat, user.id, BAN_RIGHTS))
            await client(EditBannedRequest(chat, user.id, UNBAN_RIGHTS))
            removed += 1
            await asyncio.sleep(0.3)
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 1)
        except Exception:
            failed += 1

    await msg.edit(
        f'🧹 **Zombies Cleanup Done**\n'
        f'• Found: `{len(zombies)}`\n'
        f'• Removed: `{removed}`\n'
        f'• Failed: `{failed}`'
    )

@client.on(events.NewMessage(pattern=r'^\.banall$', outgoing=True))
async def ban_all_members(event):
    if event.is_private:
        await event.edit('❌ Ye command sirf groups mein kaam karta hai.')
        return
    chat = await event.get_chat()
    msg = await event.edit('⚠️ **Mass ban shuru ho raha hai…**')
    banned = 0
    skipped = 0
    failed = 0
    try:
        async for user in client.iter_participants(chat):
            if user.is_self or user.bot:
                skipped += 1
                continue
            try:
                await client(EditBannedRequest(chat, user.id, BAN_RIGHTS))
                banned += 1
                await asyncio.sleep(0.3)
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 1)
            except (ChatAdminRequiredError, UserAdminInvalidError):
                failed += 1
            except Exception:
                failed += 1
    except Exception as e:
        await msg.edit(f'❌ Error: `{e}`')
        return

    await msg.edit(
        f'🚫 **Mass Ban Complete**\n'
        f'• Banned: `{banned}`\n'
        f'• Skipped (self/bots): `{skipped}`\n'
        f'• Failed (admins/rights): `{failed}`'
    )

@client.on(events.NewMessage(pattern=r'^\.unbanall$', outgoing=True))
async def unban_all_members(event):
    if event.is_private:
        await event.edit('❌ Ye command sirf groups mein kaam karta hai.')
        return
    chat = await event.get_chat()
    msg = await event.edit('🔍 Banned users fetch ho rahe hain…')
    unbanned = 0
    failed = 0
    try:
        offset = 0
        limit = 100
        while True:
            result = await client(GetParticipantsRequest(
                chat,
                ChannelParticipantsKicked(q=''),
                offset=offset,
                limit=limit,
                hash=0,
            ))
            if not result.users:
                break
            for user in result.users:
                try:
                    await client(EditBannedRequest(chat, user.id, UNBAN_RIGHTS))
                    unbanned += 1
                    await asyncio.sleep(0.3)
                except FloodWaitError as e:
                    await asyncio.sleep(e.seconds + 1)
                except Exception:
                    failed += 1
            offset += len(result.users)
            if len(result.users) < limit:
                break
    except Exception as e:
        await msg.edit(f'❌ Error: `{e}`')
        return

    await msg.edit(
        f'✅ **Unban All Complete**\n'
        f'• Unbanned: `{unbanned}`\n'
        f'• Failed: `{failed}`'
    )

# ─── INFO & OSINT STYLE: .id / .myid / .info / .sg ─────────────────────────
@client.on(events.NewMessage(pattern=r'^\.(?:id|myid)(?:\s+(.+))?$', outgoing=True))
async def quick_id(event):
    target = await resolve_target_user(event)
    chat_id = event.chat_id
    lines = [f'💬 **Chat ID:** `{chat_id}`']
    if target:
        lines.append(f'👤 **User ID:** `{target.id}`')
        username = f'@{target.username}' if getattr(target, 'username', None) else 'None'
        lines.append(f'🔗 **Username:** `{username}`')
    await event.edit('\n'.join(lines))

@client.on(events.NewMessage(pattern=r'^\.info(?:\s+(.+))?$', outgoing=True))
async def detailed_info(event):
    msg = await event.edit('🔎 Info fetch ho rahi hai…')
    target = await resolve_target_user(event)
    if not target:
        await msg.edit('❌ User ya chat nahi mila.')
        return

    if isinstance(target, User):
        record_user_profile(target)
        dc_id = target.photo.dc_id if getattr(target, 'photo', None) else 'N/A'
        premium = 'Yes' if getattr(target, 'premium', False) else 'No'
        verified = 'Yes' if getattr(target, 'verified', False) else 'No'
        bot = 'Yes' if getattr(target, 'bot', False) else 'No'
        scam = 'Yes' if getattr(target, 'scam', False) else 'No'
        bio = 'N/A'
        common_count = 'N/A'

        try:
            full = await client(GetFullUserRequest(target.id))
            bio = full.full_user.about or 'None'
            common_count = full.full_user.common_chats_count
        except Exception:
            pass

        if common_count == 'N/A':
            try:
                common = await client(GetCommonChatsRequest(target.id, max_id=0, limit=100))
                common_count = len(common.chats)
            except Exception:
                pass

        text = (
            '╔══〔 **USER INFO** 〕══╗\n'
            f'• **Name:** `{target.first_name or ""} {target.last_name or ""}`\n'
            f'• **User ID:** `{target.id}`\n'
            f'• **Username:** `{"@" + target.username if target.username else "None"}`\n'
            f'• **DC ID:** `{dc_id}`\n'
            f'• **Premium:** `{premium}`\n'
            f'• **Bot:** `{bot}` | **Verified:** `{verified}` | **Scam:** `{scam}`\n'
            f'• **Common Groups:** `{common_count}`\n'
            f'• **Bio:** `{bio}`\n'
            '╚════════════════════╝'
        )
        await msg.edit(text)
    else:
        members = 'N/A'
        try:
            if getattr(target, 'megagroup', False) or getattr(target, 'broadcast', False):
                full = await client(GetFullChannelRequest(target))
                members = full.full_chat.participants_count
            else:
                full = await client(GetFullChatRequest(target.id))
                members = len(full.full_chat.participants.participants)
        except Exception:
            pass
        text = (
            '╔══〔 **CHAT INFO** 〕══╗\n'
            f'• **Title:** `{getattr(target, "title", "Unknown")}`\n'
            f'• **Chat ID:** `{target.id}`\n'
            f'• **Username:** `{"@" + target.username if getattr(target, "username", None) else "None"}`\n'
            f'• **Members:** `{members}`\n'
            '╚════════════════════╝'
        )
        await msg.edit(text)

@client.on(events.NewMessage(pattern=r'^\.sg(?:\s+(.+))?$', outgoing=True))
async def sangmata_history(event):
    msg = await event.edit('🕵️ Name history check ho rahi hai…')
    target = await resolve_target_user(event)
    if not target or not isinstance(target, User):
        await msg.edit('❌ Kisi user pe reply karo ya username/ID do.')
        return

    record_user_profile(target)
    history = load_name_history()
    entry = history.get(str(target.id), {'names': [], 'usernames': []})

    lines = [f'📜 **Name History (Local SG) for** `{target.id}`\n']
    lines.append('**Names:**')
    if entry['names']:
        for i, item in enumerate(entry['names'][-10:], 1):
            lines.append(f'`{i}.` {item["value"]} — _({item["seen"]})_')
    else:
        lines.append('• Koi record nahi mila.')

    lines.append('\n**Usernames:**')
    if entry['usernames']:
        for i, item in enumerate(entry['usernames'][-10:], 1):
            lines.append(f'`{i}.` @{item["value"]} — _({item["seen"]})_')
    else:
        lines.append('• Koi username history nahi.')

    await msg.edit('\n'.join(lines))

# ─── WHO JOINED / LEFT TRACKER ─────────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.track(?:\s+(on|off))?$', outgoing=True))
async def toggle_tracker(event):
    arg = (event.pattern_match.group(1) or '').lower()
    cid = event.chat_id
    if arg == 'on' or (not arg and cid not in tracking_chats):
        tracking_chats.add(cid)
        await event.edit('👁 **Join/Left tracker ON** — ab is chat ke joins/leaves Saved Messages mein log honge.')
    else:
        tracking_chats.discard(cid)
        await event.edit('🚫 **Join/Left tracker OFF** for this chat.')

@client.on(events.ChatAction())
async def track_chat_actions(event):
    if event.chat_id not in tracking_chats:
        return
    try:
        user = await event.get_user()
        chat = await event.get_chat()
        chat_title = getattr(chat, 'title', str(event.chat_id))
        if user:
            record_user_profile(user)
            who = f'{format_user_mention(user)} (`{user.id}`)'
        else:
            who = '`Unknown User`'

        if event.user_joined or event.user_added:
            action = '🟢 **JOINED**'
        elif event.user_left or event.user_kicked:
            action = '🔴 **LEFT / REMOVED**'
        else:
            return

        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_msg = (
            f'{action}\n'
            f'• **Chat:** `{chat_title}` (`{event.chat_id}`)\n'
            f'• **User:** {who}\n'
            f'• **Time:** `{now}`'
        )
        await client.send_message('me', log_msg)
    except Exception:
        pass

@client.on(events.NewMessage(incoming=True))
async def passive_profile_logger(event):
    try:
        if event.sender and isinstance(event.sender, User):
            record_user_profile(event.sender)
    except Exception:
        pass

# ─── COMMAND: .help ─────────────────────────────────────────────────────────
@client.on(events.NewMessage(pattern=r'^\.help(?:\s+.*)?$', outgoing=True))
async def show_help_cmd(event):
    help_text = (
        '╔══〔 **YAMRAJ USERBOT HELP** 〕══╗\n'
        '\n'
        '🎵 **Music & VC**\n'
        '• `.play <song / yt link>` — MP3 audio bhejo\n'
        '• `.vplay <song / yt link>` — Voice chat mein play karo\n'
        '• `.stop [chat_id]` — Sender loop + VC playback band\n'
        '\n'
        '⏱ **Sender & Cleanup**\n'
        '• `.s <chat_id> <sec> [count]` — Saved Messages se loop sender\n'
        '• `.delay <sec> <m1>, <m2>, ... [count]` — Cycle delay sender\n'
        '• `.del <count>` — Apne last N messages delete\n'
        '• `.delall` — Is chat mein apne sab messages delete\n'
        '\n'
        '👥 **Tagging**\n'
        '• `.tagall [sec]` — Random sweet tag sabko\n'
        '• `.tag [sec] <message>` — Custom message sabko tag\n'
        '• `.tagstop` — Tagging turant band\n'
        '\n'
        '🛡 **Group Management++**\n'
        '• `.zombies` — Deleted accounts scan + remove\n'
        '• `.banall` — Mass ban (non-admin/non-bot)\n'
        '• `.unbanall` — Sab banned users unban\n'
        '\n'
        '🕵️ **Info, OSINT & Tracker**\n'
        '• `.info [reply/user/id]` — Detailed user/chat info\n'
        '• `.sg [reply/user/id]` — Local name/username history\n'
        '• `.id` / `.myid` — Quick Chat/User ID + username\n'
        '• `.track on|off` — Join/Left logs Saved Messages mein\n'
        '• `.help` — Ye command list\n'
        '╚═══════════════════════════════╝'
    )
    await event.edit(help_text)

# ─── START ──────────────────────────────────────────────────────────────────
async def main():
    print('🚀 Userbot starting…')
    await client.start()
    if PYTGCALLS_AVAILABLE and call_py is not None:
        await call_py.start()
        print('🔊 PyTgCalls started for .vplay')
    else:
        print('⚠ py-tgcalls not installed (.play works, .vplay needs py-tgcalls)')
    me = await client.get_me()
    print(f'✅ Logged in as: {me.username or me.id}')
    await client.run_until_disconnected()

if __name__ == '__main__':
    client.loop.run_until_complete(main())
