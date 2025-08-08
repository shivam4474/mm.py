import re
import os
import logging
import sys
import time
import secrets
import string
import io
import json
import asyncio
from datetime import datetime, timedelta
from functools import wraps
from collections import defaultdict
from typing import Dict, Any, Optional, Tuple, List, DefaultDict
import html
import pandas as pd
import pytz
from openpyxl.utils import get_column_letter
from copy import deepcopy

try:
    import motor.motor_asyncio
    from pymongo.operations import ReplaceOne
except ImportError:
    print("MongoDB library not found. Please run: pip install python-telegram-bot motor pymongo pandas openpyxl")
    sys.exit(1)

from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, CallbackQuery, User, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler, filters, ContextTypes, CallbackQueryHandler, BasePersistence, PersistenceInput
)
from telegram.error import BadRequest, Forbidden
from telegram.constants import ParseMode, ChatAction

# --- Configuration ---
TOKEN = "8133758030:AAGJX0wgnmvvj-QS31W3cxtO9DFGKRiSoYg" 
MONGO_URI = "mongodb+srv://shivam16mac44:gb59L2ZrYjE6M0Du@cluster0.jb5x2dz.mongodb.net/?retryWrites=true&w=majority&appName=Cluster0"
MONGO_DB_NAME = "pagal_escrow_bot_db"    
OWNER_ID = 1195631736
DEVELOPER_ID = 7998795678 
ALLOWED_ADMIN_GROUPS = [-1001586681220, -1001219085941, -1002442982261, -1002807741648] 
BLACKLIST_ADMIN_IDS = [230401283] 

# --- Logging Setup ---
logging.basicConfig(format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', level=logging.INFO)
logger = logging.getLogger(__name__)

# --- Persistence Helpers ---
def _convert_sets_to_lists(data: Any) -> Any:
    """Recursively converts sets to lists for BSON compatibility."""
    if isinstance(data, dict): return {k: _convert_sets_to_lists(v) for k, v in data.items()}
    if isinstance(data, list): return [_convert_sets_to_lists(i) for i in data]
    if isinstance(data, set): return list(data)
    if isinstance(data, tuple): return [_convert_sets_to_lists(item) for item in data]
    return data

def _convert_lists_to_sets(key: str, data: Any) -> Any:
    """Converts specific list fields back to sets after loading from DB."""
    if key == 'bot_data' and isinstance(data, dict):
        if 'manual_admins' in data and isinstance(data['manual_admins'], list): data['manual_admins'] = set(data['manual_admins'])
    return data

# --- MongoDB Persistence Class ---
class MongoPersistence(BasePersistence):
    def __init__(self, mongo_uri: str, db_name: str, collection_name: str = "persistence"):
        super().__init__(store_data=PersistenceInput(bot_data=True, chat_data=True, user_data=True, callback_data=False))
        self.mongo_uri, self.db_name, self.collection_name = mongo_uri, db_name, collection_name
        self.client: Optional[motor.motor_asyncio.AsyncIOMotorClient] = None
        self.db: Optional[motor.motor_asyncio.AsyncIOMotorDatabase] = None
        self.collection: Optional[motor.motor_asyncio.AsyncIOMotorCollection] = None
        self._bot_data: Optional[Dict] = None
        self._chat_data: Optional[DefaultDict[int, Dict]] = None
        self._user_data: Optional[DefaultDict[int, Dict]] = None

    async def initialize(self) -> None:
        if self.client: return
        logger.info("Initializing database connection...")
        try:
            self.client = motor.motor_asyncio.AsyncIOMotorClient(self.mongo_uri)
            self.db = self.client[self.db_name]
            self.collection = self.db[self.collection_name]
            await self.client.admin.command('ping')
            logger.info("MongoDB connection successful. Loading data...")
            await self._load_data()
        except Exception as e: logger.critical(f"FATAL: Failed to initialize MongoDB. Error: {e}", exc_info=True); raise

    async def _load_data(self) -> None:
        self._bot_data, self._user_data, self._chat_data = {}, defaultdict(dict), defaultdict(dict)
        if self.collection is None: logger.error("Cannot load data, collection is not initialized."); return
        async for doc in self.collection.find({}):
            key, value = doc['_id'], _convert_lists_to_sets(doc['_id'], doc.get('value', {}))
            if key == 'bot_data': self._bot_data = value
            elif key.startswith('user_data_'):
                try: self._user_data[int(key.split('_', 2)[-1])] = value
                except (ValueError, IndexError): logger.warning(f"Skipping malformed user_data key: {key}")
            elif key.startswith('chat_data_'):
                try: self._chat_data[int(key.split('_', 2)[-1])] = value
                except (ValueError, IndexError): logger.warning(f"Skipping malformed chat_data key: {key}")
        logger.info(f"✅ Loaded data for {len(self._user_data)} users and {len(self._chat_data)} chats from DB.")

    async def get_bot_data(self) -> Dict[Any, Any]: return deepcopy(self._bot_data)
    async def get_chat_data(self) -> DefaultDict[int, Dict[Any, Any]]: return deepcopy(self._chat_data)
    async def get_user_data(self) -> DefaultDict[int, Dict[Any, Any]]: return deepcopy(self._user_data)
    async def update_bot_data(self, data: Dict) -> None: self._bot_data = data
    async def update_chat_data(self, chat_id: int, data: Dict) -> None: self._chat_data[chat_id] = data
    async def update_user_data(self, user_id: int, data: Dict) -> None: self._user_data[user_id] = data

    async def flush(self, context: Optional[ContextTypes.DEFAULT_TYPE] = None) -> None:
        if self.collection is None: return
        operations = []
        if self._bot_data: operations.append(ReplaceOne({"_id": 'bot_data'}, {"_id": 'bot_data', "value": _convert_sets_to_lists(self._bot_data)}, upsert=True))
        if self._user_data:
            for uid, data in self._user_data.items():
                if data: operations.append(ReplaceOne({"_id": f"user_data_{uid}"}, {"_id": f"user_data_{uid}", "value": _convert_sets_to_lists(data)}, upsert=True))
        if self._chat_data:
            for cid, data in self._chat_data.items():
                if data: operations.append(ReplaceOne({"_id": f"chat_data_{cid}"}, {"_id": f"chat_data_{cid}", "value": _convert_sets_to_lists(data)}, upsert=True))
        if not operations: return
        try:
            result = await self.collection.bulk_write(operations, ordered=False)
            logger.info(f"DB Flush: {result.modified_count or 0} updated, {result.upserted_count or 0} inserted.")
        except Exception as e: logger.error(f"❌ Failed to flush data to MongoDB: {e}", exc_info=True)

    async def shutdown(self) -> None:
        logger.info("Shutting down persistence..."); await self.flush();
        if self.client: self.client.close(); logger.info("MongoDB connection closed.")
    async def drop_chat_data(self, chat_id: int) -> None:
        self._chat_data.pop(chat_id, None);
        if self.collection: await self.collection.delete_one({"_id": f"chat_data_{chat_id}"})
    async def drop_user_data(self, user_id: int) -> None:
        self._user_data.pop(user_id, None);
        if self.collection: await self.collection.delete_one({"_id": f"user_data_{user_id}"})
    async def get_callback_data(self) -> Optional[Any]: return None
    async def update_callback_data(self, data: Any) -> None: pass
    async def get_conversations(self, name: str) -> Dict: return {}
    async def update_conversation(self, name: str, key: Tuple[int, ...], new_state: Optional[object]) -> None: pass
    async def refresh_bot_data(self, bot_data: Dict) -> None: self._bot_data = bot_data
    async def refresh_chat_data(self, chat_id: int, chat_data: Dict) -> None: self._chat_data[chat_id] = chat_data
    async def refresh_user_data(self, user_id: int, user_data: Dict) -> None: self._user_data[user_id] = user_data

# --- Constants & Keyboards ---
BTN_MY_HOLDING, BTN_MY_VOLUME, BTN_MY_PENDING, BTN_MY_FEES, BTN_BACK = "📊 My Holding", "📈 My Volume", "⏳ My Pending Deals", "💰 My Fees", "◀️ Back"
BTN_VOLUME_TODAY, BTN_VOLUME_WEEKLY, BTN_VOLUME_MONTHLY, BTN_VOLUME_ALL_TIME = "Today's Volume", "This Week's Volume", "This Month's Volume", "All-Time Volume"
BTN_FEES_TODAY, BTN_FEES_WEEKLY, BTN_FEES_MONTHLY, BTN_FEES_ALL_TIME = "Today's Fees", "This Week's Fees", "This Month's Fees", "All-Time Fees"
BTN_OWNER_LIST_USERS, BTN_OWNER_GLOBAL_STATS, BTN_OWNER_ALL_ADMIN_STATS, BTN_OWNER_EXPORT_EXCEL, BTN_OWNER_BACK_TO_MAIN = "👥 List All Admins", "🌐 Global Stats", "🏆 All Admin Stats", "📄 Export to Excel", "◀️ Back to Main Panel"
BTN_OWNER_EXPORT_MENU, BTN_OWNER_EXPORT_CSV = "💾 Export Menu", "📄 Export to CSV"
BTN_OWNER_INR_DASHBOARD, BTN_OWNER_DATA_EDITOR = "🏦 All Holdings", "⚙️ Data Editor"
BTN_OWNER_BROADCAST, BTN_OWNER_DELETE_DEAL = "🚀 Broadcast Message", "🗑️ Delete a Deal"
BTN_PARTICIPANT_STATS, BTN_PARTICIPANT_HISTORY = "📊 My Stats", "📜 My Deal History"
BTN_BLACKLIST_MENU, BTN_BLACKLIST_ADD, BTN_BLACKLIST_REMOVE, BTN_BLACKLIST_VIEW = "🚫 Blacklist Menu", "/blacklist <id/upi> [reason]", "/unblacklist <id/upi>", "/viewblacklist"
USER_BUTTON_PREFIX, DASH_ADMIN_PREFIX, DASH_DEAL_PREFIX = "👤 ", "👤 ", "🆔 "
BTN_DASH_BACK_TO_ADMINS, BTN_DASH_BACK_TO_DEALS, BTN_DASH_FORCE_RELEASE = "◀️ Back to Admins", "◀️ Back to Deals", "🚨 Force Release"
BTN_BC_SELECT_GROUP, BTN_BC_ADMIN_DMS, BTN_BC_USER_DMS, BTN_BC_ALL_DMS, BTN_BC_CANCEL = "🏢 Select a Group", " Admin DMs", "👤 User DMs", "🌐 All User DMs", "◀️ Cancel Broadcast"
BTN_BC_CONFIRM_YES, BTN_BC_CONFIRM_NO = "✅ Yes, Send It", "❌ No, Cancel"
BTN_OWNER_BACK_TO_LIST = "◀️ Back to User List"

ADMIN_KEYBOARD = ReplyKeyboardMarkup([[BTN_MY_HOLDING, BTN_MY_VOLUME], [BTN_MY_PENDING, BTN_MY_FEES]], resize_keyboard=True)
PARTICIPANT_KEYBOARD = ReplyKeyboardMarkup([[BTN_PARTICIPANT_STATS], [BTN_PARTICIPANT_HISTORY]], resize_keyboard=True)
OWNER_VIEWING_KEYBOARD = ReplyKeyboardMarkup([[BTN_MY_HOLDING, BTN_MY_VOLUME], [BTN_MY_PENDING, BTN_MY_FEES], [BTN_OWNER_BACK_TO_LIST]], resize_keyboard=True)
PRIVILEGED_MAIN_KEYBOARD = ReplyKeyboardMarkup([[BTN_OWNER_LIST_USERS, BTN_OWNER_GLOBAL_STATS], [BTN_OWNER_ALL_ADMIN_STATS, BTN_OWNER_EXPORT_MENU], [BTN_OWNER_INR_DASHBOARD, BTN_BLACKLIST_MENU], [BTN_OWNER_BROADCAST, BTN_OWNER_DELETE_DEAL], [BTN_OWNER_DATA_EDITOR]], resize_keyboard=True)
EXPORT_KEYBOARD = ReplyKeyboardMarkup([[BTN_OWNER_EXPORT_EXCEL, BTN_OWNER_EXPORT_CSV], [BTN_OWNER_BACK_TO_MAIN]], resize_keyboard=True)
BROADCAST_KEYBOARD = ReplyKeyboardMarkup([[BTN_BC_SELECT_GROUP], [BTN_BC_ADMIN_DMS, BTN_BC_USER_DMS], [BTN_BC_ALL_DMS], [BTN_BC_CANCEL]], resize_keyboard=True)
BLACKLIST_KEYBOARD = ReplyKeyboardMarkup([[BTN_BLACKLIST_ADD], [BTN_BLACKLIST_REMOVE], [BTN_BLACKLIST_VIEW], [BTN_OWNER_BACK_TO_MAIN]], resize_keyboard=True)
CONFIRM_BROADCAST_KEYBOARD = ReplyKeyboardMarkup([[BTN_BC_CONFIRM_YES, BTN_BC_CONFIRM_NO]], resize_keyboard=True, one_time_keyboard=True)

PRIVILEGED_USERS = list(set([uid for uid in [OWNER_ID, DEVELOPER_ID] if uid != 0]))
BLACKLIST_MANAGERS = list(set(PRIVILEGED_USERS + BLACKLIST_ADMIN_IDS))

# --- Helper Functions ---
def parse_shorthand_amount(amount_str: str) -> float:
    if not isinstance(amount_str, str): raise ValueError("Input must be a string.")
    clean_str = re.sub(r'[^\d.k]', '', str(amount_str).strip().lower())
    if not clean_str: raise ValueError(f"Invalid number format: {amount_str}")
    if clean_str.endswith('k'):
        numeric_part = clean_str[:-1];
        if not numeric_part: raise ValueError("Invalid format: 'k' without a number.")
        try: return float(numeric_part) * 1000.0
        except ValueError: raise ValueError(f"Invalid number format with 'k': {amount_str}")
    else:
        try: return float(clean_str)
        except ValueError: raise ValueError(f"Invalid number format: {amount_str}")

async def safe_reply_text(update: Update, context: ContextTypes.DEFAULT_TYPE, text: str, **kwargs):
    if not update.message: return
    try: await update.message.reply_text(text, **kwargs)
    except BadRequest as e:
        if "Message to be replied not found" in str(e): await context.bot.send_message(chat_id=update.effective_chat.id, text=text, **kwargs)
        else: logger.error(f"A BadRequest error occurred during reply: {e}", exc_info=True)

def get_transactions(context: ContextTypes.DEFAULT_TYPE) -> dict: return context.bot_data.setdefault("transactions", {})
def get_users(context: ContextTypes.DEFAULT_TYPE) -> dict: return context.bot_data.setdefault("users", {})
def get_blacklist(context: ContextTypes.DEFAULT_TYPE) -> dict: return context.bot_data.setdefault("blacklist", {})
def get_manual_admins(context: ContextTypes.DEFAULT_TYPE) -> set: return context.bot_data.setdefault("manual_admins", set())
def get_processed_message_ids(context: ContextTypes.DEFAULT_TYPE) -> list: return context.bot_data.setdefault("processed_message_ids", [])
def get_removable_stickers(context: ContextTypes.DEFAULT_TYPE) -> Dict[str, str]: return context.bot_data.setdefault("removable_stickers", {})
def escape_markdown_v1(text: str) -> str: return re.sub(f'([{re.escape(r"_*`[")}])', r'\\\1', str(text)) if isinstance(text, str) else ""

async def get_all_group_admin_ids(context: ContextTypes.DEFAULT_TYPE) -> set:
    """
    Fetches all admin IDs from all allowed groups concurrently and caches the result.
    """
    cache_key = "all_group_admins_cache"
    cached_data = context.bot_data.get(cache_key)
    # Return cached data if it's less than 60 seconds old
    if cached_data and time.time() - cached_data[1] < 60:
        return set(cached_data[0])

    all_admin_ids = set()
    if not ALLOWED_ADMIN_GROUPS:
        return all_admin_ids

    # Create tasks to fetch administrators for all groups concurrently
    tasks = [context.bot.get_chat_administrators(group_id) for group_id in ALLOWED_ADMIN_GROUPS]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for result in results:
        if isinstance(result, Exception):
            logger.warning(f"Could not fetch admin list during pre-fetch: {result}")
            continue
        for admin in result:
            all_admin_ids.add(admin.user.id)
    
    # Store the new list and timestamp in the cache
    context.bot_data[cache_key] = (list(all_admin_ids), time.time())
    return all_admin_ids

async def is_group_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    user_id, chat_id = update.effective_user.id, update.effective_chat.id
    if user_id in PRIVILEGED_USERS: return True
    cache_key, cached_data = f"admin_cache_{chat_id}", context.bot_data.get(f"admin_cache_{chat_id}")
    if cached_data and time.time() - cached_data[1] < 60: return user_id in cached_data[0]
    try:
        admins = await context.bot.get_chat_administrators(chat_id)
        admin_ids = {admin.user.id for admin in admins}; context.bot_data[cache_key] = (list(admin_ids), time.time())
        return user_id in admin_ids
    except Exception as e: logger.error(f"Could not get admin list for chat {chat_id}: {e}"); return False

async def is_main_group_admin(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> bool:
    if not ALLOWED_ADMIN_GROUPS: return False
    for group_id in ALLOWED_ADMIN_GROUPS:
        try:
            if user_id in {admin.user.id for admin in await context.bot.get_chat_administrators(group_id)}: return True
        except Exception as e: logger.warning(f"Could not check admin status for group {group_id}: {e}")
    return False

async def is_authorized_admin(user_id: int, context: ContextTypes.DEFAULT_TYPE, all_group_admin_ids: Optional[set] = None) -> bool:
    if user_id in PRIVILEGED_USERS: return True
    if user_id in get_manual_admins(context): return True

    # If the pre-fetched set is provided, use it for a fast, local check.
    if all_group_admin_ids is not None:
        return user_id in all_group_admin_ids

    # Otherwise (for single checks), fall back to the slower API call method.
    return await is_main_group_admin(user_id, context)

def admin_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        if not await is_group_admin(update, context): await safe_reply_text(update, context, "This command can only be used by group admins."); return
        return await func(update, context, *args, **kwargs)
    return wrapper

def privileged_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        if update.effective_user.id not in PRIVILEGED_USERS: await safe_reply_text(update, context, "⛔️ Access Denied."); return
        return await func(update, context, *args, **kwargs)
    return wrapper

def blacklist_manager_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        if update.effective_user.id not in BLACKLIST_MANAGERS: await safe_reply_text(update, context, "⛔️ You do not have permission to manage the blacklist."); return
        return await func(update, context, *args, **kwargs)
    return wrapper

def register_user(source: Update | CallbackQuery | User, context: ContextTypes.DEFAULT_TYPE):
    user = source if isinstance(source, User) else getattr(source, 'from_user', None) or getattr(source, 'effective_user', None)
    if user and str(user.id) not in get_users(context):
        get_users(context)[str(user.id)] = {'first_name': user.first_name, 'username': user.username}
        logger.info(f"Registered new user: {user.first_name} (ID: {user.id})")

def generate_trade_id(): return '#TID' + ''.join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(5))

def get_time_range(period: str) -> tuple[datetime, datetime]:
    now_utc = datetime.now(pytz.utc)
    if period == "today": return now_utc.replace(hour=0, minute=0, second=0, microsecond=0), now_utc
    if period == "weekly": return (now_utc - timedelta(days=now_utc.weekday())).replace(hour=0, minute=0, second=0, microsecond=0), now_utc
    if period == "monthly": return now_utc.replace(day=1, hour=0, minute=0, second=0, microsecond=0), now_utc
    return datetime.min.replace(tzinfo=pytz.utc), now_utc

def _get_holding_text(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> str:
    txs = get_transactions(context).values()
    holding = sum(t['received_amount'] - t['fee'] - t['amount_released'] for t in txs if t.get('user_id') == user_id and t.get('status') == 'holding')
    return f"📊 Total Holding\n\nThis user is currently holding ₹{holding:,.2f} in active escrow deals."

def _get_pending_text(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> str:
    pending = [t for t in get_transactions(context).values() if t.get('user_id') == user_id and t.get('status') == 'holding']
    if not pending: return "✅ This user has no pending deals."
    text = f"⏳ Pending Deals ({len(pending)})\n"
    for deal in sorted(pending, key=lambda d: d['received_date']): text += f"\n- ID: {deal['trade_id']}\n  Holding: ₹{(deal['received_amount'] - deal['fee']) - deal['amount_released']:,.2f}"
    return text

def get_stats_text(user_id: int, context: ContextTypes.DEFAULT_TYPE, stat_type: str, period: str) -> str:
    start_date, end_date = get_time_range(period)
    txs = [t for t in get_transactions(context).values() if t.get('user_id') == user_id]
    total = sum(t.get('deal_amount' if stat_type == 'received_amount' else stat_type, 0) for t in txs if 'received_date' in t and start_date <= datetime.fromisoformat(t['received_date']) <= end_date)
    title_period, title_stat = period.replace("_", " ").title(), "Volume" if stat_type == "received_amount" else "Fees"
    icon = "📈" if stat_type == "received_amount" else "💰"
    return f"{icon} Total {title_stat} ({title_period})\n\nThis user's total {title_stat.lower()} is ₹{total:,.2f}."

def _get_global_stats_text(context: ContextTypes.DEFAULT_TYPE) -> str:
    HISTORICAL_VOLUME, HISTORICAL_DEAL_COUNT = 7039908.0, 3681
    all_deals = list(get_transactions(context).values())
    bot_total_volume = sum(t.get('deal_amount', 0) for t in all_deals)
    start_today_utc, _ = get_time_range("today")
    todays_volume = sum(t.get('deal_amount', 0) for t in all_deals if 'received_date' in t and datetime.fromisoformat(t['received_date']) >= start_today_utc)
    return (f"📊 (INR) Escrow Stats of P.A.G.A.L Escrow\n\n💰 Total Escrowed Amount: ₹{HISTORICAL_VOLUME + bot_total_volume:,.2f}\n"
            f"📅 Today's Escrowed Amount: ₹{todays_volume:,.2f}\n\n🔢 Total Escrows Done Till Now: {HISTORICAL_DEAL_COUNT + len(all_deals)}\n\n"
            f"📊 Always use @Escrow_Pagal for safer transactions!\n📊 Data Recorded from 09 April 2025")

def _get_participant_stats_text(target_user: User, context: ContextTypes.DEFAULT_TYPE) -> str:
    if not (username := target_user.username): return f"📊 Participant Stats for {target_user.first_name}\n\nThis user needs a public @username to view full stats."
    all_txs, username_lower = list(get_transactions(context).values()), username.lower()
    participant_volumes = defaultdict(float)
    for t in all_txs:
        participants_in_deal = set()
        if buyer := t.get('buyer_username'): participants_in_deal.add(buyer.lower())
        if seller := t.get('seller_username'): participants_in_deal.add(seller.lower())
        for participant in participants_in_deal: participant_volumes[participant] += t.get('deal_amount', 0)
    user_deals = [t for t in all_txs if username_lower in ((t.get('buyer_username') or '').lower(), (t.get('seller_username') or '').lower())]
    if not user_deals: return f"@{username} have not done any deal in INR !"
    p_volume = participant_volumes.get(username_lower, 0.0); sorted_participants = sorted(participant_volumes.items(), key=lambda item: item[1], reverse=True); user_rank = "Unranked"
    for i, (p_user, _) in enumerate(sorted_participants):
        if p_user == username_lower: user_rank = f"#{i + 1}"; break
    highest_deal = max(t.get('deal_amount', 0) for t in user_deals) if user_deals else 0.0
    return (f"📊 Participant Stats for @{username} (INR)\n\n👑 Ranking: {user_rank}\n📈 Total Volume: ₹ {p_volume:,.2f}\n"
            f"🔢 Total Deals: {len(user_deals)}\n🕜 Ongoing Deals: {sum(1 for t in user_deals if t.get('status') == 'holding')}\n"
            f"⚡️ Highest Deal - ₹ {highest_deal:,.2f}\n\n📊 Always use @Escrow_Pagal for safer transactions!")

def clear_user_states(context: ContextTypes.DEFAULT_TYPE):
    keys_to_clear = [
        'dashboard_level', 'dashboard_admin_id', 'dashboard_trade_id', 'state', 
        'editing_trade_id', 'editing_field', 'broadcast_target', 
        'broadcast_target_list', 'delete_trade_id', 'broadcast_from_chat_id',
        'broadcast_message_id'
    ]
    for key in keys_to_clear:
        context.user_data.pop(key, None)

async def send_group_selection_keyboard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Fetches group names and presents them in a keyboard for broadcast selection."""
    buttons = []
    for group_id in ALLOWED_ADMIN_GROUPS:
        try:
            chat = await context.bot.get_chat(group_id)
            buttons.append([KeyboardButton(f"{chat.title} ({group_id})")])
        except Exception as e:
            logger.warning(f"Could not fetch info for group {group_id} for broadcast list: {e}")
            buttons.append([KeyboardButton(f"Error fetching group {group_id}")])

    if not buttons:
        await update.message.reply_text("Could not find any configured groups to broadcast to.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
        clear_user_states(context)
        return

    buttons.append([KeyboardButton(BTN_BC_CANCEL)])
    keyboard = ReplyKeyboardMarkup(buttons, resize_keyboard=True, one_time_keyboard=True)
    await update.message.reply_text("Please select the group you wish to broadcast a message to:", reply_markup=keyboard)

def _generate_excel_sync(transactions: dict, users: dict, timezone: pytz.BaseTzInfo) -> io.BytesIO:
    """Synchronous helper to generate the Excel file without blocking the event loop."""
    export_data, s_no, total_volume, total_fees, completed_deals, pending_deals = [], 1, 0, 0, 0, 0
    for tx in sorted(transactions.values(), key=lambda x: x['received_date']):
        deal_amount, received_amount, fee = tx.get('deal_amount', 0), tx.get('received_amount', 0), tx.get('fee', 0)
        if tx.get('status') == 'completed': total_volume += deal_amount; total_fees += fee; completed_deals += 1
        else: pending_deals += 1
        created_utc = datetime.fromisoformat(tx['received_date']) if tx.get('received_date') else None
        completed_utc = datetime.fromisoformat(tx['completed_date']) if tx.get('completed_date') else None
        row = {'S.No.': s_no, 'Date (IST)': created_utc.astimezone(timezone).strftime('%d-%m-%Y') if created_utc else 'N/A', 'Time (IST)': created_utc.astimezone(timezone).strftime('%I:%M:%S %p') if created_utc else 'N/A', 'Admin Name': users.get(str(tx.get('user_id')), {}).get('first_name', f"ID: {tx.get('user_id')}"), 'Deal Amount (₹)': deal_amount, 'Received Amount (₹)': received_amount, 'Fee (₹)': fee, 'Amount Released (₹)': tx.get('amount_released', 0), 'Amount Remaining (₹)': (received_amount - fee) - tx.get('amount_released', 0), 'Status': tx.get('status', 'N/A').capitalize(), 'Buyer': f"@{tx.get('buyer_username')}" if tx.get('buyer_username') else 'N/A', 'Seller': f"@{tx.get('seller_username')}" if tx.get('seller_username') else 'N/A', 'Trade ID': tx.get('trade_id'), 'Completed Date (IST)': completed_utc.astimezone(timezone).strftime('%d-%m-%Y') if completed_utc else 'N/A', 'Completed Time (IST)': completed_utc.astimezone(timezone).strftime('%I:%M:%S %p') if completed_utc else 'N/A',}
        export_data.append(row); s_no += 1
    df, summary_df = pd.DataFrame(export_data), pd.DataFrame({'Metric': ['Total Volume (Completed)', 'Total Fees Collected', 'Completed Deals', 'Pending Deals'], 'Value': [f"₹{total_volume:,.2f}", f"₹{total_fees:,.2f}", completed_deals, pending_deals]})
    output = io.BytesIO()
    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        summary_df.to_excel(writer, sheet_name='Summary', index=False); df.to_excel(writer, sheet_name='All Transactions', index=False)
        for ws in writer.sheets.values():
            for i, col in enumerate(ws.columns):
                max_len = max(len(str(cell.value)) for cell in col if cell.value) if col else 0
                ws.column_dimensions[get_column_letter(i + 1)].width = max_len + 2
    output.seek(0)
    return output

def _generate_csv_sync(transactions: dict, users: dict) -> io.BytesIO:
    """Synchronous helper to generate the CSV file without blocking the event loop."""
    df = pd.DataFrame(list(transactions.values()))
    df['admin_name'] = df['user_id'].apply(lambda x: users.get(str(x), {}).get('first_name', f'ID: {x}'))
    output = io.StringIO()
    df.to_csv(output, index=False)
    output.seek(0)
    file_bytes = io.BytesIO(output.read().encode('utf-8'))
    file_bytes.seek(0)
    return file_bytes

# --- Bot Command Handlers ---
@privileged_only
async def panel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    clear_user_states(context); context.user_data.pop('viewing_user_id', None);
    await update.message.reply_text("Welcome, Owner!", reply_markup=PRIVILEGED_MAIN_KEYBOARD)

@privileged_only
async def owner_list_users(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_chat_action(ChatAction.TYPING)
    
    # Pre-fetch all group admin IDs ONCE. This is now very fast.
    all_group_admin_ids = await get_all_group_admin_ids(context)
    manual_admins = get_manual_admins(context)
    all_users = get_users(context)

    # The check is now against local sets, not repeated API calls.
    other_admins = {
        uid: udata for uid, udata in all_users.items() 
        if int(uid) not in PRIVILEGED_USERS and (int(uid) in manual_admins or int(uid) in all_group_admin_ids)
    }

    if not other_admins:
        await update.message.reply_text("No other admins have interacted with the bot yet.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
        return
        
    buttons = [[KeyboardButton(f"{USER_BUTTON_PREFIX}{udata.get('first_name', uid)} ({uid})")] for uid, udata in other_admins.items()]
    buttons.append([KeyboardButton(BTN_OWNER_BACK_TO_MAIN)])
    await update.message.reply_text("Select an admin to view their dashboard:", reply_markup=ReplyKeyboardMarkup(buttons, resize_keyboard=True))

@privileged_only
async def export_menu_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("💾 Export Menu\n\nSelect the format for the data export.", reply_markup=EXPORT_KEYBOARD)

@privileged_only
async def owner_export_data_excel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.bot_data.get("transactions"):
        await safe_reply_text(update, context, "There are no transactions to export.")
        return
    
    await update.message.reply_chat_action(ChatAction.UPLOAD_DOCUMENT)
    await safe_reply_text(update, context, "Generating professional Excel report... this may take a moment.")
    
    try:
        # Run the blocking pandas code in a separate thread
        excel_bio = await asyncio.to_thread(
            _generate_excel_sync,
            get_transactions(context),
            get_users(context),
            pytz.timezone('Asia/Kolkata')
        )
        await update.message.reply_document(
            document=excel_bio,
            filename=f"escrow-report-{datetime.now().strftime('%Y-%m-%d')}.xlsx",
            caption="Here is your professional data report."
        )
    except Exception as e:
        logger.error(f"Failed to export Excel data: {e}", exc_info=True)
        await safe_reply_text(update, context, f"An error occurred during Excel export: {e}")

@privileged_only
async def owner_export_data_csv(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.bot_data.get("transactions"):
        await safe_reply_text(update, context, "There are no transactions to export.")
        return
        
    await update.message.reply_chat_action(ChatAction.UPLOAD_DOCUMENT)
    await safe_reply_text(update, context, "Generating CSV report...")
    
    try:
        # Run the blocking pandas code in a separate thread
        csv_bio = await asyncio.to_thread(
            _generate_csv_sync,
            get_transactions(context),
            get_users(context)
        )
        await update.message.reply_document(
            document=csv_bio,
            filename=f"escrow-report-{datetime.now().strftime('%Y-%m-%d')}.csv",
            caption="Here is your CSV data report."
        )
    except Exception as e:
        logger.error(f"Failed to export CSV data: {e}", exc_info=True)
        await safe_reply_text(update, context, f"An error occurred during CSV export: {e}")

@privileged_only
async def broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['state'] = 'awaiting_broadcast_target'
    await update.message.reply_text("🚀 Broadcast Menu\n\nWho should receive this message?", reply_markup=BROADCAST_KEYBOARD)

@privileged_only
async def delete_deal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['state'] = 'awaiting_trade_id_for_delete'
    await update.message.reply_text("🗑️ Please send the `Trade ID` of the deal you want to permanently delete.\n\n⚠️ *This action is irreversible.*", parse_mode=ParseMode.MARKDOWN)

async def _run_broadcast(
    context: ContextTypes.DEFAULT_TYPE, 
    owner_id: int, 
    target_list: List[int], 
    from_chat_id: int, 
    message_id: int
):
    """Copies a specific message to a list of targets."""
    success, blocked, fail, total = 0, 0, 0, len(target_list)
    await context.bot.send_message(owner_id, f"🚀 Starting broadcast to {total} targets...")
    for target_id in target_list:
        try:
            await context.bot.copy_message(
                chat_id=target_id,
                from_chat_id=from_chat_id,
                message_id=message_id
            )
            success += 1
        except Forbidden:
            blocked += 1
        except BadRequest as e:
            fail += 1
            logger.warning(f"Broadcast failed for target {target_id} due to BadRequest: {e}")
        except Exception as e:
            fail += 1
            logger.error(f"Broadcast failed for target {target_id}: {e}")
        await asyncio.sleep(0.1)
    report = f"✅ Broadcast Complete!\n\n📤 Sent: {success}\n🚫 Blocked/Left: {blocked}\n❌ Failed: {fail}\nTotal: {total}"
    await context.bot.send_message(owner_id, report)

async def owner_all_admin_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_chat_action(ChatAction.TYPING)
    transactions, users = get_transactions(context).values(), get_users(context)
    admin_stats = defaultdict(lambda: {'volume': 0, 'fees': 0, 'count': 0})
    for t in transactions:
        if t.get('status') == 'completed':
            admin_id = str(t['user_id'])
            admin_stats[admin_id]['volume'] += t.get('deal_amount', 0); admin_stats[admin_id]['fees'] += t['fee']; admin_stats[admin_id]['count'] += 1
    if not admin_stats: await safe_reply_text(update, context, "No completed deals found to generate admin stats."); return
    sorted_admins = sorted(admin_stats.items(), key=lambda item: item[1]['volume'], reverse=True)
    text = "🏆 All-Time Admin Leaderboard (Completed Deals)\n"
    for admin_id, stats in sorted_admins: name = users.get(admin_id, {}).get('first_name', f"ID {admin_id}"); text += f"\n- {name}:\n  📈 Vol: ₹{stats['volume']:,.2f} | 💰 Fees: ₹{stats['fees']:,.2f} | 🔢 Deals: {stats['count']}"
    await update.message.reply_text(text)

async def show_participant_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(_get_participant_stats_text(update.effective_user, context))

async def show_participant_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (username := update.effective_user.username): await safe_reply_text(update, context, "Please set a Telegram username to view your deal history."); return
    username_lower = username.lower()
    deals = [t for t in get_transactions(context).values() if username_lower in ((t.get('buyer_username') or '').lower(), (t.get('seller_username') or '').lower())]
    if not deals: await safe_reply_text(update, context, "You have not participated in any deals yet."); return
    text = "📜 Your Deal History\n"
    for deal in sorted(deals, key=lambda d: d.get('completed_date', d['received_date']), reverse=True)[:20]:
        role = "Buyer" if (deal.get('buyer_username') or '').lower() == username_lower else "Seller"
        other_party = deal.get('seller_username' if role == "Buyer" else 'buyer_username')
        date = datetime.fromisoformat(deal.get('completed_date', deal['received_date'])).strftime('%d %b %Y')
        status_icon = "✅" if deal['status'] == 'completed' else "⏳"
        text += f"\n{status_icon} {deal['trade_id']} ({date})\n  - Role: {role}, Other: @{other_party}, Amt: ₹{deal.get('deal_amount', 0):,.2f}"
    await update.message.reply_text(text)

@blacklist_manager_only
async def blacklist_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args: await safe_reply_text(update, context, "Usage: /blacklist <id/upi> [reason]"); return
    item = context.args[0]; reason = " ".join(context.args[1:]) or "No reason provided."
    blacklist = get_blacklist(context)
    if item in blacklist: await safe_reply_text(update, context, f"Identifier `{item}` is already blacklisted."); return
    blacklist[item] = {"reason": reason, "added_by": update.effective_user.id, "date_added": datetime.now(pytz.utc).isoformat()}
    await safe_reply_text(update, context, f"✅ Identifier `{item}` has been blacklisted.", parse_mode=ParseMode.MARKDOWN)

@blacklist_manager_only
async def unblacklist_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args: await safe_reply_text(update, context, "Usage: /unblacklist <id/upi>"); return
    item = context.args[0]
    if item in get_blacklist(context):
        del get_blacklist(context)[item]
        await safe_reply_text(update, context, f"✅ Identifier `{item}` has been unblacklisted.", parse_mode=ParseMode.MARKDOWN)
    else: await safe_reply_text(update, context, f"Identifier `{item}` was not found in the blacklist.", parse_mode=ParseMode.MARKDOWN)

@blacklist_manager_only
async def view_blacklist_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    blacklist, users = get_blacklist(context), get_users(context)
    if not blacklist: await safe_reply_text(update, context, "The blacklist is empty."); return
    text = "🚫 **Blacklist**\n\n"
    for item, data in blacklist.items():
        admin_name = users.get(str(data.get('added_by')), {}).get('first_name', f"ID {data.get('added_by')}")
        text += f"- `{item}`\n  Reason: {escape_markdown_v1(data.get('reason'))}\n  Added by: {escape_markdown_v1(admin_name)}\n"
    await safe_reply_text(update, context, text, parse_mode=ParseMode.MARKDOWN)

async def scan_for_blacklisted_addresses(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (update.message and update.message.text and (blacklist := get_blacklist(context))): return
    for item, data in blacklist.items():
        if item in update.message.text:
            user, chat = update.effective_user, update.effective_chat
            alert_text = (f"🚨 BLACKLIST ALERT 🚨\n\n"
                          f"👤 User: {user.mention_html()}\n"
                          f"🏢 Group: {html.escape(chat.title or 'Unknown')}\n"
                          f"📝 Identifier: `{item}`\n"
                          f"🚫 Reason: {html.escape(data.get('reason'))}")
            keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("Go to message", url=update.message.link)]]) if update.message.link else None
            for manager_id in BLACKLIST_MANAGERS:
                try: await context.bot.send_message(manager_id, alert_text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
                except Exception as e: logger.error(f"Failed to send blacklist alert to manager {manager_id}: {e}")
            return

async def sticker_removal_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not (update.message and update.message.sticker and (removable_stickers := get_removable_stickers(context))): return
    if update.message.sticker.file_unique_id in removable_stickers:
        try: await update.message.delete()
        except Exception as e: logger.warning(f"Failed to delete sticker in chat {update.effective_chat.id}: {e}")

async def dm_message_router(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or update.effective_chat.type != 'private': return
    user_state, user, text = context.user_data.get('state'), update.effective_user, update.message.text

    if user_state in ['awaiting_sticker_for_removal', 'awaiting_sticker_for_unremoval']:
        try:
            if update.message.sticker:
                sticker, removable_stickers, is_removal = update.message.sticker, get_removable_stickers(context), (user_state == 'awaiting_sticker_for_removal')
                if is_removal:
                    if sticker.file_unique_id not in removable_stickers:
                        removable_stickers[sticker.file_unique_id] = sticker.file_id; await update.message.reply_text("✅ Sticker added to removal list.")
                    else: await update.message.reply_text("This sticker is already on the removal list.")
                else:
                    if sticker.file_unique_id in removable_stickers:
                        del removable_stickers[sticker.file_unique_id]; await update.message.reply_text("✅ Sticker removed from the removal list.")
                    else: await update.message.reply_text("This sticker was not on the removal list.")
            else: await update.message.reply_text("⚠️ Operation cancelled. You did not send a sticker.")
        finally: clear_user_states(context)
        return

    if user.id in PRIVILEGED_USERS:
        
        # --- Start of new, corrected logic for handling privileged user button clicks ---
        # This block handles navigation for the interactive dashboards like "All Holdings".
        dashboard_level = context.user_data.get('dashboard_level')
        
        if dashboard_level == 'admin_list' and text.startswith(DASH_ADMIN_PREFIX):
            try:
                # Use a flexible regex to extract the ID, ignoring trailing text
                admin_id = int(re.search(r'\((\d+)\)', text).group(1))
                await show_deals_for_admin(update, context, admin_id)
            except (AttributeError, ValueError):
                await update.message.reply_text("Invalid admin selection. Please use the buttons.")
            return

        if dashboard_level == 'deal_list':
            if text.startswith(DASH_DEAL_PREFIX):
                trade_id = text.removeprefix(DASH_DEAL_PREFIX).strip()
                await show_deal_details(update, context, trade_id)
            elif text == BTN_DASH_BACK_TO_ADMINS:
                await inr_dashboard_command(update, context)
            else:
                await update.message.reply_text("Please select a deal or go back.")
            return

        if dashboard_level == 'deal_details':
            if text == BTN_DASH_FORCE_RELEASE:
                trade_id = context.user_data.get('dashboard_trade_id')
                if trade_id: await force_release_deal(update, context, trade_id)
                else: await update.message.reply_text("Error: Trade ID not found in session.")
            elif text == BTN_DASH_BACK_TO_DEALS:
                admin_id = context.user_data.get('dashboard_admin_id')
                if admin_id: await show_deals_for_admin(update, context, admin_id)
                else: await inr_dashboard_command(update, context) # Fallback
            else:
                await update.message.reply_text("Please use the buttons provided.")
            return
        # --- End of new dashboard logic ---

        if user_state == 'awaiting_broadcast_target':
            target_map = {BTN_BC_SELECT_GROUP: 'select_group', BTN_BC_ADMIN_DMS: 'admins', BTN_BC_USER_DMS: 'users', BTN_BC_ALL_DMS: 'all_dms', BTN_BC_CANCEL: 'cancel'}
            if text in target_map:
                target = target_map[text]
                if target == 'cancel':
                    clear_user_states(context)
                    await update.message.reply_text("Broadcast cancelled.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
                    return
                if target == 'select_group':
                    context.user_data['state'] = 'awaiting_broadcast_group_selection'
                    await send_group_selection_keyboard(update, context)
                    return
                
                context.user_data.update({'broadcast_target': target, 'state': 'awaiting_broadcast_message'})
                await update.message.reply_text(f"✅ Target set to: *{text}*.\n\nNow, send me the message to broadcast (text, sticker, photo, etc.).", parse_mode=ParseMode.MARKDOWN)
            else:
                await update.message.reply_text("Invalid selection. Please use the buttons provided.")
            return

        elif user_state == 'awaiting_broadcast_group_selection':
            if text == BTN_BC_CANCEL:
                clear_user_states(context)
                await update.message.reply_text("Broadcast cancelled.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
                return
            
            match = re.search(r'\((\-?\d+)\)$', text)
            if match:
                group_id = int(match.group(1))
                group_name = text.split('(')[0].strip()
                context.user_data['broadcast_target_list'] = [group_id]
                context.user_data['state'] = 'awaiting_broadcast_message'
                await update.message.reply_text(f"✅ Target group selected: *{html.escape(group_name)}*.\n\nNow, send me the message to broadcast (text, sticker, photo, etc.).", parse_mode=ParseMode.MARKDOWN)
            else:
                await update.message.reply_text("Invalid selection. Please click one of the group buttons or cancel.")
            return

        
        elif user_state == 'awaiting_broadcast_message':
            context.user_data['broadcast_from_chat_id'] = update.effective_chat.id
            context.user_data['broadcast_message_id'] = update.message.message_id
            
            await context.bot.copy_message(
                chat_id=update.effective_chat.id,
                from_chat_id=update.effective_chat.id,
                message_id=update.message.message_id
            )
            await update.message.reply_text(
                "This is a preview of your broadcast. Are you sure you want to send it?",
                reply_markup=CONFIRM_BROADCAST_KEYBOARD
            )
            context.user_data['state'] = 'awaiting_broadcast_confirmation'
            return

        
        elif user_state == 'awaiting_broadcast_confirmation':
            if text == BTN_BC_CONFIRM_YES:
                target_list = []
                if 'broadcast_target_list' in context.user_data:
                    target_list = context.user_data['broadcast_target_list']
                else:
                    target_type = context.user_data.get('broadcast_target')
                    if target_type == 'admins': target_list = [int(uid) for uid, u in get_users(context).items() if await is_authorized_admin(int(uid), context)]
                    elif target_type == 'users': target_list = [int(uid) for uid, u in get_users(context).items() if not await is_authorized_admin(int(uid), context)]
                    elif target_type == 'all_dms': target_list = [int(uid) for uid in get_users(context).keys()]
                
                from_chat_id = context.user_data.get('broadcast_from_chat_id')
                message_id = context.user_data.get('broadcast_message_id')

                if not target_list or not from_chat_id or not message_id:
                    await update.message.reply_text("Error: Broadcast data is missing. Please start over.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
                    clear_user_states(context)
                    return

                await update.message.reply_text("Confirmation received. Starting broadcast...", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
                asyncio.create_task(_run_broadcast(context, user.id, target_list, from_chat_id, message_id))

            else:
                await update.message.reply_text("Broadcast cancelled.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)

            clear_user_states(context)
            return

        
        if user_state == 'awaiting_trade_id_for_delete':
            if (trade_id := text.strip()) not in get_transactions(context): await update.message.reply_text("❌ Trade ID not found. Try again or /cancel."); return
            context.user_data.update({'delete_trade_id': trade_id, 'state': 'awaiting_delete_confirmation'}); deal = get_transactions(context)[trade_id]
            await update.message.reply_text(f"⚠️ **FINAL CONFIRMATION** ⚠️\n\nYou are about to permanently delete deal `{trade_id}`.\nBuyer: `@{deal.get('buyer_username', 'N/A')}` | Seller: `@{deal.get('seller_username', 'N/A')}`\n\nTo confirm, reply with:\n`YES DELETE`", parse_mode=ParseMode.MARKDOWN); return

        if user_state == 'awaiting_delete_confirmation':
            if (trade_id := context.user_data.get('delete_trade_id')) and text == "YES DELETE":
                if trade_id in (transactions := get_transactions(context)):
                    deleted_deal = transactions.pop(trade_id)
                    await update.message.reply_text(f"✅ Deal `{trade_id}` has been permanently deleted.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
                    log_msg = f"🗑️ Deal Deleted by {user.mention_html()} (<code>{user.id}</code>)\n\n<b>Trade ID:</b> <code>{trade_id}</code>\n<pre>{html.escape(json.dumps(deleted_deal, indent=2))}</pre>"
                    for uid in PRIVILEGED_USERS:
                        try: await context.bot.send_message(chat_id=uid, text=log_msg, parse_mode=ParseMode.HTML)
                        except Exception as e: logger.error(f"Failed to send delete log to {uid}: {e}")
                else: await update.message.reply_text("Deal was already deleted.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
            else: await update.message.reply_text("❌ Deletion cancelled. Incorrect confirmation.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
            clear_user_states(context); return

        if user_state == 'awaiting_trade_id_for_edit':
            if (trade_id := text.strip()) not in get_transactions(context): await update.message.reply_text("❌ Trade ID not found. Try again or /cancel."); return
            context.user_data.update({'editing_trade_id': trade_id, 'state': 'editing_deal'})
            await update.message.reply_text(_get_deal_details_for_edit(get_transactions(context)[trade_id]), reply_markup=_get_deal_edit_keyboard(trade_id), parse_mode=ParseMode.HTML); return

        if user_state == 'awaiting_new_value_for_edit': await process_deal_edit_value(update, context); return

    
    if not text: return
    register_user(update, context)
    is_privileged_viewing = user.id in PRIVILEGED_USERS and 'viewing_user_id' in context.user_data
    
    if user.id in PRIVILEGED_USERS and not is_privileged_viewing:
        if text == BTN_OWNER_LIST_USERS: await owner_list_users(update, context)
        elif text == BTN_OWNER_GLOBAL_STATS: await update.message.reply_text(_get_global_stats_text(context))
        elif text == BTN_OWNER_ALL_ADMIN_STATS: await owner_all_admin_stats(update, context)
        elif text == BTN_OWNER_EXPORT_MENU: await export_menu_command(update, context)
        elif text == BTN_OWNER_EXPORT_EXCEL: await owner_export_data_excel(update, context)
        elif text == BTN_OWNER_EXPORT_CSV: await owner_export_data_csv(update, context)
        elif text == BTN_OWNER_BROADCAST: await broadcast_command(update, context)
        elif text == BTN_OWNER_DELETE_DEAL: await delete_deal_command(update, context)
        elif text == BTN_OWNER_INR_DASHBOARD: await inr_dashboard_command(update, context)
        elif text == BTN_OWNER_BACK_TO_MAIN: await panel_command(update, context)
        elif text == BTN_BLACKLIST_MENU: await update.message.reply_text("🚫 Blacklist Management", reply_markup=BLACKLIST_KEYBOARD)
        elif text == BTN_OWNER_DATA_EDITOR: await data_editor_command(update, context)
        elif text.startswith(USER_BUTTON_PREFIX): # This now only handles the "List All Admins" click
            try:
                # Use a flexible regex that finds the ID even if it's not at the end
                target_user_id = int(re.search(r'\((\d+)\)', text).group(1))
                context.user_data['viewing_user_id'] = target_user_id
                target_name = get_users(context).get(str(target_user_id), {}).get('first_name', target_user_id)
                await update.message.reply_text(f"👁️ Now viewing dashboard for *{target_name}*.", reply_markup=OWNER_VIEWING_KEYBOARD, parse_mode=ParseMode.MARKDOWN)
            except (AttributeError, ValueError): await update.message.reply_text("Invalid user button format.")
        return

    target_user_id = context.user_data.get('viewing_user_id', user.id)
    if not await is_authorized_admin(target_user_id, context) and not is_privileged_viewing:
        if text == BTN_PARTICIPANT_STATS: await show_participant_stats(update, context)
        elif text == BTN_PARTICIPANT_HISTORY: await show_participant_history(update, context)
        else: await start_command(update, context)
    else:
        reply_text, reply_markup = None, None
        active_back_button = BTN_OWNER_BACK_TO_LIST if is_privileged_viewing else BTN_BACK
        if text == BTN_MY_HOLDING: reply_text = _get_holding_text(target_user_id, context)
        elif text == BTN_MY_PENDING: reply_text = _get_pending_text(target_user_id, context)
        elif text == BTN_MY_VOLUME: reply_markup = ReplyKeyboardMarkup([[BTN_VOLUME_TODAY, BTN_VOLUME_WEEKLY], [BTN_VOLUME_MONTHLY, BTN_VOLUME_ALL_TIME], [KeyboardButton(active_back_button)]], resize_keyboard=True)
        elif text == BTN_MY_FEES: reply_markup = ReplyKeyboardMarkup([[BTN_FEES_TODAY, BTN_FEES_WEEKLY], [BTN_FEES_MONTHLY, BTN_FEES_ALL_TIME], [KeyboardButton(active_back_button)]], resize_keyboard=True)
        elif text == active_back_button:
            if is_privileged_viewing: context.user_data.pop('viewing_user_id'); await owner_list_users(update, context)
            else: await start_command(update, context)
            return
        elif "Volume" in text: reply_text = get_stats_text(target_user_id, context, 'received_amount', text.split("'s ")[0].split(" ")[0].lower().replace("all-time", "all_time"))
        elif "Fees" in text: reply_text = get_stats_text(target_user_id, context, 'fee', text.split("'s ")[0].split(" ")[0].lower().replace("all-time", "all_time"))
        if reply_text: await update.message.reply_text(reply_text)
        elif reply_markup: await update.message.reply_text(f"Viewing {text.lower()}:", reply_markup=reply_markup)

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user; register_user(update, context); clear_user_states(context); context.user_data.pop('viewing_user_id', None)
    if user.id in PRIVILEGED_USERS: await panel_command(update, context)
    elif await is_authorized_admin(user.id, context): await update.message.reply_text(f"🙏🏻 Welcome, Admin {user.first_name}!", reply_markup=ADMIN_KEYBOARD)
    else: await update.message.reply_text(f"🙏🏻 Welcome, {user.first_name}! This is your personal deal dashboard.", reply_markup=PARTICIPANT_KEYBOARD)

@admin_only
async def add_deal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    register_user(update, context)
    replied_message = update.message.reply_to_message
    if not replied_message:
        await safe_reply_text(update, context, "Please reply to the 'DEAL INFO' message to use this command.")
        return
        
    if replied_message.message_id in get_processed_message_ids(context):
        await safe_reply_text(update, context, "This deal has already been processed.")
        return
        
    if not context.args:
        await safe_reply_text(update, context, "Usage: /add <received_amount>\nExample: /add 1.2k")
        return

    try:
        received_amount = parse_shorthand_amount(context.args[0])
        assert received_amount > 0
    except (ValueError, AssertionError):
        await safe_reply_text(update, context, "Invalid amount format for received amount. Use numbers like 1000, 1.2k, or 6k.")
        return

    if not (original_text := replied_message.text):
        await safe_reply_text(update, context, "The replied message does not contain any text to process.")
        return

    if not (deal_amount_match := re.search(r"amount\s*[:=]\s*(.+)", original_text, re.I)):
        await safe_reply_text(update, context, "❌ Error: Could not find `DEAL AMOUNT` in the replied message.")
        return

    raw_deal_amount_str = deal_amount_match.group(1).strip()
    if '+' in raw_deal_amount_str or '-' in raw_deal_amount_str:
        await safe_reply_text(
            update, 
            context, 
            (f'🚨 The amount entered ({html.escape(raw_deal_amount_str)}) s not valid. Please enter a single numeric value without using symbols such as + or -. For example, enter 5632 or use shorthand like 5k if supported. Kindly correct the input and resubmit the form.'),
            parse_mode=ParseMode.HTML
        )
        return
    
    try:
        deal_amount = parse_shorthand_amount(raw_deal_amount_str)
    except ValueError:
        await safe_reply_text(update, context, f"❌ Error: Invalid format for deal amount ('{html.escape(raw_deal_amount_str)}'). Please use a single number like `5000` or `5k`.")
        return
        
    fee = max(deal_amount * 0.04, 10.0)
    trade_id = generate_trade_id()
    admin = update.effective_user
    escrowed_by = f"@{update.effective_user.username or update.effective_user.first_name}"
    
    buyer = re.search(r"buyer\s*:\s*@(\w+)", original_text, re.I)
    seller = re.search(r"seller\s*:\s*@(\w+)", original_text, re.I)
    b_user = buyer.group(1) if buyer else ""
    s_user = seller.group(1) if seller else ""
    
    deal_info = f"Continue the Deal\nBuyer : @{b_user}\nSeller : @{s_user}"
    release_amount = received_amount - fee
    deal_text = f"💰 Received Amount : ₹{received_amount:,.2f}\n📤 Release/Refund Amount : ₹{release_amount:,.2f}\n🆔 Trade ID: {trade_id}\n\n{deal_info}\n\nEscrowed By : {escrowed_by}"

    try:
        sent = await context.bot.send_message(update.effective_chat.id, deal_text, reply_to_message_id=replied_message.message_id)
    except BadRequest:
        sent = await context.bot.send_message(update.effective_chat.id, deal_text)

    get_transactions(context)[trade_id] = {
        'user_id': admin.id, 'chat_id': update.effective_chat.id, 'deal_amount': deal_amount, 
        'received_amount': received_amount, 'fee': fee, 'amount_released': 0.0, 'trade_id': trade_id, 
        'status': 'holding', 'received_date': datetime.now(pytz.utc).isoformat(), 'completed_date': None, 
        'deal_info_text': deal_info, 'escrowed_by_username': escrowed_by, 'original_message_id': replied_message.message_id, 
        'bot_deal_message_id': sent.message_id, 'buyer_username': b_user, 'seller_username': s_user
    }
    get_processed_message_ids(context).append(replied_message.message_id)


@admin_only
async def close_deal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (replied_msg := update.message.reply_to_message): await safe_reply_text(update, context, "Please reply to a deal message to use this command."); return
    transactions = get_transactions(context); trade_id = next((t_id for t_id, d in transactions.items() if d.get('original_message_id') == replied_msg.message_id or d.get('bot_deal_message_id') == replied_msg.message_id), None)
    if not trade_id: await safe_reply_text(update, context, "Couldn't identify an active deal. Please reply to the bot's deal creation message."); return
    deal = transactions[trade_id]
    if deal.get('user_id') != update.effective_user.id and update.effective_user.id not in PRIVILEGED_USERS: await safe_reply_text(update, context, "❌ Only the original escrower or a bot owner can modify this deal."); return
    if deal['status'] == 'completed': await safe_reply_text(update, context, f"Deal {trade_id} is already completed."); return
    if not context.args: await safe_reply_text(update, context, "❗️Usage: /close <amount>"); return
    try: amount_to_close = parse_shorthand_amount(context.args[0]); assert amount_to_close > 0
    except (ValueError, IndexError, AssertionError): await safe_reply_text(update, context, "Invalid amount format."); return
    releasable_now = deal['received_amount'] - deal['fee'] - deal['amount_released']
    if amount_to_close > (releasable_now + 0.01): await safe_reply_text(update, context, f"Error: Cannot close ₹{amount_to_close:,.2f}. Only ₹{releasable_now:,.2f} is remaining."); return
    deal['amount_released'] += amount_to_close; remaining = deal['received_amount'] - deal['fee'] - deal['amount_released']; deal_participants_text = f"Buyer : @{deal.get('buyer_username', 'N/A')}\nSeller : @{deal.get('seller_username', 'N/A')}"
    if remaining < 0.01:
        deal.update({'status': 'completed', 'completed_date': datetime.now(pytz.utc).isoformat()})
        reply_text = (f"✅ Deal Completed\n🆔 Trade ID: {trade_id}\n📤 Released: ₹{amount_to_close:,.2f}\nℹ️ Total Released: ₹{deal['amount_released']:,.2f}\n\n{deal_participants_text}\n\n🛡️ Escrowed By: {deal['escrowed_by_username']}")
    else: reply_text = (f"⏳ Deal Still Ongoing\n\n🆔 Trade ID: {trade_id}\n📤 Partially Released: ₹{amount_to_close:,.2f}\nℹ️ Total Released: ₹{deal['amount_released']:,.2f}\n💰 Amount Remaining: ₹{remaining:,.2f}\n\n{deal_participants_text}\n\n🛡️ Escrowed By: {deal['escrowed_by_username']}")
    try: await context.bot.send_message(chat_id=update.effective_chat.id, text=reply_text, reply_to_message_id=replied_msg.message_id)
    except BadRequest: await safe_reply_text(update, context, reply_text)
    
@admin_only
async def edit_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (replied_msg := update.message.reply_to_message): await safe_reply_text(update, context, "Please reply to a deal message to use this command."); return
    transactions = get_transactions(context); trade_id = next((t_id for t_id, d in transactions.items() if d.get('original_message_id') == replied_msg.message_id or d.get('bot_deal_message_id') == replied_msg.message_id), None)
    if not trade_id: await safe_reply_text(update, context, "Couldn't identify an active deal."); return
    deal = transactions[trade_id]; user = update.effective_user
    if deal.get('user_id') != user.id and user.id not in PRIVILEGED_USERS: await safe_reply_text(update, context, "❌ Only the original escrower or a bot owner can edit this deal."); return
    if deal['status'] == 'completed': await safe_reply_text(update, context, f"Deal {trade_id} is already completed and cannot be edited."); return
    changes, change_log = {}, []
    for line in update.message.text.splitlines()[1:]:
        if match := re.search(r"^\s*(deal|received)\s+([\d.\w₹,rs]+)\s*$", line, re.I): changes[f'{match.group(1).lower()}_amount'] = match.group(2)
        elif match := re.search(r"^\s*(buyer|seller)\s+(@\w+)\s*$", line, re.I): changes[f'{match.group(1).lower()}_username'] = match.group(2)
    if not changes: await safe_reply_text(update, context, "❗️No valid fields found to edit. Usage:\nReply to a deal with `/edit` and on new lines specify what to change:\ndeal 5k\nbuyer @new_buyer"); return
    for field, new_value_str in changes.items():
        if field in ['deal_amount', 'received_amount']:
            try: amount = parse_shorthand_amount(new_value_str); assert amount > 0
            except (ValueError, AssertionError): await safe_reply_text(update, context, f"Invalid amount format for `{field}`: `{new_value_str}`."); return
            if field == "received_amount" and amount < (deal['amount_released'] + deal['fee']): await safe_reply_text(update, context, f"❌ Error: New received amount (₹{amount:,.2f}) cannot be less than the amount already released + fee (₹{deal['amount_released'] + deal['fee']:,.2f})."); return
            change_log.append(f"<b>{'Deal Amount' if field == 'deal_amount' else 'Received Amount'}:</b> <code>₹{deal.get(field, 0):,.2f}</code> ➡️ <code>{new_value_str}</code>"); deal[field] = amount
        elif field in ['buyer_username', 'seller_username']:
            change_log.append(f"<b>{'Buyer' if field == 'buyer_username' else 'Seller'}:</b> <code>@{deal.get(field, 'N/A')}</code> ➡️ <code>{new_value_str}</code>"); deal[field] = new_value_str.lstrip('@')
    deal['deal_info_text'] = f"Continue the Deal\nBuyer : @{deal.get('buyer_username', '')}\nSeller : @{deal.get('seller_username', '')}"
    new_deal_text = f"💰 Received Amount : ₹{deal['received_amount']:,.2f}\n📤 Release/Refund Amount : ₹{deal['received_amount'] - deal['fee']}\n🆔 Trade ID: {trade_id}\n\n{deal['deal_info_text']}\n\nEscrowed By : {deal['escrowed_by_username']}"
    group_message_updated = False
    try: await context.bot.edit_message_text(chat_id=deal['chat_id'], message_id=deal['bot_deal_message_id'], text=new_deal_text); group_message_updated = True
    except BadRequest as e: logger.warning(f"Could not edit group message for deal {trade_id}: {e}")
    notification_text = f"⚠️ <b>Deal Edited</b> ⚠️\n\n👤 <b>Admin:</b> {user.mention_html()} (<code>{user.id}</code>)\n🆔 <b>Trade ID:</b> <code>{trade_id}</code>\n\n<b><u>Changes:</u></b>\n" + "\n".join(change_log) + f"\n\n🔗 <a href='{update.message.link}'>Link to Command</a>\n💬 <b>Group Msg Sync:</b> {'✅' if group_message_updated else '⚠️ Failed'}"
    for uid in PRIVILEGED_USERS:
        try: await context.bot.send_message(chat_id=uid, text=notification_text, parse_mode=ParseMode.HTML)
        except Exception as e: logger.error(f"Failed to send edit notification to privileged user {uid}: {e}")
    await safe_reply_text(update, context, f"✅ Deal `{trade_id}` updated.", parse_mode=ParseMode.MARKDOWN)

async def handle_deal_replies(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (update.message and update.message.reply_to_message): return
    replied_message = update.message.reply_to_message
    if not (replied_message.from_user.is_bot and replied_message.from_user.id == context.bot.id): return
    if not (trade_id_match := re.search(r"Trade ID: (#TID\w+)", replied_message.text or "")): return
    trade_id = trade_id_match.group(1); deal = get_transactions(context).get(trade_id)
    if not deal: return
    replier = update.effective_user; is_escrower = (replier.id == deal.get('user_id')); is_buyer = ((replier.username or "").lower() == (deal.get('buyer_username') or " ").lower()); is_seller = ((replier.username or "").lower() == (deal.get('seller_username') or " ").lower()); is_admin = await is_group_admin(update, context)
    if not (is_escrower or is_buyer or is_seller or is_admin):
        try: await context.bot.send_message(chat_id=update.effective_chat.id, text="❌ You are not a part of this deal and cannot reply here.", reply_to_message_id=update.message.message_id)
        except Exception as e: logger.error(f"Could not send 'unauthorized reply' message: {e}")

async def public_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target_user = update.message.reply_to_message.from_user if update.message.reply_to_message else update.effective_user
    register_user(target_user, context); await safe_reply_text(update, context, _get_participant_stats_text(target_user, context))

async def global_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE): await safe_reply_text(update, context, _get_global_stats_text(context))

@admin_only
async def group_holdings_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id; admin_holdings = defaultdict(float)
    for t in get_transactions(context).values():
        if t.get('status') == 'holding' and t.get('chat_id') == chat_id: admin_holdings[t['user_id']] += t['received_amount'] - t['fee'] - t['amount_released']
    if not admin_holdings: await safe_reply_text(update, context, "✅ There are currently no active escrow holdings in this group."); return
    text, grand_total, users = "📊 *Admin Holdings in this Group*\n\n", 0, get_users(context)
    for admin_id, total_holding in sorted(admin_holdings.items(), key=lambda item: item[1], reverse=True):
        admin_name = users.get(str(admin_id), {}).get('first_name', f"ID {admin_id}"); text += f"👤 {escape_markdown_v1(admin_name)}: ₹{total_holding:,.2f}\n"; grand_total += total_holding
    text += f"\n💰 *Grand Total Holding*: ₹{grand_total:,.2f}"; await safe_reply_text(update, context, text, parse_mode=ParseMode.MARKDOWN)

@admin_only
async def adminwise_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    IST = pytz.timezone('Asia/Kolkata'); now_ist = datetime.now(IST); start_of_day_utc = now_ist.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(pytz.utc); admin_volumes = defaultdict(float)
    for t in get_transactions(context).values():
        if datetime.fromisoformat(t['received_date']) >= start_of_day_utc: admin_volumes[t['user_id']] += t.get('deal_amount', 0)
    if not admin_volumes: await safe_reply_text(update, context, "✅ No new escrow deals have been added by any admin today."); return
    text, grand_total, users = f"📊 *Admin Volume Today ({now_ist.strftime('%d %b %Y')})*\n\n", 0, get_users(context)
    for admin_id, total_volume in sorted(admin_volumes.items(), key=lambda item: item[1], reverse=True):
        admin_name = users.get(str(admin_id), {}).get('first_name', f"ID {admin_id}"); text += f"👤 {escape_markdown_v1(admin_name)}: ₹{total_volume:,.2f}\n"; grand_total += total_volume
    text += f"\n💰 *Total Today*: ₹{grand_total:,.2f}"; await safe_reply_text(update, context, text, parse_mode=ParseMode.MARKDOWN)

@admin_only
async def top_users_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    transactions = list(get_transactions(context).values());
    if not transactions: await safe_reply_text(update, context, "There are no deals yet."); return
    participant_stats = defaultdict(lambda: {'volume': 0.0, 'count': 0})
    for t in transactions:
        participants_in_deal = {p for p in [t.get('buyer_username'), t.get('seller_username')] if p}
        for p_username in participants_in_deal:
            participant_stats[p_username]['volume'] += t.get('deal_amount', 0); participant_stats[p_username]['count'] += 1
    if not participant_stats: await safe_reply_text(update, context, "No participants found."); return
    sorted_participants = sorted(participant_stats.items(), key=lambda item: item[1]['volume'], reverse=True)
    text = "🏆 *Top 10 Participants (by Volume)*\n\n"
    for i, (username, stats) in enumerate(sorted_participants[:10]):
        text += f"*{i+1}*. @{escape_markdown_v1(username)}:\n   - Volume: *₹{stats['volume']:,.2f}*\n   - Deals: *{stats['count']}*\n"
    await safe_reply_text(update, context, text, parse_mode=ParseMode.MARKDOWN)

@privileged_only
async def add_admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message.reply_to_message: await safe_reply_text(update, context, "Please reply to a user's message to make them an admin."); return
    target_user = update.message.reply_to_message.from_user; manual_admins = get_manual_admins(context)
    if target_user.id in manual_admins: await safe_reply_text(update, context, f"{target_user.first_name} is already a manual admin."); return
    manual_admins.add(target_user.id); register_user(target_user, context); await safe_reply_text(update, context, f"✅ {target_user.first_name} has been manually granted admin panel access.")

@privileged_only
async def del_admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message.reply_to_message: await safe_reply_text(update, context, "Please reply to a user's message to remove their admin access."); return
    target_user = update.message.reply_to_message.from_user; manual_admins = get_manual_admins(context)
    if target_user.id not in manual_admins: await safe_reply_text(update, context, f"{target_user.first_name} is not a manual admin."); return
    manual_admins.remove(target_user.id); await safe_reply_text(update, context, f"✅ Admin panel access has been revoked for {target_user.first_name}.")

@privileged_only
async def list_admins_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_chat_action(ChatAction.TYPING)
    all_users = get_users(context)
    manual_admins = get_manual_admins(context)
    
    text = " *Authorized Admins*\n\n*Manual Admins:*\n"
    text += ("\n".join(f"- {escape_markdown_v1(all_users.get(str(uid), {}).get('first_name', f'ID: {uid}'))} (`{uid}`)" for uid in manual_admins) if manual_admins else "- _None_")
    text += "\n\n*Group Admins (Automatic):*\n"

    if ALLOWED_ADMIN_GROUPS:
        # Use concurrent fetching here as well for a speed boost
        chat_tasks = [context.bot.get_chat(group_id) for group_id in ALLOWED_ADMIN_GROUPS]
        admin_tasks = [context.bot.get_chat_administrators(group_id) for group_id in ALLOWED_ADMIN_GROUPS]
        
        chat_results = await asyncio.gather(*chat_tasks, return_exceptions=True)
        admin_results = await asyncio.gather(*admin_tasks, return_exceptions=True)

        for i, group_id in enumerate(ALLOWED_ADMIN_GROUPS):
            chat_res = chat_results[i]
            admin_res = admin_results[i]

            if isinstance(chat_res, Exception):
                text += f"\n- _Could not fetch info for group `{group_id}`: {chat_res}_\n"
                continue
            
            text += f"\n*From Group: {escape_markdown_v1(chat_res.title)}* (`{group_id}`)\n"
            
            if isinstance(admin_res, Exception):
                text += f"  - _Could not fetch admins: {admin_res}_\n"
                continue

            group_admin_ids = {admin.user.id for admin in admin_res if admin.user.id not in PRIVILEGED_USERS}
            text += "\n".join(f"  - {escape_markdown_v1(all_users.get(str(uid), {}).get('first_name', f'ID: {uid}'))} (`{uid}`)" for uid in group_admin_ids) if group_admin_ids else "  - _None found besides owners_"
    else:
        text += "- _No admin groups are configured_"
        
    await safe_reply_text(update, context, text, parse_mode=ParseMode.MARKDOWN)

@privileged_only
async def remove_sticker_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['state'] = 'awaiting_sticker_for_removal'; await update.message.reply_text("Please send me the sticker you want to be automatically removed.")

@privileged_only
async def unremove_sticker_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['state'] = 'awaiting_sticker_for_unremoval'; await update.message.reply_text("Please send me the sticker you want to STOP automatically removing.")

@privileged_only
async def view_removable_stickers_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    removable_stickers = get_removable_stickers(context)
    if not removable_stickers: await update.message.reply_text("There are no stickers on the auto-removal list."); return
    await update.message.reply_text(f"I am currently auto-removing {len(removable_stickers)} sticker(s). Sending them now...")
    for file_id in removable_stickers.values():
        try: await context.bot.send_sticker(chat_id=update.effective_chat.id, sticker=file_id)
        except Exception as e: logger.error(f"Could not send sticker for viewing: {e}")

async def inr_dashboard_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['dashboard_level'] = 'admin_list'
    admin_holdings = defaultdict(list)
    for t in get_transactions(context).values():
        if t.get('status') == 'holding': admin_holdings[t['user_id']].append(t)
    if not admin_holdings: await update.message.reply_text("✅ No active deals in holding across all admins.", reply_markup=PRIVILEGED_MAIN_KEYBOARD); clear_user_states(context); return
    buttons = [[KeyboardButton(f"{DASH_ADMIN_PREFIX}{get_users(context).get(str(admin_id), {}).get('first_name', f'ID: {admin_id}')} ({admin_id}) - {len(deals)} deals")] for admin_id, deals in sorted(admin_holdings.items(), key=lambda item: len(item[1]), reverse=True)]
    buttons.append([KeyboardButton(BTN_OWNER_BACK_TO_MAIN)])
    await update.message.reply_text("🏦 *All Holdings Dashboard*\n\nSelect an admin to view their active deals.", reply_markup=ReplyKeyboardMarkup(buttons, resize_keyboard=True), parse_mode=ParseMode.MARKDOWN)

async def show_deals_for_admin(update: Update, context: ContextTypes.DEFAULT_TYPE, admin_id: int):
    context.user_data.update({'dashboard_level': 'deal_list', 'dashboard_admin_id': admin_id})
    admin_deals = sorted([t for t in get_transactions(context).values() if t.get('user_id') == admin_id and t.get('status') == 'holding'], key=lambda d: d['received_date'])
    admin_name = get_users(context).get(str(admin_id), {}).get('first_name', f"ID {admin_id}")
    if not admin_deals: await update.message.reply_text(f"✅ {escape_markdown_v1(admin_name)} has no more active deals."); return await inr_dashboard_command(update, context)
    buttons = [[KeyboardButton(f"{DASH_DEAL_PREFIX}{deal['trade_id']}")] for deal in admin_deals]
    buttons.append([KeyboardButton(BTN_DASH_BACK_TO_ADMINS)])
    await update.message.reply_text(f"🏦 Viewing holdings for *{escape_markdown_v1(admin_name)}*", reply_markup=ReplyKeyboardMarkup(buttons, resize_keyboard=True), parse_mode=ParseMode.MARKDOWN)

async def show_deal_details(update: Update, context: ContextTypes.DEFAULT_TYPE, trade_id: str):
    deal = get_transactions(context).get(trade_id)
    if not deal: await update.message.reply_text("❌ Error: Deal not found."); return await show_deals_for_admin(update, context, context.user_data.get('dashboard_admin_id'))
    context.user_data.update({'dashboard_level': 'deal_details', 'dashboard_trade_id': trade_id})
    detail_text = _get_dashboard_deal_details_text(deal, context)
    await update.message.reply_text(detail_text, reply_markup=ReplyKeyboardMarkup([[BTN_DASH_FORCE_RELEASE], [BTN_DASH_BACK_TO_DEALS]], resize_keyboard=True), parse_mode=ParseMode.MARKDOWN)

def _get_dashboard_deal_details_text(deal: dict, context: ContextTypes.DEFAULT_TYPE) -> str:
    admin_name = get_users(context).get(str(deal.get('user_id')), {}).get('first_name', f"ID: {deal.get('user_id')}")
    created_date = datetime.fromisoformat(deal['received_date']).astimezone(pytz.timezone('Asia/Kolkata')).strftime('%d %b %Y, %I:%M %p')
    return (f"📝 *Deal Details: {deal['trade_id']}*\n\n"
            f"**Status:** {deal.get('status', 'N/A').capitalize()}\n**Created By:** {escape_markdown_v1(admin_name)}\n**Created On:** {created_date} (IST)\n"
            f"**Buyer:** @{escape_markdown_v1(deal.get('buyer_username') or 'N/A')}\n**Seller:** @{escape_markdown_v1(deal.get('seller_username') or 'N/A')}\n\n"
            f"💰 **Deal Amount:** ₹{deal.get('deal_amount', 0):,.2f}\n📥 **Received:** ₹{deal.get('received_amount', 0):,.2f}\n💸 **Fee:** ₹{deal.get('fee', 0):,.2f}\n"
            f"🔐 **Currently Holding:** ₹{(deal['received_amount'] - deal['fee']) - deal['amount_released']:,.2f}")

async def force_release_deal(update: Update, context: ContextTypes.DEFAULT_TYPE, trade_id: str):
    deal = get_transactions(context).get(trade_id)
    admin_id = context.user_data.get('dashboard_admin_id')
    if not deal: await update.message.reply_text("❌ Error: Deal not found."); return await show_deals_for_admin(update, context, admin_id)
    if deal['status'] == 'completed': await update.message.reply_text(f"ℹ️ Deal {trade_id} is already completed."); return await show_deals_for_admin(update, context, admin_id)
    deal.update({'status': 'completed', 'completed_date': datetime.now(pytz.utc).isoformat(), 'amount_released': deal['received_amount'] - deal['fee']})
    releaser_name = update.effective_user.first_name
    await update.message.reply_text(f"✅ *Deal {trade_id} has been manually force-released by {escape_markdown_v1(releaser_name)}.*", parse_mode=ParseMode.MARKDOWN)
    try: await context.bot.send_message(chat_id=deal['chat_id'], text=f"🔔 *Deal Update*\nDeal `{trade_id}` has been manually force-released by a bot owner.", parse_mode=ParseMode.MARKDOWN)
    except Exception as e: logger.warning(f"Could not send force-release notification to group {deal['chat_id']}: {e}")
    await show_deals_for_admin(update, context, admin_id)

@privileged_only
async def data_editor_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['state'] = 'awaiting_trade_id_for_edit'; await update.message.reply_text("📝 *Deal Data Editor*\n\nPlease send me the `Trade ID` of the deal you want to edit.", parse_mode=ParseMode.MARKDOWN)

def _get_deal_details_for_edit(deal: dict) -> str:
    created_date = datetime.fromisoformat(deal['received_date']).strftime('%Y-%m-%d %H:%M:%S UTC') if deal.get('received_date') else "N/A"
    completed_date = datetime.fromisoformat(deal['completed_date']).strftime('%Y-%m-%d %H:%M:%S UTC') if deal.get('completed_date') else "N/A"
    return (f"<b>Editing Deal:</b> <code>{deal['trade_id']}</code>\n\n"
            f"<b>Status:</b> {html.escape(str(deal.get('status', 'N/A')))}\n<b>Admin ID:</b> <code>{deal.get('user_id', 'N/A')}</code>\n"
            f"<b>Buyer:</b> @{html.escape(str(deal.get('buyer_username', 'N/A')))}\n<b>Seller:</b> @{html.escape(str(deal.get('seller_username', 'N/A')))}\n\n"
            f"<b>Deal Amount:</b> <code>{deal.get('deal_amount', 0):.2f}</code>\n<b>Received Amount:</b> <code>{deal.get('received_amount', 0):.2f}</code>\n"
            f"<b>Fee:</b> <code>{deal.get('fee', 0):.2f}</code>\n<b>Amount Released:</b> <code>{deal.get('amount_released', 0):.2f}</code>\n\n"
            f"<b>Received Date:</b> {created_date}\n<b>Completed Date:</b> {completed_date}\n\nSelect a field to edit:")

def _get_deal_edit_keyboard(trade_id: str) -> InlineKeyboardMarkup:
    p = "de_edit"; return InlineKeyboardMarkup([[InlineKeyboardButton("Deal Amount", callback_data=f"{p}_deal_amount_{trade_id}"), InlineKeyboardButton("Received Amount", callback_data=f"{p}_received_amount_{trade_id}")], [InlineKeyboardButton("Fee", callback_data=f"{p}_fee_{trade_id}"), InlineKeyboardButton("Amount Released", callback_data=f"{p}_amount_released_{trade_id}")], [InlineKeyboardButton("Buyer", callback_data=f"{p}_buyer_username_{trade_id}"), InlineKeyboardButton("Seller", callback_data=f"{p}_seller_username_{trade_id}")], [InlineKeyboardButton("Status", callback_data=f"{p}_status_{trade_id}"), InlineKeyboardButton("Admin ID", callback_data=f"{p}_user_id_{trade_id}")], [InlineKeyboardButton("❌ Cancel and Exit", callback_data=f"{p}_cancel_{trade_id}")],])

async def deal_editor_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query; await query.answer(); data = query.data; prefix = "de_edit_"
    if not data.startswith(prefix): return
    payload = data.removeprefix(prefix)
    try: field, trade_id = payload.rsplit('_', 1)
    except ValueError: await query.edit_message_text("An error occurred processing your request."); return
    if field == "cancel":
        clear_user_states(context); await query.edit_message_text("✅ Editor closed.", reply_markup=None); await panel_command(update, context); return
    context.user_data.update({'state': 'awaiting_new_value_for_edit', 'editing_field': field, 'editing_trade_id': trade_id})
    field_map = {'deal_amount': 'Deal Amount', 'received_amount': 'Received Amount', 'fee': 'Fee', 'amount_released': 'Amount Released', 'buyer_username': 'Buyer Username (without @)', 'seller_username': 'Seller Username (without @)', 'status': 'Status (e.g., holding, completed)', 'user_id': 'Admin User ID (numeric)'}
    await query.edit_message_text(f"✍️ Editing *{field_map.get(field, field)}* for trade `{trade_id}`.\n\nPlease send the new value or /cancel to abort.", parse_mode=ParseMode.MARKDOWN)

async def process_deal_edit_value(update: Update, context: ContextTypes.DEFAULT_TYPE):
    field, trade_id = context.user_data.get('editing_field'), context.user_data.get('editing_trade_id'); new_value_str = update.message.text.strip(); user = update.effective_user
    deal = get_transactions(context).get(trade_id)
    if not all([field, trade_id, deal]): await update.message.reply_text("An internal error occurred. Please start over."); clear_user_states(context); return
    old_value = deepcopy(deal.get(field)); validated_value, error_message = None, None
    try:
        if field in ['deal_amount', 'received_amount', 'fee', 'amount_released']: validated_value = parse_shorthand_amount(new_value_str)
        elif field == 'user_id': validated_value = int(new_value_str)
        elif field in ['buyer_username', 'seller_username']:
            if not re.match(r"^\w{5,}$", (validated_value := new_value_str.lstrip('@'))): error_message = "Invalid username format."
        elif field == 'status':
            if (validated_value := new_value_str.lower()) not in ['holding', 'completed']: error_message = "Invalid status. Must be 'holding' or 'completed'."
        else: error_message = f"Unknown field '{field}' to edit."
    except (ValueError, TypeError): error_message = f"Invalid format for {field}. Please enter a valid number."
    if error_message: await update.message.reply_text(f"❌ {error_message}\nPlease try again or /cancel."); return
    deal[field] = validated_value
    if field == 'status' and validated_value == 'completed' and not deal.get('completed_date'): deal['completed_date'] = datetime.now(pytz.utc).isoformat()
    if field == 'status' and validated_value == 'holding': deal['completed_date'] = None
    if field in ['buyer_username', 'seller_username']: deal['deal_info_text'] = f"Continue the Deal\nBuyer : @{deal.get('buyer_username', '')}\nSeller : @{deal.get('seller_username', '')}"
    group_message_updated = False
    if deal.get('chat_id') and deal.get('bot_deal_message_id'):
        new_group_text = f"💰 Received Amount : ₹{deal['received_amount']:,.2f}\n📤 Release/Refund Amount : ₹{deal['received_amount'] - deal['fee']}\n🆔 Trade ID: {trade_id}\n\n{deal.get('deal_info_text', '')}\n\nEscrowed By : {deal.get('escrowed_by_username', '')}"
        try: await context.bot.edit_message_text(chat_id=deal['chat_id'], message_id=deal['bot_deal_message_id'], text=new_group_text); group_message_updated = True
        except Exception as e: logger.warning(f"Data Editor failed to sync group message for {trade_id}: {e}")
    notification_text = f"🚨 <b>DEAL MANUALLY EDITED</b> 🚨\n\n👤 <b>Editor:</b> {user.mention_html()} (<code>{user.id}</code>)\n🆔 <b>Trade ID:</b> <code>{trade_id}</code>\n\n<b><u>Change:</u></b>\n<b>Field:</b> <code>{field}</code>\n<b>Old:</b> <code>{html.escape(str(old_value))}</code>\n<b>New:</b> <code>{html.escape(str(validated_value))}</code>\n⚙️ <b>Sync:</b> {'✅' if group_message_updated else '⚠️'}"
    for uid in PRIVILEGED_USERS:
        try: await context.bot.send_message(chat_id=uid, text=notification_text, parse_mode=ParseMode.HTML)
        except Exception as e: logger.error(f"Failed to send edit notification to privileged user {uid}: {e}")
    context.user_data['state'] = 'editing_deal'
    await update.message.reply_text(f"✅ Field `{field}` updated.\n{ 'Group message synced.' if group_message_updated else 'Could not sync group message.'}\n\n" + _get_deal_details_for_edit(deal), reply_markup=_get_deal_edit_keyboard(trade_id), parse_mode=ParseMode.HTML)

@privileged_only
async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if context.user_data.get('state') or context.user_data.get('dashboard_level'):
        clear_user_states(context); await update.message.reply_text("Action cancelled. Returning to the main panel.", reply_markup=PRIVILEGED_MAIN_KEYBOARD)
    else: await update.message.reply_text("Nothing to cancel.")

# --- Main Application ---
async def main() -> None:
    """Initializes and runs the bot with a graceful shutdown."""
    if any(val in [0, None, "YOUR_BOT_TOKEN_HERE", "YOUR_MONGODB_SRV_URI_HERE"] for val in [OWNER_ID, TOKEN, MONGO_URI]) or not ALLOWED_ADMIN_GROUPS or ALLOWED_ADMIN_GROUPS == [0]:
        logger.critical("FATAL: Essential configuration variables (TOKEN, MONGO_URI, OWNER_ID, ALLOWED_ADMIN_GROUPS) are not set."); sys.exit(1)
    
    persistence = MongoPersistence(mongo_uri=MONGO_URI, db_name=MONGO_DB_NAME)
    await persistence.initialize()
    
    application = Application.builder().token(TOKEN).persistence(persistence).build()

    if application.job_queue: application.job_queue.run_repeating(persistence.flush, interval=60, first=60)

    # --- Register Handlers ---
    group_filter = filters.Chat(chat_id=ALLOWED_ADMIN_GROUPS)
    application.add_handler(CommandHandler("start", start_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("panel", panel_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("cancel", cancel_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("listadmins", list_admins_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("rsticker", remove_sticker_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("unrsticker", unremove_sticker_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CommandHandler("viewstickers", view_removable_stickers_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(CallbackQueryHandler(deal_editor_callback_handler, pattern=r"^de_edit_"))
    application.add_handlers([
        CommandHandler("add", add_deal_command, filters=group_filter),
        CommandHandler("close", close_deal_command, filters=group_filter),
        CommandHandler("edit", edit_command, filters=group_filter),
        CommandHandler("stats", public_stats_command, filters=group_filter),
        CommandHandler("gstats", global_stats_command, filters=group_filter),
        CommandHandler("holdings", group_holdings_command, filters=group_filter),
        CommandHandler("adminwise", adminwise_stats_command, filters=group_filter),
        CommandHandler("top", top_users_command, filters=group_filter),
        CommandHandler("addadmin", add_admin_command, filters=group_filter),
        CommandHandler("deladmin", del_admin_command, filters=group_filter),
        CommandHandler("blacklist", blacklist_command),
        CommandHandler("unblacklist", unblacklist_command),
        CommandHandler("viewblacklist", view_blacklist_command),
    ])
    application.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, dm_message_router))
    application.add_handler(MessageHandler(filters.REPLY & group_filter & ~filters.COMMAND, handle_deal_replies), group=1)
    application.add_handler(MessageHandler(filters.TEXT & group_filter & ~filters.COMMAND, scan_for_blacklisted_addresses), group=1)
    application.add_handler(MessageHandler(filters.Sticker.ALL & group_filter, sticker_removal_handler), group=2)

    async with application:
        await application.start()
        await application.updater.start_polling()
        logger.info("✅ Bot is configured and running. Press Ctrl-C to stop.")
        await asyncio.Event().wait()

if __name__ == "__main__":
    try: asyncio.run(main())
    except (KeyboardInterrupt, SystemExit): logger.info("Bot stopped gracefully.")
    except Exception as e: logger.critical(f"Bot failed to start or run: {e}", exc_info=True)