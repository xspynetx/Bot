import asyncio
import logging
import sqlite3
import aiosqlite
from datetime import datetime, timedelta
import feedparser
from telebot.async_telebot import AsyncTeleBot
from telebot import types
import aiohttp
import json
import time
from bs4 import BeautifulSoup

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Инициализация бота
BOT_TOKEN = "5921314260:AAHWYbUp1sMEmsOJjhs4oJkGbxRgHPGnYZc"
CHANNEL_ID = "@humor_hubx"  # ID вашего канала

bot = AsyncTeleBot(BOT_TOKEN)

# Инициализация базы данных
class Database:
    def __init__(self, db_path="rss_bot.db"):
        self.db_path = db_path
        
    async def init_db(self):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY,
                    collection_period INTEGER DEFAULT 3600,
                    user_id INTEGER UNIQUE
                )
            ''')
            
            await db.execute('''
                CREATE TABLE IF NOT EXISTS rss_feeds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE,
                    user_id INTEGER,
                    include_full_text BOOLEAN DEFAULT 0,
                    include_media BOOLEAN DEFAULT 1
                )
            ''')
            
            await db.execute('''
                CREATE TABLE IF NOT EXISTS telegram_channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel_username TEXT,
                    user_id INTEGER,
                    include_full_text BOOLEAN DEFAULT 0,
                    include_media BOOLEAN DEFAULT 1
                )
            ''')
            
            await db.execute('''
                CREATE TABLE IF NOT EXISTS posted_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    item_id TEXT UNIQUE,
                    source_type TEXT,
                    posted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            await db.commit()

    async def get_user_settings(self, user_id):
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT collection_period FROM settings WHERE user_id = ?", 
                (user_id,)
            )
            result = await cursor.fetchone()
            return result[0] if result else 3600

    async def update_user_settings(self, user_id, period):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                '''INSERT OR REPLACE INTO settings (user_id, collection_period) 
                   VALUES (?, ?)''',
                (user_id, period)
            )
            await db.commit()

    async def add_rss_feed(self, user_id, url, full_text=False, media=True):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                '''INSERT OR REPLACE INTO rss_feeds 
                   (url, user_id, include_full_text, include_media) 
                   VALUES (?, ?, ?, ?)''',
                (url, user_id, full_text, media)
            )
            await db.commit()

    async def get_rss_feeds(self, user_id):
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT url, include_full_text, include_media FROM rss_feeds WHERE user_id = ?",
                (user_id,)
            )
            return await cursor.fetchall()

    async def remove_rss_feed(self, user_id, url):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "DELETE FROM rss_feeds WHERE user_id = ? AND url = ?",
                (user_id, url)
            )
            await db.commit()

    async def add_telegram_channel(self, user_id, channel_username, full_text=False, media=True):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                '''INSERT OR REPLACE INTO telegram_channels 
                   (channel_username, user_id, include_full_text, include_media) 
                   VALUES (?, ?, ?, ?)''',
                (channel_username, user_id, full_text, media)
            )
            await db.commit()

    async def get_telegram_channels(self, user_id):
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT channel_username, include_full_text, include_media FROM telegram_channels WHERE user_id = ?",
                (user_id,)
            )
            return await cursor.fetchall()

    async def remove_telegram_channel(self, user_id, channel_username):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "DELETE FROM telegram_channels WHERE user_id = ? AND channel_username = ?",
                (user_id, channel_username)
            )
            await db.commit()

    async def is_item_posted(self, item_id):
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT id FROM posted_items WHERE item_id = ?",
                (item_id,)
            )
            return await cursor.fetchone() is not None

    async def mark_item_posted(self, item_id):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "INSERT INTO posted_items (item_id) VALUES (?)",
                (item_id,)
            )
            await db.commit()

# Инициализация базы данных
db = Database()

class RSSCollector:
    def __init__(self, db):
        self.db = db

    async def fetch_rss_feed(self, url):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as response:
                    content = await response.text()
                    return feedparser.parse(content)
        except Exception as e:
            logger.error(f"Error fetching RSS feed {url}: {e}")
            return None

    async def process_rss_feeds(self, user_id):
        feeds = await self.db.get_rss_feeds(user_id)
        new_items = []

        for feed_url, include_full_text, include_media in feeds:
            feed = await self.fetch_rss_feed(feed_url)
            if not feed or 'entries' not in feed:
                continue

            for entry in feed.entries[:10]:  # Последние 10 записей
                item_id = f"rss_{entry.get('id', entry.link)}"
                
                if await self.db.is_item_posted(item_id):
                    continue

                # Получение полного текста если нужно
                content = entry.summary if not include_full_text else await self.get_full_content(entry.link)
                
                new_items.append({
                    'title': entry.title,
                    'content': content,
                    'link': entry.link,
                    'media': include_media,
                    'source': f"RSS: {feed_url}",
                    'item_id': item_id
                })

        return new_items

    async def get_full_content(self, url):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as response:
                    html = await response.text()
                    soup = BeautifulSoup(html, 'html.parser')
                    
                    # Удаляем ненужные элементы
                    for element in soup(['script', 'style', 'nav', 'header', 'footer']):
                        element.decompose()
                    
                    # Получаем основной контент
                    article = soup.find('article') or soup.find('div', class_=lambda x: x and ('content' in x or 'article' in x)) or soup.body
                    
                    if article:
                        return article.get_text(strip=True, separator='\n')[:2000]  # Ограничение длины
                    return ""
        except Exception as e:
            logger.error(f"Error fetching full content: {e}")
            return ""

class TelegramChannelCollector:
    def __init__(self, db, bot):
        self.db = db
        self.bot = bot

    async def process_telegram_channels(self, user_id):
        channels = await self.db.get_telegram_channels(user_id)
        new_items = []

        # Внимание: Для сбора сообщений из Telegram каналов требуется:
        # 1. Добавить бота в канал как администратора (только для публичных каналов)
        # 2. Или использовать Telegram Client API с пользовательским аккаунтом
        
        # Это упрощенная реализация - в реальности потребуется более сложная настройка
        for channel_username, include_full_text, include_media in channels:
            # Здесь должна быть логика получения сообщений из канала
            # Для демонстрации возвращаем заглушку
            logger.info(f"Processing Telegram channel: {channel_username}")
            
        return new_items

# Инициализация коллекторов
rss_collector = RSSCollector(db)
tg_collector = TelegramChannelCollector(db, bot)

@bot.message_handler(commands=['start'])
async def send_welcome(message):
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True)
    markup.add(types.KeyboardButton('⚙️ Настройки'))
    markup.add(types.KeyboardButton('📊 Статус'))
    
    await bot.send_message(
        message.chat.id,
        "🤖 Бот для сбора информации из RSS и Telegram каналов\n\n"
        "Используйте кнопку 'Настройки' для настройки источников и параметров сбора.",
        reply_markup=markup
    )

@bot.message_handler(func=lambda message: message.text == '⚙️ Настройки')
async def settings_menu(message):
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton('⏰ Период сбора', callback_data='set_period'))
    markup.add(types.InlineKeyboardButton('➕ Добавить RSS', callback_data='add_rss'))
    markup.add(types.InlineKeyboardButton('📋 Мои RSS каналы', callback_data='list_rss'))
    markup.add(types.InlineKeyboardButton('➕ Добавить Telegram канал', callback_data='add_tg'))
    markup.add(types.InlineKeyboardButton('📋 Мои Telegram каналы', callback_data='list_tg'))
    
    await bot.send_message(message.chat.id, "⚙️ Настройки бота:", reply_markup=markup)

@bot.message_handler(func=lambda message: message.text == '📊 Статус')
async def show_status(message):
    user_id = message.from_user.id
    period = await db.get_user_settings(user_id)
    rss_feeds = await db.get_rss_feeds(user_id)
    tg_channels = await db.get_telegram_channels(user_id)
    
    status_text = (
        f"📊 Статус сбора информации:\n\n"
        f"⏰ Период сбора: {period // 3600} часов\n"
        f"📰 RSS каналов: {len(rss_feeds)}\n"
        f"📢 Telegram каналов: {len(tg_channels)}\n\n"
        f"Используйте настройки для изменения параметров."
    )
    
    await bot.send_message(message.chat.id, status_text)

@bot.callback_query_handler(func=lambda call: True)
async def handle_callbacks(call):
    user_id = call.from_user.id
    
    if call.data == 'set_period':
        await set_period(call.message, user_id)
    elif call.data == 'add_rss':
        await add_rss_feed(call.message, user_id)
    elif call.data == 'list_rss':
        await list_rss_feeds(call.message, user_id)
    elif call.data == 'add_tg':
        await add_telegram_channel(call.message, user_id)
    elif call.data == 'list_tg':
        await list_telegram_channels(call.message, user_id)
    elif call.data.startswith('remove_rss:'):
        url = call.data.split(':', 1)[1]
        await db.remove_rss_feed(user_id, url)
        await bot.answer_callback_query(call.id, "RSS канал удален")
        await list_rss_feeds(call.message, user_id)
    elif call.data.startswith('remove_tg:'):
        channel = call.data.split(':', 1)[1]
        await db.remove_telegram_channel(user_id, channel)
        await bot.answer_callback_query(call.id, "Telegram канал удален")
        await list_telegram_channels(call.message, user_id)

async def set_period(message, user_id):
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton('1 час', callback_data='period_1'))
    markup.add(types.InlineKeyboardButton('3 часа', callback_data='period_3'))
    markup.add(types.InlineKeyboardButton('6 часов', callback_data='period_6'))
    markup.add(types.InlineKeyboardButton('12 часов', callback_data='period_12'))
    markup.add(types.InlineKeyboardButton('24 часа', callback_data='period_24'))
    
    await bot.send_message(
        message.chat.id,
        "Выберите период сбора информации:",
        reply_markup=markup
    )

async def add_rss_feed(message, user_id):
    await bot.send_message(
        message.chat.id,
        "Отправьте URL RSS канала:"
    )
    
    @bot.message_handler(func=lambda m: m.text and m.text.startswith('http'))
    async def process_rss_url(msg):
        url = msg.text
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton('Только заголовок', callback_data=f'rss_title:{url}'))
        markup.add(types.InlineKeyboardButton('Полный текст', callback_data=f'rss_full:{url}'))
        
        await bot.send_message(
            msg.chat.id,
            "Выберите тип контента:",
            reply_markup=markup
        )

async def list_rss_feeds(message, user_id):
    feeds = await db.get_rss_feeds(user_id)
    
    if not feeds:
        await bot.send_message(message.chat.id, "Нет добавленных RSS каналов.")
        return
    
    text = "📰 Ваши RSS каналы:\n\n"
    markup = types.InlineKeyboardMarkup()
    
    for url, full_text, media in feeds:
        text += f"• {url}\n"
        text += f"  Тип: {'Полный текст' if full_text else 'Только заголовок'}\n\n"
        markup.add(types.InlineKeyboardButton(f"❌ Удалить {url[:20]}...", callback_data=f'remove_rss:{url}'))
    
    await bot.send_message(message.chat.id, text, reply_markup=markup)

async def add_telegram_channel(message, user_id):
    await bot.send_message(
        message.chat.id,
        "Отправьте username Telegram канала (например, @channelname):\n\n"
        "⚠️ Внимание: Для работы с Telegram каналами требуется дополнительная настройка."
    )

async def list_telegram_channels(message, user_id):
    channels = await db.get_telegram_channels(user_id)
    
    if not channels:
        await bot.send_message(message.chat.id, "Нет добавленных Telegram каналов.")
        return
    
    text = "📢 Ваши Telegram каналы:\n\n"
    markup = types.InlineKeyboardMarkup()
    
    for channel, full_text, media in channels:
        text += f"• {channel}\n"
        markup.add(types.InlineKeyboardButton(f"❌ Удалить {channel}", callback_data=f'remove_tg:{channel}'))
    
    await bot.send_message(message.chat.id, text, reply_markup=markup)

async def collection_worker():
    """Фоновая задача для сбора и отправки информации"""
    while True:
        try:
            # Здесь нужно указать user_id администратора
            admin_user_id = 123456789  # Замените на ваш user_id
            
            # Сбор из RSS
            rss_items = await rss_collector.process_rss_feeds(admin_user_id)
            
            for item in rss_items:
                try:
                    message_text = f"📰 {item['title']}\n\n{item['content']}\n\n🔗 {item['link']}"
                    
                    await bot.send_message(CHANNEL_ID, message_text)
                    await db.mark_item_posted(item['item_id'])
                    
                    # Пауза между сообщениями
                    await asyncio.sleep(2)
                    
                except Exception as e:
                    logger.error(f"Error sending message: {e}")
            
            # Получение периода сбора
            period = await db.get_user_settings(admin_user_id)
            await asyncio.sleep(period)  # Ожидание до следующего сбора
            
        except Exception as e:
            logger.error(f"Error in collection worker: {e}")
            await asyncio.sleep(300)  # Ожидание 5 минут при ошибке

async def main():
    """Основная функция запуска"""
    # Инициализация базы данных
    await db.init_db()
    
    # Запуск фоновой задачи
    asyncio.create_task(collection_worker())
    
    # Запуск бота
    await bot.polling(non_stop=True)

if __name__ == "__main__":
    asyncio.run(main())
