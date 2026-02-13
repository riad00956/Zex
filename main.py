
import os
import subprocess
import sqlite3
import telebot
import threading
import time
import uuid
import signal
import random
import platform
import logging
import re
import resource
import sys
import json
import shutil
import hashlib
import zipfile
import io
import atexit
from pathlib import Path
from telebot import types
from datetime import datetime, timedelta
from werkzeug.utils import secure_filename
from flask import Flask, render_template_string
from functools import wraps
from collections import defaultdict, deque
from logging.handlers import RotatingFileHandler

# ==================== LOGGING CONFIGURATION ====================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        RotatingFileHandler('bot_hosting.log', maxBytes=10*1024*1024, backupCount=5),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger('PrimeHosting')

# ==================== ENVIRONMENT CONFIG ====================
class Config:
    TOKEN = os.environ.get('BOT_TOKEN')
    ADMIN_ID = os.environ.get('ADMIN_ID')
    PROJECT_DIR = 'projects'
    DB_NAME = 'prime_v2.db'
    PORT = int(os.environ.get('PORT', 10000))
    MAINTENANCE = False
    SECRET_KEY = os.environ.get('SECRET_KEY', 'supersecretkey')
    
    # Rate limit
    RATE_LIMIT = 5
    RATE_WINDOW = 10
    RATE_LIMIT_ADMIN = 20
    
    # User bot limits
    MAX_CPU_PERCENT = 50
    MAX_RAM_MB = 200
    MAX_PROCESSES = 3
    MAX_FILE_SIZE_MB = 5
    MAX_FILE_SIZE_MB_PRIME = 50
    
    # Docker
    USE_DOCKER = os.environ.get('USE_DOCKER', 'False').lower() == 'true'
    DOCKER_IMAGE = 'python:3.10-slim'
    
    # Other
    BACKUP_DIR = 'backups'
    LOGS_DIR = 'logs'
    ALLOWED_EXTENSIONS = {'.py', '.zip'}
    
    # Auto‑export feature
    AUTO_EXPORT_ENABLED = True
    AUTO_EXPORT_CPU_THRESHOLD = 50          # percentage
    AUTO_EXPORT_TREND_WINDOW = 5            # minutes
    AUTO_EXPORT_STOP_BOTS = False           # stop all bots after export?
    
    # Shutdown notifications
    SHUTDOWN_NOTIFY_ADMIN = True
    SHUTDOWN_NOTIFY_USERS = True

if not Config.TOKEN:
    logger.critical("BOT_TOKEN environment variable not set!")
    sys.exit(1)
if not Config.ADMIN_ID:
    logger.critical("ADMIN_ID environment variable not set!")
    sys.exit(1)
try:
    Config.ADMIN_ID = int(Config.ADMIN_ID)
except:
    logger.critical("ADMIN_ID must be an integer!")
    sys.exit(1)

bot = telebot.TeleBot(Config.TOKEN)
project_path = Path(Config.PROJECT_DIR)
project_path.mkdir(exist_ok=True)
backup_path = Path(Config.BACKUP_DIR)
backup_path.mkdir(exist_ok=True)
logs_path = Path(Config.LOGS_DIR)
logs_path.mkdir(exist_ok=True)

app = Flask(__name__)
app.secret_key = Config.SECRET_KEY

# ==================== RATE LIMITER ====================
class RateLimiter:
    def __init__(self):
        self.user_commands = defaultdict(lambda: deque(maxlen=Config.RATE_LIMIT))
        self.user_callback = defaultdict(lambda: deque(maxlen=Config.RATE_LIMIT))
        self.lock = threading.Lock()
    
    def is_allowed(self, user_id, action_type='command'):
        with self.lock:
            now = time.time()
            queue = self.user_commands if action_type == 'command' else self.user_callback
            while queue[user_id] and now - queue[user_id][0] > Config.RATE_WINDOW:
                queue[user_id].popleft()
            limit = Config.RATE_LIMIT_ADMIN if user_id == Config.ADMIN_ID else Config.RATE_LIMIT
            if len(queue[user_id]) >= limit:
                return False
            queue[user_id].append(now)
            return True

rate_limiter = RateLimiter()

def rate_limit(func):
    @wraps(func)
    def wrapper(message, *args, **kwargs):
        uid = message.from_user.id
        if not rate_limiter.is_allowed(uid, 'command'):
            bot.reply_to(message, "⏳ **Too many requests!** Please slow down.", parse_mode="Markdown")
            return
        return func(message, *args, **kwargs)
    return wrapper

def rate_limit_callback(func):
    @wraps(func)
    def wrapper(call, *args, **kwargs):
        uid = call.from_user.id
        if not rate_limiter.is_allowed(uid, 'callback'):
            bot.answer_callback_query(call.id, "⏳ Too many requests! Slow down.")
            return
        return func(call, *args, **kwargs)
    return wrapper

# ==================== DATABASE MANAGER ====================
def get_db():
    db = sqlite3.connect(Config.DB_NAME, timeout=10, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA journal_mode = WAL")
    return db

def init_db():
    with get_db() as conn:
        c = conn.cursor()
        # Users table
        c.execute('''CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            last_name TEXT,
            expiry TEXT,
            file_limit INTEGER DEFAULT 0,
            is_prime INTEGER DEFAULT 0,
            join_date TEXT,
            auto_restart INTEGER DEFAULT 0,
            notifications INTEGER DEFAULT 1,
            banned INTEGER DEFAULT 0,
            total_deployments INTEGER DEFAULT 0,
            last_active TEXT,
            notes TEXT
        )''')
        # Keys table
        c.execute('''CREATE TABLE IF NOT EXISTS keys (
            key TEXT PRIMARY KEY,
            duration_days INTEGER,
            file_limit INTEGER,
            created_date TEXT,
            created_by INTEGER,
            used_by INTEGER,
            used_date TEXT
        )''')
        # Deployments table
        c.execute('''CREATE TABLE IF NOT EXISTS deployments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            bot_name TEXT,
            filename TEXT,
            pid INTEGER,
            container_id TEXT,
            start_time TEXT,
            status TEXT,
            cpu_usage REAL,
            ram_usage REAL,
            auto_restart INTEGER DEFAULT 0,
            env_vars TEXT DEFAULT '{}',
            last_restart TEXT,
            error_count INTEGER DEFAULT 0,
            total_uptime INTEGER DEFAULT 0,
            FOREIGN KEY(user_id) REFERENCES users(id) ON DELETE CASCADE
        )''')
        # Logs table
        c.execute('''CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            bot_id INTEGER,
            action TEXT,
            timestamp TEXT,
            details TEXT
        )''')
        # Resource history
        c.execute('''CREATE TABLE IF NOT EXISTS resource_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            bot_id INTEGER,
            cpu REAL,
            ram REAL,
            timestamp TEXT
        )''')
        # Notifications
        c.execute('''CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            message TEXT,
            read INTEGER DEFAULT 0,
            created TEXT
        )''')
        # Banned users
        c.execute('''CREATE TABLE IF NOT EXISTS banned_users (
            user_id INTEGER PRIMARY KEY,
            reason TEXT,
            banned_by INTEGER,
            banned_date TEXT
        )''')
        # Add missing columns if upgrading
        try:
            c.execute("SELECT env_vars FROM deployments LIMIT 1")
        except sqlite3.OperationalError:
            c.execute("ALTER TABLE deployments ADD COLUMN env_vars TEXT DEFAULT '{}'")
        
        # Admin user
        join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        c.execute("INSERT OR IGNORE INTO users (id, username, expiry, file_limit, is_prime, join_date, notifications) VALUES (?, ?, ?, ?, ?, ?, ?)",
                  (Config.ADMIN_ID, 'admin', None, 999, 1, join_date, 1))
        conn.commit()
        logger.info("Database initialized/upgraded successfully.")

init_db()

# ==================== CACHE ====================
class Cache:
    def __init__(self, ttl=60):
        self.cache = {}
        self.ttl = ttl
        self.lock = threading.Lock()
    
    def get(self, key):
        with self.lock:
            if key in self.cache:
                value, timestamp = self.cache[key]
                if time.time() - timestamp < self.ttl:
                    return value
                else:
                    del self.cache[key]
            return None
    
    def set(self, key, value):
        with self.lock:
            self.cache[key] = (value, time.time())
    
    def delete(self, key):
        with self.lock:
            if key in self.cache:
                del self.cache[key]

user_cache = Cache(ttl=300)
bot_cache = Cache(ttl=60)

# ==================== SYSTEM MONITORING ====================
try:
    import psutil
    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False
    logger.warning("psutil not installed. Using dummy stats.")

def get_system_stats():
    if PSUTIL_AVAILABLE:
        try:
            cpu = psutil.cpu_percent(interval=0.1)
            ram = psutil.virtual_memory().percent
            disk = psutil.disk_usage('/').percent
            net = psutil.net_io_counters()
            return {
                'cpu_percent': cpu,
                'ram_percent': ram,
                'disk_percent': disk,
                'bytes_sent': net.bytes_sent,
                'bytes_recv': net.bytes_recv,
                'uptime': time.time() - psutil.boot_time()
            }
        except:
            pass
    return {'cpu_percent': 0, 'ram_percent': 0, 'disk_percent': 0, 'bytes_sent': 0, 'bytes_recv': 0, 'uptime': 0}

def get_process_stats(pid):
    if not pid or pid <= 0:
        return None
    try:
        if PSUTIL_AVAILABLE:
            proc = psutil.Process(pid)
            with proc.oneshot():
                cpu = proc.cpu_percent(interval=0.1)
                mem = proc.memory_info().rss / 1024 / 1024
                create_time = proc.create_time()
                uptime = time.time() - create_time
                return {
                    'running': proc.is_running(),
                    'cpu': cpu,
                    'ram': mem,
                    'uptime': uptime,
                    'status': proc.status()
                }
        else:
            os.kill(pid, 0)
            return {'running': True, 'cpu': 0, 'ram': 0, 'uptime': 0}
    except (psutil.NoSuchProcess, ProcessLookupError):
        return {'running': False, 'cpu': 0, 'ram': 0, 'uptime': 0}
    except Exception as e:
        logger.error(f"Process {pid} check error: {e}")
        return None

# ==================== DOCKER ====================
try:
    import docker
    docker_available = Config.USE_DOCKER and docker.from_env().ping()
except:
    docker_available = False
    logger.info("Docker not available. Using subprocess with resource limits.")

def get_docker_stats(container_id):
    if not docker_available:
        return {'running': False, 'cpu': 0, 'ram': 0, 'uptime': 0}
    try:
        client = docker.from_env()
        container = client.containers.get(container_id)
        stats = container.stats(stream=False)
        cpu_delta = stats['cpu_stats']['cpu_usage']['total_usage'] - stats['precpu_stats']['cpu_usage']['total_usage']
        system_delta = stats['cpu_stats']['system_cpu_usage'] - stats['precpu_stats']['system_cpu_usage']
        cpu_percent = 0.0
        if system_delta > 0 and cpu_delta > 0:
            cpu_percent = (cpu_delta / system_delta) * 100.0 * stats['cpu_stats']['online_cpus']
        mem_usage = stats['memory_stats']['usage'] / 1024 / 1024 if 'usage' in stats['memory_stats'] else 0
        return {
            'running': container.status == 'running',
            'cpu': cpu_percent,
            'ram': mem_usage,
            'uptime': (datetime.now() - container.attrs['State']['StartedAt']).total_seconds() if container.status == 'running' else 0
        }
    except:
        return {'running': False, 'cpu': 0, 'ram': 0, 'uptime': 0}

# ==================== BOT RUNNER ====================
class BotRunner:
    @staticmethod
    def run(user_id, bot_id, filename, bot_name, auto_restart=False, env_vars=None):
        file_path = project_path / filename
        if not file_path.exists():
            raise FileNotFoundError(f"File {filename} not found")
        
        with get_db() as conn:
            c = conn.cursor()
            count = c.execute("SELECT COUNT(*) FROM deployments WHERE user_id=? AND status='Running'", (user_id,)).fetchone()[0]
            user = get_user(user_id)
            max_processes = Config.MAX_PROCESSES if not user or not user['is_prime'] else Config.MAX_PROCESSES * 2
            if count >= max_processes:
                raise Exception(f"Maximum running bots limit reached ({max_processes})")
        
        if docker_available:
            return BotRunner._run_docker(user_id, bot_id, file_path, bot_name, auto_restart, env_vars)
        else:
            return BotRunner._run_subprocess(user_id, bot_id, file_path, bot_name, auto_restart, env_vars)
    
    @staticmethod
    def _run_subprocess(user_id, bot_id, file_path, bot_name, auto_restart, env_vars):
        try:
            if hasattr(resource, 'RLIMIT_CPU'):
                try:
                    resource.setrlimit(resource.RLIMIT_CPU, (300, 300))
                except:
                    pass
            if hasattr(resource, 'RLIMIT_AS'):
                try:
                    mem_limit = Config.MAX_RAM_MB * 1024 * 1024
                    resource.setrlimit(resource.RLIMIT_AS, (mem_limit, -1))
                except:
                    pass
            
            env = os.environ.copy()
            if env_vars:
                env.update(json.loads(env_vars))
            
            proc = subprocess.Popen(
                ['python', str(file_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                preexec_fn=os.setsid,
                env=env
            )
            logger.info(f"Bot {bot_name} (PID: {proc.pid}) started for user {user_id}")
            return {
                'pid': proc.pid,
                'container_id': None,
                'start_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'status': 'Running'
            }
        except Exception as e:
            logger.exception(f"Subprocess run failed: {e}")
            raise
    
    @staticmethod
    def _run_docker(user_id, bot_id, file_path, bot_name, auto_restart, env_vars):
        client = docker.from_env()
        container_name = f"bot_{user_id}_{bot_id}_{uuid.uuid4().hex[:8]}"
        try:
            env_list = []
            if env_vars:
                env_dict = json.loads(env_vars)
                env_list = [f"{k}={v}" for k, v in env_dict.items()]
            container = client.containers.run(
                image=Config.DOCKER_IMAGE,
                command=f"python /app/{file_path.name}",
                volumes={str(file_path.parent): {'bind': '/app', 'mode': 'ro'}},
                name=container_name,
                detach=True,
                mem_limit=f"{Config.MAX_RAM_MB}m",
                cpu_period=100000,
                cpu_quota=int(Config.MAX_CPU_PERCENT * 1000),
                environment=env_list,
                network_disabled=False,
                remove=True
            )
            logger.info(f"Bot {bot_name} (Container: {container.id}) started for user {user_id}")
            return {
                'pid': None,
                'container_id': container.id,
                'start_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'status': 'Running'
            }
        except Exception as e:
            logger.exception(f"Docker run failed: {e}")
            raise
    
    @staticmethod
    def stop(pid, container_id):
        if container_id and docker_available:
            try:
                client = docker.from_env()
                container = client.containers.get(container_id)
                container.stop(timeout=5)
                logger.info(f"Container {container_id} stopped")
                return True
            except:
                return False
        elif pid:
            try:
                os.killpg(os.getpgid(pid), signal.SIGTERM)
                return True
            except:
                try:
                    os.kill(pid, signal.SIGTERM)
                    return True
                except:
                    pass
        return False

# ==================== BOT SUPERVISOR ====================
class BotSupervisor(threading.Thread):
    def __init__(self, interval=30):
        super().__init__()
        self.interval = interval
        self.daemon = True
    
    def run(self):
        while True:
            try:
                self._check_bots()
                self._collect_resource_stats()
                self._clean_old_logs()
                self._check_expiry_notifications()
            except Exception as e:
                logger.exception(f"Supervisor error: {e}")
            time.sleep(self.interval)
    
    def _check_bots(self):
        with get_db() as conn:
            c = conn.cursor()
            running_bots = c.execute(
                "SELECT id, user_id, filename, pid, container_id, auto_restart, error_count FROM deployments WHERE status='Running'"
            ).fetchall()
            for bot in running_bots:
                bot_id, user_id, filename, pid, container_id, auto_restart, error_count = bot
                if container_id and docker_available:
                    stats = get_docker_stats(container_id)
                    running = stats['running']
                else:
                    stats = get_process_stats(pid)
                    running = stats['running'] if stats else False
                
                if not running:
                    error_count = error_count + 1
                    c.execute("UPDATE deployments SET status='Crashed', error_count=? WHERE id=?", (error_count, bot_id))
                    send_notification(user_id, f"🤖 Your bot '{get_bot_name(bot_id)}' has crashed!")
                    if auto_restart and error_count < 5:
                        logger.info(f"Auto-restarting bot {bot_id} for user {user_id}")
                        self._restart_bot(bot_id, user_id, filename)
            conn.commit()
    
    def _restart_bot(self, bot_id, user_id, filename):
        with get_db() as conn:
            c = conn.cursor()
            bot_info = c.execute("SELECT bot_name, auto_restart, env_vars FROM deployments WHERE id=?", (bot_id,)).fetchone()
            if bot_info:
                bot_name = bot_info[0]
                auto_restart = bot_info[1]
                env_vars = bot_info[2]
                try:
                    runner = BotRunner.run(user_id, bot_id, filename, bot_name, auto_restart, env_vars)
                    if runner:
                        c.execute("UPDATE deployments SET pid=?, container_id=?, start_time=?, status=?, last_restart=? WHERE id=?",
                                  (runner.get('pid'), runner.get('container_id'), runner['start_time'], 'Running', runner['start_time'], bot_id))
                        conn.commit()
                        send_notification(user_id, f"✅ Your bot '{bot_name}' has been restarted automatically.")
                except Exception as e:
                    logger.error(f"Restart failed for bot {bot_id}: {e}")
                    c.execute("UPDATE deployments SET status='Crashed' WHERE id=?", (bot_id,))
                    conn.commit()
    
    def _collect_resource_stats(self):
        with get_db() as conn:
            c = conn.cursor()
            bots = c.execute("SELECT id, pid, container_id FROM deployments WHERE status='Running'").fetchall()
            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            for bot in bots:
                bot_id, pid, container_id = bot
                if container_id and docker_available:
                    stats = get_docker_stats(container_id)
                    cpu, ram = stats['cpu'], stats['ram']
                else:
                    stats = get_process_stats(pid)
                    cpu, ram = (stats['cpu'], stats['ram']) if stats else (0,0)
                c.execute("INSERT INTO resource_history (bot_id, cpu, ram, timestamp) VALUES (?, ?, ?, ?)",
                          (bot_id, cpu, ram, timestamp))
            conn.commit()
    
    def _clean_old_logs(self):
        with get_db() as conn:
            c = conn.cursor()
            week_ago = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d %H:%M:%S')
            c.execute("DELETE FROM resource_history WHERE timestamp < ?", (week_ago,))
            c.execute("DELETE FROM logs WHERE timestamp < ?", (week_ago,))
            conn.commit()
    
    def _check_expiry_notifications(self):
        if not Config.ENABLE_NOTIFICATIONS:
            return
        with get_db() as conn:
            c = conn.cursor()
            threshold = (datetime.now() + timedelta(days=3)).strftime('%Y-%m-%d %H:%M:%S')
            users = c.execute("SELECT id, expiry FROM users WHERE is_prime=1 AND expiry IS NOT NULL AND expiry <= ?", (threshold,)).fetchall()
            for user_id, expiry in users:
                last = c.execute("SELECT timestamp FROM logs WHERE user_id=? AND action='expiry_notification' ORDER BY timestamp DESC LIMIT 1", (user_id,)).fetchone()
                if not last or (datetime.now() - datetime.strptime(last[0], '%Y-%m-%d %H:%M:%S')).days >= 1:
                    send_notification(user_id, f"⚠️ Your Prime membership expires on {expiry}. Renew now!")
                    c.execute("INSERT INTO logs (user_id, action, timestamp, details) VALUES (?, ?, ?, ?)",
                              (user_id, 'expiry_notification', datetime.now().strftime('%Y-%m-%d %H:%M:%S'), expiry))
            conn.commit()

supervisor = BotSupervisor()
supervisor.start()
logger.info("Enhanced Bot supervisor started.")

# ==================== UTILITY FUNCTIONS ====================
def get_user(user_id, use_cache=True):
    if use_cache:
        cached = user_cache.get(f"user_{user_id}")
        if cached:
            return cached
    with get_db() as conn:
        c = conn.cursor()
        user = c.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
    if user and use_cache:
        user_cache.set(f"user_{user_id}", dict(user))
    return dict(user) if user else None

def get_bot(bot_id):
    cached = bot_cache.get(f"bot_{bot_id}")
    if cached:
        return cached
    with get_db() as conn:
        c = conn.cursor()
        bot = c.execute("SELECT * FROM deployments WHERE id=?", (bot_id,)).fetchone()
    if bot:
        bot_cache.set(f"bot_{bot_id}", dict(bot))
    return dict(bot) if bot else None

def get_bot_name(bot_id):
    bot = get_bot(bot_id)
    return bot['bot_name'] if bot else 'Unknown'

def is_prime(user_id):
    user = get_user(user_id)
    if not user or user.get('banned', 0):
        return False
    if user['expiry']:
        try:
            expiry = datetime.strptime(user['expiry'], '%Y-%m-%d %H:%M:%S')
            return expiry > datetime.now()
        except:
            pass
    return False

def is_admin(user_id):
    return user_id == Config.ADMIN_ID

def is_banned(user_id):
    user = get_user(user_id)
    return user and user.get('banned', 0) == 1

def get_user_bots(user_id):
    with get_db() as conn:
        c = conn.cursor()
        bots = c.execute(
            "SELECT id, bot_name, filename, pid, start_time, status FROM deployments WHERE user_id=?",
            (user_id,)
        ).fetchall()
    return [dict(b) for b in bots]

def log_action(user_id, action, details=None):
    with get_db() as conn:
        c = conn.cursor()
        c.execute("INSERT INTO logs (user_id, action, timestamp, details) VALUES (?, ?, ?, ?)",
                  (user_id, action, datetime.now().strftime('%Y-%m-%d %H:%M:%S'), details))
        conn.commit()

def send_notification(user_id, message):
    user = get_user(user_id)
    if not user or not user.get('notifications', 1):
        return
    try:
        bot.send_message(user_id, message, parse_mode="Markdown")
        with get_db() as conn:
            c = conn.cursor()
            c.execute("INSERT INTO notifications (user_id, message, created) VALUES (?, ?, ?)",
                      (user_id, message, datetime.now().strftime('%Y-%m-%d %H:%M:%S')))
            conn.commit()
    except Exception as e:
        logger.error(f"Failed to send notification to {user_id}: {e}")

def backup_database():
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    backup_file = backup_path / f"backup_{timestamp}.zip"
    with zipfile.ZipFile(backup_file, 'w') as zf:
        zf.write(Config.DB_NAME, arcname=Config.DB_NAME)
        for file in project_path.glob('*'):
            if file.is_file():
                zf.write(file, arcname=f"projects/{file.name}")
    logger.info(f"Backup created: {backup_file}")
    return backup_file

def create_progress_bar(percentage, width=10):
    filled = int(percentage / (100 / width))
    return "█" * filled + "░" * (width - filled)

def safe_edit_message_text(chat_id, message_id, text, reply_markup=None, parse_mode=None):
    try:
        bot.edit_message_text(text, chat_id, message_id, reply_markup=reply_markup, parse_mode=parse_mode)
        return message_id
    except Exception as e:
        logger.warning(f"Edit message failed: {e}. Sending new message.")
        msg = bot.send_message(chat_id, text, reply_markup=reply_markup, parse_mode=parse_mode)
        return msg.message_id

def generate_random_key(prefix="PRIME-"):
    random_chars = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', k=10))
    return f"{prefix}{random_chars}"

def scan_file_for_malware(file_path):
    suspicious_patterns = [
        r'os\.system\(',
        r'subprocess\.',
        r'exec\(',
        r'eval\(',
        r'__import__\(',
        r'socket\.',
        r'requests\.get\(',
        r'urllib\.',
        r'base64\.b64decode',
        r'open\(.+,\s*[\'"]w[\'"]\)',
    ]
    try:
        content = file_path.read_text(errors='ignore')
        for pattern in suspicious_patterns:
            if re.search(pattern, content):
                return False, f"Suspicious code detected: {pattern}"
        return True, "Clean"
    except Exception as e:
        return False, f"Scan failed: {e}"

# ==================== AUTO‑EXPORT LOAD MONITOR ====================
class LoadMonitor(threading.Thread):
    def __init__(self, interval=60):
        super().__init__()
        self.interval = interval
        self.daemon = True
        self.cpu_history = deque(maxlen=10)  # last 10 samples
        self.exported = False  # prevent repeated exports
    
    def run(self):
        if not Config.AUTO_EXPORT_ENABLED:
            return
        while True:
            try:
                stats = get_system_stats()
                cpu = stats['cpu_percent']
                self.cpu_history.append(cpu)
                
                # Check condition: below threshold and decreasing trend
                if len(self.cpu_history) >= 5 and not self.exported:
                    avg_old = sum(list(self.cpu_history)[:3]) / 3
                    avg_new = sum(list(self.cpu_history)[-3:]) / 3
                    if cpu < Config.AUTO_EXPORT_CPU_THRESHOLD and avg_new < avg_old:
                        logger.info("Auto‑export triggered: CPU below 50% and decreasing.")
                        self.exported = True
                        self._auto_export()
            except Exception as e:
                logger.exception(f"LoadMonitor error: {e}")
            time.sleep(self.interval)
    
    def _auto_export(self):
        """Zip all project files and send to admin."""
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            zip_name = f"auto_export_{timestamp}.zip"
            zip_path = backup_path / zip_name
            with zipfile.ZipFile(zip_path, 'w') as zf:
                for file in project_path.glob('*'):
                    if file.is_file():
                        zf.write(file, arcname=file.name)
            # Send to admin
            with open(zip_path, 'rb') as f:
                bot.send_document(
                    Config.ADMIN_ID,
                    f,
                    caption=f"📦 **Auto‑Export Completed**\nTime: {timestamp}\nCPU: {self.cpu_history[-1]:.1f}%",
                    parse_mode="Markdown"
                )
            logger.info(f"Auto‑export sent to admin: {zip_name}")
            
            # Optionally stop all bots
            if Config.AUTO_EXPORT_STOP_BOTS:
                with get_db() as conn:
                    c = conn.cursor()
                    running = c.execute("SELECT id, pid, container_id FROM deployments WHERE status='Running'").fetchall()
                    for bot in running:
                        BotRunner.stop(bot['pid'], bot['container_id'])
                        c.execute("UPDATE deployments SET status='Stopped' WHERE id=?", (bot['id'],))
                    conn.commit()
                bot.send_message(Config.ADMIN_ID, "🛑 All bots have been stopped as per auto‑export policy.")
        except Exception as e:
            logger.exception("Auto‑export failed")
            bot.send_message(Config.ADMIN_ID, f"❌ Auto‑export failed: {str(e)}")

load_monitor = LoadMonitor()
load_monitor.start()
logger.info("LoadMonitor started for auto‑export.")

# ==================== SHUTDOWN NOTIFICATIONS ====================
def shutdown_notifier():
    """Send notifications when the bot is about to shut down."""
    logger.info("Shutdown signal received – sending notifications.")
    if Config.SHUTDOWN_NOTIFY_ADMIN:
        try:
            bot.send_message(Config.ADMIN_ID, "⚠️ **Bot is shutting down.**", parse_mode="Markdown")
        except:
            pass
    if Config.SHUTDOWN_NOTIFY_USERS:
        with get_db() as conn:
            c = conn.cursor()
            users = c.execute("SELECT id FROM users WHERE notifications=1 AND banned=0").fetchall()
            for user in users:
                try:
                    bot.send_message(user['id'], "⚠️ **The hosting service is restarting. Your bots will be back online shortly.**", parse_mode="Markdown")
                    time.sleep(0.05)
                except:
                    pass
    logger.info("Shutdown notifications sent.")

atexit.register(shutdown_notifier)
signal.signal(signal.SIGTERM, lambda sig, frame: shutdown_notifier() or sys.exit(0))
signal.signal(signal.SIGINT, lambda sig, frame: shutdown_notifier() or sys.exit(0))

# ==================== KEYBOARD MENUS (ENGLISH) ====================
def main_menu(user_id):
    markup = types.InlineKeyboardMarkup(row_width=2)
    user = get_user(user_id)
    if not user or is_banned(user_id):
        return markup
    
    prime = is_prime(user_id)
    if not prime:
        markup.add(types.InlineKeyboardButton("🔑 Activate Prime", callback_data="activate_prime"))
        markup.add(types.InlineKeyboardButton("ℹ️ Prime Features", callback_data="prime_info"))
    else:
        markup.add(
            types.InlineKeyboardButton("📤 Upload Bot", callback_data='upload'),
            types.InlineKeyboardButton("🤖 My Bots", callback_data='my_bots')
        )
        markup.add(
            types.InlineKeyboardButton("🚀 Deploy New", callback_data='deploy_new'),
            types.InlineKeyboardButton("📊 Dashboard", callback_data='dashboard')
        )
    markup.add(
        types.InlineKeyboardButton("⚙️ Settings", callback_data='settings'),
        types.InlineKeyboardButton("🆘 Help", callback_data='help')
    )
    if is_admin(user_id):
        markup.add(types.InlineKeyboardButton("👑 Admin Panel", callback_data='admin_panel'))
    return markup

def admin_menu():
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("🎫 Generate Key", callback_data="gen_key"),
        types.InlineKeyboardButton("👥 All Users", callback_data="all_users"),
        types.InlineKeyboardButton("🤖 All Bots", callback_data="all_bots"),
        types.InlineKeyboardButton("📈 Statistics", callback_data="stats"),
        types.InlineKeyboardButton("⚙️ Maintenance", callback_data="maintenance"),
        types.InlineKeyboardButton("💾 Backup", callback_data="backup_admin"),
        types.InlineKeyboardButton("📢 Broadcast", callback_data="broadcast"),
        types.InlineKeyboardButton("🚫 Ban User", callback_data="ban_user"),
        types.InlineKeyboardButton("🔧 System Config", callback_data="system_config"),
        types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main")
    )
    return markup

# ==================== COMMAND HANDLERS ====================
@bot.message_handler(commands=['start'])
@rate_limit
def welcome(message):
    uid = message.from_user.id
    username = message.from_user.username or "User"
    first_name = message.from_user.first_name or ""
    last_name = message.from_user.last_name or ""
    
    if is_banned(uid):
        bot.send_message(message.chat.id, "⛔ **You are banned!** Access denied.", parse_mode="Markdown")
        return
    
    if Config.MAINTENANCE and not is_admin(uid):
        bot.send_message(message.chat.id, "🛠 **System Maintenance**\n\nWe are upgrading. Please try later.", parse_mode="Markdown")
        return
    
    user = get_user(uid)
    if not user:
        with get_db() as conn:
            c = conn.cursor()
            join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            c.execute("INSERT OR IGNORE INTO users (id, username, first_name, last_name, expiry, file_limit, is_prime, join_date, notifications) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                      (uid, username, first_name, last_name, None, 0, 0, join_date, 1))
            conn.commit()
        user_cache.delete(f"user_{uid}")
        user = get_user(uid)
    
    with get_db() as conn:
        c = conn.cursor()
        c.execute("UPDATE users SET last_active=? WHERE id=?", (datetime.now().strftime('%Y-%m-%d %H:%M:%S'), uid))
        conn.commit()
    
    status = "PRIME 👑" if is_prime(uid) else "FREE 🆓"
    expiry = user['expiry'] if user['expiry'] else "Not Activated"
    
    text = f"""
🤖 **UNIQUE HOST BD v3.0**
DEV: TEAMZQ © COPYRIGHT ❌ 
HOST: Asia 🌏 | Data: Orange 🍊 
━━━━━━━━━━━━━━━━━━━━━━━━
👤 **User:** @{username}
🆔 **ID:** `{uid}`
💎 **Status:** {status}
📅 **Join Date:** {user['join_date']}
━━━━━━━━━━━━━━━━━━━━━━━━
📊 **Account Details:**
• Plan: {'PRIME' if is_prime(uid) else 'Free'}
• File Limit: `{user['file_limit']}` files
• Expiry: {expiry}
━━━━━━━━━━━━━━━━━━━━━━━━
"""
    bot.send_message(message.chat.id, text, reply_markup=main_menu(uid), parse_mode="Markdown")
    log_action(uid, 'start')
    logger.info(f"User {uid} started bot.")

@bot.message_handler(commands=['admin'])
@rate_limit
def admin_command(message):
    uid = message.from_user.id
    if is_admin(uid):
        admin_panel(message)
    else:
        bot.reply_to(message, "⛔ **Access Denied!**", parse_mode="Markdown")

def admin_panel(message):
    text = "👑 **Admin Control Panel**\n━━━━━━━━━━━━━━━━━━━━\nManage system, users, keys and more."
    bot.send_message(message.chat.id, text, reply_markup=admin_menu(), parse_mode="Markdown")

@bot.message_handler(commands=['help'])
@rate_limit
def help_command(message):
    text = """
🆘 **Help & Guide**
━━━━━━━━━━━━━━━━━━━━
🔹 **Upload Bot:** /start → Upload Bot
🔹 **Deploy:** After upload, click Deploy
🔹 **Activate Prime:** /start → Activate Prime
🔹 **My Bots:** /start → My Bots
🔹 **Admin:** Restricted
━━━━━━━━━━━━━━━━━━━━
📌 **Details:** @q1_host_bot
"""
    bot.send_message(message.chat.id, text, parse_mode="Markdown")

# ==================== CALLBACK HANDLERS ====================
@bot.callback_query_handler(func=lambda call: True)
@rate_limit_callback
def callback_manager(call):
    uid = call.from_user.id
    mid = call.message.message_id
    chat_id = call.message.chat.id
    
    if is_banned(uid) and call.data != "banned_info":
        bot.answer_callback_query(call.id, "⛔ You are banned!", show_alert=True)
        return
    
    try:
        # Pagination
        if call.data.startswith("users_page_"):
            page = int(call.data.split("_")[2])
            show_all_users(call, page)
            return
        elif call.data.startswith("bots_page_"):
            page = int(call.data.split("_")[2])
            show_all_bots_admin(call, page)
            return
        elif call.data.startswith("user_bots_"):
            target_uid = int(call.data.split("_")[2])
            show_user_bots_admin(call, target_uid)
            return
        
        if call.data == "activate_prime":
            msg = safe_edit_message_text(chat_id, mid, """
🔑 **ACTIVATE PRIME PASS**
━━━━━━━━━━━━━━━━━━━━
Enter your activation key.
Format: `PRIME-XXXXXXXXXX`
━━━━━━━━━━━━━━━━━━━━
            """, parse_mode="Markdown")
            bot.register_next_step_handler_by_chat_id(chat_id, process_key_step, msg)
        
        elif call.data == "upload":
            if not is_prime(uid):
                bot.answer_callback_query(call.id, "⚠️ Prime feature! Activate Prime first.")
                return
            msg = safe_edit_message_text(chat_id, mid, """
📤 **UPLOAD BOT FILE**
━━━━━━━━━━━━━━━━━━━━
Send your Python (.py or .zip) file.
• Max size: {}MB
• Extensions: .py, .zip
━━━━━━━━━━━━━━━━━━━━
            """.format(Config.MAX_FILE_SIZE_MB_PRIME if is_prime(uid) else Config.MAX_FILE_SIZE_MB), parse_mode="Markdown")
            bot.register_next_step_handler_by_chat_id(chat_id, upload_file_step, msg)
        
        elif call.data == "deploy_new":
            if not is_prime(uid):
                bot.answer_callback_query(call.id, "⚠️ Prime feature!")
                return
            show_available_files(call)
        
        elif call.data == "my_bots":
            show_my_bots(call)
        
        elif call.data == "dashboard":
            show_dashboard(call)
        
        elif call.data == "settings":
            show_settings(call)
        
        elif call.data == "help":
            help_command(call.message)
            bot.answer_callback_query(call.id)
        
        elif call.data == "admin_panel":
            if is_admin(uid):
                admin_panel_callback(call)
            else:
                bot.answer_callback_query(call.id, "⛔ Admin only!")
        
        elif call.data == "gen_key":
            if is_admin(uid):
                gen_key_step1(call)
            else:
                bot.answer_callback_query(call.id, "⛔ Admin only!")
        
        elif call.data == "all_users":
            if is_admin(uid):
                show_all_users(call, page=0)
        
        elif call.data == "all_bots":
            if is_admin(uid):
                show_all_bots_admin(call, page=0)
        
        elif call.data == "stats":
            if is_admin(uid):
                show_admin_stats(call)
        
        elif call.data == "maintenance":
            if is_admin(uid):
                toggle_maintenance(call)
        
        elif call.data == "backup_admin":
            if is_admin(uid):
                create_backup(call)
        
        elif call.data == "broadcast":
            if is_admin(uid):
                ask_broadcast(call)
        
        elif call.data == "ban_user":
            if is_admin(uid):
                ask_ban_user(call)
        
        elif call.data == "system_config":
            if is_admin(uid):
                show_system_config(call)
        
        elif call.data.startswith("bot_"):
            bot_id = call.data.split("_")[1]
            show_bot_details(call, bot_id)
        
        elif call.data.startswith("deploy_"):
            filename = call.data.split("_")[1]
            start_deployment(call, filename)
        
        elif call.data.startswith("stop_"):
            bot_id = call.data.split("_")[1]
            stop_bot(call, bot_id)
        
        elif call.data.startswith("start_"):
            bot_id = call.data.split("_")[1]
            start_stopped_bot(call, bot_id)
        
        elif call.data.startswith("restart_"):
            bot_id = call.data.split("_")[1]
            restart_bot(call, bot_id)
        
        elif call.data.startswith("delete_"):
            bot_id = call.data.split("_")[1]
            ask_delete_bot(call, bot_id)
        
        elif call.data.startswith("rename_"):
            bot_id = call.data.split("_")[1]
            ask_rename_bot(call, bot_id)
        
        elif call.data.startswith("logs_"):
            bot_id = call.data.split("_")[1]
            show_bot_logs(call, bot_id)
        
        elif call.data.startswith("download_"):
            bot_id = call.data.split("_")[1]
            download_bot_source(call, bot_id)
        
        elif call.data == "install_libs":
            ask_for_libraries(call)
        
        elif call.data == "back_main":
            welcome(call.message)
        
        elif call.data == "prime_info":
            show_prime_info(call)
        
        elif call.data == "notif_settings":
            toggle_notifications(call)
        
        elif call.data == "auto_restart_toggle":
            toggle_auto_restart(call)
        
        elif call.data == "banned_info":
            bot.answer_callback_query(call.id, "⛔ You are banned. Contact admin.", show_alert=True)
        
        elif call.data == "confirm_delete_bot":
            if hasattr(bot, 'delete_context') and bot.delete_context.get(chat_id):
                bot_id = bot.delete_context[chat_id]
                delete_bot(call, bot_id)
            else:
                bot.answer_callback_query(call.id, "❌ Context lost. Try again.")
        
        elif call.data == "cancel_delete":
            if hasattr(bot, 'delete_context'):
                bot.delete_context.pop(chat_id, None)
            bot.answer_callback_query(call.id, "✅ Deletion cancelled.")
            show_my_bots(call)
        
        else:
            bot.answer_callback_query(call.id, "⚠️ Unknown command.")
    
    except Exception as e:
        logger.exception(f"Callback error: {call.data}")
        bot.answer_callback_query(call.id, "⚠️ Error occurred!")
        safe_edit_message_text(chat_id, mid, f"❌ **Error:** {str(e)[:50]}...", parse_mode="Markdown")

# ==================== ADMIN USER BOTS VIEW ====================
def show_user_bots_admin(call, target_uid):
    """Admin views all bots of a specific user with download option."""
    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "⛔ Admin only!")
        return
    
    user = get_user(target_uid)
    if not user:
        bot.answer_callback_query(call.id, "❌ User not found.")
        return
    
    bots = get_user_bots(target_uid)
    if not bots:
        text = f"👤 **User:** @{user['username']} (ID: `{target_uid}`)\nNo bots found."
        safe_edit_message_text(call.message.chat.id, call.message.message_id, text, parse_mode="Markdown")
        return
    
    text = f"👤 **User:** @{user['username']} (ID: `{target_uid}`)\n━━━━━━━━━━━━━━━━━━━━\n**Bots:**\n"
    markup = types.InlineKeyboardMarkup(row_width=1)
    for bot in bots:
        status_icon = "🟢" if bot['status'] == "Running" else "🔴"
        text += f"\n{status_icon} **{bot['bot_name']}** – `{bot['status']}`"
        # Add a button to download the source file
        markup.add(types.InlineKeyboardButton(f"📥 Download {bot['bot_name']}", callback_data=f"download_{bot['id']}"))
    markup.add(types.InlineKeyboardButton("🔙 Back to Users", callback_data="all_users"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def download_bot_source(call, bot_id):
    """Admin downloads the source file of a specific bot."""
    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "⛔ Admin only!")
        return
    
    bot_info = get_bot(bot_id)
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found.")
        return
    
    filename = bot_info['filename']
    file_path = project_path / filename
    if not file_path.exists():
        bot.answer_callback_query(call.id, "❌ Source file missing.")
        return
    
    try:
        with open(file_path, 'rb') as f:
            bot.send_document(
                call.message.chat.id,
                f,
                caption=f"📦 **Source Code**\nBot: {bot_info['bot_name']}\nUser ID: {bot_info['user_id']}",
                parse_mode="Markdown"
            )
        bot.answer_callback_query(call.id, "✅ File sent.")
    except Exception as e:
        bot.answer_callback_query(call.id, f"❌ Error: {str(e)[:30]}")

# ==================== STEP FUNCTIONS ====================
def gen_key_step1(call):
    msg = safe_edit_message_text(call.message.chat.id, call.message.message_id, """
🎫 **GENERATE PRIME KEY**
━━━━━━━━━━━━━━━━━━━━
Step 1/3: Enter duration in days
Example: 7, 30, 90, 365
━━━━━━━━━━━━━━━━━━━━
    """, parse_mode="Markdown")
    bot.register_next_step_handler_by_chat_id(call.message.chat.id, gen_key_step2, msg)

def gen_key_step2(message, old_mid):
    try:
        days = int(message.text.strip())
        if days <= 0:
            raise ValueError
        bot.delete_message(message.chat.id, message.message_id)
        msg = bot.send_message(message.chat.id, f"""
🎫 **GENERATE PRIME KEY**
━━━━━━━━━━━━━━━━━━━━
Step 2/3: Duration set to **{days} days**

Now enter file access limit
Example: 3, 5, 10 (0 = unlimited)
━━━━━━━━━━━━━━━━━━━━
        """, parse_mode="Markdown")
        bot.register_next_step_handler(msg, gen_key_step3, days)
    except:
        bot.send_message(message.chat.id, "❌ Invalid input! Please enter a valid number.")

def gen_key_step3(message, days):
    try:
        limit = int(message.text.strip())
        if limit < 0:
            raise ValueError
        bot.delete_message(message.chat.id, message.message_id)
        key = generate_random_key()
        created_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        with get_db() as conn:
            c = conn.cursor()
            c.execute("INSERT INTO keys (key, duration_days, file_limit, created_date, created_by) VALUES (?, ?, ?, ?, ?)",
                      (key, days, limit, created_date, message.from_user.id))
            conn.commit()
        response = f"""
✅ **KEY GENERATED**
━━━━━━━━━━━━━━━━━━━━
🔑 **Key:** `{key}`
⏰ **Duration:** {days} days
📦 **File Limit:** {limit} files
📅 **Created:** {created_date}
━━━━━━━━━━━━━━━━━━━━
        """
        bot.send_message(message.chat.id, response, parse_mode="Markdown")
        log_action(message.from_user.id, 'gen_key', key)
    except:
        bot.send_message(message.chat.id, "❌ Invalid input!")

def upload_file_step(message, old_mid):
    uid = message.from_user.id
    chat_id = message.chat.id
    
    if not is_prime(uid):
        safe_edit_message_text(chat_id, old_mid, "⚠️ **Prime Required**\n\nActivate Prime to upload files.", reply_markup=main_menu(uid), parse_mode="Markdown")
        return
    
    if message.content_type == 'document':
        file_name = message.document.file_name
        file_size = message.document.file_size
        ext = Path(file_name).suffix.lower()
        if ext not in Config.ALLOWED_EXTENSIONS:
            bot.reply_to(message, f"❌ Allowed extensions: {', '.join(Config.ALLOWED_EXTENSIONS)}")
            return
        max_size = Config.MAX_FILE_SIZE_MB_PRIME if is_prime(uid) else Config.MAX_FILE_SIZE_MB
        if file_size > max_size * 1024 * 1024:
            bot.reply_to(message, f"❌ File too large! Max {max_size}MB.")
            return
        
        try:
            safe_edit_message_text(chat_id, old_mid, "📥 **Downloading file...**", parse_mode="Markdown")
            file_info = bot.get_file(message.document.file_id)
            downloaded = bot.download_file(file_info.file_path)
            original_name = message.document.file_name
            safe_name = secure_filename(original_name)
            file_path = project_path / safe_name
            if file_path.exists():
                base, ext = os.path.splitext(safe_name)
                safe_name = f"{base}_{uuid.uuid4().hex[:4]}{ext}"
                file_path = project_path / safe_name
            file_path.write_bytes(downloaded)
            
            is_clean, scan_result = scan_file_for_malware(file_path)
            if not is_clean:
                file_path.unlink()
                safe_edit_message_text(chat_id, old_mid, f"❌ **Malware detected!**\n{scan_result}", parse_mode="Markdown")
                return
            
            bot.delete_message(chat_id, message.message_id)
            msg = bot.send_message(chat_id, """
🤖 **BOT NAME SETUP**
━━━━━━━━━━━━━━━━━━━━
Enter a name for your bot
Example: `News Bot`, `Music Bot`, `Assistant`
━━━━━━━━━━━━━━━━━━━━
            """, parse_mode="Markdown")
            bot.register_next_step_handler(msg, save_bot_name, safe_name, original_name)
        except Exception as e:
            logger.exception(f"File upload failed for user {uid}")
            safe_edit_message_text(chat_id, old_mid, f"❌ **Error:** {str(e)}", parse_mode="Markdown")
    else:
        safe_edit_message_text(chat_id, old_mid, "❌ **Invalid File!**\n\nOnly Python (.py) or zip files allowed.", parse_mode="Markdown")

def save_bot_name(message, safe_name, original_name):
    uid = message.from_user.id
    chat_id = message.chat.id
    bot_name = message.text.strip()
    if not bot_name:
        bot.send_message(chat_id, "❌ Name cannot be empty.")
        return
    with get_db() as conn:
        c = conn.cursor()
        c.execute("INSERT INTO deployments (user_id, bot_name, filename, pid, start_time, status) VALUES (?, ?, ?, ?, ?, ?)",
                  (uid, bot_name, safe_name, 0, None, "Uploaded"))
        conn.commit()
    bot.delete_message(chat_id, message.message_id)
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("📚 Install Libraries", callback_data="install_libs"))
    markup.add(types.InlineKeyboardButton("🤖 My Bots", callback_data="my_bots"))
    markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
    text = f"""
✅ **FILE UPLOADED**
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot Name:** {bot_name}
📁 **File:** `{original_name}`
📊 **Status:** Ready for setup
━━━━━━━━━━━━━━━━━━━━
Click 'Install Libraries' to add dependencies.
    """
    bot.send_message(chat_id, text, reply_markup=markup, parse_mode="Markdown")
    log_action(uid, 'upload', safe_name)

ALLOWED_PIP_PACKAGES = {
    'pyTelegramBotAPI', 'requests', 'beautifulsoup4', 'flask', 'django',
    'numpy', 'pandas', 'pillow', 'matplotlib', 'scipy', 'selenium',
    'aiohttp', 'asyncio', 'redis', 'pymongo', 'sqlalchemy', 'psycopg2',
    'python-dotenv', 'jinja2', 'werkzeug', 'click', 'markupsafe'
}

def validate_pip_command(cmd):
    cmd = cmd.strip()
    if not cmd.startswith('pip install'):
        return False
    parts = cmd.split()
    if len(parts) < 3:
        return False
    package = parts[2].split('==')[0].split('>')[0].split('<')[0].split('[')[0]
    return package in ALLOWED_PIP_PACKAGES

def ask_for_libraries(call):
    msg = safe_edit_message_text(call.message.chat.id, call.message.message_id, """
📚 **INSTALL LIBRARIES**
━━━━━━━━━━━━━━━━━━━━
Enter pip commands (one per line):
Example:
```

pip install pyTelegramBotAPI
pip install requests

```
━━━━━━━━━━━━━━━━━━━━
    """, parse_mode="Markdown")
    bot.register_next_step_handler_by_chat_id(call.message.chat.id, install_libraries_step, msg)

def install_libraries_step(message, old_mid):
    uid = message.from_user.id
    chat_id = message.chat.id
    commands = message.text.strip().split('\n')
    bot.delete_message(chat_id, message.message_id)
    safe_edit_message_text(chat_id, old_mid, "🛠 **Installing libraries...**", parse_mode="Markdown")
    results = []
    for i, cmd in enumerate(commands):
        if cmd.strip() and "pip install" in cmd:
            if not validate_pip_command(cmd):
                results.append(f"❌ {cmd} (not allowed)")
                continue
            try:
                progress = f"🛠 Installing ({i+1}/{len(commands)}):\n`{cmd}`"
                safe_edit_message_text(chat_id, old_mid, progress, parse_mode="Markdown")
                result = subprocess.run(cmd.split(), capture_output=True, text=True, timeout=120, check=False)
                if result.returncode == 0:
                    results.append(f"✅ {cmd}")
                else:
                    results.append(f"❌ {cmd} (error: {result.stderr[:50]})")
                time.sleep(1)
            except subprocess.TimeoutExpired:
                results.append(f"⏰ {cmd} (timeout)")
            except:
                results.append(f"⚠️ {cmd} (error)")
    final = f"""
✅ **INSTALLATION COMPLETE**
━━━━━━━━━━━━━━━━━━━━
{chr(10).join(results)}
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🚀 Deploy Bot", callback_data="deploy_new"))
    markup.add(types.InlineKeyboardButton("🤖 My Bots", callback_data="my_bots"))
    safe_edit_message_text(chat_id, old_mid, final, reply_markup=markup, parse_mode="Markdown")
    log_action(uid, 'install_libs', f"{len([r for r in results if '✅' in r])} success")

def show_available_files(call):
    uid = call.from_user.id
    with get_db() as conn:
        c = conn.cursor()
        files = c.execute("SELECT filename, bot_name FROM deployments WHERE user_id=? AND status='Uploaded'", (uid,)).fetchall()
    if not files:
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton("📤 Upload Bot", callback_data="upload"))
        markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
        safe_edit_message_text(call.message.chat.id, call.message.message_id,
                               "📭 **No files available for deployment**\n\nUpload a file first.",
                               reply_markup=markup, parse_mode="Markdown")
        return
    markup = types.InlineKeyboardMarkup(row_width=1)
    for filename, bot_name in files:
        markup.add(types.InlineKeyboardButton(f"🤖 {bot_name}", callback_data=f"deploy_{filename}"))
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data="back_main"))
    text = "🚀 **DEPLOY BOT**\n━━━━━━━━━━━━━━━━━━━━\nSelect a bot to deploy:"
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def start_deployment(call, filename):
    uid = call.from_user.id
    chat_id = call.message.chat.id
    mid = call.message.message_id
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT id, bot_name, env_vars FROM deployments WHERE filename=? AND user_id=?", (filename, uid)).fetchone()
        if not bot_info:
            return
        bot_id, bot_name, env_vars = bot_info
    with get_db() as conn:
        c = conn.cursor()
        c.execute("UPDATE users SET total_deployments = total_deployments + 1 WHERE id=?", (uid,))
        conn.commit()
    try:
        runner = BotRunner.run(uid, bot_id, filename, bot_name, False, env_vars)
        with get_db() as conn:
            c = conn.cursor()
            c.execute("UPDATE deployments SET pid=?, container_id=?, start_time=?, status=?, last_restart=? WHERE id=?",
                      (runner.get('pid'), runner.get('container_id'), runner['start_time'], 'Running', runner['start_time'], bot_id))
            conn.commit()
        bot_cache.delete(f"bot_{bot_id}")
        text = f"""
✅ **BOT DEPLOYED**
━━━━━━━━━━━━━━━━━━━━
🤖 **Name:** {bot_name}
📁 **File:** `{filename}`
⚙️ **PID:** `{runner.get('pid') or 'Container'}`
⏰ **Started:** {runner['start_time']}
━━━━━━━━━━━━━━━━━━━━
        """
        safe_edit_message_text(chat_id, mid, text, parse_mode="Markdown")
        log_action(uid, 'deploy', f"bot_id={bot_id}")
        time.sleep(2)
        show_bot_details(call, bot_id)
    except Exception as e:
        logger.exception(f"Deployment failed for user {uid}, bot {bot_id}")
        text = f"❌ **DEPLOYMENT FAILED**\n━━━━━━━━━━━━━━━━━━━━\nError: {str(e)}"
        safe_edit_message_text(chat_id, mid, text, parse_mode="Markdown")

def start_stopped_bot(call, bot_id):
    uid = call.from_user.id
    chat_id = call.message.chat.id
    mid = call.message.message_id
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT filename, bot_name, env_vars FROM deployments WHERE id=? AND user_id=?", (bot_id, uid)).fetchone()
        if not bot_info:
            bot.answer_callback_query(call.id, "❌ Bot not found!")
            return
        filename, bot_name, env_vars = bot_info
    try:
        runner = BotRunner.run(uid, bot_id, filename, bot_name, False, env_vars)
        with get_db() as conn:
            c = conn.cursor()
            c.execute("UPDATE deployments SET pid=?, container_id=?, start_time=?, status=?, last_restart=? WHERE id=?",
                      (runner.get('pid'), runner.get('container_id'), runner['start_time'], 'Running', runner['start_time'], bot_id))
            conn.commit()
        bot_cache.delete(f"bot_{bot_id}")
        bot.answer_callback_query(call.id, "✅ Bot started!")
        show_bot_details(call, bot_id)
    except Exception as e:
        logger.exception(f"Start failed for bot {bot_id}")
        bot.answer_callback_query(call.id, f"❌ Failed: {str(e)[:30]}")

def restart_bot(call, bot_id):
    stop_bot(call, bot_id, silent=True)
    time.sleep(2)
    start_stopped_bot(call, bot_id)

def stop_bot(call, bot_id, silent=False):
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT pid, container_id FROM deployments WHERE id=?", (bot_id,)).fetchone()
        if bot_info:
            BotRunner.stop(bot_info['pid'], bot_info['container_id'])
            c.execute("UPDATE deployments SET status='Stopped', pid=NULL, container_id=NULL WHERE id=?", (bot_id,))
            conn.commit()
    bot_cache.delete(f"bot_{bot_id}")
    if not silent:
        bot.answer_callback_query(call.id, "✅ Bot stopped!")
        show_bot_details(call, bot_id)

def ask_delete_bot(call, bot_id):
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("✅ Yes, delete", callback_data="confirm_delete_bot"),
        types.InlineKeyboardButton("❌ Cancel", callback_data="cancel_delete")
    )
    if not hasattr(bot, 'delete_context'):
        bot.delete_context = {}
    bot.delete_context[call.message.chat.id] = bot_id
    safe_edit_message_text(call.message.chat.id, call.message.message_id,
                           "⚠️ **Are you sure?**\n\nThis bot will be permanently deleted!",
                           reply_markup=markup, parse_mode="Markdown")

def delete_bot(call, bot_id):
    uid = call.from_user.id
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT filename, pid, container_id FROM deployments WHERE id=? AND user_id=?", (bot_id, uid)).fetchone()
        if not bot_info:
            bot.answer_callback_query(call.id, "❌ Bot not found!")
            return
        filename, pid, container_id = bot_info
        BotRunner.stop(pid, container_id)
        file_path = project_path / filename
        if file_path.exists():
            file_path.unlink()
        c.execute("DELETE FROM deployments WHERE id=?", (bot_id,))
        conn.commit()
    bot_cache.delete(f"bot_{bot_id}")
    bot.answer_callback_query(call.id, "✅ Bot deleted.")
    show_my_bots(call)

def ask_rename_bot(call, bot_id):
    msg = safe_edit_message_text(call.message.chat.id, call.message.message_id,
                                 "✏️ **Enter new bot name:**", parse_mode="Markdown")
    bot.register_next_step_handler_by_chat_id(call.message.chat.id, rename_bot_step, msg, bot_id)

def rename_bot_step(message, old_mid, bot_id):
    new_name = message.text.strip()
    if not new_name:
        bot.reply_to(message, "❌ Name cannot be empty.")
        return
    with get_db() as conn:
        c = conn.cursor()
        c.execute("UPDATE deployments SET bot_name=? WHERE id=?", (new_name, bot_id))
        conn.commit()
    bot_cache.delete(f"bot_{bot_id}")
    bot.delete_message(message.chat.id, message.message_id)
    safe_edit_message_text(message.chat.id, old_mid, f"✅ Bot renamed to '{new_name}'.", parse_mode="Markdown")
    call = types.CallbackQuery()
    call.message = message
    call.id = "0"
    call.from_user = message.from_user
    show_bot_details(call, bot_id)

def show_bot_logs(call, bot_id):
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT pid, container_id, filename FROM deployments WHERE id=?", (bot_id,)).fetchone()
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    pid, container_id, filename = bot_info
    log_content = ""
    if container_id and docker_available:
        try:
            client = docker.from_env()
            container = client.containers.get(container_id)
            log_content = container.logs(tail=100).decode('utf-8', errors='ignore')
        except:
            log_content = "Cannot retrieve logs."
    elif pid:
        try:
            proc = psutil.Process(pid)
            log_content = f"PID: {pid}\nStatus: {proc.status()}\nCPU: {proc.cpu_percent()}%\nRAM: {proc.memory_info().rss/1024/1024:.2f}MB"
        except:
            log_content = "Logs not available."
    if len(log_content) > 3500:
        log_content = log_content[:3500] + "...\n[truncated]"
    text = f"""
📋 **BOT LOGS**
━━━━━━━━━━━━━━━━━━━━
Bot ID: `{bot_id}`
━━━━━━━━━━━━━━━━━━━━
{log_content}
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data=f"bot_{bot_id}"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_bot_details(call, bot_id):
    with get_db() as conn:
        c = conn.cursor()
        bot_info = c.execute("SELECT * FROM deployments WHERE id=?", (bot_id,)).fetchone()
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    bot_info = dict(bot_info)
    bot_name = bot_info['bot_name']
    filename = bot_info['filename']
    pid = bot_info['pid']
    container_id = bot_info['container_id']
    start_time = bot_info['start_time']
    status = bot_info['status']
    cpu_usage = bot_info['cpu_usage'] or 0
    ram_usage = bot_info['ram_usage'] or 0
    auto_restart = bot_info['auto_restart']
    error_count = bot_info['error_count']
    if container_id and docker_available:
        stats = get_docker_stats(container_id)
        is_running = stats['running']
        cpu_usage = stats['cpu']
        ram_usage = stats['ram']
        uptime_seconds = stats['uptime']
    else:
        stats = get_process_stats(pid)
        is_running = stats['running'] if stats else False
        cpu_usage = stats['cpu'] if stats else 0
        ram_usage = stats['ram'] if stats else 0
        uptime_seconds = stats['uptime'] if stats else 0
    def format_uptime(sec):
        if sec <= 0:
            return "N/A"
        d = int(sec // 86400)
        h = int((sec % 86400) // 3600)
        m = int((sec % 3600) // 60)
        if d > 0: return f"{d}d {h}h"
        elif h > 0: return f"{h}h {m}m"
        else: return f"{m}m"
    uptime = format_uptime(uptime_seconds) if is_running else "N/A"
    cpu_bar = create_progress_bar(cpu_usage)
    ram_bar = create_progress_bar(ram_usage)
    stats_text = f"""
📊 **Current Stats:**
• CPU: {cpu_bar} {cpu_usage:.1f}%
• RAM: {ram_bar} {ram_usage:.1f}%
• Status: {"🟢 Running" if is_running else "🔴 Stopped"}
• Uptime: {uptime}
• Auto‑restart: {'✅ ON' if auto_restart else '❌ OFF'}
• Crash count: {error_count}
    """
    text = f"""
🤖 **BOT DETAILS**
━━━━━━━━━━━━━━━━━━━━
**Name:** {bot_name}
**File:** `{filename}`
**PID/Container:** `{pid if pid else container_id[:12] if container_id else "N/A"}`
**Started:** {start_time if start_time else "Not started"}
━━━━━━━━━━━━━━━━━━━━
{stats_text}
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup(row_width=2)
    if is_running:
        markup.add(
            types.InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{bot_id}"),
            types.InlineKeyboardButton("🔄 Restart", callback_data=f"restart_{bot_id}")
        )
    else:
        markup.add(types.InlineKeyboardButton("🚀 Start", callback_data=f"start_{bot_id}"))
    markup.add(
        types.InlineKeyboardButton("📋 Logs", callback_data=f"logs_{bot_id}"),
        types.InlineKeyboardButton("✏️ Rename", callback_data=f"rename_{bot_id}"),
        types.InlineKeyboardButton("🗑️ Delete", callback_data=f"delete_{bot_id}")
    )
    if is_admin(call.from_user.id):
        markup.add(types.InlineKeyboardButton("📥 Download Source", callback_data=f"download_{bot_id}"))
    markup.add(types.InlineKeyboardButton("🔙 My Bots", callback_data="my_bots"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_my_bots(call):
    uid = call.from_user.id
    bots = get_user_bots(uid)
    if not bots:
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton("📤 Upload Bot", callback_data="upload"))
        markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
        text = "🤖 **MY BOTS**\n━━━━━━━━━━━━━━━━━━━━\nNo bots found. Upload your first bot!"
        safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")
        return
    markup = types.InlineKeyboardMarkup(row_width=1)
    for bot in bots:
        bot_id, bot_name, filename, pid, start_time, status = bot
        status_icon = "🟢" if status == "Running" else "🔴"
        markup.add(types.InlineKeyboardButton(f"{status_icon} {bot_name}", callback_data=f"bot_{bot_id}"))
    markup.add(types.InlineKeyboardButton("📤 Upload New", callback_data="upload"))
    markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
    running = sum(1 for b in bots if b['status'] == "Running")
    text = f"🤖 **MY BOTS**\n━━━━━━━━━━━━━━━━━━━━\n📊 **Stats:** {running}/{len(bots)} running\n━━━━━━━━━━━━━━━━━━━━"
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_dashboard(call):
    uid = call.from_user.id
    user = get_user(uid)
    if not user:
        bot.answer_callback_query(call.id, "❌ User data not found")
        return
    bots = get_user_bots(uid)
    running = sum(1 for b in bots if b['status'] == "Running")
    total = len(bots)
    stats = get_system_stats()
    cpu_bar = create_progress_bar(stats['cpu_percent'])
    ram_bar = create_progress_bar(stats['ram_percent'])
    disk_bar = create_progress_bar(stats['disk_percent'])
    with get_db() as conn:
        c = conn.cursor()
        unread = c.execute("SELECT COUNT(*) FROM notifications WHERE user_id=? AND read=0", (uid,)).fetchone()[0]
    text = f"""
📊 **USER DASHBOARD**
━━━━━━━━━━━━━━━━━━━━
👤 **Account:**
• Status: {'PRIME 👑' if is_prime(uid) else 'FREE 🆓'}
• File Limit: {user['file_limit']} files
• Expiry: {user['expiry'] if user['expiry'] else 'Not set'}
• Notifications: {unread} unread
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot Stats:**
• Total Bots: {total}
• Running: {running}
• Stopped: {total - running}
━━━━━━━━━━━━━━━━━━━━
🖥️ **Server Status:**
• CPU: {cpu_bar} {stats['cpu_percent']:.1f}%
• RAM: {ram_bar} {stats['ram_percent']:.1f}%
• Disk: {disk_bar} {stats['disk_percent']:.1f}%
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("🤖 My Bots", callback_data="my_bots"),
        types.InlineKeyboardButton("🚀 Deploy", callback_data="deploy_new")
    )
    markup.add(
        types.InlineKeyboardButton("📤 Upload", callback_data="upload"),
        types.InlineKeyboardButton("🔄 Refresh", callback_data="dashboard")
    )
    markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_settings(call):
    uid = call.from_user.id
    user = get_user(uid)
    if not user:
        bot.answer_callback_query(call.id, "❌ User not found")
        return
    notif = "ON 🔔" if user['notifications'] else "OFF 🔕"
    text = f"""
⚙️ **SETTINGS**
━━━━━━━━━━━━━━━━━━━━
👤 **Account:**
• User ID: `{uid}`
• Status: {'PRIME 👑' if is_prime(uid) else 'FREE 🆓'}
• Notifications: {notif}
━━━━━━━━━━━━━━━━━━━━
🔧 **Bot Settings:**
• Auto‑restart: Per‑bot
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("🔔 Toggle Notifications", callback_data="notif_settings"),
    )
    markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def toggle_notifications(call):
    uid = call.from_user.id
    with get_db() as conn:
        c = conn.cursor()
        cur = c.execute("SELECT notifications FROM users WHERE id=?", (uid,)).fetchone()
        if cur:
            new = 1 if cur[0] == 0 else 0
            c.execute("UPDATE users SET notifications=? WHERE id=?", (new, uid))
            conn.commit()
            user_cache.delete(f"user_{uid}")
            bot.answer_callback_query(call.id, f"✅ Notifications {'ON' if new else 'OFF'}.")
            show_settings(call)

def toggle_auto_restart(call):
    uid = call.from_user.id
    with get_db() as conn:
        c = conn.cursor()
        cur = c.execute("SELECT auto_restart FROM users WHERE id=?", (uid,)).fetchone()
        if cur:
            new = 1 if cur[0] == 0 else 0
            c.execute("UPDATE users SET auto_restart=? WHERE id=?", (new, uid))
            conn.commit()
            user_cache.delete(f"user_{uid}")
            bot.answer_callback_query(call.id, f"✅ Global auto‑restart {'ON' if new else 'OFF'}.")
        else:
            bot.answer_callback_query(call.id, "❌ User not found.")

def process_key_step(message, old_mid):
    uid = message.from_user.id
    key_input = message.text.strip().upper()
    bot.delete_message(message.chat.id, message.message_id)
    with get_db() as conn:
        c = conn.cursor()
        res = c.execute("SELECT * FROM keys WHERE key=?", (key_input,)).fetchone()
        if res:
            days = res['duration_days']
            limit = res['file_limit']
            expiry = (datetime.now() + timedelta(days=days)).strftime('%Y-%m-%d %H:%M:%S')
            c.execute("UPDATE users SET expiry=?, file_limit=?, is_prime=1 WHERE id=?", (expiry, limit, uid))
            c.execute("UPDATE keys SET used_by=?, used_date=? WHERE key=?", (uid, datetime.now().strftime('%Y-%m-%d %H:%M:%S'), key_input))
            conn.commit()
            user_cache.delete(f"user_{uid}")
            text = f"""
✅ **PRIME ACTIVATED!**
━━━━━━━━━━━━━━━━━━━━
🎉 You are now a Prime member.
━━━━━━━━━━━━━━━━━━━━
📅 **Expiry:** {expiry}
📦 **File Limit:** {limit} files
━━━━━━━━━━━━━━━━━━━━
            """
            safe_edit_message_text(message.chat.id, old_mid, text, reply_markup=main_menu(uid), parse_mode="Markdown")
            log_action(uid, 'activate_prime', key_input)
        else:
            text = "❌ **INVALID KEY**\n━━━━━━━━━━━━━━━━━━━━\nThe key is invalid or expired."
            safe_edit_message_text(message.chat.id, old_mid, text, reply_markup=main_menu(uid), parse_mode="Markdown")

def show_prime_info(call):
    text = """
👑 **PRIME FEATURES**
━━━━━━━━━━━━━━━━━━━━
✅ Unlimited bot deployment
✅ Priority support
✅ Advanced monitoring
✅ Custom bot names
✅ Library installation
✅ Live statistics
✅ 24/7 uptime
✅ No ads
━━━━━━━━━━━━━━━━━━━━
💎 **Get Prime Today!**
Click 'Activate Prime' and enter your key.
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔑 Activate Prime", callback_data="activate_prime"))
    markup.add(types.InlineKeyboardButton("🏠 Main Menu", callback_data="back_main"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

# ==================== ADMIN FUNCTIONS ====================
def admin_panel_callback(call):
    text = "👑 **Admin Dashboard**\n━━━━━━━━━━━━━━━━━━━━\nSelect an option:"
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=admin_menu(), parse_mode="Markdown")

def show_all_users(call, page=0):
    with get_db() as conn:
        c = conn.cursor()
        users = c.execute("SELECT id, username, first_name, expiry, file_limit, is_prime, join_date, last_active, banned FROM users ORDER BY join_date DESC").fetchall()
    prime = sum(1 for u in users if u['is_prime'] == 1)
    total = len(users)
    banned = sum(1 for u in users if u['banned'] == 1)
    text = f"""
👥 **ALL USERS**
━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {total}
👑 **Prime:** {prime}
🚫 **Banned:** {banned}
🆓 **Free:** {total - prime}
━━━━━━━━━━━━━━━━━━━━
"""
    items = []
    for u in users[page*5:(page+1)*5]:
        username = u['username'] if u['username'] else f"User_{u['id']}"
        status = "🔴 BANNED" if u['banned'] else ("👑 PRIME" if u['is_prime'] else "🆓 FREE")
        last = u['last_active'] if u['last_active'] else "N/A"
        text += f"\n• {username} (ID: `{u['id']}`)\n  Status: {status}\n  Last: {last}\n"
        # Add a button to view this user's bots
        markup_btn = types.InlineKeyboardButton(f"🔍 View Bots", callback_data=f"user_bots_{u['id']}")
        items.append(markup_btn)
    markup = types.InlineKeyboardMarkup(row_width=1)
    for btn in items:
        markup.add(btn)
    nav = []
    if page > 0:
        nav.append(types.InlineKeyboardButton("◀️ Prev", callback_data=f"users_page_{page-1}"))
    if (page+1)*5 < len(users):
        nav.append(types.InlineKeyboardButton("Next ▶️", callback_data=f"users_page_{page+1}"))
    if nav:
        markup.row(*nav)
    markup.add(types.InlineKeyboardButton("🔙 Admin Panel", callback_data="admin_panel"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_all_bots_admin(call, page=0):
    with get_db() as conn:
        c = conn.cursor()
        bots = c.execute("""
            SELECT d.id, d.bot_name, d.status, d.start_time, d.user_id, u.username
            FROM deployments d LEFT JOIN users u ON d.user_id = u.id
            ORDER BY d.start_time DESC
        """).fetchall()
    running = sum(1 for b in bots if b['status'] == "Running")
    total = len(bots)
    text = f"""
🤖 **ALL BOTS**
━━━━━━━━━━━━━━━━━━━━
📊 **Total:** {total}
🟢 **Running:** {running}
🔴 **Stopped/Crashed:** {total - running}
━━━━━━━━━━━━━━━━━━━━
"""
    for b in bots[page*5:(page+1)*5]:
        username = b['username'] if b['username'] else f"ID:{b['user_id']}"
        text += f"\n• {b['bot_name']} (@{username})\n  Status: {b['status']}\n  Started: {b['start_time'] or 'N/A'}\n"
    markup = types.InlineKeyboardMarkup()
    nav = []
    if page > 0:
        nav.append(types.InlineKeyboardButton("◀️ Prev", callback_data=f"bots_page_{page-1}"))
    if (page+1)*5 < len(bots):
        nav.append(types.InlineKeyboardButton("Next ▶️", callback_data=f"bots_page_{page+1}"))
    if nav:
        markup.row(*nav)
    markup.add(types.InlineKeyboardButton("🔙 Admin Panel", callback_data="admin_panel"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def show_admin_stats(call):
    with get_db() as conn:
        c = conn.cursor()
        total_users = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        prime_users = c.execute("SELECT COUNT(*) FROM users WHERE is_prime=1").fetchone()[0]
        total_bots = c.execute("SELECT COUNT(*) FROM deployments").fetchone()[0]
        running_bots = c.execute("SELECT COUNT(*) FROM deployments WHERE status='Running'").fetchone()[0]
        total_keys = c.execute("SELECT COUNT(*) FROM keys").fetchone()[0]
        used_keys = c.execute("SELECT COUNT(*) FROM keys WHERE used_by IS NOT NULL").fetchone()[0]
        today = datetime.now().strftime('%Y-%m-%d')
        today_deploys = c.execute("SELECT COUNT(*) FROM deployments WHERE date(start_time) = ?", (today,)).fetchone()[0]
    stats = get_system_stats()
    text = f"""
📈 **ADMIN STATISTICS**
━━━━━━━━━━━━━━━━━━━━
👥 **Users:** {total_users} (Prime: {prime_users})
🤖 **Bots:** {total_bots} (Running: {running_bots})
🔑 **Keys:** {total_keys} (Used: {used_keys})
📅 **Today Deploys:** {today_deploys}
━━━━━━━━━━━━━━━━━━━━
🖥️ **System:** CPU {stats['cpu_percent']:.1f}% | RAM {stats['ram_percent']:.1f}% | Disk {stats['disk_percent']:.1f}%
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("👥 Users", callback_data="all_users"),
        types.InlineKeyboardButton("🤖 Bots", callback_data="all_bots")
    )
    markup.add(types.InlineKeyboardButton("🔙 Admin Panel", callback_data="admin_panel"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def toggle_maintenance(call):
    Config.MAINTENANCE = not Config.MAINTENANCE
    status = "ENABLED 🔴" if Config.MAINTENANCE else "DISABLED 🟢"
    text = f"""
⚙️ **MAINTENANCE MODE**
━━━━━━━━━━━━━━━━━━━━
Status: {status}
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔙 Admin Panel", callback_data="admin_panel"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

def create_backup(call):
    try:
        backup_file = backup_database()
        with open(backup_file, 'rb') as f:
            bot.send_document(call.message.chat.id, f, caption=f"✅ Backup created: {backup_file.name}")
        bot.answer_callback_query(call.id, "✅ Backup sent.")
    except Exception as e:
        bot.answer_callback_query(call.id, f"❌ Backup failed: {str(e)[:30]}")
    safe_edit_message_text(call.message.chat.id, call.message.message_id,
                           "✅ Backup completed. File sent.", reply_markup=admin_menu(), parse_mode="Markdown")

def ask_broadcast(call):
    msg = safe_edit_message_text(call.message.chat.id, call.message.message_id, """
📢 **BROADCAST MESSAGE**
━━━━━━━━━━━━━━━━━━━━
Enter the message to send to all users:
━━━━━━━━━━━━━━━━━━━━
    """, parse_mode="Markdown")
    bot.register_next_step_handler_by_chat_id(call.message.chat.id, broadcast_step, msg)

def broadcast_step(message, old_mid):
    broadcast_text = message.text.strip()
    bot.delete_message(message.chat.id, message.message_id)
    with get_db() as conn:
        c = conn.cursor()
        users = c.execute("SELECT id FROM users WHERE banned=0").fetchall()
    success = 0
    fail = 0
    for u in users:
        try:
            bot.send_message(u['id'], f"📢 **Admin Broadcast:**\n\n{broadcast_text}", parse_mode="Markdown")
            success += 1
            time.sleep(0.05)
        except:
            fail += 1
    result = f"""
✅ **BROADCAST COMPLETE**
━━━━━━━━━━━━━━━━━━━━
Sent: {success}
Failed: {fail}
━━━━━━━━━━━━━━━━━━━━
    """
    safe_edit_message_text(message.chat.id, old_mid, result, reply_markup=admin_menu(), parse_mode="Markdown")
    log_action(message.from_user.id, 'broadcast', f"success={success}, fail={fail}")

def ask_ban_user(call):
    msg = safe_edit_message_text(call.message.chat.id, call.message.message_id, """
🚫 **BAN USER**
━━━━━━━━━━━━━━━━━━━━
Enter user ID:
━━━━━━━━━━━━━━━━━━━━
    """, parse_mode="Markdown")
    bot.register_next_step_handler_by_chat_id(call.message.chat.id, ban_user_step, msg)

def ban_user_step(message, old_mid):
    try:
        user_id = int(message.text.strip())
        bot.delete_message(message.chat.id, message.message_id)
        with get_db() as conn:
            c = conn.cursor()
            user = c.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
            if user:
                c.execute("UPDATE users SET banned=1 WHERE id=?", (user_id,))
                conn.commit()
                user_cache.delete(f"user_{user_id}")
                text = f"✅ User `{user_id}` banned."
            else:
                text = f"❌ User `{user_id}` not found."
    except:
        text = "❌ Invalid input."
    safe_edit_message_text(message.chat.id, old_mid, text, reply_markup=admin_menu(), parse_mode="Markdown")

def show_system_config(call):
    text = f"""
🔧 **SYSTEM CONFIGURATION**
━━━━━━━━━━━━━━━━━━━━
• Project Dir: `{Config.PROJECT_DIR}`
• Database: `{Config.DB_NAME}`
• Port: `{Config.PORT}`
• Docker: {'✅' if docker_available else '❌'}
━━━━━━━━━━━━━━━━━━━━
**Limits:**
• Max processes: `{Config.MAX_PROCESSES}`
• Max RAM: `{Config.MAX_RAM_MB}MB`
• Max CPU: `{Config.MAX_CPU_PERCENT}%`
━━━━━━━━━━━━━━━━━━━━
**Features:**
• Auto‑export: {'✅' if Config.AUTO_EXPORT_ENABLED else '❌'}
• Shutdown notify: {'✅' if Config.SHUTDOWN_NOTIFY_ADMIN else '❌'}
━━━━━━━━━━━━━━━━━━━━
    """
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔙 Admin Panel", callback_data="admin_panel"))
    safe_edit_message_text(call.message.chat.id, call.message.message_id, text, reply_markup=markup, parse_mode="Markdown")

# ==================== FLASK ROUTES ====================
@app.route('/')
def home():
    stats = get_system_stats()
    with get_db() as conn:
        c = conn.cursor()
        total_users = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        total_bots = c.execute("SELECT COUNT(*) FROM deployments").fetchone()[0]
        running_bots = c.execute("SELECT COUNT(*) FROM deployments WHERE status='Running'").fetchone()[0]
    html = f"""
    <!DOCTYPE html>
    <html>
    <head><title>🤖 Unique Host BD v3.0</title>
    <style>
        body {{ font-family: Arial; background: linear-gradient(135deg, #667eea, #764ba2); color: white; padding: 20px; }}
        .container {{ max-width: 900px; margin: auto; background: rgba(255,255,255,0.1); backdrop-filter: blur(10px); padding: 30px; border-radius: 20px; }}
        h1 {{ text-align: center; }}
        .stats {{ display: grid; grid-template-columns: repeat(3,1fr); gap: 20px; }}
        .stat {{ background: rgba(255,255,255,0.2); padding: 20px; border-radius: 10px; text-align: center; }}
        .btn {{ display: inline-block; background: #ff416c; padding: 12px 30px; border-radius: 25px; color: white; text-decoration: none; margin-top: 20px; }}
    </style>
    </head>
    <body>
    <div class="container">
        <h1>🤖 Prime Bot Hosting v3.0</h1>
        <div class="stats">
            <div class="stat"><h3>{total_users}</h3><p>Users</p></div>
            <div class="stat"><h3>{total_bots}</h3><p>Bots</p></div>
            <div class="stat"><h3>{running_bots}</h3><p>Running</p></div>
        </div>
        <p style="text-align:center;">CPU: {stats['cpu_percent']:.1f}% | RAM: {stats['ram_percent']:.1f}%</p>
        <div style="text-align:center;">
            <a href="https://t.me/q1_host_bot" class="btn" target="_blank">Start on Telegram</a>
        </div>
    </div>
    </body>
    </html>
    """
    return render_template_string(html)

@app.route('/health')
def health():
    stats = get_system_stats()
    with get_db() as conn:
        c = conn.cursor()
        users = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        bots = c.execute("SELECT COUNT(*) FROM deployments").fetchone()[0]
    return {
        "status": "healthy",
        "users": users,
        "bots": bots,
        "cpu": stats['cpu_percent'],
        "ram": stats['ram_percent'],
        "maintenance": Config.MAINTENANCE
    }

# ==================== BOT & SERVER LAUNCH ====================
def start_bot():
    logger.info("🤖 Bot is running...")
    while True:
        try:
            bot.infinity_polling(timeout=60, long_polling_timeout=60)
        except Exception as e:
            logger.exception(f"Bot polling crashed: {e}")
            time.sleep(5)

if __name__ == '__main__':
    logger.info("""
🤖 PRIME BOT HOSTING v3.0
━━━━━━━━━━━━━━━━━━━━
🚀 Starting...
• Port: %s
• Admin ID: %s
• Docker: %s
• Auto‑Export: %s
━━━━━━━━━━━━━━━━━━━━
    """, Config.PORT, Config.ADMIN_ID, '✅' if docker_available else '❌', '✅' if Config.AUTO_EXPORT_ENABLED else '❌')
    
    bot_thread = threading.Thread(target=start_bot, daemon=True)
    bot_thread.start()
    
    logger.info(f"✅ Telegram bot started in background")
    logger.info(f"🌐 Flask server on port {Config.PORT}")
    
    app.run(host='0.0.0.0', port=Config.PORT, debug=False, use_reloader=False)
