# ============================================================
# AGREVO — Smart Agriculture Support System
# Complete app.py — Smart AI Assistant with GPS-aware weather
# ============================================================

import os
from dotenv import load_dotenv
load_dotenv()

import sqlite3
import requests
import random
import threading
import time
import traceback
import re
from datetime import datetime, timedelta, timezone
from functools import wraps
from werkzeug.utils import secure_filename
from flask import (
    Flask, render_template, request, redirect,
    url_for, session, flash, jsonify, make_response
)
from werkzeug.security import generate_password_hash, check_password_hash
from flask_socketio import SocketIO, emit, join_room, leave_room
from flask_mail import Mail, Message as MailMessage

try:
    from twilio.rest import Client as TwilioClient
    TWILIO_AVAILABLE = True
except ImportError:
    TwilioClient = None
    TWILIO_AVAILABLE = False


# ============================================================
# GLOBAL WRITE LOCK
# ============================================================
_DB_WRITE_LOCK = threading.RLock()


# ============================================================
# ABSOLUTE PATHS
# ============================================================
BASE_DIR       = os.path.abspath(os.path.dirname(__file__))
STATIC_DIR     = os.path.join(BASE_DIR, 'static')
DATABASE       = os.path.join(BASE_DIR, 'agrevo.db')
UPLOAD_FOLDER  = os.path.join(STATIC_DIR, 'uploads')
AVATARS_FOLDER = os.path.join(UPLOAD_FOLDER, 'avatars')
TEMPLATES_DIR  = os.path.join(BASE_DIR, 'templates')

app = Flask(__name__)
app.secret_key = os.environ.get('FLASK_SECRET_KEY', 'agrevo_secret_key_123')

socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    async_mode='threading',
    ping_timeout=60,
    ping_interval=25,
    allow_upgrades=False,
    logger=False,
    engineio_logger=False,
)

OPENWEATHER_API_KEY = os.environ.get(
    'OPENWEATHER_API_KEY',
    "3dee289d094b95009d03ecda4ae1a854"
)

ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'jfif', 'gif', 'webp'}
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
app.config['MAX_CONTENT_LENGTH'] = 5 * 1024 * 1024

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(AVATARS_FOLDER, exist_ok=True)
os.makedirs(TEMPLATES_DIR, exist_ok=True)

print("=" * 60)
print(f"BASE_DIR  : {BASE_DIR}")
print(f"STATIC    : {STATIC_DIR}")
print(f"DATABASE  : {DATABASE}")
print(f"UPLOADS   : {UPLOAD_FOLDER}")
print(f"AVATARS   : {AVATARS_FOLDER}")
print("=" * 60)


# ============================================================
# RESILIENT HTTP SESSION (connection pooling + retries)
# ============================================================
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

_HTTP_SESSION = requests.Session()
_HTTP_SESSION.mount(
    'https://',
    HTTPAdapter(
        max_retries=Retry(
            total=2,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=['GET', 'POST'],
        ),
        pool_connections=20,
        pool_maxsize=20,
    )
)
_HTTP_SESSION.mount(
    'http://',
    HTTPAdapter(
        max_retries=Retry(
            total=2,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=['GET', 'POST'],
        ),
        pool_connections=20,
        pool_maxsize=20,
    )
)

_PROXY = os.environ.get('HTTPS_PROXY') or os.environ.get('https_proxy') \
         or os.environ.get('HTTP_PROXY') or os.environ.get('http_proxy')
if _PROXY:
    _HTTP_SESSION.proxies = {'http': _PROXY, 'https': _PROXY}
    print(f"[HTTP] Using proxy: {_PROXY}")


def http_get(url, timeout=(5, 15), **kwargs):
    return _HTTP_SESSION.get(url, timeout=timeout, **kwargs)


def http_post(url, timeout=(5, 25), **kwargs):
    return _HTTP_SESSION.post(url, timeout=timeout, **kwargs)


# ============================================================
# WEATHER CACHE (in-memory, 10 min TTL)
# ============================================================
_WEATHER_CACHE = {}
_WEATHER_CACHE_LOCK = threading.Lock()
_WEATHER_CACHE_TTL = 600


def _weather_cache_get(key):
    with _WEATHER_CACHE_LOCK:
        entry = _WEATHER_CACHE.get(key)
        if not entry:
            return None
        data, exp = entry
        if time.time() > exp:
            _WEATHER_CACHE.pop(key, None)
            return None
        return data


def _weather_cache_set(key, data):
    with _WEATHER_CACHE_LOCK:
        _WEATHER_CACHE[key] = (data, time.time() + _WEATHER_CACHE_TTL)


def _weather_cache_get_stale(key):
    with _WEATHER_CACHE_LOCK:
        entry = _WEATHER_CACHE.get(key)
        return entry[0] if entry else None


# ============================================================
# HELPERS
# ============================================================
def safe_avatar_url(profile_image_field):
    if not profile_image_field:
        return None
    field = str(profile_image_field).strip().replace('\\', '/')
    if not field:
        return None
    if field.startswith('/static/'):
        field = field[len('/static/'):]
    elif field.startswith('static/'):
        field = field[len('static/'):]
    abs_path = os.path.join(STATIC_DIR, *field.split('/'))
    if not os.path.isfile(abs_path):
        return None
    try:
        return url_for('static', filename=field)
    except Exception:
        return None


def json_no_cache(payload, status=200):
    resp = make_response(jsonify(payload), status)
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp


def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def utc_now():
    return datetime.now(timezone.utc)


def parse_sqlite_ts(ts):
    if not ts:
        return None
    try:
        ts = str(ts).split('.')[0]
        return datetime.strptime(ts, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
    except Exception:
        return None


def time_ago(timestamp_str):
    then = parse_sqlite_ts(timestamp_str)
    if not then:
        return "Recently"
    seconds = (utc_now() - then).total_seconds()
    if seconds < 0:   return "Just now"
    if seconds < 60:  return "Just now"
    if seconds < 3600:
        m = int(seconds // 60)
        return f"{m} min ago" if m > 1 else "1 min ago"
    if seconds < 86400:
        h = int(seconds // 3600)
        return f"{h} hour{'s' if h > 1 else ''} ago"
    if seconds < 604800:
        d = int(seconds // 86400)
        return f"{d} day{'s' if d > 1 else ''} ago"
    if seconds < 2592000:
        w = int(seconds // 604800)
        return f"{w} week{'s' if w > 1 else ''} ago"
    return then.strftime('%d %b %Y')


def count_unread(user_id):
    try:
        conn = get_db()
        try:
            return conn.execute(
                'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
                (user_id,)
            ).fetchone()[0]
        finally:
            conn.close()
    except Exception:
        return 0


# ============================================================
# EMAIL / SMS / WHATSAPP CONFIG
# ============================================================
app.config['MAIL_SERVER']         = os.environ.get('MAIL_SERVER', 'smtp.gmail.com').strip()
app.config['MAIL_PORT']           = int(os.environ.get('MAIL_PORT', 587))
app.config['MAIL_USE_TLS']        = True
app.config['MAIL_USE_SSL']        = False
app.config['MAIL_USERNAME']       = os.environ.get('MAIL_USERNAME', '').strip()
app.config['MAIL_PASSWORD']       = os.environ.get('MAIL_PASSWORD', '').strip()
app.config['MAIL_SUPPRESS_SEND']  = False
app.config['MAIL_TIMEOUT']        = 10
app.config['MAIL_DEBUG']          = False
app.config['MAIL_DEFAULT_SENDER'] = os.environ.get(
    'MAIL_DEFAULT_SENDER',
    f"AGREVO <{app.config['MAIL_USERNAME']}>" if app.config['MAIL_USERNAME']
    else 'AGREVO <noreply@agrevo.local>'
)
mail = Mail(app)

TWILIO_ACCOUNT_SID   = os.environ.get('TWILIO_ACCOUNT_SID', '').strip()
TWILIO_AUTH_TOKEN    = os.environ.get('TWILIO_AUTH_TOKEN', '').strip()
TWILIO_FROM_NUMBER   = os.environ.get('TWILIO_FROM_NUMBER', '').strip()
TWILIO_WHATSAPP_FROM = os.environ.get('TWILIO_WHATSAPP_FROM', 'whatsapp:+14155238886').strip()

twilio_client = None
if TWILIO_AVAILABLE and TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN:
    try:
        twilio_client = TwilioClient(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
        try:
            _acct = twilio_client.api.accounts(TWILIO_ACCOUNT_SID).fetch()
            print(f"Twilio ready - account: {_acct.friendly_name}")
        except Exception as e:
            print(f"Twilio auth check failed: {e}")
            twilio_client = None
    except Exception as e:
        print(f"Twilio init failed: {e}")

EMAIL_ENABLED    = bool(app.config['MAIL_USERNAME'] and app.config['MAIL_PASSWORD'])
SMS_ENABLED      = bool(twilio_client and TWILIO_FROM_NUMBER)
WHATSAPP_ENABLED = bool(twilio_client and TWILIO_WHATSAPP_FROM)

print("=" * 60)
print(f"Email enabled:    {EMAIL_ENABLED}")
print(f"SMS enabled:      {SMS_ENABLED}")
print(f"WhatsApp enabled: {WHATSAPP_ENABLED}")
print("=" * 60)


# ============================================================
# DATABASE — SELF-HEALING
# ============================================================
_SCHEMA_LOCK = threading.Lock()


def _run_init_once():
    conn = sqlite3.connect(DATABASE, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('PRAGMA busy_timeout=30000')

        conn.execute('''CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            full_name TEXT NOT NULL,
            email TEXT UNIQUE NOT NULL,
            phone TEXT NOT NULL,
            password TEXT NOT NULL,
            location TEXT,
            language TEXT DEFAULT 'English',
            notify_email INTEGER DEFAULT 1,
            notify_sms INTEGER DEFAULT 1,
            notify_whatsapp INTEGER DEFAULT 1,
            profile_image TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS mandi_prices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            crop_name TEXT NOT NULL,
            location TEXT NOT NULL,
            min_price REAL NOT NULL,
            max_price REAL NOT NULL,
            modal_price REAL NOT NULL,
            date_recorded TEXT NOT NULL
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS products (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            quantity TEXT NOT NULL,
            unit TEXT,
            price TEXT NOT NULL,
            location TEXT,
            description TEXT,
            image_path TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS disease_info (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            crop_name TEXT NOT NULL,
            disease_name TEXT NOT NULL,
            description TEXT,
            symptoms TEXT,
            nutrient_guidance TEXT,
            prevention TEXT
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS schemes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            description TEXT,
            eligibility TEXT,
            category TEXT DEFAULT 'General',
            benefit_amount TEXT,
            apply_link TEXT,
            deadline TEXT,
            icon TEXT DEFAULT 'fa-file-invoice',
            is_featured INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            title TEXT NOT NULL,
            message TEXT NOT NULL,
            category TEXT DEFAULT 'system',
            icon TEXT DEFAULT 'fa-bell',
            is_read INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')

        conn.execute('''CREATE TABLE IF NOT EXISTS weather_state (
            user_id INTEGER PRIMARY KEY,
            condition TEXT,
            temp INTEGER,
            rain_mm REAL DEFAULT 0,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')

        for stmt in [
            "ALTER TABLE users ADD COLUMN language TEXT DEFAULT 'English'",
            "ALTER TABLE users ADD COLUMN notify_email INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN notify_sms INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN notify_whatsapp INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN profile_image TEXT",
            "ALTER TABLE schemes ADD COLUMN category TEXT DEFAULT 'General'",
            "ALTER TABLE schemes ADD COLUMN benefit_amount TEXT",
            "ALTER TABLE schemes ADD COLUMN apply_link TEXT",
            "ALTER TABLE schemes ADD COLUMN deadline TEXT",
            "ALTER TABLE schemes ADD COLUMN is_featured INTEGER DEFAULT 0",
            "ALTER TABLE weather_state ADD COLUMN rain_mm REAL DEFAULT 0",
        ]:
            try:
                conn.execute(stmt)
            except sqlite3.OperationalError:
                pass

        try:
            conn.execute("UPDATE notifications SET is_read = 0 WHERE is_read IS NULL")
            conn.execute("UPDATE users SET notify_email = 1 WHERE notify_email IS NULL")
            conn.execute("UPDATE users SET notify_sms = 1 WHERE notify_sms IS NULL")
            conn.execute("UPDATE users SET notify_whatsapp = 1 WHERE notify_whatsapp IS NULL")
        except Exception:
            pass

        if conn.execute('SELECT COUNT(*) FROM mandi_prices').fetchone()[0] == 0:
            today = datetime.now().strftime('%Y-%m-%d')
            conn.executemany(
                'INSERT INTO mandi_prices (crop_name, location, min_price, max_price, modal_price, date_recorded) VALUES (?,?,?,?,?,?)',
                [
                    ('Tomato', 'Vijayawada', 1200, 1500, 1350, today),
                    ('Onion', 'Guntur', 2200, 2800, 2500, today),
                    ('Potato', 'Rajahmundry', 1800, 2100, 1950, today),
                    ('Rice', 'Kurnool', 1850, 2050, 1950, today),
                    ('Wheat', 'Hyderabad', 2050, 2200, 2100, today),
                    ('Chilli', 'Warangal', 5000, 6000, 5500, today),
                ])

        if conn.execute('SELECT COUNT(*) FROM disease_info').fetchone()[0] == 0:
            conn.executemany(
                'INSERT INTO disease_info (crop_name, disease_name, description, symptoms, nutrient_guidance, prevention) VALUES (?,?,?,?,?,?)',
                [
                    ('Tomato', 'Early Blight', 'A fungal disease caused by Alternaria solani.', 'Dark brown spots with concentric rings on older leaves.', 'Maintain balanced crop nutrition.', 'Remove affected leaves. Avoid prolonged leaf wetness.'),
                    ('Tomato', 'Late Blight', 'A devastating disease caused by Phytophthora infestans.', 'Large water-soaked lesions on leaves.', 'Avoid overhead irrigation.', 'Destroy infected plants immediately.'),
                    ('Potato', 'Early Blight', 'A fungal disease causing defoliation.', 'Dark angular spots on older leaves.', 'Balanced crop nutrition.', 'Rotate crops. Remove infected debris.'),
                    ('Rice', 'Leaf Blast', 'The most severe fungal disease of rice.', 'Diamond-shaped lesions with gray centers.', 'Avoid excessive nitrogen.', 'Use resistant varieties.'),
                    ('Wheat', 'Leaf Rust', 'A fungal disease that forms orange-brown pustules.', 'Small, round, orange-brown pustules on leaves.', 'Use balanced nitrogen.', 'Plant resistant varieties.'),
                ])

        if conn.execute('SELECT COUNT(*) FROM schemes').fetchone()[0] == 0:
            future = (datetime.now() + timedelta(days=90)).strftime('%Y-%m-%d')
            far    = (datetime.now() + timedelta(days=365)).strftime('%Y-%m-%d')
            conn.executemany(
                '''INSERT INTO schemes (title, description, eligibility, category,
                    benefit_amount, apply_link, deadline, icon, is_featured)
                   VALUES (?,?,?,?,?,?,?,?,?)''',
                [
                    ('PM-KISAN', 'Direct income support of Rs 6000 per year.', 'Small and marginal farmers with landholding up to 2 hectares.', 'Income Support', 'Rs 6,000 / year', 'https://pmkisan.gov.in/', far, 'fa-hand-holding-dollar', 1),
                    ('Pradhan Mantri Fasal Bima Yojana (PMFBY)', 'Comprehensive crop insurance against natural calamities.', 'All farmers growing notified crops.', 'Crop Insurance', 'Up to Rs 2,00,000 coverage', 'https://pmfby.gov.in/', future, 'fa-shield-halved', 1),
                    ('Soil Health Card Scheme', 'Provides Soil Health Card every 2 years.', 'All farmers across India.', 'Soil & Nutrients', 'Free soil test', 'https://soilhealth.dac.gov.in/', far, 'fa-flask', 0),
                    ('E-NAM', 'Online trading platform connecting APMC mandis.', 'Farmers, FPOs, traders, and commission agents.', 'Market Access', 'Better prices', 'https://www.enam.gov.in/', far, 'fa-store', 0),
                    ('Kisan Credit Card (KCC)', 'Timely access to credit for cultivation.', 'All farmers, tenant farmers, sharecroppers.', 'Credit & Loans', 'Up to Rs 3,00,000', 'https://www.nabard.org/', far, 'fa-credit-card', 0),
                    ('PM Krishi Sinchayee Yojana (PMKSY)', 'Extends irrigation coverage and water use efficiency.', 'All farmers, higher subsidy for small farmers.', 'Irrigation', 'Up to 55% subsidy', 'https://pmksy.gov.in/', future, 'fa-droplet', 0),
                ])

        conn.commit()
    finally:
        conn.close()


def init_db(retries=5, delay=1.0):
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            _run_init_once()
            return
        except sqlite3.OperationalError as e:
            last_err = e
            if 'locked' in str(e).lower() or 'busy' in str(e).lower():
                print(f"DB locked, retry {attempt}/{retries} in {delay}s...")
                time.sleep(delay)
                continue
            raise
    raise RuntimeError(f"init_db failed after {retries} retries: {last_err}")


def get_db(auto_heal=True):
    conn = sqlite3.connect(DATABASE, timeout=60)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('PRAGMA synchronous=NORMAL')
        conn.execute('PRAGMA busy_timeout=60000')
        conn.execute('PRAGMA foreign_keys=ON')
    except sqlite3.OperationalError:
        pass

    if auto_heal:
        try:
            row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='users'"
            ).fetchone()
            if not row:
                conn.close()
                with _SCHEMA_LOCK:
                    probe = sqlite3.connect(DATABASE, timeout=30)
                    try:
                        exists = probe.execute(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='users'"
                        ).fetchone()
                    finally:
                        probe.close()
                    if not exists:
                        print("Detected empty DB - re-initializing schema...")
                        _run_init_once()
                conn = sqlite3.connect(DATABASE, timeout=60)
                conn.row_factory = sqlite3.Row
                try:
                    conn.execute('PRAGMA journal_mode=WAL')
                    conn.execute('PRAGMA synchronous=NORMAL')
                    conn.execute('PRAGMA busy_timeout=60000')
                    conn.execute('PRAGMA foreign_keys=ON')
                except sqlite3.OperationalError:
                    pass
        except sqlite3.OperationalError:
            pass

    return conn


try:
    init_db()
    print("Database initialized at import")
except Exception as e:
    print(f"Startup init_db failed (will retry in bootstrap): {e}")


# ============================================================
# AUTH DECORATOR
# ============================================================
def login_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if 'user_id' not in session:
            if request.path.startswith('/api/'):
                return json_no_cache(
                    {'error': 'not_authenticated', 'authenticated': False},
                    401
                )
            flash('Please login first.', 'danger')
            return redirect(url_for('login'))
        return f(*args, **kwargs)
    return decorated_function


# ============================================================
# CONTEXT PROCESSOR
# ============================================================
@app.context_processor
def inject_user():
    user = None
    unread_notifications = 0
    user_avatar = None
    user_initials = 'U'

    if 'user_id' in session:
        try:
            conn = get_db()
            row = conn.execute('SELECT * FROM users WHERE id = ?',
                               (session['user_id'],)).fetchone()
            unread_notifications = conn.execute(
                'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
                (session['user_id'],)).fetchone()[0]
            conn.close()

            if row:
                user = dict(row)
                fname = (user.get('full_name') or 'U').strip()
                user_initials = fname[0].upper() if fname else 'U'
                user_avatar = safe_avatar_url(user.get('profile_image'))
        except Exception as e:
            print(f"inject_user failed: {e}")

    return dict(
        user=user,
        user_avatar=user_avatar,
        user_initials=user_initials,
        unread_notifications=unread_notifications,
        current_user_id=session.get('user_id'),
    )


# ============================================================
# JINJA TRANSLATION COMPATIBILITY
# ============================================================
@app.context_processor
def inject_translation_function():
    def _(text):
        return text
    return {'_': _, 't': _}


# ============================================================
# JINJA FILTERS
# ============================================================
@app.template_filter('time_ago')
def time_ago_filter(ts):
    return time_ago(ts)


@app.template_filter('format_date')
def format_date_filter(value):
    if not value:
        return ''
    s = str(value).strip()
    try:
        return datetime.strptime(s.split('.')[0], '%Y-%m-%d %H:%M:%S').strftime('%d %b %Y')
    except Exception:
        pass
    try:
        return datetime.strptime(s.split(' ')[0], '%Y-%m-%d').strftime('%d %b %Y')
    except Exception:
        return s


@app.template_filter('days_left')
def days_left_filter(deadline):
    if not deadline:
        return None
    s = str(deadline).strip().split(' ')[0]
    try:
        d = datetime.strptime(s, '%Y-%m-%d').date()
        return (d - datetime.now().date()).days
    except Exception:
        return None


# ============================================================
# NOTIFICATION DISPATCHER
# ============================================================
class NotificationDispatcher:
    @staticmethod
    def _email_html(user_name, title, message, category):
        return f"""
        <div style="font-family:Arial,sans-serif;max-width:600px;margin:auto;
                    border:1px solid #e0e0e0;border-radius:12px;overflow:hidden;">
            <div style="background:#1b5e20;color:#fff;padding:20px;">
                <h2 style="margin:0;">AGREVO Notification</h2>
            </div>
            <div style="padding:24px;color:#333;">
                <p>Hello <b>{user_name or 'Farmer'}</b>,</p>
                <h3 style="color:#1b5e20;margin:16px 0 8px;">{title}</h3>
                <p style="line-height:1.6;color:#555;">{message}</p>
                <hr style="border:none;border-top:1px solid #eee;margin:24px 0;">
                <a href="http://localhost:5000/notifications"
                   style="display:inline-block;background:#4caf50;color:#fff;
                          padding:10px 20px;border-radius:6px;text-decoration:none;
                          font-weight:bold;">View in App</a>
            </div>
        </div>
        """

    @staticmethod
    def _send_email(to_email, subject, html_body):
        if not EMAIL_ENABLED or not to_email:
            return False
        try:
            with app.app_context():
                msg = MailMessage(subject=subject, recipients=[to_email])
                msg.html = html_body
                mail.send(msg)
            print(f"Email sent -> {to_email}")
            return True
        except Exception as e:
            print(f"EMAIL FAILED to {to_email}: {e}")
            return False

    @staticmethod
    def _normalize_phone(phone):
        if not phone:
            return None
        p = str(phone).strip().replace(' ', '').replace('-', '')
        if not p.startswith('+'):
            p = '+91' + p if (len(p) == 10 and p.isdigit()) else '+' + p
        return p

    @staticmethod
    def _send_sms(to_phone, body):
        if not SMS_ENABLED or not to_phone:
            return False
        try:
            phone = NotificationDispatcher._normalize_phone(to_phone)
            with app.app_context():
                msg = twilio_client.messages.create(
                    body=body[:300], from_=TWILIO_FROM_NUMBER, to=phone)
            print(f"SMS sent -> {phone}")
            return True
        except Exception as e:
            print(f"SMS FAILED to {to_phone}: {e}")
            return False

    @staticmethod
    def _send_whatsapp(to_phone, body):
        if not WHATSAPP_ENABLED or not to_phone:
            return False
        try:
            phone = NotificationDispatcher._normalize_phone(to_phone)
            with app.app_context():
                msg = twilio_client.messages.create(
                    body=body[:1000], from_=TWILIO_WHATSAPP_FROM,
                    to=f'whatsapp:{phone}')
            print(f"WhatsApp sent -> {phone}")
            return True
        except Exception as e:
            print(f"WHATSAPP FAILED to {to_phone}: {e}")
            return False

    @staticmethod
    def dispatch(user_id, title, message, category='system'):
        try:
            conn = get_db()
            user = conn.execute(
                '''SELECT full_name, email, phone,
                          notify_email, notify_sms, notify_whatsapp
                   FROM users WHERE id = ?''', (user_id,)).fetchone()
            conn.close()
        except Exception as e:
            print(f"dispatch user lookup failed: {e}")
            return
        if not user:
            return

        if EMAIL_ENABLED and user['notify_email'] and user['email']:
            html = NotificationDispatcher._email_html(
                user['full_name'], title, message, category)
            threading.Thread(
                target=NotificationDispatcher._send_email,
                args=(user['email'], f"AGREVO: {title}", html),
                daemon=True).start()

        sms_text = f"AGREVO: {title}\n{message[:140]}"
        if SMS_ENABLED and user['notify_sms'] and user['phone']:
            threading.Thread(
                target=NotificationDispatcher._send_sms,
                args=(user['phone'], sms_text), daemon=True).start()

        if WHATSAPP_ENABLED and user['notify_whatsapp'] and user['phone']:
            wa_text = f"*{title}*\n\n{message}\n\n- AGREVO"
            threading.Thread(
                target=NotificationDispatcher._send_whatsapp,
                args=(user['phone'], wa_text), daemon=True).start()


# ============================================================
# NOTIFICATION SERVICE
# ============================================================
class NotificationService:
    @staticmethod
    def _payload_from_row(row):
        return {
            'id': row['id'], 'user_id': row['user_id'],
            'title': row['title'], 'message': row['message'],
            'category': row['category'], 'icon': row['icon'],
            'is_read': bool(row['is_read']),
            'time_ago': time_ago(row['created_at']),
            'created_at': row['created_at'],
        }

    @staticmethod
    def _insert(conn, user_id, title, message, category, icon,
                dedupe_key=None, dedupe_date=True):
        if dedupe_key:
            if dedupe_date:
                exists = conn.execute(
                    """SELECT COUNT(*) FROM notifications
                       WHERE user_id = ? AND category = ?
                       AND title = ? AND DATE(created_at) = DATE('now')""",
                    (user_id, category, title)).fetchone()[0]
            else:
                exists = conn.execute(
                    """SELECT COUNT(*) FROM notifications
                       WHERE user_id = ? AND category = ? AND title = ?""",
                    (user_id, category, title)).fetchone()[0]
            if exists:
                return None

        cur = conn.execute(
            '''INSERT INTO notifications
               (user_id, title, message, category, icon)
               VALUES (?,?,?,?,?)''',
            (user_id, title, message, category, icon))
        row = conn.execute('SELECT * FROM notifications WHERE id = ?',
                           (cur.lastrowid,)).fetchone()
        try:
            NotificationDispatcher.dispatch(user_id, title, message, category)
        except Exception as e:
            print(f"Dispatcher error: {e}")
        return row

    @staticmethod
    def create(user_id, title, message, category='system', icon='fa-bell',
               broadcast=True, dedupe_key=None, dedupe_date=True):
        with _DB_WRITE_LOCK:
            conn = get_db()
            try:
                row = NotificationService._insert(
                    conn, user_id, title, message, category, icon,
                    dedupe_key, dedupe_date)
                conn.commit()
            finally:
                conn.close()
        if not row:
            return None
        payload = NotificationService._payload_from_row(row)
        payload['unread'] = count_unread(user_id)
        if broadcast:
            try:
                socketio.emit('new_notification', payload, room=f"user_{user_id}")
            except Exception as e:
                print(f"Socket emit error: {e}")
        return payload

    @staticmethod
    def broadcast_to_all(title, message, category='system', icon='fa-bell',
                         dedupe_key=None, dedupe_date=True):
        inserted = []
        with _DB_WRITE_LOCK:
            conn = get_db()
            try:
                user_ids = [r['id'] for r in conn.execute('SELECT id FROM users').fetchall()]
                for uid in user_ids:
                    row = NotificationService._insert(
                        conn, uid, title, message, category, icon,
                        dedupe_key, dedupe_date)
                    if row:
                        payload = NotificationService._payload_from_row(row)
                        payload['unread'] = count_unread(uid)
                        inserted.append(payload)
                conn.commit()
            finally:
                conn.close()
        for payload in inserted:
            try:
                socketio.emit('new_notification', payload,
                              room=f"user_{payload['user_id']}")
            except Exception as e:
                print(f"Broadcast emit error: {e}")
        return len(inserted)

    @staticmethod
    def broadcast_to_others(exclude_user_id, title, message,
                            category='system', icon='fa-bell',
                            dedupe_key=None, dedupe_date=True):
        inserted = []
        with _DB_WRITE_LOCK:
            conn = get_db()
            try:
                user_ids = [r['id'] for r in conn.execute(
                    'SELECT id FROM users WHERE id != ?', (exclude_user_id,)).fetchall()]
                for uid in user_ids:
                    row = NotificationService._insert(
                        conn, uid, title, message, category, icon,
                        dedupe_key, dedupe_date)
                    if row:
                        payload = NotificationService._payload_from_row(row)
                        payload['unread'] = count_unread(uid)
                        inserted.append(payload)
                conn.commit()
            finally:
                conn.close()
        for payload in inserted:
            try:
                socketio.emit('new_notification', payload,
                              room=f"user_{payload['user_id']}")
            except Exception as e:
                print(f"Broadcast emit error: {e}")
        return len(inserted)


# ============================================================
# SCHEME HELPERS
# ============================================================
def get_featured_schemes(conn, limit=2):
    featured = conn.execute(
        '''SELECT * FROM schemes WHERE is_featured = 1
           ORDER BY created_at DESC LIMIT ?''', (limit,)).fetchall()
    featured_list = [dict(r) for r in featured]
    if len(featured_list) >= limit:
        return featured_list[:limit]
    needed = limit - len(featured_list)
    featured_ids = [s['id'] for s in featured_list]
    if featured_ids:
        placeholders = ','.join('?' * len(featured_ids))
        extra = conn.execute(
            f'''SELECT * FROM schemes WHERE id NOT IN ({placeholders})
                ORDER BY is_featured DESC, created_at DESC LIMIT ?''',
            (*featured_ids, needed)).fetchall()
    else:
        extra = conn.execute(
            '''SELECT * FROM schemes
               ORDER BY is_featured DESC, created_at DESC LIMIT ?''',
            (needed,)).fetchall()
    featured_list.extend([dict(r) for r in extra])
    return featured_list[:limit]


def get_scheme_stats(conn):
    total = conn.execute('SELECT COUNT(*) FROM schemes').fetchone()[0]
    categories = conn.execute(
        '''SELECT category, COUNT(*) as cnt FROM schemes
           GROUP BY category ORDER BY cnt DESC''').fetchall()
    return {'total': total, 'by_category': [dict(c) for c in categories]}


# ============================================================
# WEATHER (resilient fetchers)
# ============================================================
def _fetch_weather_by_coords(lat, lon):
    try:
        cache_key = f"coords:{round(float(lat), 3)}:{round(float(lon), 3)}"
    except (TypeError, ValueError):
        return None

    cached = _weather_cache_get(cache_key)
    if cached:
        return cached

    url = (f"https://api.openweathermap.org/data/2.5/weather"
           f"?lat={lat}&lon={lon}"
           f"&appid={OPENWEATHER_API_KEY}&units=metric")

    for attempt in range(1, 4):
        try:
            r = http_get(url, timeout=(5, 15))
            if r.status_code == 200:
                data = r.json()
                _weather_cache_set(cache_key, data)
                return data
            elif r.status_code == 401:
                print("[WEATHER] 401 Unauthorized - check OPENWEATHER_API_KEY")
                return None
            elif r.status_code == 429:
                print(f"[WEATHER] 429 Rate limit (attempt {attempt})")
                time.sleep(2 ** attempt)
                continue
            else:
                print(f"[WEATHER] HTTP {r.status_code} (attempt {attempt})")
        except requests.exceptions.Timeout:
            print(f"[WEATHER] Timeout on attempt {attempt}/3 (coords)")
        except requests.exceptions.ConnectionError as e:
            print(f"[WEATHER] Connection error on attempt {attempt}/3: {e}")
        except Exception as e:
            print(f"[WEATHER] Unexpected error on attempt {attempt}/3: {e}")

        if attempt < 3:
            time.sleep(1.5 ** attempt)

    stale = _weather_cache_get_stale(cache_key)
    if stale:
        print("[WEATHER] Returning stale cached data (coords)")
        return stale
    return None


def _fetch_weather_by_city(city):
    if not city:
        return None

    cache_key = f"city:{city.strip().lower()}"
    cached = _weather_cache_get(cache_key)
    if cached:
        return cached

    url = (f"https://api.openweathermap.org/data/2.5/weather"
           f"?q={requests.utils.quote(city + ',IN')}"
           f"&appid={OPENWEATHER_API_KEY}&units=metric")

    for attempt in range(1, 4):
        try:
            r = http_get(url, timeout=(5, 15))
            if r.status_code == 200:
                data = r.json()
                _weather_cache_set(cache_key, data)
                return data
            elif r.status_code == 401:
                print("[WEATHER] 401 Unauthorized - check OPENWEATHER_API_KEY")
                return None
            elif r.status_code == 429:
                print(f"[WEATHER] 429 Rate limit (attempt {attempt})")
                time.sleep(2 ** attempt)
                continue
            elif r.status_code == 404:
                print(f"[WEATHER] City not found: {city}")
                return None
            else:
                print(f"[WEATHER] HTTP {r.status_code} (attempt {attempt})")
        except requests.exceptions.Timeout:
            print(f"[WEATHER] Timeout on attempt {attempt}/3 for {city}")
        except requests.exceptions.ConnectionError as e:
            print(f"[WEATHER] Connection error on attempt {attempt}/3: {e}")
        except Exception as e:
            print(f"[WEATHER] Unexpected error on attempt {attempt}/3: {e}")

        if attempt < 3:
            time.sleep(1.5 ** attempt)

    stale = _weather_cache_get_stale(cache_key)
    if stale:
        print(f"[WEATHER] Returning stale cached data for {city}")
        return stale
    return None


# ============================================================
# WEATHER CHANGE DETECTION (background)
# ============================================================
def check_weather_change(user_id):
    conn = get_db()
    title = msg = icon = None
    try:
        user = conn.execute('SELECT * FROM users WHERE id = ?', (user_id,)).fetchone()
        if not user:
            return
        user_location = (user['location'] or '').strip()
        if not user_location:
            return

        data = _fetch_weather_by_city(user_location)
        if not data:
            return

        temp    = int(round(data['main']['temp']))
        cond    = data['weather'][0]['main'].lower()
        rain_mm = float(data.get('rain', {}).get('1h', 0))
        rain_3h = float(data.get('rain', {}).get('3h', 0))

        if 'thunder' in cond: icon, label = 'fa-bolt', 'Thunderstorm'
        elif 'rain' in cond or 'drizzle' in cond: icon, label = 'fa-cloud-rain', 'Rainy'
        elif 'cloud' in cond: icon, label = 'fa-cloud', 'Cloudy'
        elif 'clear' in cond: icon, label = 'fa-sun', 'Sunny'
        elif any(k in cond for k in ('mist','fog','haze')): icon, label = 'fa-smog', 'Foggy'
        else: icon, label = 'fa-cloud-sun', 'Weather Update'

        prev = conn.execute('SELECT * FROM weather_state WHERE user_id = ?',
                            (user_id,)).fetchone()
        prev_cond = prev['condition'] if prev else None
        prev_temp = prev['temp'] if prev else None

        if prev:
            conn.execute(
                '''UPDATE weather_state SET condition=?, temp=?, rain_mm=?,
                   updated_at=CURRENT_TIMESTAMP WHERE user_id=?''',
                (label, temp, rain_mm, user_id))
        else:
            conn.execute(
                '''INSERT INTO weather_state (user_id, condition, temp, rain_mm)
                   VALUES (?,?,?,?)''', (user_id, label, temp, rain_mm))
        conn.commit()

        condition_changed = (prev_cond is not None and prev_cond != label)
        heavy_rain        = (rain_mm >= 2.5) or (rain_3h >= 10.0)
        temp_jump         = (prev_temp is not None and abs(temp - prev_temp) >= 8)

        rain_already_sent = False
        if heavy_rain:
            recent = conn.execute(
                """SELECT COUNT(*) FROM notifications
                   WHERE user_id = ? AND category = 'weather'
                   AND title LIKE 'Heavy Rain%'
                   AND datetime(created_at) >= datetime('now','-1 hour')""",
                (user_id,)).fetchone()[0]
            rain_already_sent = recent > 0

        if not (condition_changed or (heavy_rain and not rain_already_sent) or temp_jump):
            return

        if heavy_rain and not rain_already_sent:
            icon  = 'fa-cloud-showers-heavy'
            title = f'Heavy Rain Alert - {user_location}'
            parts = []
            if rain_mm > 0:
                parts.append(f'{rain_mm:.1f} mm in the last hour')
            if rain_3h > 0:
                parts.append(f'{rain_3h:.1f} mm in the last 3 hours')
            rain_info = ' and '.join(parts) if parts else 'significant rainfall'
            msg = (f'Rainfall: {rain_info}. Temperature {temp}C. '
                   f'Ensure field drainage, delay spraying, '
                   f'and protect harvested crops.')
        elif condition_changed:
            title = f'Weather changed to {label} in {user_location}'
            msg_map = {
                'Thunderstorm':   f'Thunderstorm at {temp}C. Stay indoors and secure livestock.',
                'Rainy':          f'Rain detected ({rain_mm:.1f} mm/h) at {temp}C. Cover harvested produce.',
                'Cloudy':         f'Cloud cover at {temp}C. Good conditions for field work.',
                'Sunny':          f'Clear skies at {temp}C. Ideal for harvesting and drying.',
                'Foggy':          f'Low visibility at {temp}C. Take care with morning travel.',
                'Weather Update': f'Condition shifted to {label} at {temp}C.',
            }
            msg = msg_map.get(label, f'Current temperature: {temp}C.')
        elif temp_jump:
            icon  = 'fa-temperature-high'
            title = f'Sharp Temperature Change in {user_location}'
            msg = (f'Temperature shifted by {abs(temp - prev_temp)}C '
                   f'(now {temp}C). Adjust irrigation and crop protection accordingly.')
    finally:
        conn.close()

    if title:
        try:
            with app.app_context():
                NotificationService.create(
                    user_id, title, msg, 'weather', icon, dedupe_key=None)
        except Exception as e:
            print(f"Weather alert dispatch failed: {e}")


def generate_realtime_notifications(conn, user_id):
    user = conn.execute('SELECT * FROM users WHERE id = ?', (user_id,)).fetchone()
    if not user:
        return
    check_weather_change(user_id)
    exists_welcome = conn.execute(
        "SELECT COUNT(*) FROM notifications WHERE user_id = ? AND category = 'welcome'",
        (user_id,)).fetchone()[0]
    if exists_welcome == 0:
        NotificationService.create(
            user_id, 'Welcome to AGREVO!',
            'Explore crop recommendation, market prices, and disease detection to grow smarter.',
            'welcome', 'fa-leaf', dedupe_key='welcome', dedupe_date=False)


# ============================================================
# AUTO MARKET PRICE REFRESH
# ============================================================
def refresh_market_prices_and_notify():
    updates = []
    alerts  = []
    today   = datetime.now().strftime('%Y-%m-%d')

    with _DB_WRITE_LOCK:
        conn = get_db()
        try:
            rows = conn.execute('SELECT * FROM mandi_prices').fetchall()
            for r in rows:
                old_price = float(r['modal_price'])
                drift = random.uniform(-0.08, 0.08)
                new_price = round(old_price * (1 + drift), 2)
                pct = abs((new_price - old_price) / old_price * 100) if old_price else 0
                updates.append((new_price, today, r['id']))

                if pct >= 5:
                    direction = 'up' if new_price > old_price else 'down'
                    alerts.append({
                        'title': f'{r["crop_name"]} price {direction} {pct:.1f}%',
                        'message': (f'{r["crop_name"]} in {r["location"]}: '
                                    f'Rs {old_price:.0f} -> Rs {new_price:.0f} '
                                    f'({direction} {pct:.1f}%). '),
                        'dedupe': f'price-{r["id"]}-{today}-{direction}',
                    })

            conn.executemany(
                'UPDATE mandi_prices SET modal_price = ?, date_recorded = ? WHERE id = ?',
                updates)
            conn.commit()
            print(f"Market prices refreshed at "
                  f"{datetime.now().strftime('%H:%M:%S')} ({len(updates)} rows)")
        except sqlite3.OperationalError as e:
            if 'locked' in str(e).lower():
                print("Market refresh: DB busy - will retry next cycle")
                return
            raise
        finally:
            conn.close()

    for alert in alerts:
        try:
            with app.app_context():
                NotificationService.broadcast_to_all(
                    title=alert['title'],
                    message=alert['message'],
                    category='market',
                    icon='fa-chart-line',
                    dedupe_key=alert['dedupe'])
        except Exception as e:
            print(f"Market alert dispatch failed: {e}")


def market_price_worker():
    time.sleep(30)
    while True:
        try:
            with app.app_context():
                for attempt in range(3):
                    try:
                        refresh_market_prices_and_notify()
                        break
                    except sqlite3.OperationalError as e:
                        if 'locked' in str(e).lower() and attempt < 2:
                            wait = 2 ** attempt
                            print(f"Market refresh retry {attempt+1}/3 in {wait}s...")
                            time.sleep(wait)
                            continue
                        raise
        except Exception as e:
            print(f"Market refresh failed: {e}")
        time.sleep(6 * 60 * 60)


def start_market_worker():
    t = threading.Thread(target=market_price_worker, daemon=True)
    t.start()
    print("Market price auto-refresh worker started")


# ============================================================
# CROP RECOMMENDATION — 15 CROPS
# ------------------------------------------------------------
# Reference-model scoring. 100 points total:
#   Season         10
#   Soil type      10
#   Soil pH        10
#   Temperature    20
#   Rainfall       15
#   Humidity        5
#   Soil N         10  (medium = full, high = 80%, low = 0)
#   Soil P         10  (same rule)
#   Soil K         10  (same rule)
#
# N/P/K inputs must be AVAILABLE soil nutrients in kg/ha (soil test),
# not fertilizer amounts. Soil-test reference used:
#   N: <240 low, 240-480 medium, >480 high
#   P: <11 low, 11-22 medium, >22 high (Olsen)
#   K: <110 low, 110-280 medium, >280 high
#
# Decision support only — not a substitute for local agronomy advice.
# ============================================================

CROP_REQUIREMENTS = {
    'Rice': {
        'seasons': ['Kharif', 'Rabi'],
        'soil': ['Loamy', 'Clay', 'Alluvial'],
        'ph_min': 5.0, 'ph_max': 7.0,
        'temp_min': 20, 'temp_max': 35,
        'humidity_min': 65, 'humidity_max': 85,
        'rain_min': 1000, 'rain_max': 2000,
    },
    'Maize': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Sandy', 'Alluvial', 'Black', 'Red'],
        'ph_min': 6.0, 'ph_max': 7.5,
        'temp_min': 21, 'temp_max': 32,
        'humidity_min': 50, 'humidity_max': 80,
        'rain_min': 500, 'rain_max': 750,
    },
    'Groundnut': {
        'seasons': ['Kharif', 'Zaid'],
        'soil': ['Sandy', 'Loamy', 'Red'],
        'ph_min': 5.3, 'ph_max': 6.6,
        'temp_min': 24, 'temp_max': 34,
        'humidity_min': 50, 'humidity_max': 70,
        'rain_min': 500, 'rain_max': 1000,
    },
    'Cotton': {
        'seasons': ['Kharif'],
        'soil': ['Black', 'Alluvial', 'Red'],
        'ph_min': 5.5, 'ph_max': 8.0,
        'temp_min': 21, 'temp_max': 35,
        'humidity_min': 50, 'humidity_max': 70,
        'rain_min': 500, 'rain_max': 1000,
    },
    'Wheat': {
        'seasons': ['Rabi'],
        'soil': ['Loamy', 'Clay', 'Alluvial', 'Sandy'],
        'ph_min': 6.0, 'ph_max': 7.5,
        'temp_min': 15, 'temp_max': 25,
        'humidity_min': 40, 'humidity_max': 65,
        'rain_min': 350, 'rain_max': 600,
    },
    'Sugarcane': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Clay', 'Alluvial', 'Black'],
        'ph_min': 6.5, 'ph_max': 7.5,
        'temp_min': 20, 'temp_max': 35,
        'humidity_min': 60, 'humidity_max': 85,
        'rain_min': 1500, 'rain_max': 2500,
    },
    'Tomato': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Sandy', 'Alluvial'],
        'ph_min': 5.5, 'ph_max': 7.0,
        'temp_min': 18, 'temp_max': 30,
        'humidity_min': 55, 'humidity_max': 75,
        'rain_min': 600, 'rain_max': 1200,
    },
    'Potato': {
        'seasons': ['Rabi'],
        'soil': ['Sandy', 'Loamy', 'Alluvial'],
        'ph_min': 5.0, 'ph_max': 6.5,
        'temp_min': 15, 'temp_max': 25,
        'humidity_min': 60, 'humidity_max': 80,
        'rain_min': 500, 'rain_max': 700,
    },
    'Onion': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Alluvial', 'Sandy'],
        'ph_min': 6.0, 'ph_max': 7.0,
        'temp_min': 13, 'temp_max': 25,
        'humidity_min': 50, 'humidity_max': 70,
        'rain_min': 350, 'rain_max': 550,
    },
    'Chilli': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Alluvial', 'Black'],
        'ph_min': 6.0, 'ph_max': 7.0,
        'temp_min': 20, 'temp_max': 30,
        'humidity_min': 50, 'humidity_max': 70,
        'rain_min': 600, 'rain_max': 1200,
    },
    'Brinjal': {
        'seasons': ['Kharif', 'Rabi', 'Zaid'],
        'soil': ['Loamy', 'Alluvial', 'Black'],
        'ph_min': 5.5, 'ph_max': 7.0,
        'temp_min': 22, 'temp_max': 30,
        'humidity_min': 55, 'humidity_max': 75,
        'rain_min': 600, 'rain_max': 1000,
    },
    'Okra': {
        'seasons': ['Kharif', 'Zaid'],
        'soil': ['Loamy', 'Sandy', 'Alluvial'],
        'ph_min': 6.0, 'ph_max': 7.5,
        'temp_min': 24, 'temp_max': 32,
        'humidity_min': 55, 'humidity_max': 80,
        'rain_min': 500, 'rain_max': 1000,
    },
    'Chickpea': {
        'seasons': ['Rabi'],
        'soil': ['Loamy', 'Sandy', 'Black'],
        'ph_min': 6.0, 'ph_max': 8.0,
        'temp_min': 15, 'temp_max': 25,
        'humidity_min': 40, 'humidity_max': 60,
        'rain_min': 300, 'rain_max': 600,
    },
    'Green Gram': {
        'seasons': ['Kharif', 'Zaid', 'Rabi'],
        'soil': ['Sandy', 'Loamy', 'Alluvial', 'Black'],
        'ph_min': 6.0, 'ph_max': 7.5,
        'temp_min': 25, 'temp_max': 32,
        'humidity_min': 50, 'humidity_max': 70,
        'rain_min': 350, 'rain_max': 700,
    },
    'Sunflower': {
        'seasons': ['Rabi', 'Kharif', 'Zaid'],
        'soil': ['Loamy', 'Sandy', 'Black', 'Alluvial'],
        'ph_min': 6.0, 'ph_max': 7.5,
        'temp_min': 20, 'temp_max': 30,
        'humidity_min': 40, 'humidity_max': 70,
        'rain_min': 400, 'rain_max': 750,
    },
}

SUPPORTED_CROPS = list(CROP_REQUIREMENTS.keys())

SOIL_TEST_RANGES = {
    'nitrogen':   {'low_max': 240.0, 'medium_max': 480.0},
    'phosphorus': {'low_max': 11.0,  'medium_max': 22.0},
    'potassium':  {'low_max': 110.0, 'medium_max': 280.0},
}


def _partial_score(value, minimum, maximum, full_points):
    if value is None:
        return 0.0, 'unknown'

    width = max(float(maximum - minimum), 1.0)

    if minimum <= value <= maximum:
        return float(full_points), 'ideal'

    distance = (minimum - value) if value < minimum else (value - maximum)
    ratio = distance / width

    if ratio <= 0.10:
        return full_points * 0.70, 'close'
    if ratio <= 0.25:
        return full_points * 0.40, 'far'
    return 0.0, 'very_far'


def _soil_nutrient_status(nutrient, value):
    limits = SOIL_TEST_RANGES[nutrient]
    if value < limits['low_max']:
        return 'low'
    if value <= limits['medium_max']:
        return 'medium'
    return 'high'


def _nutrient_score(nutrient, value, full_points):
    status = _soil_nutrient_status(nutrient, value)
    if status == 'medium':
        return float(full_points), status
    if status == 'high':
        return full_points * 0.80, status
    return 0.0, status


def calculate_suitability(
    crop, season, soil, soil_ph, n, p, k, temp, humidity, rainfall
):
    req = CROP_REQUIREMENTS[crop]
    season = (season or '').strip().title()
    soil = (soil or '').strip().title()

    matching = []
    non_matching = []

    # Season — 10
    season_ok = season in req['seasons']
    season_score = 10 if season_ok else 0
    if season_ok:
        matching.append(
            f"Season '{season}' is compatible with the reference season(s): "
            f"{', '.join(req['seasons'])}."
        )
    else:
        non_matching.append(
            f"Season '{season}' is outside the common reference season(s): "
            f"{', '.join(req['seasons'])}."
        )

    # Soil — 10
    soil_ok = soil in req['soil']
    soil_score = 10 if soil_ok else 0
    if soil_ok:
        matching.append(
            f"Soil '{soil}' is compatible with the reference soil types."
        )
    else:
        non_matching.append(
            f"Soil '{soil}' is not in the preferred reference soil types: "
            f"{', '.join(req['soil'])}."
        )

    # Soil pH — 10
    ph_score, ph_band = _partial_score(soil_ph, req['ph_min'], req['ph_max'], 10)
    if ph_band == 'ideal':
        matching.append(
            f"Soil pH {soil_ph:.1f} is within the reference range "
            f"{req['ph_min']:.1f}–{req['ph_max']:.1f}."
        )
    elif ph_band in ('close', 'far'):
        non_matching.append(
            f"Soil pH {soil_ph:.1f} is near but outside "
            f"{req['ph_min']:.1f}–{req['ph_max']:.1f} (partial score)."
        )
    else:
        non_matching.append(
            f"Soil pH {soil_ph:.1f} is far outside "
            f"{req['ph_min']:.1f}–{req['ph_max']:.1f}."
        )

    # Temperature — 20
    temp_score, temp_band = _partial_score(temp, req['temp_min'], req['temp_max'], 20)
    if temp_band == 'ideal':
        matching.append(
            f"Temperature {temp:.1f}°C is within "
            f"{req['temp_min']}–{req['temp_max']}°C."
        )
    elif temp_band in ('close', 'far'):
        non_matching.append(
            f"Temperature {temp:.1f}°C is near but outside "
            f"{req['temp_min']}–{req['temp_max']}°C (partial score)."
        )
    else:
        non_matching.append(
            f"Temperature {temp:.1f}°C is far outside "
            f"{req['temp_min']}–{req['temp_max']}°C."
        )

    # Rainfall — 15
    rain_score, rain_band = _partial_score(rainfall, req['rain_min'], req['rain_max'], 15)
    if rain_band == 'ideal':
        matching.append(
            f"Seasonal rainfall/water availability {rainfall:.1f} mm is within "
            f"{req['rain_min']}–{req['rain_max']} mm."
        )
    elif rain_band in ('close', 'far'):
        non_matching.append(
            f"Seasonal rainfall/water availability {rainfall:.1f} mm is near but "
            f"outside {req['rain_min']}–{req['rain_max']} mm (partial score)."
        )
    else:
        non_matching.append(
            f"Seasonal rainfall/water availability {rainfall:.1f} mm is far outside "
            f"{req['rain_min']}–{req['rain_max']} mm."
        )

    # Humidity — 5
    humidity_score, humidity_band = _partial_score(
        humidity, req['humidity_min'], req['humidity_max'], 5
    )
    if humidity_band == 'ideal':
        matching.append(
            f"Relative humidity {humidity:.1f}% is within "
            f"{req['humidity_min']}–{req['humidity_max']}%."
        )
    elif humidity_band in ('close', 'far'):
        non_matching.append(
            f"Relative humidity {humidity:.1f}% is near but outside "
            f"{req['humidity_min']}–{req['humidity_max']}% (partial score)."
        )
    else:
        non_matching.append(
            f"Relative humidity {humidity:.1f}% is outside the reference range "
            f"{req['humidity_min']}–{req['humidity_max']}%."
        )

    # N / P / K — 10 each
    n_score, n_status = _nutrient_score('nitrogen', n, 10)
    p_score, p_status = _nutrient_score('phosphorus', p, 10)
    k_score, k_status = _nutrient_score('potassium', k, 10)

    for label, key, value, status in (
        ('N', 'nitrogen', n, n_status),
        ('P', 'phosphorus', p, p_status),
        ('K', 'potassium', k, k_status),
    ):
        limits = SOIL_TEST_RANGES[key]
        if status == 'medium':
            matching.append(
                f"{label} {value:.1f} kg/ha is in the medium/adequate soil-test class."
            )
        elif status == 'high':
            matching.append(
                f"{label} {value:.1f} kg/ha is high in the soil-test class; "
                f"the model does not reward excess."
            )
        else:
            non_matching.append(
                f"{label} {value:.1f} kg/ha is low in the soil-test class "
                f"(below {limits['low_max']:.0f} kg/ha reference)."
            )

    total = (
        season_score + soil_score + ph_score + temp_score + rain_score
        + humidity_score + n_score + p_score + k_score
    )
    score = int(round(max(0.0, min(100.0, total))))

    if score >= 80:
        suitability = 'Highly Suitable'
    elif score >= 65:
        suitability = 'Suitable'
    elif score >= 50:
        suitability = 'Moderately Suitable'
    elif score >= 35:
        suitability = 'Low Suitability'
    else:
        suitability = 'Not Suitable'

    return {
        'crop': crop,
        'season': season,
        'score': score,
        'suitability': suitability,
        'suitable': score >= 50,
        'season_score': season_score,
        'soil_score': soil_score,
        'ph_score': ph_score,
        'n_score': n_score,
        'p_score': p_score,
        'k_score': k_score,
        'temp_score': temp_score,
        'humidity_score': humidity_score,
        'rain_score': rain_score,
        'matching': matching,
        'non_matching': non_matching,
        'reasons': matching + non_matching,
        'nutrient_status': {'N': n_status, 'P': p_status, 'K': k_status},
        'reference': {
            'soil': req['soil'],
            'ph': f"{req['ph_min']:.1f}–{req['ph_max']:.1f}",
            'temperature': f"{req['temp_min']}–{req['temp_max']} °C",
            'humidity': f"{req['humidity_min']}–{req['humidity_max']} %",
            'rainfall': f"{req['rain_min']}–{req['rain_max']} mm",
        },
    }


def simulate_disease_detection(crop_name):
    diseases = {
        'Tomato': ['Early Blight', 'Late Blight'],
        'Potato': ['Early Blight', 'Late Blight'],
        'Rice': ['Leaf Blast'],
        'Wheat': ['Leaf Rust'],
        'Groundnut': ['Early Blight'],
        'Cotton': ['Leaf Curl Virus']
    }
    crop_diseases = diseases.get(crop_name, ['Early Blight', 'Late Blight', 'Leaf Blast', 'Leaf Rust'])
    return random.choice(crop_diseases), random.randint(65, 95)


# ============================================================
# SMART AI ASSISTANT
# ============================================================
GROQ_API_KEY = os.environ.get('GROQ_API_KEY', '').strip()

GROQ_FALLBACK_MODELS = [
    'llama-3.3-70b-versatile',
    'llama-3.1-8b-instant',
    'llama-3.1-70b-versatile',
    'llama3-70b-8192',
    'llama3-8b-8192',
    'mixtral-8x7b-32768',
]


def _pick_first_working_model():
    if not GROQ_API_KEY:
        return GROQ_FALLBACK_MODELS[0]
    try:
        r = http_get(
            'https://api.groq.com/openai/v1/models',
            headers={'Authorization': f'Bearer {GROQ_API_KEY}'},
            timeout=(5, 12),
        )
        if r.status_code == 200:
            available = {m['id'] for m in r.json().get('data', [])}
            for preferred in GROQ_FALLBACK_MODELS:
                if preferred in available:
                    print(f"Auto-picked Groq model: {preferred}")
                    return preferred
            if available:
                first = sorted(available)[0]
                print(f"Fallback to Groq model: {first}")
                return first
    except Exception as e:
        print(f"Model auto-pick failed: {e}")
    return GROQ_FALLBACK_MODELS[0]


GROQ_MODEL = os.environ.get('GROQ_MODEL') or _pick_first_working_model()
GROQ_URL   = 'https://api.groq.com/openai/v1/chat/completions'

print("=" * 60)
print(f"Groq LLM enabled: {bool(GROQ_API_KEY)}  (primary model: {GROQ_MODEL})")
print("=" * 60)


# ------------------------------------------------------------
# NAVIGATION
# ------------------------------------------------------------
NAV_TRIGGERS = [
    'open ', 'go to ', 'goto ', 'take me to ', 'take me ',
    'show me the ', 'show me page', 'show me my ',
    'navigate to ', 'navigate ', 'jump to ', 'visit ',
    'launch ', 'bring me to ', 'switch to ',
    'i want to see the page',
]


def _wants_navigation(cmd):
    cl = (cmd or '').lower().strip()
    return any(t in cl for t in NAV_TRIGGERS)


ASSISTANT_NAV = {
    'weather':        {'route': 'weather',               'label': 'weather page',
                       'keywords': ['weather', 'forecast']},
    'market_prices':  {'route': 'market_prices',         'label': 'market prices page',
                       'keywords': ['market price', 'market prices', 'mandi',
                                    'mandi price', 'crop price', 'crop prices']},
    'marketplace':    {'route': 'marketplace',           'label': 'marketplace',
                       'keywords': ['marketplace', 'market place', 'buy', 'shop']},
    'sell_product':   {'route': 'sell_product',          'label': 'sell page',
                       'keywords': ['sell', 'sell product', 'sell page',
                                    'list product']},
    'my_listings':    {'route': 'my_listings',           'label': 'my listings',
                       'keywords': ['my listing', 'my listings', 'my products']},
    'crop_recommend': {'route': 'crop_recommendation',   'label': 'crop recommendation tool',
                       'keywords': ['crop recommend', 'crop recommendation',
                                    'recommend', 'best crop', 'crop suggestion']},
    'disease':        {'route': 'crop_health_assistant', 'label': 'crop health assistant',
                       'keywords': ['disease', 'crop health', 'detect',
                                    'leaf disease', 'plant disease']},
    'schemes':        {'route': 'government_schemes',    'label': 'government schemes',
                       'keywords': ['scheme', 'schemes', 'subsidy',
                                    'government scheme']},
    'notifications':  {'route': 'notifications',         'label': 'notifications',
                       'keywords': ['notification', 'notifications', 'alerts',
                                    'my alerts']},
    'profile':        {'route': 'profile',               'label': 'profile',
                       'keywords': ['profile', 'account', 'my account']},
    'dashboard':      {'route': 'dashboard',             'label': 'dashboard',
                       'keywords': ['dashboard', 'home', 'main page']},
    'settings':       {'route': 'settings',              'label': 'settings',
                       'keywords': ['settings', 'preferences']},
    'assistant':      {'route': 'assistant',             'label': 'AI assistant',
                       'keywords': ['assistant', 'ai assistant', 'chat']},
    'change_password':{'route': 'change_password',       'label': 'change password page',
                       'keywords': ['change password', 'reset password']},
}


def _detect_nav_target(cmd):
    if not _wants_navigation(cmd):
        return None
    cl = cmd.lower()
    for key, data in ASSISTANT_NAV.items():
        aliases = [key.replace('_', ' '), data['label'].lower()] + data.get('keywords', [])
        aliases = sorted(set(aliases), key=len, reverse=True)
        for alias in aliases:
            if alias.lower() in cl:
                return key
    return None


# ------------------------------------------------------------
# CROP PRICE
# ------------------------------------------------------------
CROP_PRICE_KEYWORDS = {
    'tomato': 'Tomato',
    'onion':  'Onion',
    'potato': 'Potato',
    'rice':   'Rice',
    'paddy':  'Rice',
    'wheat':  'Wheat',
    'chilli': 'Chilli',
    'chili':  'Chilli',
    'maize':  'Maize',
    'cotton': 'Cotton',
}


def _matched_crop(cmd):
    cl = (cmd or '').lower()
    for kw, crop in CROP_PRICE_KEYWORDS.items():
        if re.search(r'(?<!\w)' + re.escape(kw) + r'(?!\w)', cl):
            return crop
    return None


def _is_price_query(cmd):
    cl = (cmd or '').lower()
    has_price_word = any(w in cl for w in (
        'price', 'rate', 'cost', 'how much', 'mandi rate'
    ))
    if not has_price_word:
        return False
    return _matched_crop(cl) is not None


def _get_crop_price_rows(crop):
    try:
        conn = get_db()
        rows = conn.execute(
            '''SELECT crop_name, location, min_price, max_price,
                      modal_price, date_recorded
               FROM mandi_prices
               WHERE crop_name = ?
               ORDER BY date_recorded DESC
               LIMIT 5''', (crop,)).fetchall()
        conn.close()
        return [dict(r) for r in rows]
    except Exception as e:
        print(f"_get_crop_price_rows: {e}")
        return []


# ------------------------------------------------------------
# WEATHER QUERY HELPERS
# ------------------------------------------------------------
WEATHER_KEYWORDS = [
    'weather', 'rain', 'raining', 'temperature', 'temp',
    'humidity', 'humid', 'forecast', 'climate', 'wind',
    'sunny', 'cloudy', 'foggy', 'storm', 'stormy',
    'hot', 'cold', 'pressure',
]


def _is_weather_query(cmd):
    cl = (cmd or '').lower()
    return any(kw in cl for kw in WEATHER_KEYWORDS)


def _which_weather_field(cmd):
    cl = (cmd or '').lower()
    if 'humidity' in cl or 'humid' in cl:
        return 'humidity'
    if 'temperature' in cl or 'temp' in cl or 'hot' in cl or 'cold' in cl:
        return 'temperature'
    if 'rain' in cl or 'raining' in cl:
        return 'rain'
    if 'wind' in cl:
        return 'wind'
    if 'pressure' in cl:
        return 'pressure'
    if 'forecast' in cl or 'climate' in cl:
        return 'forecast'
    return 'full'


def _format_weather_reply(d, field='full'):
    temp   = int(round(d['main']['temp']))
    feels  = int(round(d['main']['feels_like']))
    humid  = d['main']['humidity']
    wind   = int(round(d['wind']['speed']))
    press  = d['main'].get('pressure', 0)
    cond   = d['weather'][0]['main']
    desc   = d['weather'][0].get('description', cond)
    rain1h = float(d.get('rain', {}).get('1h', 0))
    rain3h = float(d.get('rain', {}).get('3h', 0))
    city   = d.get('name', 'your location')

    if field == 'humidity':
        return (f"<b>Humidity in {city}</b><br><br>"
                f"Current humidity: <b>{humid}%</b><br>"
                f"Temperature: {temp}C (feels {feels}C)<br>"
                f"Condition: {desc.title()}")

    if field == 'temperature':
        return (f"<b>Temperature in {city}</b><br><br>"
                f"Current: <b>{temp}C</b><br>"
                f"Feels like: {feels}C<br>"
                f"Humidity: {humid}%<br>"
                f"Condition: {desc.title()}")

    if field == 'rain':
        if rain1h > 0 or rain3h > 0:
            return (f"<b>Rain in {city}</b><br><br>"
                    f"Last hour: <b>{rain1h:.1f} mm</b><br>"
                    f"Last 3 hours: <b>{rain3h:.1f} mm</b><br>"
                    f"Condition: {desc.title()}")
        return (f"<b>Rain in {city}</b><br><br>"
                f"No rain right now.<br>"
                f"Condition: {desc.title()}<br>"
                f"Humidity: {humid}%")

    if field == 'wind':
        return (f"<b>Wind in {city}</b><br><br>"
                f"Wind speed: <b>{wind} m/s</b><br>"
                f"Temperature: {temp}C<br>"
                f"Humidity: {humid}%")

    if field == 'pressure':
        return (f"<b>Air pressure in {city}</b><br><br>"
                f"Pressure: <b>{press} hPa</b><br>"
                f"Temperature: {temp}C<br>"
                f"Humidity: {humid}%")

    lines = [f"<b>Live Weather - {city}</b><br><br>"]
    lines.append(f"Temperature: <b>{temp}C</b> (feels {feels}C)<br>")
    lines.append(f"Condition: <b>{desc.title()}</b><br>")
    lines.append(f"Humidity: <b>{humid}%</b><br>")
    lines.append(f"Wind: <b>{wind} m/s</b><br>")
    lines.append(f"Pressure: <b>{press} hPa</b><br>")
    if rain1h > 0 or rain3h > 0:
        lines.append(f"Rain: <b>{rain1h:.1f} mm/h</b>")
        if rain3h > 0:
            lines.append(f" / {rain3h:.1f} mm/3h")
        lines.append("<br>")

    if rain1h >= 2.5 or rain3h >= 10:
        lines.append("<br><b>Heavy rain.</b> Ensure field drainage and delay spraying.")
    elif 'thunder' in cond.lower():
        lines.append("<br><b>Thunderstorm.</b> Stay indoors and secure livestock.")
    elif temp >= 38:
        lines.append("<br><b>Very hot.</b> Irrigate early morning or evening.")
    elif temp <= 8:
        lines.append("<br><b>Cold.</b> Protect sensitive crops from frost.")

    lines.append('<br><br>Say <b>"open weather page"</b> for the full forecast.')
    return ''.join(lines)


def _live_weather_reply(user_id, field='full', lat=None, lon=None):
    d = None

    if lat is not None and lon is not None:
        try:
            d = _fetch_weather_by_coords(lat, lon)
            if d:
                print(f"[WEATHER] Using GPS ({lat}, {lon}) -> {d.get('name')}")
        except Exception as e:
            print(f"[WEATHER] GPS fetch failed: {e}")

    if not d:
        print("[WEATHER] Current GPS coordinates are missing or unavailable; "
              "refusing profile-location fallback")
        return None

    return _format_weather_reply(d, field=field)


# ------------------------------------------------------------
# GOVERNMENT SCHEMES (DB lookup)
# ------------------------------------------------------------
SCHEME_ALIASES = {
    'pm-kisan': 'PM-KISAN',
    'pm kisan': 'PM-KISAN',
    'pmkisan': 'PM-KISAN',
    'kisan': 'PM-KISAN',
    'pmfby': 'Pradhan Mantri Fasal Bima Yojana (PMFBY)',
    'pm fasal bima': 'Pradhan Mantri Fasal Bima Yojana (PMFBY)',
    'fasal bima': 'Pradhan Mantri Fasal Bima Yojana (PMFBY)',
    'soil health card': 'Soil Health Card Scheme',
    'soil health': 'Soil Health Card Scheme',
    'e-nam': 'E-NAM',
    'enam': 'E-NAM',
    'kcc': 'Kisan Credit Card (KCC)',
    'kisan credit card': 'Kisan Credit Card (KCC)',
    'pmksy': 'PM Krishi Sinchayee Yojana (PMKSY)',
}


def _is_scheme_query(cmd):
    cl = (cmd or '').lower()
    generic = any(w in cl for w in (
        'scheme', 'schemes', 'subsidy', 'government scheme', 'yojana',
        'benefit', 'eligibility', 'apply link', 'deadline',
    ))
    if generic:
        return True
    return any(a in cl for a in SCHEME_ALIASES)


def _find_scheme(command):
    cl = (command or '').lower().strip()
    target = None
    for alias, title in sorted(SCHEME_ALIASES.items(), key=lambda x: len(x[0]), reverse=True):
        if re.search(r'(?<!\w)' + re.escape(alias) + r'(?!\w)', cl):
            target = title
            break

    conn = get_db()
    try:
        if target:
            row = conn.execute(
                'SELECT * FROM schemes WHERE lower(title) = lower(?) '
                'OR lower(title) LIKE lower(?) LIMIT 1',
                (target, '%' + target + '%')).fetchone()
        else:
            tokens = [x for x in re.findall(r'[a-zA-Z0-9]+', cl) if len(x) >= 3]
            row = None
            if tokens:
                cond, params = [], []
                for token in tokens[:6]:
                    cond.append('(lower(title) LIKE ? OR lower(description) LIKE ? '
                                'OR lower(category) LIKE ?)')
                    like = '%' + token + '%'
                    params += [like, like, like]
                row = conn.execute(
                    'SELECT * FROM schemes WHERE ' + ' OR '.join(cond) +
                    ' ORDER BY is_featured DESC, created_at DESC LIMIT 1',
                    params).fetchone()
        return dict(row) if row else None
    except Exception as e:
        print(f'_find_scheme error: {e}')
        return None
    finally:
        conn.close()


def _format_scheme_answer(scheme):
    title = scheme.get('title') or 'Government Scheme'
    desc = scheme.get('description') or 'Information available in AGREVO.'
    eligibility = scheme.get('eligibility') or 'See official guidelines.'
    benefit = scheme.get('benefit_amount') or 'See official guidelines.'
    deadline = scheme.get('deadline') or 'Not specified'
    link = scheme.get('apply_link') or ''

    text = (f'<b>{title}</b><br><br>'
            f'Description: {desc}<br>'
            f'Benefit: <b>{benefit}</b><br>'
            f'Eligibility: {eligibility}<br>'
            f'Deadline: {deadline}')

    if link:
        text += f'<br><br><a href="{link}" target="_blank">Official Website / Apply</a>'

    text += '<br><br>Say <b>"open government schemes"</b> to see all schemes.'
    return text


# ------------------------------------------------------------
# LIVE CONTEXT for the LLM
# ------------------------------------------------------------
def _build_live_context(user_id, lat=None, lon=None):
    parts = []
    try:
        conn = get_db()

        rows = conn.execute(
            '''SELECT crop_name, location, modal_price, date_recorded
               FROM mandi_prices
               ORDER BY date_recorded DESC, crop_name
               LIMIT 8''').fetchall()
        if rows:
            parts.append("LIVE MANDI PRICES (Rs per quintal):")
            for r in rows:
                parts.append(
                    f"  - {r['crop_name']} @ {r['location']}: "
                    f"Rs {int(r['modal_price'])} ({r['date_recorded']})"
                )

        rows = conn.execute(
            '''SELECT title, benefit_amount, eligibility
               FROM schemes
               ORDER BY is_featured DESC, created_at DESC
               LIMIT 5''').fetchall()
        if rows:
            parts.append("\nGOVERNMENT SCHEMES:")
            for r in rows:
                parts.append(
                    f"  - {r['title']} - {r['benefit_amount'] or 'N/A'} "
                    f"(eligibility: {(r['eligibility'] or 'all farmers')[:60]})"
                )

        rows = conn.execute(
            '''SELECT crop_name, disease_name FROM disease_info LIMIT 8''').fetchall()
        if rows:
            parts.append("\nKNOWN CROP DISEASES:")
            for r in rows:
                parts.append(f"  - {r['crop_name']}: {r['disease_name']}")

        if user_id:
            u = conn.execute(
                'SELECT full_name, location FROM users WHERE id = ?',
                (user_id,)).fetchone()
            if u:
                parts.append(
                    f"\nUSER: {u['full_name']} (city: {u['location'] or 'unknown'})"
                )
            listings = conn.execute(
                'SELECT COUNT(*) FROM products WHERE user_id = ?',
                (user_id,)).fetchone()[0]
            parts.append(f"USER HAS {listings} PRODUCT LISTING(S).")

        conn.close()
    except Exception as e:
        print(f"_build_live_context: {e}")

    weather_d = None
    if lat is not None and lon is not None:
        weather_d = _fetch_weather_by_coords(lat, lon)
    else:
        print("_build_live_context: no current GPS coordinates; weather omitted")

    if weather_d:
        try:
            parts.append(
                f"\nCURRENT WEATHER:"
                f"\n  City: {weather_d.get('name','?')}"
                f"\n  Temp: {int(round(weather_d['main']['temp']))}C "
                f"(feels {int(round(weather_d['main']['feels_like']))}C)"
                f"\n  Condition: {weather_d['weather'][0].get('description','')}"
                f"\n  Humidity: {weather_d['main']['humidity']}%"
                f"\n  Wind: {int(round(weather_d['wind']['speed']))} m/s"
            )
        except Exception as e:
            print(f"_build_live_context weather format: {e}")

    return "\n".join(parts)


# ------------------------------------------------------------
# Groq LLM (fallback chain)
# ------------------------------------------------------------
def _call_groq_llm(user_message, user_id, lat=None, lon=None):
    print(f"\n[LLM] question: {user_message[:80]}")
    print(f"[LLM] key present: {bool(GROQ_API_KEY)}")
    print(f"[LLM] GPS: lat={lat} lon={lon}")

    if not GROQ_API_KEY:
        print("[LLM] No GROQ_API_KEY - returning None")
        return None

    system_prompt = (
        "You are AGREVO Assistant, a smart and friendly farming helper "
        "for Indian farmers. You are the in-app AI for the AGREVO agriculture "
        "platform.\n\n"
        "Your job:\n"
        "1. Answer farming questions clearly and helpfully.\n"
        "2. Use the LIVE CONTEXT below to give accurate prices, scheme info, "
        "   and disease names when relevant. Never invent prices.\n"
        "3. If the LIVE CONTEXT includes CURRENT WEATHER, use it for any "
        "   weather / humidity / temperature / rain question.\n"
        "4. If the LIVE CONTEXT has no weather data, still answer the "
        "   weather question politely and mention you could not fetch live "
        "   data right now.\n"
        "5. If the user asks to open a page, tell them exactly what to say, "
        "   for example: 'Say: open weather' or 'Say: go to marketplace'.\n"
        "6. If the question is off-topic, politely steer back to farming.\n\n"
        "Style:\n"
        "- Friendly, conversational, ChatGPT-like tone.\n"
        "- Concise: keep replies under 130 words unless detail is needed.\n"
        "- Use short bullet points with a leading dash.\n"
        "- Format with <br> for line breaks and <b>...</b> for emphasis.\n"
        "- Do NOT use markdown asterisks, code fences, or backticks.\n"
        "- You may use simple emojis, but sparingly."
    )

    live_ctx = _build_live_context(user_id, lat=lat, lon=lon)
    user_prompt = (
        f"LIVE CONTEXT:\n{live_ctx}\n\n"
        f"USER MESSAGE: {user_message}"
    )

    models = [GROQ_MODEL] + [m for m in GROQ_FALLBACK_MODELS if m != GROQ_MODEL]

    for model in models:
        payload = {
            'model': model,
            'messages': [
                {'role': 'system', 'content': system_prompt},
                {'role': 'user',   'content': user_prompt},
            ],
            'temperature': 0.5,
            'max_tokens': 600,
        }
        try:
            r = http_post(
                GROQ_URL,
                headers={
                    'Authorization': f'Bearer {GROQ_API_KEY}',
                    'Content-Type':  'application/json',
                },
                json=payload,
                timeout=(5, 25),
            )
            if r.status_code == 200:
                content = r.json()['choices'][0]['message']['content'].strip()
                print(f"[LLM] reply via {model}")
                return content
            elif r.status_code == 404:
                print(f"[LLM] model '{model}' unavailable, trying next...")
                continue
            else:
                print(f"[LLM] HTTP {r.status_code} on {model}: {r.text[:200]}")
                continue
        except Exception as e:
            print(f"[LLM] call failed on {model}: {e}")
            continue

    print("[LLM] All models failed - using rule-based fallback")
    return None


# ------------------------------------------------------------
# Rule-based fallback
# ------------------------------------------------------------
def _rule_based_reply(cmd, user_id=None, lat=None, lon=None):
    cl = (cmd or '').lower()

    crop = _matched_crop(cl)
    if crop and any(w in cl for w in ('price', 'rate', 'cost')):
        rows = _get_crop_price_rows(crop)
        if rows:
            lines = [f"<b>{crop} - Today's Prices</b><br><br>"]
            for r in rows[:3]:
                lines.append(
                    f"{r['location']}: Min Rs {int(r['min_price'])} / "
                    f"Max Rs {int(r['max_price'])} / "
                    f"<b>Modal Rs {int(r['modal_price'])}</b><br>"
                )
            return ''.join(lines)

    if any(k in cl for k in ('hi', 'hello', 'hey', 'namaste')):
        return ("Hello! I'm your AGREVO farming assistant. "
                "Ask me about weather, market prices, crops, disease, "
                "schemes, or the marketplace.")

    if any(k in cl for k in ('thank', 'thanks')):
        return "You're welcome! Happy farming."

    if any(k in cl for k in ('help', 'what can you do')):
        return ("I can help with:<br>"
                "- Weather & rain alerts<br>"
                "- Live mandi prices<br>"
                "- Crop recommendation<br>"
                "- Crop disease detection<br>"
                "- Government schemes<br>"
                "- Marketplace & selling<br><br>"
                "Say <b>\"open weather\"</b> or <b>\"show schemes\"</b> "
                "to jump to a page.")

    return ("I'm not sure about that yet. Try asking:<br>"
            "- <b>\"tomato price\"</b> - live mandi rate<br>"
            "- <b>\"humidity\"</b> - live humidity<br>"
            "- <b>\"temperature\"</b> - live temperature<br>"
            "- <b>\"PM-KISAN\"</b> - scheme info<br>"
            "- <b>\"open weather\"</b> - jump to a page")


# ------------------------------------------------------------
# Routes
# ------------------------------------------------------------
@app.route('/assistant')
@login_required
def assistant():
    return render_template('assistant.html')


@app.route('/api/assistant', methods=['POST'])
@login_required
def api_assistant():
    data    = request.get_json(silent=True) or {}
    command = str(data.get('command') or '').strip()

    lat = data.get('lat')
    lon = data.get('lon')
    try:
        lat = float(lat) if lat is not None and str(lat).strip() != '' else None
        lon = float(lon) if lon is not None and str(lon).strip() != '' else None
    except (TypeError, ValueError):
        lat = lon = None

    if not command:
        return json_no_cache({
            'response': "Hello! I'm your AGREVO Assistant. "
                        "Ask me about weather, market prices, crops, disease, "
                        "or schemes — I'll answer in plain English."
        })

    cl = command.lower()
    user_id = session.get('user_id')

    if _is_price_query(cl):
        crop = _matched_crop(cl)
        if crop:
            rows = _get_crop_price_rows(crop)
            if rows:
                lines = [f"<b>{crop} - Today's Prices</b><br><br>"]
                for r in rows[:3]:
                    lines.append(
                        f"{r['location']}: Min Rs {int(r['min_price'])} / "
                        f"Max Rs {int(r['max_price'])} / "
                        f"<b>Modal Rs {int(r['modal_price'])}</b><br>"
                    )
                lines.append("<br>Opening the full Market Prices page...")
                payload = {'response': ''.join(lines), 'source': 'database'}
                try:
                    payload['action'] = 'navigate'
                    payload['url']    = url_for('market_prices', crop=crop)
                except Exception as e:
                    print(f"url_for crop failed: {e}")
                return json_no_cache(payload)

    nav_target = _detect_nav_target(cl)
    if nav_target and nav_target in ASSISTANT_NAV:
        nav = ASSISTANT_NAV[nav_target]
        try:
            url = url_for(nav['route'])
        except Exception as e:
            print(f"url_for nav failed: {e}")
            url = None
        reply = f"Opening <b>{nav['label']}</b>..."
        payload = {'response': reply, 'source': 'navigation'}
        if url:
            payload['action'] = 'navigate'
            payload['url']    = url
        return json_no_cache(payload)

    if _is_weather_query(cl):
        field = _which_weather_field(cl)
        weather_reply = _live_weather_reply(user_id, field=field,
                                            lat=lat, lon=lon)
        if weather_reply:
            return json_no_cache({
                'response': weather_reply,
                'source': 'openweather'
            })
        return json_no_cache({
            'response': (
                "📍 I need your current location to provide live weather. "
                "Please allow Location access in your browser and ask again."
            ),
            'source': 'gps_required',
            'module': 'weather'
        }, 400)

    if _is_scheme_query(command):
        scheme = _find_scheme(command)
        if scheme:
            return json_no_cache({
                'response': _format_scheme_answer(scheme),
                'source': 'database'
            })

    ai_reply = _call_groq_llm(command, user_id, lat=lat, lon=lon)
    if ai_reply:
        return json_no_cache({'response': ai_reply, 'source': 'groq'})

    return json_no_cache({
        'response': _rule_based_reply(cl, user_id=user_id, lat=lat, lon=lon),
        'source': 'fallback'
    })


# ============================================================
# AUTH ROUTES
# ============================================================
@app.route('/')
def home():
    return render_template('index.html')


@app.route('/register', methods=['GET', 'POST'])
def register():
    if request.method == 'POST':
        full_name = (request.form.get('full_name') or '').strip()
        email = (request.form.get('email') or '').strip().lower()
        phone = (request.form.get('phone') or '').strip()
        location = (request.form.get('location') or '').strip()
        password = request.form.get('password') or ''

        if not all([full_name, email, phone, password, location]):
            flash('All fields are required.', 'danger')
            return redirect(url_for('register'))

        if '@' not in email or '.' not in email.split('@')[-1]:
            flash('Please enter a valid email address.', 'danger')
            return redirect(url_for('register'))

        if not phone.isdigit() or len(phone) != 10:
            flash('Please enter a valid 10-digit mobile number.', 'danger')
            return redirect(url_for('register'))

        if len(password) < 6:
            flash('Password must be at least 6 characters long.', 'danger')
            return redirect(url_for('register'))

        conn = get_db()
        try:
            existing_email = conn.execute(
                'SELECT id FROM users WHERE LOWER(email) = ?',
                (email,)
            ).fetchone()
            if existing_email:
                flash('This email address is already registered. Please login.', 'danger')
                return redirect(url_for('register'))

            existing_phone = conn.execute(
                'SELECT id FROM users WHERE phone = ?',
                (phone,)
            ).fetchone()
            if existing_phone:
                flash('This mobile number is already registered. Please login.', 'danger')
                return redirect(url_for('register'))

            hashed = generate_password_hash(password)
            cur = conn.execute(
                'INSERT INTO users (full_name, email, phone, password, location) VALUES (?,?,?,?,?)',
                (full_name, email, phone, hashed, location)
            )
            conn.commit()
            new_user_id = cur.lastrowid
        except Exception as e:
            conn.rollback()
            print(f'Registration error: {e}')
            flash('Registration failed. Please try again.', 'danger')
            return redirect(url_for('register'))
        finally:
            conn.close()

        session['user_id'] = new_user_id
        session['user_name'] = full_name

        try:
            NotificationService.create(
                new_user_id,
                'Welcome to AGREVO!',
                f'Hi {full_name}, thanks for joining AGREVO. Explore crop recommendations, '
                f'live market prices, and disease detection to grow smarter.',
                'welcome',
                'fa-leaf',
                dedupe_key='welcome',
                dedupe_date=False
            )
        except Exception as e:
            print(f'Welcome notification error: {e}')

        flash('Registration successful! Welcome to AGREVO.', 'success')
        return redirect(url_for('dashboard'))

    return render_template('register.html')


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        identifier = (request.form.get('identifier') or '').strip()
        password = request.form.get('password') or ''

        if not identifier and not password:
            msg = 'Please enter your email/mobile number and password.'
            return render_template('login.html', error_message=msg)

        if not identifier:
            msg = 'Please enter your email or mobile number.'
            return render_template('login.html', error_message=msg)

        if not password:
            msg = 'Please enter your password.'
            return render_template('login.html', error_message=msg)

        conn = get_db()
        try:
            user = conn.execute(
                'SELECT * FROM users WHERE LOWER(email) = ? OR phone = ?',
                (identifier.lower(), identifier)
            ).fetchone()
        except Exception as e:
            print(f'Login database error: {e}')
            msg = 'Unable to check account. Please try again.'
            return render_template('login.html', error_message=msg)
        finally:
            conn.close()

        if not user:
            msg = 'Account not found. Please register first.'
            return render_template('login.html', error_message=msg)

        try:
            password_correct = check_password_hash(user['password'], password)
        except Exception as e:
            print(f'Password verification error: {e}')
            password_correct = False

        if not password_correct:
            msg = 'Invalid password. Please enter the correct password.'
            return render_template('login.html', error_message=msg)

        session['user_id'] = user['id']
        session['user_name'] = user['full_name']
        return redirect(url_for('dashboard'))

    return render_template('login.html')


@app.route('/logout')
def logout():
    session.clear()
    flash('Logged out successfully.', 'info')
    return redirect(url_for('home'))


# ============================================================
# DASHBOARD
# ============================================================
@app.route('/dashboard')
@login_required
def dashboard():
    conn = get_db()
    try:
        user_row = conn.execute('SELECT * FROM users WHERE id = ?',
                                (session['user_id'],)).fetchone()
        user_location = (user_row['location'] if user_row and user_row['location'] else '').strip()
        generate_realtime_notifications(conn, session['user_id'])
        featured_schemes = get_featured_schemes(conn, limit=3)
        scheme_stats = get_scheme_stats(conn)
        notif_rows = conn.execute(
            '''SELECT * FROM notifications WHERE user_id = ?
               ORDER BY created_at DESC LIMIT 3''',
            (session['user_id'],)).fetchall()
        notifications_list = []
        for row in notif_rows:
            n = dict(row)
            n['is_read'] = bool(n['is_read'])
            n['time_ago'] = time_ago(n['created_at'])
            notifications_list.append(n)
        prices = conn.execute('SELECT * FROM mandi_prices ORDER BY date_recorded DESC').fetchall()
    finally:
        conn.close()

    weather = {'city': 'Locating...', 'temp': '--', 'humidity': '--',
               'wind': '--', 'condition': 'N/A', 'rainfall': 0, 'needs_gps': True}
    if user_location:
        data = _fetch_weather_by_city(user_location)
        if data:
            rainfall = data.get('rain', {}).get('1h', 0)
            weather = {
                'city': data.get('name', user_location),
                'temp': int(round(data['main']['temp'])),
                'humidity': data['main']['humidity'],
                'wind': int(round(data['wind']['speed'])),
                'condition': data['weather'][0]['main'],
                'rainfall': rainfall, 'needs_gps': False,
            }
        else:
            weather['city'] = user_location
            weather['needs_gps'] = False

    dash_avatar = None
    dash_initials = 'U'
    if user_row:
        fname = (user_row['full_name'] or 'U').strip()
        dash_initials = fname[0].upper() if fname else 'U'
        dash_avatar = safe_avatar_url(user_row['profile_image'])

    return render_template(
        'dashboard.html', weather=weather, prices=prices,
        featured_schemes=featured_schemes, scheme_stats=scheme_stats,
        notifications=notifications_list,
        user_avatar=dash_avatar,
        user_initials=dash_initials)


@app.route('/weather')
@login_required
def weather():
    return render_template('weather.html')


# ============================================================
# MARKET PRICES
# ============================================================
@app.route('/market-prices', methods=['GET'])
@login_required
def market_prices():
    conn = get_db()
    try:
        crop      = (request.args.get('crop') or '').strip()
        location  = (request.args.get('location') or '').strip()
        min_price = request.args.get('min_price', type=float)
        max_price = request.args.get('max_price', type=float)
        date_from = (request.args.get('date_from') or '').strip()
        date_to   = (request.args.get('date_to') or '').strip()
        sort      = (request.args.get('sort') or 'date_desc').strip()

        sql = 'SELECT * FROM mandi_prices WHERE 1=1'
        params = []
        if crop: sql += ' AND crop_name = ?'; params.append(crop)
        if location: sql += ' AND location = ?'; params.append(location)
        if min_price is not None: sql += ' AND modal_price >= ?'; params.append(min_price)
        if max_price is not None: sql += ' AND modal_price <= ?'; params.append(max_price)
        if date_from: sql += ' AND date_recorded >= ?'; params.append(date_from)
        if date_to: sql += ' AND date_recorded <= ?'; params.append(date_to)

        sort_map = {
            'date_desc':  'date_recorded DESC, id DESC',
            'date_asc':   'date_recorded ASC, id ASC',
            'price_desc': 'modal_price DESC',
            'price_asc':  'modal_price ASC',
            'crop_asc':   'crop_name ASC',
        }
        sql += ' ORDER BY ' + sort_map.get(sort, sort_map['date_desc'])
        prices = conn.execute(sql, params).fetchall()
        crops = [r['crop_name'] for r in conn.execute(
            'SELECT DISTINCT crop_name FROM mandi_prices ORDER BY crop_name').fetchall()]
        locations = [r['location'] for r in conn.execute(
            'SELECT DISTINCT location FROM mandi_prices ORDER BY location').fetchall()]
    finally:
        conn.close()

    return render_template(
        'market-prices.html', prices=prices, crops=crops, locations=locations,
        current_crop=crop, current_location=location,
        current_min_price=min_price, current_max_price=max_price,
        current_date_from=date_from, current_date_to=date_to,
        current_sort=sort, result_count=len(prices))


# ============================================================
# CROP RECOMMENDATION ROUTE  (FIXED — always renders results)
# ============================================================
@app.route('/crop-recommendation', methods=['GET', 'POST'])
@login_required
def crop_recommendation():
    result = None
    alternatives = []
    all_results = []
    no_crop_found = False

    if request.method == 'POST':
        # Safe parsing — an empty or missing field NEVER crashes the route.
        def _f(name, default):
            raw = (request.form.get(name) or '').strip()
            if raw == '':
                return default
            return float(raw)

        season = (request.form.get('season') or '').strip().title()
        soil   = (request.form.get('soil_type') or '').strip().title()

        try:
            soil_ph = _f('soil_ph', 7.0)
            n        = _f('nitrogen', 0.0)
            p        = _f('phosphorus', 0.0)
            k        = _f('potassium', 0.0)
            temp     = _f('temperature', 25.0)
            humidity = _f('humidity', 60.0)
            rainfall = _f('rainfall', 0.0)
        except (TypeError, ValueError):
            flash(
                'Please enter valid numeric values for soil pH, N, P, K, '
                'temperature, humidity and rainfall.',
                'danger'
            )
            return redirect(url_for('crop_recommendation'))

        if season not in ('Kharif', 'Rabi', 'Zaid'):
            flash('Please select Kharif, Rabi or Zaid.', 'danger')
            return redirect(url_for('crop_recommendation'))

        if (
            not soil
            or not (0 <= soil_ph <= 14)
            or n < 0 or p < 0 or k < 0
            or temp < -20 or temp > 60
            or humidity < 0 or humidity > 100
            or rainfall < 0 or rainfall > 5000
        ):
            flash(
                'Please enter valid values. N/P/K are available soil nutrients in kg/ha.',
                'danger'
            )
            return redirect(url_for('crop_recommendation'))

        all_results = [
            calculate_suitability(
                crop, season, soil, soil_ph,
                n, p, k, temp, humidity, rainfall
            )
            for crop in SUPPORTED_CROPS
        ]
        all_results.sort(key=lambda r: r['score'], reverse=True)

        result = all_results[0]
        alternatives = all_results[1:]
        no_crop_found = result['score'] < 35

    return render_template(
        'crop-recommendation.html',
        result=result,
        alternatives=alternatives,
        all_results=all_results,
        no_crop_found=no_crop_found,
    )


# ============================================================
# CROP HEALTH ASSISTANT
# ============================================================
@app.route('/crop-health-assistant', methods=['GET', 'POST'])
@login_required
def crop_health_assistant():
    result = None
    if request.method == 'POST':
        crop_name = request.form.get('crop_name')
        if 'leaf_image' not in request.files:
            flash('Please upload a crop leaf image.', 'danger')
            return redirect(url_for('crop_health_assistant'))
        file = request.files['leaf_image']
        if file.filename == '':
            flash('Please select an image file.', 'danger')
            return redirect(url_for('crop_health_assistant'))
        if not allowed_file(file.filename):
            flash('Invalid file type.', 'danger')
            return redirect(url_for('crop_health_assistant'))

        filename = secure_filename(file.filename)
        file.save(os.path.join(app.config['UPLOAD_FOLDER'], filename))
        image_url = url_for('static', filename=f'uploads/{filename}')

        detected_disease, confidence = simulate_disease_detection(crop_name)

        conn = get_db()
        try:
            info = conn.execute(
                'SELECT * FROM disease_info WHERE crop_name = ? AND disease_name = ?',
                (crop_name, detected_disease)).fetchone()
            if not info:
                info = conn.execute(
                    'SELECT * FROM disease_info WHERE disease_name = ?',
                    (detected_disease,)).fetchone()
        finally:
            conn.close()

        if info:
            result = dict(info)
            result['confidence'] = confidence
            result['image_url'] = image_url
        else:
            result = {
                'crop_name': crop_name, 'disease_name': detected_disease,
                'description': 'Information not available.',
                'symptoms': 'Please consult a local agricultural expert.',
                'nutrient_guidance': 'Maintain balanced crop nutrition.',
                'prevention': 'Remove affected plants.',
                'confidence': confidence, 'image_url': image_url}
        return render_template('crop-health-assistant.html', result=result)
    return render_template('crop-health-assistant.html')


# ============================================================
# MARKETPLACE & MY LISTINGS
# ============================================================
@app.route('/marketplace')
@login_required
def marketplace():
    conn = get_db()
    try:
        products = conn.execute(
            '''SELECT p.*,
                      u.full_name     AS seller_name,
                      u.location      AS seller_location,
                      u.phone         AS seller_phone,
                      u.profile_image AS seller_image
               FROM products p
               LEFT JOIN users u ON p.user_id = u.id
               ORDER BY p.created_at DESC''').fetchall()
    finally:
        conn.close()

    enriched = []
    for p in products:
        d = dict(p)
        d['seller_image_url'] = safe_avatar_url(p['seller_image'])
        enriched.append(d)

    return render_template('marketplace.html', products=enriched)


@app.route('/my-listings')
@login_required
def my_listings():
    conn = get_db()
    try:
        my_products = conn.execute(
            '''SELECT p.*,
                      u.full_name     AS seller_name,
                      u.location      AS seller_location,
                      u.phone         AS seller_phone,
                      u.profile_image AS seller_image
               FROM products p
               LEFT JOIN users u ON p.user_id = u.id
               WHERE p.user_id = ?
               ORDER BY p.created_at DESC''',
            (session['user_id'],)).fetchall()
    finally:
        conn.close()

    enriched = []
    for p in my_products:
        d = dict(p)
        d['seller_image_url'] = safe_avatar_url(p['seller_image'])
        enriched.append(d)

    return render_template('my-listings.html', my_products=enriched)


@app.route('/sell-product', methods=['GET', 'POST'])
@login_required
def sell_product():
    if request.method == 'POST':
        name = request.form.get('product_name')
        category = request.form.get('category')
        quantity = request.form.get('quantity')
        quantity_unit = request.form.get('quantity_unit')
        price = request.form.get('price')
        location = request.form.get('location')
        description = request.form.get('description')

        image_path = None
        if 'image' in request.files:
            file = request.files['image']
            if file and file.filename != '' and allowed_file(file.filename):
                filename = secure_filename(file.filename)
                file.save(os.path.join(app.config['UPLOAD_FOLDER'], filename))
                image_path = f'uploads/{filename}'

        if not all([name, category, quantity, price]):
            flash('Please fill in all required fields.', 'danger')
            return redirect(url_for('sell_product'))

        conn = get_db()
        try:
            conn.execute(
                'INSERT INTO products (user_id, name, category, quantity, unit, price, location, description, image_path) VALUES (?,?,?,?,?,?,?,?,?)',
                (session['user_id'], name, category, quantity, quantity_unit,
                 price, location, description, image_path))
            conn.commit()
        finally:
            conn.close()

        NotificationService.broadcast_to_others(
            exclude_user_id=session['user_id'],
            title=f'New Listing: {name}',
            message=(f'{session["user_name"]} listed {name} '
                     f'({quantity} {quantity_unit or "kg"}) '
                     f'at Rs {price} in {location}. '
                     f'Tap to view and contact the seller.'),
            category='product', icon='fa-store')

        flash('Product listed successfully!', 'success')
        return redirect(url_for('marketplace'))
    return render_template('sell-product.html')


@app.route('/product-details/<int:product_id>')
@login_required
def product_details(product_id):
    conn = get_db()
    try:
        product = conn.execute(
            '''SELECT p.*,
                      u.full_name     AS seller_name,
                      u.email         AS seller_email,
                      u.phone         AS seller_phone,
                      u.location      AS seller_location,
                      u.created_at    AS seller_since,
                      u.profile_image AS seller_image,
                      u.id            AS seller_id
               FROM products p
               LEFT JOIN users u ON p.user_id = u.id
               WHERE p.id = ?''', (product_id,)).fetchone()
    finally:
        conn.close()

    if not product:
        flash('Product not found.', 'danger')
        return redirect(url_for('marketplace'))

    product_dict = dict(product)
    product_dict['seller_image_url'] = safe_avatar_url(product['seller_image'])

    is_own_listing = (product['user_id'] == session['user_id'])

    return render_template('product-details.html',
                           product=product_dict, is_own_listing=is_own_listing)


@app.route('/delete-product/<int:product_id>')
@login_required
def delete_product(product_id):
    conn = get_db()
    try:
        product = conn.execute(
            'SELECT * FROM products WHERE id = ? AND user_id = ?',
            (product_id, session['user_id'])).fetchone()
        if product:
            conn.execute('DELETE FROM products WHERE id = ?', (product_id,))
            conn.commit()
            flash('Product deleted successfully.', 'success')
        else:
            flash('Product not found or unauthorized.', 'danger')
    finally:
        conn.close()
    return redirect(url_for('my_listings'))


# ============================================================
# GOVERNMENT SCHEMES
# ============================================================
@app.route('/government-schemes')
@login_required
def government_schemes():
    conn = get_db()
    try:
        q = request.args.get('q', '').strip()
        category = request.args.get('category', '').strip()
        sql = 'SELECT * FROM schemes WHERE 1=1'
        params = []
        if q:
            sql += ' AND (title LIKE ? OR description LIKE ? OR eligibility LIKE ?)'
            like = f'%{q}%'
            params.extend([like, like, like])
        if category:
            sql += ' AND category = ?'
            params.append(category)
        sql += ' ORDER BY is_featured DESC, created_at DESC'
        schemes = conn.execute(sql, params).fetchall()
        categories = [c['category'] for c in conn.execute(
            'SELECT DISTINCT category FROM schemes ORDER BY category').fetchall()
            if c['category']]
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()

    return render_template('government-schemes.html', schemes=schemes,
                           categories=categories, current_q=q,
                           current_category=category, unread_count=unread)


@app.route('/schemes/<int:scheme_id>')
@login_required
def scheme_detail(scheme_id):
    conn = get_db()
    try:
        scheme = conn.execute('SELECT * FROM schemes WHERE id = ?',
                              (scheme_id,)).fetchone()
        if not scheme:
            flash('Scheme not found.', 'danger')
            return redirect(url_for('government_schemes'))
        cat = scheme['category'] if scheme['category'] else ''
        if cat:
            related = conn.execute(
                '''SELECT * FROM schemes WHERE category = ? AND id != ?
                   ORDER BY created_at DESC LIMIT 4''',
                (cat, scheme_id)).fetchall()
        else:
            related = conn.execute(
                '''SELECT * FROM schemes WHERE id != ?
                   ORDER BY is_featured DESC, created_at DESC LIMIT 4''',
                (scheme_id,)).fetchall()
    finally:
        conn.close()
    return render_template('scheme-detail.html',
                           scheme=dict(scheme),
                           related=[dict(r) for r in related])


@app.route('/api/schemes/featured')
@login_required
def api_featured_schemes():
    limit = request.args.get('limit', type=int, default=2)
    conn = get_db()
    try:
        featured = get_featured_schemes(conn, limit=limit)
    finally:
        conn.close()
    return json_no_cache({'count': len(featured), 'schemes': featured})


@app.route('/api/schemes/<int:scheme_id>')
@login_required
def api_scheme_detail(scheme_id):
    conn = get_db()
    try:
        scheme = conn.execute('SELECT * FROM schemes WHERE id = ?',
                              (scheme_id,)).fetchone()
    finally:
        conn.close()
    if not scheme:
        return json_no_cache({'error': 'Scheme not found'}, 404)
    return json_no_cache(dict(scheme))


# ============================================================
# PROFILE / SETTINGS / PASSWORD
# ============================================================
@app.route('/profile', methods=['GET', 'POST'])
@login_required
def profile():
    conn = get_db()
    try:
        if request.method == 'POST':
            full_name = request.form.get('full_name')
            phone = request.form.get('phone')
            location = request.form.get('location')
            language = request.form.get('language', 'English')

            if not all([full_name, phone, location]):
                flash('All fields are required.', 'danger')
                return redirect(url_for('profile'))

            new_image_path = None
            if 'profile_image' in request.files:
                file = request.files['profile_image']
                if file and file.filename != '' and allowed_file(file.filename):
                    filename = secure_filename(file.filename)
                    ext = filename.rsplit('.', 1)[1].lower()
                    unique_name = f"avatar_{session['user_id']}_{int(time.time())}.{ext}"
                    os.makedirs(AVATARS_FOLDER, exist_ok=True)
                    file.save(os.path.join(AVATARS_FOLDER, unique_name))
                    new_image_path = f'uploads/avatars/{unique_name}'
                    print(f"Avatar saved -> {new_image_path}")

            if new_image_path:
                conn.execute(
                    '''UPDATE users
                       SET full_name = ?, phone = ?, location = ?,
                           language = ?, profile_image = ?
                       WHERE id = ?''',
                    (full_name, phone, location, language,
                     new_image_path, session['user_id']))
            else:
                conn.execute(
                    '''UPDATE users
                       SET full_name = ?, phone = ?, location = ?, language = ?
                       WHERE id = ?''',
                    (full_name, phone, location, language, session['user_id']))
            conn.commit()
            session['user_name'] = full_name
            flash('Profile updated successfully!', 'success')
            return redirect(url_for('profile'))

        user_row = conn.execute('SELECT * FROM users WHERE id = ?',
                                (session['user_id'],)).fetchone()
        product_count = conn.execute(
            'SELECT COUNT(*) FROM products WHERE user_id = ?',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()

    if not user_row:
        flash('User not found.', 'danger')
        return redirect(url_for('login'))

    profile_avatar = safe_avatar_url(user_row['profile_image'])
    fname = (user_row['full_name'] or 'U').strip()
    profile_initials = fname[0].upper() if fname else 'U'

    return render_template('profile.html',
                           user=dict(user_row),
                           product_count=product_count,
                           user_avatar=profile_avatar,
                           user_initials=profile_initials)


@app.route('/settings', methods=['GET', 'POST'])
@login_required
def settings():
    if request.method == 'POST':
        new_language = request.form.get('language')
        if new_language:
            conn = get_db()
            try:
                conn.execute('UPDATE users SET language = ? WHERE id = ?',
                             (new_language, session['user_id']))
                conn.commit()
            finally:
                conn.close()
            flash(f'Language updated to {new_language}.', 'success')
        return redirect(url_for('settings'))
    return render_template('settings.html')


@app.route('/change-password', methods=['GET', 'POST'])
@login_required
def change_password():
    if request.method == 'POST':
        current = request.form.get('current_password')
        new_pass = request.form.get('new_password')
        confirm = request.form.get('confirm_password')

        conn = get_db()
        try:
            user = conn.execute('SELECT * FROM users WHERE id = ?',
                                (session['user_id'],)).fetchone()
            if not user or not check_password_hash(user['password'], current):
                flash('Current password is incorrect.', 'danger')
                return redirect(url_for('change_password'))
            if new_pass != confirm:
                flash('New passwords do not match.', 'danger')
                return redirect(url_for('change_password'))
            if len(new_pass) < 6:
                flash('Password must be at least 6 characters.', 'danger')
                return redirect(url_for('change_password'))
            hashed = generate_password_hash(new_pass)
            conn.execute('UPDATE users SET password = ? WHERE id = ?',
                         (hashed, session['user_id']))
            conn.commit()
        finally:
            conn.close()
        flash('Password changed successfully!', 'success')
        return redirect(url_for('settings'))
    return render_template('change-password.html')


# ============================================================
# NOTIFICATIONS
# ============================================================
@app.route('/notifications')
@login_required
def notifications():
    conn = get_db()
    try:
        generate_realtime_notifications(conn, session['user_id'])
        current_filter = request.args.get('filter', 'all')
        if current_filter not in ('all', 'unread', 'read'):
            current_filter = 'all'
        where = ''
        if current_filter == 'unread': where = 'AND is_read = 0'
        elif current_filter == 'read': where = 'AND is_read = 1'

        rows = conn.execute(
            f'''SELECT * FROM notifications WHERE user_id = ? {where}
                ORDER BY created_at DESC LIMIT 200''',
            (session['user_id'],)).fetchall()
        total_count = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ?',
            (session['user_id'],)).fetchone()[0]
        unread_count = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()

    notifications_list = []
    for row in rows:
        n = dict(row)
        n['is_read'] = bool(n['is_read'])
        n['time_ago'] = time_ago(n['created_at'])
        notifications_list.append(n)

    return render_template('notifications.html', notifications=notifications_list,
                           unread_count=unread_count, total_count=total_count,
                           current_filter=current_filter)


@app.route('/api/notifications/latest')
@login_required
def api_notifications_latest():
    since_id = request.args.get('since_id', type=int, default=0)
    conn = get_db()
    try:
        rows = conn.execute(
            '''SELECT * FROM notifications WHERE user_id = ? AND id > ?
               ORDER BY created_at DESC LIMIT 50''',
            (session['user_id'], since_id)).fetchall()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    return json_no_cache({
        'unread': unread,
        'notifications': [
            {**dict(r), 'is_read': bool(r['is_read']), 'time_ago': time_ago(r['created_at'])}
            for r in rows]})


@app.route('/api/notifications/counts')
@login_required
def api_notifications_counts():
    conn = get_db()
    try:
        total = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ?',
            (session['user_id'],)).fetchone()[0]
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    return json_no_cache({
        'total': total,
        'unread': unread,
        'read': total - unread,
        'server_time': datetime.now(timezone.utc).isoformat(),
    })


@app.route('/api/notifications/read/<int:notif_id>', methods=['POST'])
@login_required
def mark_notification_read(notif_id):
    conn = get_db()
    try:
        conn.execute(
            'UPDATE notifications SET is_read = 1 WHERE id = ? AND user_id = ?',
            (notif_id, session['user_id']))
        conn.commit()
        row = conn.execute(
            'SELECT * FROM notifications WHERE id = ? AND user_id = ?',
            (notif_id, session['user_id'])).fetchone()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    if not row:
        return json_no_cache({'success': False, 'error': 'Not found'}, 404)
    try:
        socketio.emit('notification_read',
                      {'id': notif_id, 'unread': unread},
                      room=f"user_{session['user_id']}")
    except Exception as e:
        print(f"Socket emit error: {e}")
    return json_no_cache({
        'success': True,
        'notification': {**dict(row), 'is_read': True,
                         'time_ago': time_ago(row['created_at'])},
        'unread': unread,
    })


@app.route('/api/notifications/mark-unread/<int:notif_id>', methods=['POST'])
@login_required
def mark_notification_unread(notif_id):
    conn = get_db()
    try:
        conn.execute(
            'UPDATE notifications SET is_read = 0 WHERE id = ? AND user_id = ?',
            (notif_id, session['user_id']))
        conn.commit()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    try:
        socketio.emit('notification_read',
                      {'id': notif_id, 'unread': unread},
                      room=f"user_{session['user_id']}")
    except Exception as e:
        print(f"Socket emit error: {e}")
    return json_no_cache({'success': True, 'unread': unread})


@app.route('/api/notifications/read-all', methods=['POST'])
@login_required
def mark_all_notifications_read():
    conn = get_db()
    try:
        cur = conn.execute(
            'UPDATE notifications SET is_read = 1 WHERE user_id = ? AND is_read = 0',
            (session['user_id'],))
        updated = cur.rowcount
        conn.commit()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    try:
        socketio.emit('notifications_read_all',
                      {'updated': updated, 'unread': unread},
                      room=f"user_{session['user_id']}")
    except Exception as e:
        print(f"Socket broadcast failed: {e}")
    return json_no_cache({'success': True, 'updated': updated, 'unread': unread})


@app.route('/api/notifications/clear-all', methods=['POST'])
@login_required
def clear_all_notifications():
    conn = get_db()
    try:
        cur = conn.execute(
            'DELETE FROM notifications WHERE user_id = ?',
            (session['user_id'],))
        deleted = cur.rowcount
        conn.commit()
    finally:
        conn.close()
    try:
        socketio.emit('notifications_read_all',
                      {'updated': 0, 'unread': 0, 'deleted': deleted},
                      room=f"user_{session['user_id']}")
    except Exception as e:
        print(f"Socket broadcast failed: {e}")
    return json_no_cache({'success': True, 'deleted': deleted, 'unread': 0})


@app.route('/api/notifications/delete/<int:notif_id>', methods=['POST'])
@login_required
def delete_notification(notif_id):
    conn = get_db()
    try:
        conn.execute('DELETE FROM notifications WHERE id = ? AND user_id = ?',
                     (notif_id, session['user_id']))
        conn.commit()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
        total = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ?',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    try:
        socketio.emit('notification_deleted',
                      {'unread': unread, 'total': total, 'id': notif_id},
                      room=f"user_{session['user_id']}")
    except Exception as e:
        print(f"Socket emit error: {e}")
    return json_no_cache({'success': True, 'unread': unread, 'total': total})


@app.route('/api/settings/channels', methods=['POST'])
@login_required
def update_channels():
    data = request.get_json() or {}
    conn = get_db()
    try:
        conn.execute(
            '''UPDATE users SET notify_email = ?, notify_sms = ?, notify_whatsapp = ?
               WHERE id = ?''',
            (1 if data.get('email') else 0,
             1 if data.get('sms') else 0,
             1 if data.get('whatsapp') else 0,
             session['user_id']))
        conn.commit()
    finally:
        conn.close()
    return json_no_cache({'success': True})


@app.route('/api/settings/channels', methods=['GET'])
@login_required
def get_channels():
    conn = get_db()
    try:
        row = conn.execute(
            'SELECT notify_email, notify_sms, notify_whatsapp FROM users WHERE id = ?',
            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not row:
        return json_no_cache({'error': 'User not found'}, 404)
    return json_no_cache({'email': bool(row['notify_email']),
                          'sms': bool(row['notify_sms']),
                          'whatsapp': bool(row['notify_whatsapp'])})


# ============================================================
# /api/me
# ============================================================
@app.route('/api/me')
def api_me():
    if 'user_id' not in session:
        return json_no_cache({'authenticated': False})
    conn = get_db()
    try:
        row = conn.execute('SELECT * FROM users WHERE id = ?',
                           (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not row:
        return json_no_cache({'authenticated': False})
    u = dict(row)
    u.pop('password', None)
    u['avatar_url'] = safe_avatar_url(u.get('profile_image'))
    u['initials'] = ((u.get('full_name') or 'U').strip()[:1] or 'U').upper()
    return json_no_cache({'authenticated': True, 'user': u})


# ============================================================
# /api/search + /api/search/suggestions
# ============================================================
@app.route('/api/search')
@login_required
def api_search():
    q = (request.args.get('q') or '').strip()
    if not q or len(q) < 1:
        return json_no_cache({'results': []})

    like = f'%{q}%'
    results = []

    PAGES = [
        ('Dashboard',               'Overview of everything',      url_for('dashboard'),              'fa-house'),
        ('Crop Recommendation',     'Get best crop for your soil', url_for('crop_recommendation'),    'fa-seedling'),
        ('Crop Health Assistant',   'Detect plant diseases',      url_for('crop_health_assistant'),  'fa-shield-heart'),
        ('Marketplace',             'Buy & sell produce',         url_for('marketplace'),            'fa-cart-shopping'),
        ('Market Prices',           'Latest mandi prices',        url_for('market_prices'),          'fa-chart-line'),
        ('Government Schemes',      'All farmer schemes',         url_for('government_schemes'),     'fa-landmark'),
        ('Weather',                 'Live weather updates',       url_for('weather'),                'fa-cloud-sun'),
        ('Notifications',           'Your alerts',                url_for('notifications'),          'fa-bell'),
        ('My Profile',              'Your account',               url_for('profile'),                'fa-user'),
        ('Settings',                'Preferences & notifications', url_for('settings'),               'fa-gear'),
        ('Assistant',               'Chat with AI farming helper', url_for('assistant'),              'fa-robot'),
        ('My Listings',             'Your products for sale',     url_for('my_listings'),            'fa-box'),
        ('Sell Product',            'List a new item',            url_for('sell_product'),           'fa-tag'),
    ]
    ql = q.lower()
    for title, subtitle, url, icon in PAGES:
        if ql in title.lower() or ql in subtitle.lower():
            results.append({
                'type': 'page',
                'title': title,
                'subtitle': subtitle,
                'url': url,
                'icon': icon,
            })

    conn = get_db()
    try:
        rows = conn.execute(
            '''SELECT id, title, description, category, icon
               FROM schemes
               WHERE title LIKE ? OR description LIKE ? OR category LIKE ?
               ORDER BY is_featured DESC, created_at DESC
               LIMIT 6''',
            (like, like, like)).fetchall()
        for r in rows:
            results.append({
                'type': 'scheme',
                'title': r['title'],
                'subtitle': (r['category'] or 'Scheme') + ' - ' + (r['description'] or '')[:60],
                'url': url_for('scheme_detail', scheme_id=r['id']),
                'icon': r['icon'] or 'fa-file-invoice',
            })

        rows = conn.execute(
            '''SELECT DISTINCT crop_name FROM mandi_prices
               WHERE crop_name LIKE ?
               ORDER BY crop_name LIMIT 6''',
            (like,)).fetchall()
        for r in rows:
            crop = r['crop_name']
            results.append({
                'type': 'crop',
                'title': crop,
                'subtitle': 'View market prices',
                'url': url_for('market_prices', crop=crop),
                'icon': 'fa-wheat-awn',
            })

        rows = conn.execute(
            '''SELECT id, name, category, location, price
               FROM products
               WHERE name LIKE ? OR category LIKE ? OR location LIKE ?
               ORDER BY created_at DESC LIMIT 6''',
            (like, like, like)).fetchall()
        for r in rows:
            results.append({
                'type': 'product',
                'title': r['name'],
                'subtitle': f"{r['category']} - Rs {r['price']} in {r['location'] or 'N/A'}",
                'url': url_for('product_details', product_id=r['id']),
                'icon': 'fa-box',
            })
    finally:
        conn.close()

    return json_no_cache({'results': results[:20]})


@app.route('/api/search/suggestions')
@login_required
def api_search_suggestions():
    q = (request.args.get('q') or '').strip().lower()
    if not q:
        return json_no_cache({'suggestions': []})

    suggestions = [
        'Dashboard', 'Crop Recommendation', 'Crop Health Assistant',
        'Marketplace', 'Market Prices', 'Government Schemes',
        'Weather', 'Notifications', 'My Profile', 'Settings',
        'Assistant', 'My Listings', 'Sell Product',
        'Tomato', 'Onion', 'Potato', 'Rice', 'Wheat', 'Chilli',
        'Maize', 'Cotton', 'Ragi', 'Groundnut', 'Soybean',
        'Sugarcane', 'Banana', 'Mango',
        'PM-KISAN', 'PMFBY', 'Soil Health Card', 'E-NAM', 'KCC',
    ]

    conn = get_db()
    try:
        for r in conn.execute(
            'SELECT DISTINCT crop_name FROM mandi_prices WHERE crop_name LIKE ? LIMIT 5',
            (f'%{q}%',)).fetchall():
            if r['crop_name'] and r['crop_name'] not in suggestions:
                suggestions.append(r['crop_name'])
        try:
            for r in conn.execute(
                'SELECT title FROM schemes WHERE title LIKE ? LIMIT 5',
                (f'%{q}%',)).fetchall():
                if r['title'] and r['title'] not in suggestions:
                    suggestions.append(r['title'])
        except Exception:
            pass
    finally:
        conn.close()

    matches = [s for s in suggestions if q in s.lower()]
    matches.sort(key=lambda s: (s.lower().find(q), len(s)))
    return json_no_cache({'suggestions': matches[:10]})


# ============================================================
# DEBUG ENDPOINTS
# ============================================================
@app.route('/api/debug/db')
def api_debug_db():
    info = {'database_path': DATABASE,
            'database_exists': os.path.exists(DATABASE),
            'database_size_bytes': os.path.getsize(DATABASE) if os.path.exists(DATABASE) else 0}
    try:
        conn = sqlite3.connect(DATABASE, timeout=5)
        try:
            tables = [r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()]
            counts = {}
            for t in tables:
                try:
                    counts[t] = conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
                except Exception as e:
                    counts[t] = f'error: {e}'
            info['tables'] = tables
            info['row_counts'] = counts
        finally:
            conn.close()
    except Exception as e:
        info['error'] = str(e)
    return json_no_cache(info)


@app.route('/api/debug/me')
def api_debug_me():
    if 'user_id' not in session:
        return json_no_cache({'error': 'Not logged in'}, 401)

    conn = get_db()
    try:
        row = conn.execute('SELECT * FROM users WHERE id = ?',
                           (session['user_id'],)).fetchone()
    finally:
        conn.close()

    if not row:
        return json_no_cache({'error': 'User not found'}, 404)

    u = dict(row)
    img_field = u.get('profile_image')
    avatar_url = safe_avatar_url(img_field)

    file_abs = None
    file_exists = False
    if img_field:
        field = str(img_field).strip().replace('\\', '/')
        if field.startswith('/static/'):
            field = field[len('/static/'):]
        elif field.startswith('static/'):
            field = field[len('static/'):]
        file_abs = os.path.join(STATIC_DIR, *field.split('/'))
        file_exists = os.path.isfile(file_abs)

    fname = (u.get('full_name') or 'U').strip()
    initials = fname[0].upper() if fname else 'U'

    return json_no_cache({
        'user_id': u.get('id'),
        'full_name': u.get('full_name'),
        'profile_image_field': img_field,
        'safe_avatar_url': avatar_url,
        'avatar_file_path_on_disk': file_abs,
        'avatar_file_exists': file_exists,
        'initials_fallback': initials,
        'static_dir': STATIC_DIR,
        'avatars_folder': AVATARS_FOLDER,
        'avatars_folder_exists': os.path.isdir(AVATARS_FOLDER),
        'avatars_folder_contents': (
            sorted(os.listdir(AVATARS_FOLDER))
            if os.path.isdir(AVATARS_FOLDER) else []
        ),
    })


@app.route('/api/debug/email')
@login_required
def api_debug_email():
    conn = get_db()
    try:
        user = conn.execute('SELECT full_name, email FROM users WHERE id = ?',
                            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not user:
        return json_no_cache({'error': 'user not found'}, 404)
    diag = {
        'EMAIL_ENABLED': EMAIL_ENABLED,
        'MAIL_SERVER': app.config.get('MAIL_SERVER'),
        'MAIL_PORT': app.config.get('MAIL_PORT'),
        'MAIL_USE_TLS': app.config.get('MAIL_USE_TLS'),
        'MAIL_USE_SSL': app.config.get('MAIL_USE_SSL'),
        'MAIL_USERNAME_set': bool(app.config.get('MAIL_USERNAME')),
        'MAIL_PASSWORD_len': len(app.config.get('MAIL_PASSWORD') or ''),
        'to_email': user['email'],
    }
    html = NotificationDispatcher._email_html(
        user['full_name'], 'AGREVO email test',
        'If you received this, Gmail SMTP is configured correctly.', 'system')
    diag['send_result'] = NotificationDispatcher._send_email(
        user['email'], 'AGREVO: Email diagnostic', html)
    return json_no_cache(diag)


@app.route('/api/debug/pipeline')
@login_required
def api_debug_pipeline():
    conn = get_db()
    try:
        u = conn.execute(
            '''SELECT full_name, email, phone,
                      notify_email, notify_sms, notify_whatsapp
               FROM users WHERE id = ?''',
            (session['user_id'],)).fetchone()
    finally:
        conn.close()

    if not u:
        return json_no_cache({'error': 'User not found'}, 404)

    return json_no_cache({
        'user': {
            'name':     u['full_name'],
            'email':    u['email'],
            'phone':    u['phone'],
            'channels': {
                'email':    bool(u['notify_email']),
                'sms':      bool(u['notify_sms']),
                'whatsapp': bool(u['notify_whatsapp']),
            },
        },
        'infrastructure': {
            'email_enabled':    EMAIL_ENABLED,
            'sms_enabled':      SMS_ENABLED,
            'whatsapp_enabled': WHATSAPP_ENABLED,
            'twilio_ready':     bool(twilio_client),
            'mail_server':      app.config.get('MAIL_SERVER'),
        },
    })


@app.route('/api/debug/weather')
def api_debug_weather():
    city = request.args.get('city', 'Vijayawada')
    result = {
        'api_key_set': bool(OPENWEATHER_API_KEY),
        'api_key_len': len(OPENWEATHER_API_KEY or ''),
        'proxy': _PROXY,
        'cache_entries': len(_WEATHER_CACHE),
        'test_city': city,
    }
    t0 = time.time()
    d = _fetch_weather_by_city(city)
    result['elapsed_sec'] = round(time.time() - t0, 2)
    result['success'] = bool(d)
    if d:
        result['resolved_city'] = d.get('name')
        result['temp_c'] = int(round(d['main']['temp']))
    else:
        result['error'] = 'See Flask console for [WEATHER] logs'
    return json_no_cache(result)


# ============================================================
# TEST ENDPOINTS
# ============================================================
@app.route('/api/test/email', methods=['POST'])
@login_required
def api_test_email():
    conn = get_db()
    try:
        user = conn.execute('SELECT full_name, email FROM users WHERE id = ?',
                            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not user:
        return json_no_cache({'success': False, 'error': 'User not found'}, 404)
    html = NotificationDispatcher._email_html(
        user['full_name'], 'Email Test',
        'This is a test email from AGREVO. If you see this, email works!', 'system')
    ok = NotificationDispatcher._send_email(user['email'], 'AGREVO: Email Test', html)
    return json_no_cache({'success': ok, 'to': user['email'],
                          'error': None if ok else 'Check Flask console'})


@app.route('/api/test/sms', methods=['POST'])
@login_required
def api_test_sms():
    conn = get_db()
    try:
        user = conn.execute('SELECT phone FROM users WHERE id = ?',
                            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not user:
        return json_no_cache({'success': False, 'error': 'User not found'}, 404)
    ok = NotificationDispatcher._send_sms(
        user['phone'], 'AGREVO: SMS test - if you got this, SMS works!')
    return json_no_cache({'success': ok, 'to': user['phone'],
                          'error': None if ok else 'Check Flask console'})


@app.route('/api/test/whatsapp', methods=['POST'])
@login_required
def api_test_whatsapp():
    conn = get_db()
    try:
        user = conn.execute('SELECT phone FROM users WHERE id = ?',
                            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    if not user:
        return json_no_cache({'success': False, 'error': 'User not found'}, 404)
    ok = NotificationDispatcher._send_whatsapp(
        user['phone'],
        '*AGREVO WhatsApp Test*\n\nIf you received this, WhatsApp notifications work!')
    return json_no_cache({'success': ok, 'to': user['phone'],
                          'error': None if ok else 'Check Flask console'})


@app.route('/test-notify')
@login_required
def test_notify():
    conn = get_db()
    try:
        user = conn.execute('SELECT email, phone FROM users WHERE id = ?',
                            (session['user_id'],)).fetchone()
    finally:
        conn.close()
    NotificationService.create(
        session['user_id'], 'Test Notification from AGREVO',
        'This is a test - email + SMS + WhatsApp should arrive within seconds.',
        category='system', icon='fa-bell', dedupe_key=None)
    return (f"Dispatched to <b>{user['email']}</b> / <b>{user['phone']}</b>.<br>"
            f"Check your inbox, SMS and WhatsApp.")


@app.route('/test-rain-alert')
@login_required
def test_rain_alert():
    NotificationService.create(
        session['user_id'],
        'Heavy Rain Alert - TEST',
        'Rainfall: 12.5 mm in the last hour. Temperature 26C. '
        'Ensure field drainage, delay spraying, and protect harvested crops.',
        category='weather', icon='fa-cloud-showers-heavy', dedupe_key=None)
    return "Test rain alert dispatched - check bell, email, SMS, WhatsApp."


@app.route('/api/rain-check')
@login_required
def api_rain_check():
    try:
        check_weather_change(session['user_id'])
        return json_no_cache({
            'success': True,
            'message': 'Weather check ran. If any alert triggered, check your bell/email/SMS/WhatsApp.'
        })
    except Exception as e:
        return json_no_cache({'success': False, 'error': str(e)}, 500)


# ============================================================
# API - ADD ITEMS
# ============================================================
@app.route('/api/market-prices/add', methods=['POST'])
@login_required
def add_market_price():
    data = request.get_json() or {}
    crop_name = data.get('crop_name')
    location = data.get('location')
    min_price = data.get('min_price')
    max_price = data.get('max_price')
    modal_price = data.get('modal_price')
    date_recorded = data.get('date_recorded') or datetime.now().strftime('%Y-%m-%d')
    if not all([crop_name, location, min_price, max_price, modal_price]):
        return json_no_cache({'error': 'All fields required'}, 400)
    conn = get_db()
    try:
        conn.execute(
            'INSERT INTO mandi_prices (crop_name, location, min_price, max_price, modal_price, date_recorded) VALUES (?,?,?,?,?,?)',
            (crop_name, location, min_price, max_price, modal_price, date_recorded))
        conn.commit()
    finally:
        conn.close()
    sent = NotificationService.broadcast_to_all(
        title=f'New Market Price: {crop_name}',
        message=f'{crop_name} is now trading at Rs {modal_price} in {location} '
                f'(Min: Rs {min_price}, Max: Rs {max_price}).',
        category='market', icon='fa-chart-line')
    return json_no_cache({'success': True, 'notified': sent})


@app.route('/api/schemes/add', methods=['POST'])
@login_required
def add_scheme():
    data = request.get_json() or {}
    title = data.get('title')
    description = data.get('description')
    eligibility = data.get('eligibility', 'All farmers')
    category = data.get('category', 'General')
    benefit_amount = data.get('benefit_amount', '')
    apply_link = data.get('apply_link', '')
    deadline = data.get('deadline', '')
    icon = data.get('icon', 'fa-file-invoice')
    is_featured = 1 if data.get('is_featured') else 0
    if not all([title, description]):
        return json_no_cache({'error': 'Title and description required'}, 400)
    conn = get_db()
    try:
        cur = conn.execute(
            '''INSERT INTO schemes
               (title, description, eligibility, category, benefit_amount,
                apply_link, deadline, icon, is_featured)
               VALUES (?,?,?,?,?,?,?,?,?)''',
            (title, description, eligibility, category, benefit_amount,
             apply_link, deadline, icon, is_featured))
        scheme_id = cur.lastrowid
        conn.commit()
    finally:
        conn.close()
    sent = NotificationService.broadcast_to_all(
        title=f'New Scheme: {title}',
        message=f'{description} Eligibility: {eligibility}.',
        category='scheme', icon=icon or 'fa-file-invoice')
    return json_no_cache({'success': True, 'notified': sent, 'scheme_id': scheme_id})


@app.route('/api/diseases/add', methods=['POST'])
@login_required
def add_disease():
    data = request.get_json() or {}
    crop_name = data.get('crop_name')
    disease_name = data.get('disease_name')
    description = data.get('description', '')
    symptoms = data.get('symptoms', '')
    nutrient_guidance = data.get('nutrient_guidance', '')
    prevention = data.get('prevention', '')
    if not all([crop_name, disease_name]):
        return json_no_cache({'error': 'crop_name and disease_name required'}, 400)
    conn = get_db()
    try:
        conn.execute(
            '''INSERT INTO disease_info
               (crop_name, disease_name, description, symptoms, nutrient_guidance, prevention)
               VALUES (?,?,?,?,?,?)''',
            (crop_name, disease_name, description, symptoms, nutrient_guidance, prevention))
        conn.commit()
    finally:
        conn.close()
    sent = NotificationService.broadcast_to_all(
        title=f'New Disease Added: {disease_name}',
        message=f'{disease_name} affecting {crop_name} is now in our database.',
        category='disease', icon='fa-virus')
    return json_no_cache({'success': True, 'notified': sent})


# ============================================================
# WEATHER / MARKET APIs
# ============================================================
@app.route('/api/weather')
@login_required
def api_weather():
    """Return live weather using GPS when supplied, otherwise the user's registered location."""
    lat = request.args.get('lat', type=float)
    lon = request.args.get('lon', type=float)
    data = None

    # 1. Prefer the browser's current GPS coordinates.
    if lat is not None and lon is not None:
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return json_no_cache({'error': 'Invalid location coordinates'}, 400)
        data = _fetch_weather_by_coords(lat, lon)

    # 2. If GPS is unavailable, use the location saved during registration.
    if not data:
        conn = get_db()
        try:
            row = conn.execute(
                'SELECT location FROM users WHERE id = ?',
                (session.get('user_id'),)
            ).fetchone()
        finally:
            conn.close()

        saved_location = (row['location'] if row else '') or ''
        saved_location = saved_location.strip()

        if saved_location:
            # Try the complete saved location first.
            data = _fetch_weather_by_city(saved_location)

            # Registration data can contain paths such as
            # "Magatapalli/Mamidikuduru/Dr.Br.Konaseema".
            # Try individual location parts if the complete value fails.
            if not data:
                parts = [x.strip() for x in re.split(r'[/|]+', saved_location) if x.strip()]
                for part in parts:
                    data = _fetch_weather_by_city(part)
                    if data:
                        break

            # Also try the first comma-separated locality.
            if not data and ',' in saved_location:
                first_part = saved_location.split(',')[0].strip()
                if first_part:
                    data = _fetch_weather_by_city(first_part)

    if not data:
        return json_no_cache({
            'error': 'Weather data not found',
            'message': 'Live weather could not be found for your current or registered location.'
        }, 404)

    # Always use the coordinates returned by OpenWeather for the forecast.
    weather_lat = data.get('coord', {}).get('lat')
    weather_lon = data.get('coord', {}).get('lon')

    rainfall_1h = float(data.get('rain', {}).get('1h', 0) or 0)
    rainfall_3h = float(data.get('rain', {}).get('3h', 0) or 0)

    forecast = []
    if weather_lat is not None and weather_lon is not None:
        try:
            forecast_url = (
                'https://api.openweathermap.org/data/2.5/forecast'
                f'?lat={weather_lat}&lon={weather_lon}'
                f'&appid={OPENWEATHER_API_KEY}&units=metric'
            )
            fr = http_get(forecast_url, timeout=(5, 15))
            if fr.status_code == 200:
                forecast_data = fr.json()
                grouped = {}

                for entry in forecast_data.get('list', []):
                    date = entry['dt_txt'].split(' ')[0]
                    if date not in grouped:
                        grouped[date] = {'temps': [], 'weather': []}
                    grouped[date]['temps'].append(entry['main']['temp'])
                    grouped[date]['weather'].append(entry['weather'][0]['main'])

                today = datetime.now().date()
                for i, (date_str, day_data) in enumerate(grouped.items()):
                    if i >= 5:
                        break

                    date_obj = datetime.strptime(date_str, '%Y-%m-%d').date()
                    label = 'Today' if date_obj == today else date_obj.strftime('%a')
                    hi = int(round(max(day_data['temps'])))
                    lo = int(round(min(day_data['temps'])))
                    cond = max(
                        set(day_data['weather']),
                        key=day_data['weather'].count
                    )

                    forecast.append({
                        'day': label,
                        'hi': hi,
                        'lo': lo,
                        'condition': cond,
                        'icon': _weather_icon_for_condition(cond)
                    })

        except Exception as e:
            print(f'[WEATHER] Forecast fetch failed: {e}')

    current_condition = data.get('weather', [{}])[0].get('main', 'Unknown')
    current_description = data.get('weather', [{}])[0].get('description', '')

    return json_no_cache({
        'city': data.get('name', 'Your Location'),
        'country': data.get('sys', {}).get('country', 'IN'),
        'temp': int(round(data['main']['temp'])),
        'feels_like': int(round(data['main']['feels_like'])),
        'humidity': int(data['main']['humidity']),
        'wind': int(round(float(data.get('wind', {}).get('speed', 0)) * 3.6)),
        'wind_ms': round(float(data.get('wind', {}).get('speed', 0)), 1),
        'pressure': int(data['main'].get('pressure', 0)),
        'condition': current_condition,
        'description': current_description,
        'rainfall': rainfall_1h,
        'rainfall_3h': rainfall_3h,
        'forecast': forecast,
        'source': 'OpenWeather'
    })


def _weather_icon_for_condition(condition):
    c = str(condition or '').lower()
    if 'thunder' in c:
        return 'fa-cloud-bolt'
    if 'rain' in c or 'drizzle' in c:
        return 'fa-cloud-rain'
    if 'snow' in c:
        return 'fa-snowflake'
    if 'clear' in c:
        return 'fa-sun'
    if 'cloud' in c:
        return 'fa-cloud'
    if any(x in c for x in ('mist', 'fog', 'haze')):
        return 'fa-smog'
    return 'fa-cloud-sun'


@app.route('/api/market-options')
@login_required
def api_market_options():
    conn = get_db()
    try:
        crops = [row[0] for row in conn.execute('SELECT DISTINCT crop_name FROM mandi_prices').fetchall()]
        locations = [row[0] for row in conn.execute('SELECT DISTINCT location FROM mandi_prices').fetchall()]
    finally:
        conn.close()
    return json_no_cache({'crops': crops,
                          'states': sorted(['Andhra Pradesh', 'Telangana']),
                          'districts': sorted(locations),
                          'markets': locations})


@app.route('/api/market-prices')
@login_required
def api_market_prices():
    conn = get_db()
    try:
        crop = (request.args.get('crop') or '').strip()
        location = (request.args.get('location') or '').strip()
        min_p = request.args.get('min_price', type=float)
        max_p = request.args.get('max_price', type=float)
        sql = 'SELECT * FROM mandi_prices WHERE 1=1'
        params = []
        if crop: sql += ' AND crop_name = ?'; params.append(crop)
        if location: sql += ' AND location = ?'; params.append(location)
        if min_p is not None: sql += ' AND modal_price >= ?'; params.append(min_p)
        if max_p is not None: sql += ' AND modal_price <= ?'; params.append(max_p)
        sql += ' ORDER BY date_recorded DESC'
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()
    return json_no_cache([dict(r) for r in rows])


# ============================================================
# WEBSOCKET HANDLERS
# ============================================================
@socketio.on('connect')
def handle_connect(auth=None):
    user_id = None
    if auth and isinstance(auth, dict):
        user_id = auth.get('user_id')
    if not user_id and 'user_id' in session:
        user_id = session['user_id']
    if user_id:
        room = f"user_{user_id}"
        join_room(room)
        print(f"Socket connected: user_id={user_id}")
        emit('connected', {'status': 'ok', 'room': room, 'user_id': user_id})
    else:
        emit('connected', {'status': 'anonymous'})


@socketio.on('disconnect')
def handle_disconnect():
    if 'user_id' in session:
        leave_room(f"user_{session['user_id']}")


@socketio.on('mark_read')
def handle_mark_read(data):
    if 'user_id' not in session:
        return
    notif_id = (data or {}).get('id')
    if not notif_id:
        return
    conn = get_db()
    try:
        conn.execute('UPDATE notifications SET is_read = 1 WHERE id = ? AND user_id = ?',
                     (notif_id, session['user_id']))
        conn.commit()
        unread = conn.execute(
            'SELECT COUNT(*) FROM notifications WHERE user_id = ? AND is_read = 0',
            (session['user_id'],)).fetchone()[0]
    finally:
        conn.close()
    emit('notification_read', {'id': notif_id, 'unread': unread},
         room=f"user_{session['user_id']}")


@socketio.on('notifications_read_all')
def handle_notifications_read_all():
    if 'user_id' not in session:
        return
    emit('notifications_read_all', {'unread': 0},
         room=f"user_{session['user_id']}")


# ============================================================
# ERROR HANDLERS
# ============================================================
@app.errorhandler(404)
def not_found(e):
    return render_template('index.html'), 404


@app.errorhandler(500)
def server_error(e):
    tb = traceback.format_exc()
    print("\n500 ERROR:\n" + tb)
    return "<h2>Internal Server Error</h2><p>Check server console.</p>", 500


# ============================================================
# BACKGROUND WORKERS
# ============================================================
def background_notification_worker():
    time.sleep(5)
    while True:
        try:
            conn = get_db()
            try:
                users = conn.execute('SELECT id FROM users').fetchall()
            finally:
                conn.close()
            for u in users:
                try:
                    check_weather_change(u['id'])
                except Exception as e:
                    print(f"Weather check failed for user {u['id']}: {e}")
        except Exception as e:
            print(f"Background worker error: {e}")
        time.sleep(300)


def start_background_worker():
    t = threading.Thread(target=background_notification_worker, daemon=True)
    t.start()
    print("Real-time weather notification worker started")


# ============================================================
# RUN
# ============================================================
def _bootstrap():
    try:
        init_db()
        print("init_db() completed for this process")
    except Exception as e:
        print(f"init_db() in bootstrap failed: {e}")
    try:
        conn = get_db()
        try:
            counts = {
                'users':        conn.execute('SELECT COUNT(*) FROM users').fetchone()[0],
                'products':     conn.execute('SELECT COUNT(*) FROM products').fetchone()[0],
                'schemes':      conn.execute('SELECT COUNT(*) FROM schemes').fetchone()[0],
                'disease_info': conn.execute('SELECT COUNT(*) FROM disease_info').fetchone()[0],
                'mandi_prices': conn.execute('SELECT COUNT(*) FROM mandi_prices').fetchone()[0],
            }
        finally:
            conn.close()
        print("DATABASE CHECK:")
        for k, v in counts.items():
            print(f"   {k:<14}: {v} rows")
    except Exception as e:
        print(f"DB check failed: {e}")


if __name__ == '__main__':
    try:
        print("\nStarting AGREVO...")
        _bootstrap()

        try:
            start_background_worker()
        except Exception as e:
            print(f"Background worker failed to start: {e}")

        try:
            start_market_worker()
        except Exception as e:
            print(f"Market worker failed to start: {e}")

        print("Listening on http://0.0.0.0:5000\n")
        socketio.run(
            app,
            debug=True,
            host='0.0.0.0',
            port=5000,
            allow_unsafe_werkzeug=True,
            use_reloader=False,
        )
    except Exception:
        print("\nFATAL ERROR DURING STARTUP:")
        traceback.print_exc()
        raise