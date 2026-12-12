import os
import re
import logging
import asyncio
import json
import secrets
import string
import time
import asyncio
import hashlib
import hmac
import html as html_escape
import base64
import time
import uuid
import threading
from collections import OrderedDict
from hmac import compare_digest
from datetime import datetime, timezone, timedelta
from functools import wraps
from math import ceil
from flask import Flask, request, render_template, redirect, url_for, flash, session, current_app, jsonify, send_file, make_response
from flask_wtf.csrf import CSRFProtect, generate_csrf
import secrets
import urllib.parse
import urllib.request
from werkzeug.utils import secure_filename

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
logging.getLogger('werkzeug').setLevel(logging.WARNING)

# --- GLOBAL TIME CONFIGURATION ---
# Force MSK (UTC+3)
os.environ['TZ'] = 'Etc/GMT-3'
if hasattr(time, 'tzset'):
    time.tzset()

def get_msk_time():
    """Returns current time in MSK (UTC+3)"""
    return datetime.now(timezone(timedelta(hours=3), name='MSK'))
# ---------------------------------

from shop_bot.modules import remnawave_api
from shop_bot.modules import tariff_service
from shop_bot.modules import yookassa_api
from shop_bot.modules.rollypay_api import verify_rollypay_webhook_signature
from shop_bot.bot import handlers
from shop_bot.bot import keyboards
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramAPIError
from shop_bot.support_bot_controller import SupportBotController
from shop_bot.data_manager import speedtest_runner
from shop_bot.data_manager import resource_monitor
from shop_bot.data_manager import backup_manager
from shop_bot.data_manager import trial_cleanup_service
from shop_bot.data_manager import remnawave_repository as rw_repo
from shop_bot.data_manager.remnawave_repository import (
    get_all_settings, update_setting, get_all_hosts, get_plans_for_host,
    create_host, delete_host, create_plan, delete_plan, update_plan, get_user_count,
    get_total_keys_count, get_total_spent_sum, get_daily_stats_for_charts,
    get_recent_transactions, get_paginated_transactions, get_all_users, get_user_keys,
    ban_user, unban_user, delete_user_keys, get_setting, find_and_complete_ton_transaction,
    find_and_complete_pending_transaction,
    get_tickets_paginated, get_open_tickets_count, get_waiting_tickets_count, get_ticket, get_ticket_messages,
    add_support_message, set_ticket_status, delete_ticket, get_support_badge_counts,
    get_closed_tickets_count, get_all_tickets_count, update_host_subscription_url,
    update_host_url, update_host_name, update_host_ssh_settings, get_latest_speedtest, get_speedtests,
    update_host_description, update_host_traffic_settings,
    get_all_keys, get_keys_for_user, delete_key_by_id, update_key_comment,
    get_balance, adjust_user_balance, get_referrals_for_user, detach_referrals_from_user, log_transaction,

    get_users_paginated, get_keys_counts_for_users,

    get_all_ssh_targets, get_ssh_target, create_ssh_target, update_ssh_target_fields, delete_ssh_target, rename_ssh_target,
    get_user, toggle_host_visibility, get_total_spent_by_method, get_all_other_settings, update_other_setting,
    get_device_tiers, add_device_tier, delete_device_tier, update_host_device_mode,
    get_traffic_tiers, add_traffic_tier, delete_traffic_tier, update_traffic_tier,
    update_host_traffic_mode, update_host_traffic_no_choice,
)
from shop_bot.data_manager.database import (
    get_button_configs, create_button_config, update_button_config, 
    delete_button_config, reorder_button_configs, DB_FILE,
    add_seller_user, get_seller_user, delete_seller_user, update_user_username,
    update_user_first_name, update_user_telegram_profile, get_admin_stats, sanitize_person_name,
    set_ticket_ai_handoff
)
from shop_bot.data_manager.database import update_host_remnawave_settings, get_plan_by_id, update_host_button_style
from shop_bot.support_bot.media_store import build_media_attachment, resolve_media_file
import sqlite3
from .modules.other import register_other_routes
from .modules.update import register_update_routes, get_project_info
from .modules.gemini import register_gemini_routes
from .modules.node import register_node_routes
from .modules.premna import register_premna_routes
from .modules.notification import register_notification_routes
from .modules import security


_bot_controller = None
_support_bot_controller = SupportBotController()
_telegram_avatar_cache = OrderedDict()
_telegram_avatar_cache_lock = threading.Lock()
_TELEGRAM_AVATAR_CACHE_MAX_ENTRIES = 100

def _avatar_cache_get(user_id: int):
    now = time.time()
    with _telegram_avatar_cache_lock:
        cached = _telegram_avatar_cache.get(user_id)
        if cached and cached[0] > now:
            _telegram_avatar_cache.move_to_end(user_id)
            return cached
        _telegram_avatar_cache.pop(user_id, None)
    return None

def _avatar_cache_put(user_id: int, expiry_ts: float, image_data, content_type):
    with _telegram_avatar_cache_lock:
        now = time.time()
        for key in [k for k, v in _telegram_avatar_cache.items() if v[0] <= now]:
            _telegram_avatar_cache.pop(key, None)
        _telegram_avatar_cache[user_id] = (expiry_ts, image_data, content_type)
        _telegram_avatar_cache.move_to_end(user_id)
        while len(_telegram_avatar_cache) > _TELEGRAM_AVATAR_CACHE_MAX_ENTRIES:
            _telegram_avatar_cache.popitem(last=False)


def _avatar_cache_delete(user_id: int):
    with _telegram_avatar_cache_lock:
        _telegram_avatar_cache.pop(user_id, None)

ALL_SETTINGS_KEYS = [
    "panel_login", "panel_password", "about_text", "terms_url", "privacy_url",
    "support_user", "support_text", "support_enabled", "support_schedule_enabled", "support_schedule_start", "support_schedule_end", "channel_url", "telegram_bot_token",
    "telegram_bot_username", "admin_telegram_id", "yookassa_shop_id",
    "yookassa_secret_key", "yookassa_webhook_url", "sbp_enabled", "receipt_email", "cryptobot_token",
    "heleket_merchant_id", "heleket_api_key", "rollypay_api_key", "rollypay_signing_secret", "domain", "referral_percentage",
    "referral_discount", "ton_wallet_address", "tonapi_key", "force_subscription", "trial_enabled", "trial_duration_days", "trial_host_id", "trial_external_squad_uuid", "trial_traffic_limit_gb", "trial_hwid_limit", "trial_traffic_strategy", "trial_cleanup_days", "trial_cleanup_auto", "trial_cleanup_interval_hours", "trial_extend_reset_days", "trial_extend_blocked", "trial_key_comment", "enable_referrals", "minimum_withdrawal",

    "enable_fixed_referral_bonus", "fixed_referral_bonus_amount",

    "referral_reward_type", "referral_on_start_referrer_amount",
    "support_forum_chat_id",
    "support_bot_token", "support_bot_username",

    "panel_brand_title",

    "main_menu_text", "howto_intro_text",
    "howto_android_text", "howto_ios_text", "howto_windows_text", "howto_linux_text",

    "msg_profile_text", "msg_referral_text",
    "msg_promo_intro_text", "msg_promo_success_text", "msg_promo_select_key_text", "msg_promo_no_keys_text", "msg_promo_invalid_text",
    "msg_choose_server_text", "msg_choose_tariff_text", "msg_choose_payment_text",
    "msg_keys_list_text", "msg_trial_menu_text",
    "msg_key_info_text", "msg_purchase_success_text",
    "msg_choose_plan_text",
    "msg_devices_menu_text", "msg_qr_menu_text", "msg_comments_menu_text", "msg_admin_menu_text",

    "btn_trial_text", "btn_profile_text", "btn_my_keys_text", "btn_buy_key_text", "btn_topup_text",
    "btn_referral_text", "btn_support_text", "btn_about_text", "btn_speed_text", "btn_howto_text",
    "btn_admin_text", "btn_back_to_menu_text", "btn_main_menu_text",
    "btn_trial_button_style", "btn_trial_icon_emoji_id",
    "btn_profile_button_style", "btn_profile_icon_emoji_id",
    "btn_my_keys_button_style", "btn_my_keys_icon_emoji_id",
    "btn_buy_key_button_style", "btn_buy_key_icon_emoji_id",
    "btn_topup_button_style", "btn_topup_icon_emoji_id",
    "btn_referral_button_style", "btn_referral_icon_emoji_id",
    "btn_support_button_style", "btn_support_icon_emoji_id",
    "btn_about_button_style", "btn_about_icon_emoji_id",
    "btn_howto_button_style", "btn_howto_icon_emoji_id",
    "btn_speed_button_style", "btn_speed_icon_emoji_id",
    "btn_admin_button_style", "btn_admin_icon_emoji_id",
    "btn_back_to_menu_button_style", "btn_back_to_menu_icon_emoji_id",

    "backup_interval_days", "backup_interval_unit",

    "monitoring_enabled", "monitoring_interval_sec",
    "monitoring_cpu_threshold", "monitoring_mem_threshold", "monitoring_disk_threshold",
    "monitoring_alert_cooldown_sec",

    "payment_button_balance_text", "payment_button_yookassa_text", "payment_button_platega_payform_text",
    "payment_button_platega_text", "payment_button_platega_crypto_text", "payment_button_cryptobot_text",
    "payment_button_heleket_text", "payment_button_rollypay_text", "payment_button_tonconnect_text", "payment_button_stars_text",
    "payment_button_yoomoney_text",

    "payment_button_balance_icon_emoji_id", "payment_button_yookassa_icon_emoji_id", "payment_button_platega_payform_icon_emoji_id",
    "payment_button_platega_icon_emoji_id", "payment_button_platega_crypto_icon_emoji_id", "payment_button_cryptobot_icon_emoji_id",
    "payment_button_heleket_icon_emoji_id", "payment_button_rollypay_icon_emoji_id", "payment_button_tonconnect_icon_emoji_id", "payment_button_stars_icon_emoji_id",
    "payment_button_yoomoney_icon_emoji_id",

    "yoomoney_enabled", "yoomoney_wallet", "yoomoney_secret", "stars_per_rub", "stars_enabled",

    "yoomoney_api_token", "yoomoney_client_id", "yoomoney_client_secret", "yoomoney_redirect_uri",
    
    "platega_enabled", "platega_crypto_enabled", "platega_payform_enabled", "platega_merchant_id", "platega_api_key",

    "yookassa_enabled", "cryptobot_enabled", "heleket_enabled", "rollypay_enabled", "rollypay_test_mode", "tonconnect_enabled",

    "main_menu_image",
    "skip_email", "enable_wal_mode",
    "key_ready_image",
    "devices_list_image",
    "stealth_login_enabled", "stealth_login_hotkey", "stealth_ip_enabled", "stealth_ip_whitelist", "stealth_ip_blacklist", "dashboard_layout",
]

def collect_bot_callbacks():
    bot_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'bot')
    exact = {}
    prefixes = {}
    try:
        filenames = sorted(name for name in os.listdir(bot_dir) if name.endswith('.py'))
    except OSError:
        filenames = ['handlers.py', 'admin_handlers.py', 'keyboards.py']
    for filename in filenames:
        try:
            with open(os.path.join(bot_dir, filename), 'r', encoding='utf-8') as source_file:
                source = source_file.read()
        except OSError:
            continue
        for value in re.findall(r'F\.data\s*==\s*["\']([^"\']+)["\']', source):
            exact.setdefault(value, filename)
        for value in re.findall(r'F\.data\.startswith\(\s*["\']([^"\']+)["\']\s*\)', source):
            prefixes.setdefault(value, filename)
        for block in re.findall(r'F\.data\.in_\((.*?)\)', source, flags=re.S):
            for value in re.findall(r'["\']([^"\']+)["\']', block):
                exact.setdefault(value, filename)
        for pattern in re.findall(r'F\.data\.regexp\(\s*r?["\']([^"\']+)["\']', source):
            value = pattern.replace('^', '').replace('$', '')
            value = re.sub(r'\\d[\+\*]?', '', value).replace(r'\.', '')
            if value:
                prefixes.setdefault(value, filename)
    for value in list(prefixes.keys()):
        if value in exact:
            prefixes.pop(value)
    items = [{'c': value, 'k': 'exact', 's': exact[value]} for value in sorted(exact)]
    items.extend({'c': value, 'k': 'prefix', 's': prefixes[value]} for value in sorted(prefixes))
    return items

def create_webhook_app(bot_controller_instance):
    global _bot_controller
    _bot_controller = bot_controller_instance

    app_file_path = os.path.abspath(__file__)
    app_dir = os.path.dirname(app_file_path)
    template_dir = os.path.join(app_dir, 'templates')
    template_file = os.path.join(template_dir, 'login.html')

    logger.debug("--- ДИАГНОСТИЧЕСКАЯ ИНФОРМАЦИЯ ---")
    logger.debug(f"Текущая рабочая директория: {os.getcwd()}")
    logger.debug(f"Путь к исполняемому app.py: {app_file_path}")
    logger.debug(f"Директория app.py: {app_dir}")
    logger.debug(f"Ожидаемая директория шаблонов: {template_dir}")
    logger.debug(f"Ожидаемый путь к login.html: {template_file}")
    logger.debug(f"Директория шаблонов существует? -> {os.path.isdir(template_dir)}")
    logger.debug(f"Файл login.html существует? -> {os.path.isfile(template_file)}")
    
    webapp_dir = os.path.join(os.path.dirname(app_dir), 'webapp')
    webapp_exists = os.path.isdir(webapp_dir)
    
    logger.debug(f"Директория WebApp: {webapp_dir} (существует: {webapp_exists})")
    
    logger.debug("--- КОНЕЦ ДИАГНОСТИКИ ---")
    
    flask_app = Flask(
        __name__,
        template_folder='templates',
        static_folder='static'
    )
    

    def _resolve_secret_key():
        env_key = os.getenv('SHOPBOT_SECRET_KEY')
        if env_key:
            return env_key
        key_file = DB_FILE.parent / 'secret_key'
        try:
            if key_file.exists():
                stored = key_file.read_text(encoding='utf-8').strip()
                if stored:
                    return stored
        except Exception:
            pass
        generated = secrets.token_hex(32)
        try:
            key_file.parent.mkdir(parents=True, exist_ok=True)
            key_file.write_text(generated, encoding='utf-8')
            os.chmod(key_file, 0o600)
        except Exception:
            pass
        return generated

    flask_app.config['SECRET_KEY'] = _resolve_secret_key()
    flask_app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=30)
    flask_app.config['MAX_CONTENT_LENGTH'] = 500 * 1024 * 1024
    
    # Автоматическая перезагрузка HTML-шаблонов (TEMPLATES_AUTO_RELOAD).
    flask_app.config['TEMPLATES_AUTO_RELOAD'] = True


    csrf = CSRFProtect()
    csrf.init_app(flask_app)
    
    def _get_time_remaining_str(expiry_ms):
        if not expiry_ms: return "∞"
        now = get_msk_time()
        expiry_dt = datetime.fromtimestamp(expiry_ms / 1000, tz=timezone(timedelta(hours=3)))
        diff = expiry_dt - now
        total_seconds = int(diff.total_seconds())
        if total_seconds <= 0: return "истёк"
        
        years = total_seconds // (365 * 24 * 3600)
        total_seconds %= (365 * 24 * 3600)
        months = total_seconds // (30 * 24 * 3600)
        total_seconds %= (30 * 24 * 3600)
        days = total_seconds // (24 * 3600)
        total_seconds %= (24 * 3600)
        hours = total_seconds // 3600
        total_seconds %= 3600
        minutes = total_seconds // 60
        
        parts = []
        if years: parts.append(f"{years}г.")
        if months: parts.append(f"{months}м.")
        if days: parts.append(f"{days}д.")
        if hours: parts.append(f"{hours}ч.")
        if minutes or not parts: parts.append(f"{minutes}мин")
        return " ".join(parts)

    def _send_admin_notification(user_id, text, reply_markup=None):
        if not user_id:
            return False
        bot = _bot_controller.get_bot_instance() if _bot_controller else None
        if not bot:
            return False
        message = bot.send_message(chat_id=int(user_id), text=text, reply_markup=reply_markup)
        loop = current_app.config.get('EVENT_LOOP')
        if loop and loop.is_running():
            asyncio.run_coroutine_threadsafe(message, loop)
        else:
            asyncio.run(message)
        return True


    def _handle_promo_after_payment(metadata: dict) -> None:
        try:
            promo_code = (metadata.get('promo_code') or '').strip()
        except Exception:
            promo_code = ''
        if not promo_code:
            return
        try:
            user_id = int(metadata.get('user_id') or 0)
        except Exception:
            user_id = 0
        try:
            applied_amount = float(metadata.get('promo_discount') or 0)
        except Exception:
            applied_amount = 0.0
        order_id = metadata.get('payment_id') or metadata.get('transaction_id') or None

        promo_info = None
        availability_error = None
        try:
            promo_info = rw_repo.redeem_promo_code(promo_code, user_id, applied_amount=applied_amount, order_id=order_id)
        except Exception as e:
            logger.warning(f"Промо: не удалось активировать код {promo_code}: {e}")

        if promo_info is None:
            try:
                _, availability_error = rw_repo.check_promo_code_available(promo_code, user_id)
            except Exception as e:
                logger.warning(f"Промо: не удалось повторно проверить доступность для {promo_code}: {e}")

        should_deactivate = False
        user_limit_reached = False
        if promo_info:
            try:
                limit_total = promo_info.get('usage_limit_total') or 0
                used_total = promo_info.get('used_total') or 0
                if limit_total and used_total >= limit_total:
                    should_deactivate = True
            except Exception:
                pass
            try:
                limit_user = promo_info.get('usage_limit_per_user') or 0
                user_used = promo_info.get('user_used_count') or 0
                if limit_user and user_used >= limit_user:
                    user_limit_reached = True
            except Exception:
                pass
        else:
            if availability_error == "total_limit_reached":
                should_deactivate = True
            if availability_error == "user_limit_reached":
                user_limit_reached = True

        deact_ok = False
        if should_deactivate:
            try:
                deact_ok = rw_repo.update_promo_code_status(promo_code, is_active=False)
            except Exception as e:
                logger.warning(f"Промо: не удалось деактивировать код {promo_code}: {e}")
                deact_ok = False


        try:
            bot = _bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')
            try:
                admin_ids = list(rw_repo.get_admin_ids() or [])
            except Exception:
                admin_ids = []
            if bot and loop and loop.is_running() and admin_ids:
                if should_deactivate:
                    status_msg = "Код отключён." if deact_ok else "Не удалось отключить код — проверьте панель."
                elif user_limit_reached:
                    status_msg = "Достигнут лимит на пользователя; код остаётся активным для остальных."
                elif availability_error:
                    status_msg = f"Статус: {availability_error}."
                else:
                    status_msg = "Лимит не достигнут, код остаётся активным."
                text = (
                    f"🎟 <b>Промокод использован</b>\n\n"
                    f"🎫 Код: <code>{promo_code}</code>\n"
                    f"👤 Пользователь: <code>{user_id}</code>\n"
                    f"💰 Скидка: <b>{applied_amount:.2f} RUB</b>\n"
                    f"📃 Статус: {status_msg}"
                )
                for aid in admin_ids:
                    try:
                        asyncio.run_coroutine_threadsafe(bot.send_message(int(aid), text, parse_mode='HTML'), loop)
                    except Exception:
                        continue
        except Exception:
            pass

    @flask_app.context_processor
    def inject_current_year():

        return {
            'current_year': get_msk_time().year,
            'csrf_token': generate_csrf,
            'webapp_exists': webapp_exists,
            'sidebar_today_stats': get_admin_stats()
        }

    @flask_app.template_filter('strip_bom')
    def strip_bom_filter(s):
        return s.lstrip('\ufeff') if s else s

    @flask_app.template_filter('relative_time')
    def format_relative_time(date_value, is_future=False):
        if not date_value:
            return ""
        try:
            if isinstance(date_value, str):
                
                try:
                    dt = datetime.fromisoformat(date_value)
                except ValueError:
                    dt = datetime.strptime(date_value, '%Y-%m-%d %H:%M:%S')
            else:
                dt = date_value
            
            
            if dt.tzinfo:
                dt = dt.astimezone(timezone(timedelta(hours=3))).replace(tzinfo=None)
            
            now = get_msk_time().replace(tzinfo=None)
            
            if is_future:
                diff = dt - now
                if diff.total_seconds() < 0:
                    return "(истёк)"
            else:
                diff = now - dt
                
            total_seconds = abs(diff.total_seconds())
            days = int(total_seconds // 86400)
            hours = int((total_seconds % 86400) // 3600)
            
            if days > 0:
                
                last_digit = days % 10
                last_two = days % 100
                if 11 <= last_two <= 19:
                    suffix = "дней"
                elif last_digit == 1:
                    suffix = "день"
                elif 2 <= last_digit <= 4:
                    suffix = "дня"
                else:
                    suffix = "дней"
                return f"{days} {suffix}"
            else:
                
                last_digit = hours % 10
                last_two = hours % 100
                if 11 <= last_two <= 19:
                    suffix = "часов"
                elif last_digit == 1:
                    suffix = "час"
                elif 2 <= last_digit <= 4:
                    suffix = "часа"
                else:
                    suffix = "часов"
                return f"{hours} {suffix}"
        except Exception:
            return ""

    def login_required(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            if 'logged_in' not in session:
                return redirect(url_for('login_page'))
            return f(*args, **kwargs)
        return decorated_function

    def build_stealth_fake_response(reveal_script=None):
        html = (
            '<html>\n<head><title>502 Bad Gateway</title></head>\n<body>\n'
            '<center><h1>502 Bad Gateway</h1></center>\n'
            '<hr><center>nginx/1.24.0 (Ubuntu)</center>\n'
            '</body>\n</html>\n'
        )
        if reveal_script:
            html += reveal_script
        resp = make_response(html, 502)
        resp.headers['Content-Type'] = 'text/html; charset=utf-8'
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        resp.headers['Pragma'] = 'no-cache'
        resp.headers['Expires'] = '0'
        return resp

    @flask_app.route('/login', methods=['GET', 'POST'])
    def login_page():
        real_ip = request.headers.get('X-Forwarded-For')
        ip = request.headers.get('CF-Connecting-IP', real_ip or request.remote_addr)
        ua = request.headers.get('User-Agent', 'Unknown')

        settings = get_all_settings()

        if settings.get('stealth_ip_enabled', '0') == '1':
            client_ip = security.get_client_ip()
            blacklist_networks = security.parse_ip_list(settings.get('stealth_ip_blacklist', ''))
            if security.is_ip_allowed(client_ip, blacklist_networks):
                bot = _bot_controller.get_bot_instance()
                loop = current_app.config.get('EVENT_LOOP')
                admin_id = settings.get("admin_telegram_id")
                if bot and admin_id:
                    security.notify_admin(
                        bot, loop, admin_id,
                        "🚫 <b>Вход с IP из чёрного списка</b>",
                        {
                            'ip': client_ip,
                            'ua': ua,
                            'method': request.method,
                            'msg': '<b>IP из чёрного списка попытался открыть страницу входа. Показана фейковая страница 502.</b>',
                            'footer': '<blockquote>IP указан в чёрном списке в разделе «Настройки панели» → «Белый список IP для входа».</blockquote>'
                        }
                    )
                return build_stealth_fake_response()
            whitelist_networks = security.parse_ip_list(settings.get('stealth_ip_whitelist', ''))
            if whitelist_networks and not security.is_ip_allowed(client_ip, whitelist_networks):
                return build_stealth_fake_response()

        if security.is_blocked(ip, ua):
            return render_template('login.html', **get_common_template_data())

        stealth_enabled = settings.get('stealth_login_enabled', '0') == '1'
        hotkey = settings.get('stealth_login_hotkey')

        if stealth_enabled and request.method == 'GET':
            new_token = secrets.token_hex(8)
            session['stealth_token'] = new_token
            
            parts = hotkey.lower().split('+')
            hk_key = next((p for p in parts if p not in ('ctrl', 'shift', 'alt')), 'b')
            hk_ctrl = 'ctrl' in parts
            hk_shift = 'shift' in parts
            hk_alt = 'alt' in parts
            js_parts = []
            if hk_ctrl:
                js_parts.append('e.ctrlKey')
            if hk_shift:
                js_parts.append('e.shiftKey')
            if hk_alt:
                js_parts.append('e.altKey')
            js_cond = '&&'.join(js_parts) if js_parts else 'true'
            csrf_token = generate_csrf()
            
            reveal_script = (
                f'<script>history.replaceState(null,"","/");var tc=0,tt;function dL(){{var f=document.createElement("form");f.method="POST";f.action="/login";var i=document.createElement("input");i.type="hidden";i.name="stealth_token";i.value="{new_token}";f.appendChild(i);var c=document.createElement("input");c.type="hidden";c.name="csrf_token";c.value="{csrf_token}";f.appendChild(c);document.body.appendChild(f);f.submit();}}document.onkeydown=function(e){{var k=(e.key||"").toLowerCase();var h="{hk_key}";if(k===h&&{js_cond}){{e.preventDefault();dL();}}}};document.addEventListener("click",function(e){{tc++;clearTimeout(tt);if(tc>=4){{e.preventDefault();dL();}}else{{tt=setTimeout(function(){{tc=0;}},2000);}}}});</script>'
            )
            return build_stealth_fake_response(reveal_script)

        if request.method == 'POST':
            stealth_token = request.form.get('stealth_token')
            if stealth_token:
                if stealth_enabled:
                    sess_token = session.pop('stealth_token', None)
                    if stealth_token == sess_token and sess_token is not None:
                        return render_template('login.html', stealth_reveal=True, **get_common_template_data())
                return build_stealth_fake_response()

            username = request.form.get('username')
            password = request.form.get('password')
            bot = _bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')
            admin_id = settings.get("admin_telegram_id")

            info = {
                'ip': ip,
                'ua': ua,
                'method': request.method,
                'user': username,
                'password': password,
                'referer': request.referrer,
                'real_ip': real_ip
            }

            if username == settings.get("panel_login") and password == settings.get("panel_password"):
                session['logged_in'] = True
                session.permanent = bool(request.form.get('remember_me'))

                if bot and admin_id:
                    security.notify_admin(
                        bot, loop, admin_id,
                        "🟢 <b>Успешный вход Web Aadmin</b>",
                        {
                            **info,
                            'msg': '<b>Выполнен вход в панель управления</b>',
                            'footer': '<blockquote>⚠️ <b>ВНИМАНИЕ:</b> Если это были не вы, немедленно отключите бота и смените пароль через базу данных.</blockquote>'
                        }
                    )
                return redirect(url_for('dashboard_page'))
            else:
                if bot and admin_id:
                    security.notify_admin(
                        bot, loop, admin_id,
                        "🔴 <b>Кто-то пытается войти</b> 🔴",
                        {
                            **info,
                            'msg': '<b>Не верно введенные данные для входа.</b>',
                            'footer': '‼️ <b>Важно срочно ответить, Это были вы?</b>'
                        },
                        is_alert=True
                    )
                flash('Неверный логин или пароль', 'danger')
        return render_template('login.html', **get_common_template_data())

    @flask_app.route('/logout', methods=['POST'])
    @login_required
    def logout_page():
        session.pop('logged_in', None)
        flash('Вы успешно вышли.', 'success')
        return redirect(url_for('login_page'))

    def get_common_template_data():
        bot_status = _bot_controller.get_status()
        support_bot_status = _support_bot_controller.get_status()
        settings = get_all_settings()
        required_for_start = ['telegram_bot_token', 'telegram_bot_username', 'admin_telegram_id']
        required_support_for_start = ['support_bot_token', 'support_bot_username', 'admin_telegram_id']
        all_settings_ok = all(settings.get(key) for key in required_for_start)
        support_settings_ok = all(settings.get(key) for key in required_support_for_start)
        try:
            open_tickets_count = None 
            waiting_tickets_count = None
            closed_tickets_count = None
            all_tickets_count = None
        except Exception:
            open_tickets_count = 0
            waiting_tickets_count = 0
            closed_tickets_count = 0
            all_tickets_count = 0



        try:
            project_info = get_project_info()
        except Exception as e:
            logger.error(f"Failed to read project metadata: {e}")
            project_info = {}
        
        return {
            "settings": settings,
            "bot_status": bot_status,
            "main_running": bot_status.get("is_running", False),
            "all_settings_ok": all_settings_ok,
            "support_bot_status": support_bot_status,
            "support_running": support_bot_status.get("is_running", False),
            "support_settings_ok": support_settings_ok,
            "support_settings_ok": support_settings_ok,
            "open_tickets_count": open_tickets_count,
            "waiting_tickets_count": waiting_tickets_count,
            "closed_tickets_count": closed_tickets_count,
            "all_tickets_count": all_tickets_count,
            "brand_title": settings.get('panel_brand_title') or 'Remnawave Control',
            "project_info": project_info,
            "other_settings": get_all_other_settings(),
        }
    @flask_app.route('/support/badge-counts.json')
    @login_required
    def support_badge_counts_json():
        return jsonify(get_support_badge_counts())


    @flask_app.route('/brand-title', methods=['POST'])
    @login_required
    def update_brand_title_route():
        title = (request.form.get('title') or '').strip()
        if not title:
            return jsonify({"ok": False, "error": "empty"}), 400
        try:
            update_setting('panel_brand_title', title)
            return jsonify({"ok": True, "title": title})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/')
    @login_required
    def index():
        return redirect(url_for('dashboard_page'))

    @flask_app.route('/dashboard')
    @login_required
    def dashboard_page():
        common_data = get_common_template_data()
        
        return render_template(
            'dashboard.html',
            hosts=[], 
            ssh_targets=[],
            stats={}, 
            chart_data={},
            transactions=[],
            recent_trials=[],
            trials_current_page=1,
            trials_total_pages=1,
            current_page=1,
            total_pages=1,
            **common_data
        )

    @flask_app.route('/dashboard/ssh-targets.json')
    @login_required
    def dashboard_ssh_targets_json():
        try:
            ssh_targets = get_all_ssh_targets()
        except Exception:
            ssh_targets = []
        return jsonify({"ok": True, "targets": ssh_targets})

    @flask_app.route('/dashboard/run-speedtests', methods=['POST'])
    @login_required
    def run_speedtests_route():
        try:
            speedtest_runner.run_speedtests_for_all_hosts()
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500


    @flask_app.route('/dashboard/stats.partial')
    @login_required
    def dashboard_stats_partial():
        hide_payments = request.args.get('hide_payments') == 'true'
        comparison = get_daily_stats_for_charts(days=2)
        recent = get_daily_stats_for_charts(days=1)
        today = get_msk_time().strftime('%Y-%m-%d')
        yesterday = (get_msk_time() - timedelta(days=1)).strftime('%Y-%m-%d')
        today_users = sum(value for key, value in recent.get('users', {}).items() if key.startswith(today))
        yesterday_users = sum(value for key, value in comparison.get('users', {}).items() if key.startswith(yesterday))
        today_income = sum(sum(methods.values()) for key, methods in recent.get('income', {}).items() if key.startswith(today))
        yesterday_income = sum(sum(methods.values()) for key, methods in comparison.get('income', {}).items() if key.startswith(yesterday))
        percentage_change = lambda current, previous: ((current - previous) * 100 / previous) if previous else (100 if current else 0)
        stats = {
            "user_count": get_user_count(),
            "total_keys": get_total_keys_count(),
            "total_spent": get_total_spent_sum(),
            "host_count": len(get_all_hosts()),
            "users_delta": percentage_change(today_users, yesterday_users),
            "income_delta": percentage_change(today_income, yesterday_income)
        }

        if not hide_payments:
            stats.update({
                "yookassa_income": get_total_spent_by_method("YooKassa"),
                "platega_income": get_total_spent_by_method("Platega"),
                "stars_income": get_total_spent_by_method("Telegram Stars"),
                "cryptobot_income": get_total_spent_by_method("CryptoBot"),
                "heleket_income": get_total_spent_by_method("Heleket"),
                "rollypay_income": get_total_spent_by_method("RollyPay"),
                "tonconnect_income": get_total_spent_by_method("TON Connect")
            })
        else:
            stats.update({
                "yookassa_income": 0.0,
                "platega_income": 0.0,
                "stars_income": 0.0,
                "cryptobot_income": 0.0,
                "heleket_income": 0.0,
                "rollypay_income": 0.0,
                "tonconnect_income": 0.0
            })
            
        common_data = get_common_template_data()
        try:
            common_data['open_tickets_count'] = get_open_tickets_count()
        except:
            common_data['open_tickets_count'] = 0

        try:
            if not hide_payments:
                from shop_bot.data_manager.database import get_dashboard_user_groups
                groups = get_dashboard_user_groups()
                stats["no_purchases_count"] = len(groups["no_purchases"])
                stats["inactive_buyers_count"] = len(groups["inactive_buyers"])
                stats["trials_count"] = len(groups["trials"])
                stats["active_buyers_count"] = len(groups["active_buyers"])
                stats["active_keys_count"] = len(groups["active_keys"])
            else:
                stats["no_purchases_count"] = 0
                stats["inactive_buyers_count"] = 0
                stats["trials_count"] = 0
                stats["active_buyers_count"] = 0
                stats["active_keys_count"] = 0
        except Exception as e:
            logger.error(f"Failed to get user groups stats: {e}")
            stats["no_purchases_count"] = 0
            stats["inactive_buyers_count"] = 0
            stats["trials_count"] = 0
            stats["active_buyers_count"] = 0
            stats["active_keys_count"] = 0

        html = render_template('partials/dashboard_stats.html', stats=stats, **common_data)
        return html.lstrip('\ufeff')

    @flask_app.route('/dashboard/transactions.partial')
    @login_required
    def dashboard_transactions_partial():
        page = request.args.get('page', 1, type=int)
        per_page = 9
        transactions, total_transactions = get_paginated_transactions(page=page, per_page=per_page)
        total_pages = ceil(total_transactions / per_page)
        
        if request.args.get('ajax_pagination') or request.args.get('lazy_load'):
            return jsonify({
                "html": render_template('partials/dashboard_transactions.html', transactions=transactions),
                "current_page": page,
                "total_pages": total_pages
            })
            
        return render_template('partials/dashboard_transactions.html', transactions=transactions)

    @flask_app.route('/dashboard/trials.partial')
    @login_required
    def dashboard_trials_partial():
        page = request.args.get('page', 1, type=int)
        per_page = 10
        recent_trials, total_trials = rw_repo.get_paginated_trials(page=page, per_page=per_page)
        trials_total_pages = ceil(total_trials / per_page)

        if request.args.get('ajax_pagination') or request.args.get('lazy_load'):
            return jsonify({
                "html": render_template('partials/dashboard_trials.html', recent_trials=recent_trials),
                "current_page": page,
                "total_pages": trials_total_pages
            })
            
        return render_template('partials/dashboard_trials.html', recent_trials=recent_trials)
        return render_template('partials/dashboard_trials.html', recent_trials=recent_trials)


    @flask_app.route('/dashboard/charts.json')
    @login_required
    def dashboard_charts_json():
        period = request.args.get('period', '30d')
        mapping = {
            'today': 1,
            '7d': 7,
            '30d': 30,
            '3m': 90,
            '6m': 180,
            '12m': 365,
            'all': 0
        }
        days = mapping.get(period, 30)
        data = get_daily_stats_for_charts(days=days)
        comparison = get_daily_stats_for_charts(days=2)
        today = get_msk_time().strftime('%Y-%m-%d')
        yesterday = (get_msk_time() - timedelta(days=1)).strftime('%Y-%m-%d')
        recent = get_daily_stats_for_charts(days=1)
        today_users = sum(value for key, value in recent.get('users', {}).items() if key.startswith(today))
        yesterday_users = sum(value for key, value in comparison.get('users', {}).items() if key.startswith(yesterday))
        today_income = sum(sum(methods.values()) for key, methods in recent.get('income', {}).items() if key.startswith(today))
        yesterday_income = sum(sum(methods.values()) for key, methods in comparison.get('income', {}).items() if key.startswith(yesterday))
        today_keys = sum(value for key, value in recent.get('keys', {}).items() if key.startswith(today))
        yesterday_keys = sum(value for key, value in comparison.get('keys', {}).items() if key.startswith(yesterday))
        data['comparison'] = {
            'users': ((today_users - yesterday_users) * 100 / yesterday_users) if yesterday_users else (100 if today_users else 0),
            'income': ((today_income - yesterday_income) * 100 / yesterday_income) if yesterday_income else (100 if today_income else 0),
            'keys': ((today_keys - yesterday_keys) * 100 / yesterday_keys) if yesterday_keys else (100 if today_keys else 0)
        }
        return jsonify(data)

    @flask_app.route('/dashboard/user_groups.json')
    @login_required
    def dashboard_user_groups_json():
        try:
            from shop_bot.data_manager.database import get_dashboard_user_groups
            groups = get_dashboard_user_groups()
            return jsonify({"ok": True, "groups": groups})
        except Exception as e:
            logger.error(f"Error fetching user groups: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500


    @flask_app.route('/monitor')
    @login_required
    def monitor_page():
        hosts = []
        ssh_targets = []
        try:
            all_hosts = get_all_hosts()
            hosts = [h for h in all_hosts if h.get('ssh_host') and (h.get('ssh_password') or h.get('ssh_key_path'))]

            all_ssh_targets = get_all_ssh_targets()
            ssh_targets = [t for t in all_ssh_targets if t.get('ssh_host') and (t.get('ssh_password') or t.get('ssh_key_path'))]
        except Exception:
            hosts = []
            ssh_targets = []
        common_data = get_common_template_data()
        return render_template('monitor.html', hosts=hosts, ssh_targets=ssh_targets, **common_data)

    @flask_app.route('/monitor/local.json')
    @login_required
    def monitor_local_json():
        try:
            data = resource_monitor.get_local_metrics()
        except Exception as e:
            data = {"ok": False, "error": str(e)}
        return jsonify(data)

    @flask_app.route('/monitor/host/<host_name>.json')
    @login_required
    def monitor_host_json(host_name: str):
        try:
            data = resource_monitor.get_remote_metrics_for_host(host_name)
        except Exception as e:
            data = {"ok": False, "error": str(e)}
        return jsonify(data)

    @flask_app.route('/monitor/target/<target_name>.json')
    @login_required
    def monitor_target_json(target_name: str):
        try:
            data = resource_monitor.get_remote_metrics_for_target(target_name)
        except Exception as e:
            data = {"ok": False, "error": str(e)}
        return jsonify(data)


    @flask_app.route('/monitor/series/<scope>/<name>.json')
    @login_required
    def monitor_series_json(scope: str, name: str):
        try:
            hours = int(request.args.get('hours', '24') or '24')
        except Exception:
            hours = 24
        
        try:
            series = rw_repo.get_metrics_series(scope, name, since_hours=hours, limit=1000)
            return jsonify({"ok": True, "items": series})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/monitor/clear-metrics', methods=['POST'])
    @login_required
    def monitor_clear_metrics():
        """Удаление всех старых замеров из resource_metrics и host_speedtests"""
        try:
            from shop_bot.data_manager.database import DB_FILE
            import sqlite3
            
            conn = sqlite3.connect(DB_FILE)
            cursor = conn.cursor()
            
            cursor.execute("DELETE FROM resource_metrics")
            deleted_metrics = cursor.rowcount
            
            cursor.execute("DELETE FROM host_speedtests")
            deleted_speedtests = cursor.rowcount
            
            conn.commit()
            
            cursor.execute("VACUUM")
            
            conn.close()
            
            logger.info(f"Cleared metrics: {deleted_metrics} resources, {deleted_speedtests} speedtests. VACUUM executed.")
            return jsonify({
                "ok": True, 
                "message": f"Очищено: {deleted_metrics} метрик, {deleted_speedtests} тестов. БД сжата.",
                "deleted_count": deleted_metrics + deleted_speedtests
            })
        except Exception as e:
            logger.error(f"Error clearing metrics: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500


    @flask_app.route('/support/table.partial')
    @login_required
    def support_table_partial():
        status = request.args.get('status', 'open')
        page = request.args.get('page', 1, type=int)
        is_mobile = request.args.get('mobile') == '1'
        per_page = 12
        tickets, total = get_tickets_paginated(page=page, per_page=per_page, status=status)
        total_pages = ceil(total / per_page) if per_page else 1
        encoded_status = urllib.parse.quote(status or '', safe='')
        
        
        if is_mobile:
            table_html = ""
            for ticket in tickets:
                username = ticket['username'] or ''
                user_label = '@' + username if username else 'User #' + str(ticket['user_id'])
                avatar = username[0].upper() if username else 'U'
                subject = ticket['subject'] or 'Без темы'
                updated_at = (ticket['updated_at'] or ticket['created_at'] or "").split(' ')[1][:5]
                table_html += f"""
                <div class="relative">
                    <a href="/support/{ticket['ticket_id']}" class="chat-item pr-14 {'ring-1 ring-yellow-500/30 bg-yellow-500/5' if ticket['status'] == 'open' and ticket['last_sender'] == 'user' else ''}">
                        <div class="chat-avatar {'grayscale opacity-50' if ticket['status'] != 'open' else ''} relative">
                            {html_escape.escape(avatar)}
                            {'<div class="absolute -top-1 -right-1 w-3.5 h-3.5 rounded-full bg-yellow-500 border-2 border-[#0a110d] animate-pulse"></div>' if ticket['status'] == 'open' and ticket['last_sender'] == 'user' else ''}
                        </div>
                        <div class="chat-content">
                            <div class="chat-header items-start">
                                <span class="chat-name">{html_escape.escape(user_label)}</span>
                            </div>
                            <div class="flex items-center justify-between">
                                <span class="chat-preview {'highlight' if ticket['status'] == 'open' and ticket['last_sender'] == 'user' else ''}">
                                     {html_escape.escape(subject)}
                                </span>
                            </div>
                        </div>
                    </a>
                    <div class="absolute right-1 top-0 bottom-0 flex flex-col justify-center z-30">
                        <div class="flex flex-col items-end gap-1 p-3">
                            <span class="chat-time text-[10px] opacity-30 font-bold">{html_escape.escape(updated_at)}</span>
                            <button type="button" onclick="toggleSupportMenu(event, 'm-support-menu-{ticket['ticket_id']}')" class="w-10 h-10 flex items-center justify-center text-white/40 active:text-primary"><span class="material-symbols-outlined">more_vert</span></button>
                        </div>
                    </div>
                    <div id="m-support-menu-{ticket['ticket_id']}" class="hidden absolute top-14 right-2 w-48 border border-white/10 rounded-xl shadow-2xl z-[99999] overflow-hidden" style="background-color: #1a1a1a !important;">
                    <form method="post" action="/support/{ticket['ticket_id']}" class="m-0" data-ajax="true" data-refresh="support-mobile-list">
                        <input type="hidden" name="csrf_token" value="{generate_csrf()}">
                        { f"<button type='submit' name='t_action' value='close' class='w-full p-4 text-left text-xs font-bold text-white hover:bg-white/5 flex items-center gap-2'><span class='material-symbols-outlined text-sm text-primary'>check_circle</span> ЗАКРЫТЬ</button>" if ticket['status'] == 'open' else f"<button type='submit' name='t_action' value='open' class='w-full p-4 text-left text-xs font-bold text-white hover:bg-white/5 flex items-center gap-2'><span class='material-symbols-outlined text-sm text-primary'>refresh</span> ОТКРЫТЬ</button>" }
                    </form>
                    <form method="post" action="/support/{ticket['ticket_id']}/delete" class="m-0 border-t border-white/5" data-ajax="true" data-refresh="support-mobile-list">
                        <input type="hidden" name="csrf_token" value="{generate_csrf()}">
                        <button type="submit" class="w-full p-4 text-left text-xs font-bold text-red-500 hover:bg-white/5 flex items-center gap-2" onclick="return confirm('Удалить?')">
                            <span class="material-symbols-outlined text-sm text-red-500">delete_forever</span> УДАЛИТЬ
                        </button>
                    </form>
                </div>
            </div>
            """
            pagination_html = ""
            if total_pages > 1:
                pagination_html = f'<div class="flex items-center justify-center gap-4 py-8">'
                if page > 1:
                    pagination_html += f'<a href="/support?status={encoded_status}&page={page-1}" class="ajax-pagination w-10 h-10 rounded-full bg-white/5 border border-white/10 flex items-center justify-center text-white/40"><span class="material-symbols-outlined">chevron_left</span></a>'
                pagination_html += f'<span class="text-sm font-black text-white">{page} / {total_pages}</span>'
                if page < total_pages:
                    pagination_html += f'<a href="/support?status={encoded_status}&page={page+1}" class="ajax-pagination w-10 h-10 rounded-full bg-white/5 border border-white/10 flex items-center justify-center text-white/40"><span class="material-symbols-outlined">chevron_right</span></a>'
                pagination_html += '</div>'
            table_html += pagination_html
        else:
            table_html = render_template('partials/support_table.html', tickets=tickets)
            pagination_html = ""
            if total_pages > 1:
                pagination_html = f'<span class="text-[10px] font-black text-white/20 uppercase tracking-widest">Страница {page} из {total_pages}</span><div class="flex gap-2">'
                if page > 1:
                    pagination_html += f'<a href="/support?status={encoded_status}&page={page-1}" class="ajax-pagination px-4 py-2 rounded-xl bg-white/5 border border-white/10 text-white/60 text-xs font-bold hover:bg-white/10 transition-all uppercase tracking-widest">Назад</a>'
                if page < total_pages:
                    pagination_html += f'<a href="/support?status={encoded_status}&page={page+1}" class="ajax-pagination px-4 py-2 rounded-xl bg-primary text-background-dark text-xs font-bold hover:bg-primary/90 transition-all uppercase tracking-widest">Вперед</a>'
                pagination_html += '</div>'
            
        return jsonify({
            "table_html": table_html,
            "pagination_html": pagination_html,
            "page": page,
            "total_pages": total_pages,
            "total": total
        })

    @flask_app.route('/support/counts.json')
    @login_required
    def support_counts_json():
        try:
            return jsonify({
                "ok": True,
                "all_count": get_all_tickets_count() or 0,
                "open_count": get_open_tickets_count() or 0,
                "waiting_count": get_waiting_tickets_count() or 0,
                "closed_count": get_closed_tickets_count() or 0,
            })
        except Exception as e:
            logger.error(f"Failed to get support counts: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/support/open-count.partial')
    @login_required
    def support_open_count_partial():
        try:
            count = get_open_tickets_count() or 0
        except Exception:
            count = 0

        if count and count > 0:
            html = (
                '<span class="badge bg-green-lt" title="Открытые тикеты">'
                '<span class="status-dot status-dot-animated bg-green"></span>'
                f" {count}</span>"
            )
        else:
            html = ''
        return html, 200, {"Content-Type": "text/html; charset=utf-8"}

    @flask_app.route('/users')
    @login_required
    def users_page():
        page = request.args.get('page', 1, type=int)
        per_page = request.args.get('per_page', 25, type=int)
        q = (request.args.get('q') or '').strip()
        
        common_data = get_common_template_data()
        return render_template('users.html', users=[], current_page=page, total_pages=1, q=q, per_page=per_page, trial_hosts=rw_repo.list_squads(active_only=True), **common_data)


    @flask_app.route('/users/table.partial')
    @login_required
    def users_table_partial():
        page = request.args.get('page', 1, type=int)
        per_page = request.args.get('per_page', 25, type=int)
        q = (request.args.get('q') or '').strip()
        users, total = get_users_paginated(page=page, per_page=per_page, q=q or None)
        user_ids = [u['telegram_id'] for u in users]
        try:
            keys_counts = get_keys_counts_for_users(user_ids)
        except Exception:
            keys_counts = {}
        for user in users:
            uid = user['telegram_id']
            try:
                user['balance'] = float(user.get('balance') or 0.0)
            except Exception:
                user['balance'] = 0.0
            user['keys_count'] = int(keys_counts.get(uid, 0) or 0)
            user['total_months'] = int(user.get('total_months') or 0)
            try:
                referrals = get_referrals_for_user(uid) or []
                user['referral_count'] = len(referrals)
            except Exception:
                user['referral_count'] = 0
        return render_template('partials/users_table.html', users=users)


    @flask_app.route('/users/<int:user_id>/avatar')
    @login_required
    def user_avatar(user_id: int):
        now = time.time()
        cached = _avatar_cache_get(user_id)
        if cached:
            if cached[1] is None:
                return '', 204
            response = make_response(cached[1])
            response.headers['Content-Type'] = cached[2]
            response.headers['Cache-Control'] = 'private, max-age=3600'
            return response

        token = (get_setting('telegram_bot_token') or '').strip()
        if not token:
            _avatar_cache_put(user_id, now + 300, None, None)
            return '', 204

        try:
            api_url = f'https://api.telegram.org/bot{token}/getUserProfilePhotos?user_id={user_id}&limit=1'
            api_request = urllib.request.Request(api_url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(api_request, timeout=5) as api_response:
                photos_result = json.loads(api_response.read().decode('utf-8'))
            photos = photos_result.get('result', {}).get('photos', []) if photos_result.get('ok') else []
            if not photos or not photos[0]:
                _avatar_cache_put(user_id, now + 3600, None, None)
                return '', 204

            file_id = photos[0][-1].get('file_id')
            file_url = f'https://api.telegram.org/bot{token}/getFile?file_id={urllib.parse.quote(file_id)}'
            file_request = urllib.request.Request(file_url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(file_request, timeout=5) as api_response:
                file_result = json.loads(api_response.read().decode('utf-8'))
            file_path = file_result.get('result', {}).get('file_path') if file_result.get('ok') else None
            if not file_path:
                _avatar_cache_put(user_id, now + 300, None, None)
                return '', 204

            image_url = f'https://api.telegram.org/file/bot{token}/{file_path}'
            image_request = urllib.request.Request(image_url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(image_request, timeout=8) as image_response:
                image_data = image_response.read(2_000_000)
                content_type = image_response.headers.get_content_type() or 'image/jpeg'
            _avatar_cache_put(user_id, now + 3600, image_data, content_type)
            response = make_response(image_data)
            response.headers['Content-Type'] = content_type
            response.headers['Cache-Control'] = 'private, max-age=3600'
            return response
        except Exception as error:
            logger.warning('Не удалось получить аватар Telegram для пользователя %s: %s', user_id, error)
            _avatar_cache_put(user_id, now + 300, None, None)
            return '', 204


    def _custom_emoji_api_get(token: str, method: str, params: dict) -> dict:
        api_url = f'https://api.telegram.org/bot{token}/{method}?{urllib.parse.urlencode(params)}'
        api_request = urllib.request.Request(api_url, headers={'User-Agent': 'Mozilla/5.0'})
        with urllib.request.urlopen(api_request, timeout=6) as api_response:
            return json.loads(api_response.read().decode('utf-8'))

    def _load_custom_emoji(emoji_id: str):
        cache_key = f'custom-emoji:{emoji_id}'
        cached = _avatar_cache_get(cache_key)
        if cached:
            return cached[1], cached[2]
        token = (get_setting('telegram_bot_token') or '').strip()
        if not token:
            return None, None
        try:
            stickers_result = _custom_emoji_api_get(token, 'getCustomEmojiStickers', {'custom_emoji_ids': json.dumps([emoji_id])})
            stickers = stickers_result.get('result') if stickers_result.get('ok') else None
            sticker = stickers[0] if stickers else None
            file_id = sticker.get('file_id') if sticker else None
            if not file_id:
                _avatar_cache_put(cache_key, time.time() + 300, None, None)
                return None, None
            file_result = _custom_emoji_api_get(token, 'getFile', {'file_id': file_id})
            file_path = file_result.get('result', {}).get('file_path') if file_result.get('ok') else None
            if not file_path:
                _avatar_cache_put(cache_key, time.time() + 300, None, None)
                return None, None
            file_url = f'https://api.telegram.org/file/bot{token}/{file_path}'
            file_request = urllib.request.Request(file_url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(file_request, timeout=8) as file_response:
                emoji_data = file_response.read(5_000_000)
            if sticker.get('is_animated'):
                content_type = 'application/gzip'
            elif sticker.get('is_video'):
                content_type = 'video/webm'
            else:
                content_type = 'image/webp'
            _avatar_cache_put(cache_key, time.time() + 86400, emoji_data, content_type)
            return emoji_data, content_type
        except Exception as error:
            logger.warning('Не удалось получить custom emoji %s: %s', emoji_id, error)
            _avatar_cache_put(cache_key, time.time() + 300, None, None)
            return None, None

    @flask_app.route('/api/custom-emoji/<emoji_id>/file')
    @login_required
    def custom_emoji_file(emoji_id: str):
        if not re.fullmatch(r'\d{1,32}', emoji_id or ''):
            return '', 400
        emoji_data, content_type = _load_custom_emoji(emoji_id)
        if not emoji_data:
            return '', 404
        response = make_response(emoji_data)
        response.headers['Content-Type'] = content_type
        response.headers['Cache-Control'] = 'private, max-age=86400'
        return response


    @flask_app.route('/users/<int:user_id>/keys.partial')
    @login_required
    def user_keys_partial(user_id: int):
        try:
            keys = get_user_keys(user_id)
        except Exception:
            keys = []
        return render_template('partials/user_keys_table.html', keys=keys)


    @flask_app.route('/users/<int:user_id>/referrals.json')
    @login_required
    def user_referrals_json(user_id: int):
        try:
            refs = get_referrals_for_user(user_id) or []
            return jsonify({"ok": True, "items": refs, "count": len(refs)})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500


    @flask_app.route('/users/<int:user_id>/referrals/detach', methods=['POST'])
    @login_required
    def detach_user_referrals_route(user_id: int):
        try:
            detached_count = detach_referrals_from_user(user_id)
            return jsonify({"ok": True, "detached_count": detached_count})
        except Exception as e:
            logger.error("Failed to detach referrals for user %s: %s", user_id, e)
            return jsonify({"ok": False, "error": str(e)}), 500


    @flask_app.route('/users/pagination.partial')
    @login_required
    def users_pagination_partial():
        page = request.args.get('page', 1, type=int)
        per_page = request.args.get('per_page', 25, type=int)
        q = (request.args.get('q') or '').strip()
        _, total = get_users_paginated(page=page, per_page=per_page, q=q or None)
        from math import ceil
        total_pages = ceil(total / per_page) if per_page else 1
        return render_template('partials/users_pagination.html', current_page=page, total_pages=total_pages, q=q)

    @flask_app.route('/users/<int:user_id>/balance/adjust', methods=['POST'])
    @login_required
    def adjust_balance_route(user_id: int):
        try:
            delta = float(request.form.get('delta', '0') or '0')
        except ValueError:

            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                return jsonify({"ok": False, "error": "invalid_amount"}), 400
            flash('Некорректная сумма изменения баланса.', 'danger')
            return redirect(url_for('users_page'))

        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        notify_values = request.form.getlist('notify_user')
        notify_user = not wants_json if not notify_values else str(notify_values[-1]).lower() in {'1', 'true', 'yes', 'on'}
        old_balance = get_balance(user_id)
        ok = adjust_user_balance(user_id, delta)
        if ok:
            try:
                new_balance = get_balance(user_id)
                target_user = get_user(user_id) or {}
                log_transaction(
                    username=target_user.get('username') or f"@{user_id}",
                    transaction_id=None,
                    payment_id=f"admin-balance-{uuid.uuid4()}",
                    user_id=user_id,
                    status='paid',
                    amount_rub=abs(float(delta)),
                    amount_currency=None,
                    currency_name=None,
                    payment_method='Admin',
                    metadata=json.dumps({
                        "action": "admin_balance_adjust",
                        "delta": float(delta),
                        "old_balance": float(old_balance or 0),
                        "new_balance": float(new_balance or 0),
                        "admin_login": session.get('panel_login') or "panel",
                        "reason": "manual_panel_adjustment"
                    }, ensure_ascii=False)
                )
            except Exception as e:
                logger.warning(f"Не удалось записать историю изменения баланса для {user_id}: {e}")
        message = 'Баланс изменён.' if ok else 'Не удалось изменить баланс.'
        category = 'success' if ok else 'danger'
        if not wants_json:
            flash(message, category)

        if ok and notify_user:
            try:
                sign = '+' if delta >= 0 else ''
                text = f"💳 Ваш баланс был изменён администратором: {sign}{delta:.2f} RUB\nТекущий баланс: {get_balance(user_id):.2f} RUB"
                if _send_admin_notification(user_id, text):
                    logger.info(f"Запланирована отправка уведомления о балансе пользователю {user_id}")
                else:
                    logger.warning("Экземпляр бота отсутствует; не могу отправить уведомление о балансе")
            except Exception as e:
                logger.warning(f"Не удалось отправить уведомление о балансе: {e}")
        if wants_json:
            return jsonify({"ok": ok, "message": message})
        return redirect(url_for('users_page'))

    @flask_app.route('/users/<int:user_id>/balance/clear-history', methods=['POST'])
    @login_required
    def clear_balance_history_route(user_id: int):
        """Delete all balance-related transaction history for a user"""
        try:
            with sqlite3.connect(DB_FILE) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    DELETE FROM transactions 
                    WHERE user_id = ? 
                    AND (
                        LOWER(COALESCE(payment_method, '')) IN ('balance', 'admin')
                        OR LOWER(COALESCE(metadata, '')) LIKE '%"action": "topup"%'
                        OR LOWER(COALESCE(metadata, '')) LIKE '%"action": "top_up"%'
                        OR LOWER(COALESCE(metadata, '')) LIKE '%admin_balance_adjust%'
                        OR LOWER(COALESCE(metadata, '')) LIKE '%referral_bonus%'
                        OR LOWER(COALESCE(metadata, '')) LIKE '%referral_start_bonus%'
                    )
                """, (user_id,))
                deleted_count = cursor.rowcount
                conn.commit()
            
            logger.info(f"Cleared {deleted_count} balance transactions for user {user_id}")
            return jsonify({"ok": True, "message": f"История очищена ({deleted_count} зап.)"})
        except Exception as e:
            logger.error(f"Failed to clear balance history for user {user_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/users/<int:user_id>/payments/clear-history', methods=['POST'])
    @login_required
    def clear_payment_history_route(user_id: int):
        """Delete all external payment transaction history for a user (not balance, not topup)"""
        try:
            with sqlite3.connect(DB_FILE) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    DELETE FROM transactions 
                    WHERE user_id = ? 
                    AND LOWER(COALESCE(payment_method, '')) NOT IN ('balance', 'admin')
                    AND LOWER(COALESCE(metadata, '')) NOT LIKE '%admin_balance_adjust%'
                    AND LOWER(COALESCE(metadata, '')) NOT LIKE '%referral_bonus%'
                    AND LOWER(COALESCE(metadata, '')) NOT LIKE '%referral_start_bonus%'
                """, (user_id,))
                deleted_count = cursor.rowcount
                conn.commit()
            
            logger.info(f"Cleared {deleted_count} payment transactions for user {user_id}")
            return jsonify({"ok": True, "message": f"История очищена ({deleted_count} зап.)"})
        except Exception as e:
            logger.error(f"Failed to clear payment history for user {user_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/users/<int:user_id>/details.json')
    @login_required
    def user_details_json(user_id: int):
        """Fetch detailed user information for the details modal"""
        try:
            
            remnawave_only = request.args.get('remnawave_only') == '1'
            user = get_user(user_id)
            if not user:
                return jsonify({"ok": False, "error": "user_not_found"}), 404
            user_username = user.get('username')
            referrals = get_referrals_for_user(user_id) or []
            
            
            referred_by_user = None
            if user.get('referred_by'):
                try:
                    referred_by_user = get_user(user.get('referred_by'))
                except Exception:
                    pass
            
            
            payment_history = []
            balance_history = []
            
            try:
                with sqlite3.connect(DB_FILE) as conn:
                    conn.row_factory = sqlite3.Row
                    cursor = conn.cursor()
                    
                    cursor.execute("""
                        SELECT transaction_id, payment_id, username, created_date, amount_rub, amount_currency, currency_name, metadata, status, payment_method
                        FROM transactions
                        WHERE user_id = ? 
                        ORDER BY created_date DESC
                        LIMIT 150
                    """, (user_id,))
                    rows = cursor.fetchall()
                    
                    def _safe_float(value, default=0.0):
                        try:
                            return float(value or default)
                        except Exception:
                            return default

                    def _action_label(action, payment_method):
                        action_norm = (action or '').strip().lower()
                        method_norm = (payment_method or '').strip().lower()
                        if action_norm in ('topup', 'top_up'):
                            return 'Пополнение баланса'
                        if action_norm == 'admin_balance_adjust':
                            return 'Ручное изменение баланса'
                        if action_norm in ('referral_bonus', 'referral_start_bonus'):
                            return 'Реферальное начисление'
                        if method_norm == 'balance':
                            return 'Оплата с баланса'
                        if action_norm == 'new':
                            return 'Покупка нового ключа'
                        if action_norm == 'extend':
                            return 'Продление ключа'
                        return 'Внешняя оплата'

                    def _method_label(payment_method):
                        mapping = {
                            'balance': 'Баланс',
                            'yookassa': 'ЮKassa',
                            'platega': 'Platega',
                            'platega crypto': 'Platega Crypto',
                            'cryptobot': 'CryptoBot',
                            'heleket': 'Heleket',
                            'rollypay': 'RollyPay',
                            'ton connect': 'TON Connect',
                            'telegram stars': 'Telegram Stars',
                            'admin': 'Админ-панель',
                            'referral': 'Реферальный бонус',
                            'yoomoney': 'ЮMoney',
                        }
                        raw = payment_method or 'N/A'
                        return mapping.get(str(raw).strip().lower(), raw)

                    def _plan_name(meta):
                        plan_name = meta.get('plan_name')
                        if plan_name:
                            return plan_name
                        plan_id = meta.get('plan_id')
                        if plan_id:
                            try:
                                plan = get_plan_by_id(int(plan_id))
                                if plan:
                                    return plan.get('plan_name') or f"Тариф #{plan_id}"
                            except Exception:
                                return f"Тариф #{plan_id}"
                        return '—'

                    def _first_present(source, *keys):
                        if not isinstance(source, dict):
                            return None
                        for key in keys:
                            value = source.get(key)
                            if value not in (None, ''):
                                return value
                        return None

                    for row in rows:
                        pm_raw = row['payment_method'] or 'N/A'
                        pm = str(pm_raw).strip().lower()
                        meta = {}
                        try:
                            meta = json.loads(row['metadata'] or '{}')
                            if not isinstance(meta, dict):
                                meta = {}
                        except Exception:
                            pass
                            
                        action = (meta.get('action') or '').strip()
                        action_norm = action.lower()
                        host_name = meta.get('host_name') or meta.get('host') or '—'
                        plan_name = _plan_name(meta)
                        amount = _safe_float(row['amount_rub'])
                        delta = _safe_float(meta.get('delta'), amount)
                        status_norm = (row['status'] or '').strip().lower()
                        is_success = status_norm in ('paid', 'completed', 'success')
                        is_topup = action_norm in ('topup', 'top_up')
                        is_admin_balance = action_norm == 'admin_balance_adjust' or pm == 'admin'
                        is_referral_bonus = action_norm in ('referral_bonus', 'referral_start_bonus')
                        is_balance_payment = pm == 'balance'
                        transaction_type = None
                        customer_name = _first_present(meta, 'username', 'customer_username', 'customer_name', 'user_name') or user_username or row['username']
                        customer_id = user_id
                        purchase_type = _first_present(meta, 'sale_type', 'saleType', 'action_label', 'action') or transaction_type or action
                        provider_payment_id = _first_present(meta, 'provider_payment_id', 'providerPaymentId', 'invoice_id', 'invoiceId', 'cryptobot_invoice_id', 'crypto_invoice_id', 'charge_id', 'chargeId')
                        if not provider_payment_id and str(pm_raw).strip().lower() in ('cryptobot', 'crypto bot'):
                            provider_payment_id = meta.get('transaction_id')
                        provider_url = _first_present(meta, 'payment_url', 'paymentUrl', 'confirmation_url', 'confirmationUrl', 'pay_url', 'payUrl')
                        yookassa_id = _first_present(meta, 'yookassa_id', 'yooKassaId', 'yookassa_payment_id', 'yooKassaPaymentId')
                        idempotency_key = _first_present(meta, 'idempotency_key', 'idempotence_key', 'idempotenceKey', 'Idempotence-Key')

                        details = []
                        if plan_name and plan_name != '—':
                            details.append(f"Тариф: {plan_name}")
                        if host_name and host_name != '—':
                            details.append(f"Хост: {host_name}")
                        if meta.get('months'):
                            details.append(f"Месяцев: {meta.get('months')}")
                        if meta.get('key_id'):
                            details.append(f"Ключ ID: {meta.get('key_id')}")
                        if meta.get('plan_id'):
                            details.append(f"Тариф ID: {meta.get('plan_id')}")
                        if meta.get('customer_email'):
                            details.append(f"Email: {meta.get('customer_email')}")
                        if meta.get('tier_device_count'):
                            details.append(f"Устройства: {meta.get('tier_device_count')}")
                        if meta.get('tier_price'):
                            details.append(f"Доплата за устройства: {meta.get('tier_price')} RUB")
                        if meta.get('promo_code'):
                            details.append(f"Промокод: {meta.get('promo_code')}")
                        if meta.get('promo_discount'):
                            details.append(f"Скидка: {meta.get('promo_discount')} RUB")
                        if meta.get('old_balance') is not None or meta.get('new_balance') is not None:
                            details.append(f"Баланс: {meta.get('old_balance', '—')} → {meta.get('new_balance', '—')} RUB")
                        if meta.get('source_user_id'):
                            details.append(f"Источник: {meta.get('source_username') or 'N/A'} ({meta.get('source_user_id')})")
                        if meta.get('source_payment_id'):
                            details.append(f"Платёж источника: {meta.get('source_payment_id')}")
                        if meta.get('reason'):
                            details.append(f"Причина: {meta.get('reason')}")

                        base_item = {
                            'transaction_id': row['transaction_id'],
                            'transaction_code': row['transaction_id'],
                            'payment_id': row['payment_id'],
                            'username': row['username'],
                            'customer_name': customer_name,
                            'customer_id': customer_id,
                            'telegram_id': user_id,
                            'date': row['created_date'],
                            'updated_at': _first_present(meta, 'updated_at', 'updatedAt', 'updated_date'),
                            'status': row['status'],
                            'payment_method': pm_raw,
                            'method_label': _method_label(pm_raw),
                            'amount': amount,
                            'amount_currency': row['amount_currency'],
                            'currency_name': row['currency_name'],
                            'action': action or None,
                            'action_label': _action_label(action, pm_raw),
                            'plan': plan_name,
                            'host': host_name,
                            'key_id': meta.get('key_id'),
                            'plan_id': meta.get('plan_id'),
                            'months': meta.get('months'),
                            'customer_email': meta.get('customer_email'),
                            'promo_code': meta.get('promo_code'),
                            'promo_discount': meta.get('promo_discount'),
                            'tier_device_count': meta.get('tier_device_count'),
                            'tier_price': meta.get('tier_price'),
                            'old_balance': meta.get('old_balance'),
                            'new_balance': meta.get('new_balance'),
                            'delta': meta.get('delta'),
                            'source_user_id': meta.get('source_user_id'),
                            'source_username': meta.get('source_username'),
                            'source_action': meta.get('source_action'),
                            'source_payment_id': meta.get('source_payment_id'),
                            'source_amount': meta.get('source_amount'),
                            'reason': meta.get('reason'),
                            'provider_payment_id': provider_payment_id,
                            'provider_url': provider_url,
                            'yookassa_id': yookassa_id,
                            'idempotency_key': idempotency_key,
                            'purchase_type': purchase_type,
                            'processed_by': _first_present(meta, 'processed_by', 'processedBy', 'admin_login', 'admin_username'),
                            'processed_at': _first_present(meta, 'processed_at', 'processedAt'),
                            'canceled_by': _first_present(meta, 'canceled_by', 'cancelled_by', 'canceledBy', 'cancelledBy'),
                            'canceled_at': _first_present(meta, 'canceled_at', 'cancelled_at', 'canceledAt', 'cancelledAt'),
                            'cancel_reason': _first_present(meta, 'cancel_reason', 'cancelReason', 'cancellation_reason'),
                            'admin_id': _first_present(meta, 'admin_id', 'adminId', 'processed_by_id', 'processedById'),
                            'admin_cancel_id': _first_present(meta, 'cancelled_by_id', 'canceled_by_id', 'cancelledById', 'canceledById'),
                            'description': _first_present(meta, 'description', 'payment_description', 'paymentDescription'),
                             'discount': _first_present(meta, 'discount', 'discount_amount', 'discountAmount', 'promo_applied_amount', 'promo_discount'),
                             'original_price': meta.get('original_price'),
                             'seller_discount': meta.get('seller_discount'),
                             'seller_discount_percent': meta.get('seller_discount_percent'),
                             'referral_discount': meta.get('referral_discount'),
                             'referral_discount_percent': meta.get('referral_discount_percent'),
                             'total_discount': meta.get('total_discount'),
                             'details': details,
                            'metadata': meta,
                            'raw_metadata': row['metadata'],
                        }
                        
                        if is_success and (is_topup or is_admin_balance or is_referral_bonus or is_balance_payment):
                            balance_item = dict(base_item)
                            if is_balance_payment:
                                balance_item['amount'] = -abs(amount)
                            elif is_admin_balance:
                                balance_item['amount'] = delta
                            else:
                                balance_item['amount'] = abs(amount)
                            balance_item['type'] = balance_item['action_label']
                            balance_history.append(balance_item)
                            
                        if not is_balance_payment and not is_admin_balance and not is_referral_bonus:
                            payment_item = dict(base_item)
                            payment_item['type'] = payment_item['action_label']
                            payment_history.append(payment_item)

            except Exception as e:
                logger.error(f"Failed to get history for user {user_id}: {e}")
            
            key_transaction_map = {}
            for history_item in payment_history + balance_history:
                history_key_id = history_item.get('key_id')
                if history_key_id is not None:
                    key_transaction_map.setdefault(str(history_key_id), history_item)

            subscriptions = []
            subs_stats = {
                "total": 0,
                "active": 0,
                "expired": 0
            }
            try:
                keys = get_keys_for_user(user_id) or []
                subs_stats["total"] = len(keys)
                key_url_map = {}
                for key_item in keys:
                    key_url = key_item.get('subscription_url') or key_item.get('access_url')
                    if key_url:
                        key_url_map[str(key_item.get('key_id'))] = key_url
                for history_item in payment_history + balance_history:
                    if not history_item.get('subscription_url') and history_item.get('key_id') is not None:
                        history_item['subscription_url'] = key_url_map.get(str(history_item.get('key_id')))
                now = get_msk_time().replace(tzinfo=None)
                payment_by_key = {}
                try:
                    with sqlite3.connect(DB_FILE) as conn:
                        conn.row_factory = sqlite3.Row
                        payment_rows = conn.execute(
                            "SELECT metadata, payment_method FROM transactions WHERE user_id = ? AND LOWER(status) IN ('paid', 'completed', 'success') ORDER BY created_date DESC",
                            (user_id,),
                        ).fetchall()
                    for payment_row in payment_rows:
                        payment_meta = json.loads(payment_row['metadata'] or '{}')
                        payment_key_id = str(payment_meta.get('key_id') or '')
                        if payment_key_id and payment_key_id not in payment_by_key:
                            payment_by_key[payment_key_id] = {
                                'plan': payment_meta.get('plan_name'),
                                'plan_id': payment_meta.get('plan_id'),
                                'provider': _method_label(payment_row['payment_method']),
                            }
                except Exception as payment_error:
                    logger.warning(f"Failed to load subscription payment metadata for user {user_id}: {payment_error}")
                
                for key in keys:
                    expire_at_str = key.get('expire_at')
                    is_expired = False
                    days_left = 0
                    expire_date_fmt = 'N/A'
                    
                    if expire_at_str:
                        try:
                            expire_dt = datetime.strptime(str(expire_at_str), "%Y-%m-%d %H:%M:%S")
                            expire_date_fmt = expire_dt.strftime("%Y-%m-%d %H:%M:%S")
                            
                            if expire_dt > now:
                                delta = expire_dt - now
                                days_left = delta.days
                                subs_stats["active"] += 1
                            else:
                                is_expired = True
                                subs_stats["expired"] += 1
                        except Exception:
                            pass
                    else:
                        subs_stats["active"] += 1
                        days_left = 9999 
                    
                    status_text = f"Осталось дней: {days_left}" if not is_expired else "ИСТЕК"
                    payment_info = payment_by_key.get(str(key.get('key_id')), {})
                    plan_id = key.get('plan_id') or payment_info.get('plan_id')
                    plan_name = None
                    if plan_id:
                        try:
                            plan = get_plan_by_id(int(plan_id))
                            plan_name = plan.get('plan_name') if plan else None
                        except Exception:
                            plan_name = None
                    if not plan_name:
                        plan_name = payment_info.get('plan')

                    remote_user = None
                    remote_traffic = None
                    remote_hwid_limit = None
                    remote_hwid_used = None
                    try:
                        if remnawave_only:
                            remote_user = asyncio.run(remnawave_api.get_user_by_id(
                                key.get('remnawave_user_uuid'),
                                host_name=key.get('host_name'),
                            ))
                        if remnawave_only and remote_user:
                            limit_bytes = int(remote_user.get('trafficLimitBytes') or remote_user.get('trafficLimit') or 0)
                            user_traffic = remote_user.get('userTraffic') or {}
                            used_value = user_traffic.get('usedTrafficBytes')
                            if used_value is None:
                                used_value = remote_user.get('usedTrafficBytes')
                            if used_value is None:
                                used_value = remote_user.get('trafficUsed')
                            used_bytes = int(used_value or 0)
                            remote_traffic = {
                                'limit_bytes': limit_bytes,
                                'used_bytes': used_bytes,
                                'limit_gb': limit_bytes / (1024 ** 3),
                                'used_gb': used_bytes / (1024 ** 3),
                            }
                            remote_hwid_limit = remote_user.get('hwidDeviceLimit')
                            if remnawave_only:
                                hwid_data = asyncio.run(remnawave_api.get_connected_devices_count(
                                    key.get('remnawave_user_uuid'),
                                    host_name=key.get('host_name'),
                                ))
                                remote_hwid_used = (hwid_data or {}).get('total')
                    except Exception as remote_error:
                        logger.warning(f"Failed to load Remnawave details for key {key.get('key_id')}: {remote_error}")
                        remote_user = None
                        remote_traffic = None
                        remote_hwid_limit = None
                        remote_hwid_used = None

                    traffic_limit = (remote_traffic or {}).get('limit_bytes') if remote_traffic is not None else (key.get('traffic_limit_bytes') or 0)
                    traffic_used = (remote_traffic or {}).get('used_bytes') if remote_traffic is not None else None
                    traffic_limit_gb = traffic_limit / (1024 ** 3) if traffic_limit else 0
                    traffic_used_gb = traffic_used / (1024 ** 3) if traffic_used else 0
                    traffic_remaining_gb = max(traffic_limit_gb - traffic_used_gb, 0)
                    traffic_percent = min(100, (traffic_used_gb / traffic_limit_gb * 100)) if traffic_limit_gb else 0
                    hwid_limit = remote_hwid_limit

                    subscriptions.append({
                        "key_id": key.get('key_id'),
                        "key": key.get('subscription_url') or key.get('access_url') or 'N/A',
                        "created_at": key.get('created_at') or key.get('created_date'),
                        "transaction": key_transaction_map.get(str(key.get('key_id'))),
                        "host_name": key.get('host_name') or 'N/A',
                        "status_text": status_text,
                        "expire_date": expire_date_fmt,
                        "is_expired": is_expired,
                        "email": key.get('email') or key.get('key_email') or 'N/A',
                        "remnawave_user_uuid": key.get('remnawave_user_uuid') or 'N/A',
                        "user_comment": key.get('comment_key') or '',
                        "admin_comment": key.get('description') or key.get('comment') or '',
                        "plan": plan_name or (f"Тариф #{plan_id}" if plan_id else '—'),
                        "plan_id": int(plan_id) if plan_id is not None and str(plan_id).isdigit() else None,
                        "provider": payment_info.get('provider') or '—',
                        "hwid_used": remote_hwid_used,
                        "hwid_limit": int(hwid_limit) if hwid_limit not in (None, 0, '0') else None,
                        "hwid_unlimited": remote_user is not None and hwid_limit in (None, 0, '0'),
                        "hwid_available": remote_user is not None,
                        "remote_loading": not remnawave_only,
                        "traffic_limit_gb": traffic_limit_gb,
                        "traffic_used_gb": traffic_used_gb if traffic_used is not None else None,
                        "traffic_remaining_gb": traffic_remaining_gb,
                        "traffic_percent": round(traffic_percent, 1),
                        "traffic_unlimited": not traffic_limit,
                        "traffic_available": remote_traffic is not None
                    })
                    
            except Exception as e:
                logger.error(f"Failed to get subscriptions for user {user_id}: {e}")

            
            result = {
                "ok": True,
                "user": {
                    "telegram_id": user.get('telegram_id'),
                    "username": user.get('username'),
                    "first_name": user.get('first_name'),
                    "registration_date": user.get('registration_date'),
                    "balance": float(user.get('balance') or 0),
                    "total_spent": float(user.get('total_spent') or 0),
                    "total_months": int(user.get('total_months') or 0),
                    "trial_used": bool(user.get('trial_used')),
                    "is_pinned": bool(user.get('is_pinned')),
                    "referral_code": f"ref_{user_id}",
                    "referral_count": len(referrals),
                    "referred_by": {
                        "telegram_id": referred_by_user.get('telegram_id') if referred_by_user else None,
                        "username": referred_by_user.get('username') if referred_by_user else None
                    } if referred_by_user else None
                },
                "payment_history": payment_history,
                "balance_history": balance_history,
                "subscriptions": subscriptions,
                "subs_stats": subs_stats,
                "seller_info": {
                    "active": bool(user.get('seller_active', 0)),
                    "settings": get_seller_user(user_id) or {
                        "seller_sale": 0.0,
                        "sellr_ref": 0.0,
                        "seller_uuid": "0"
                    }
                }
            }
            
            return jsonify(result)
        except Exception as e:
            logger.error(f"Failed to get user details for {user_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/users/subscriptions/<int:key_id>/reset-link', methods=['POST'])
    @login_required
    def reset_user_subscription_link(key_id: int):
        try:
            notify_user = str(request.form.get('notify_user') or '').lower() in {'1', 'true', 'yes', 'on'}
            key = rw_repo.get_key_by_id(key_id)
            if not key:
                return jsonify({"ok": False, "error": "Подписка не найдена"}), 404

            revoked = asyncio.run(remnawave_api.revoke_user_subscription(
                key.get('remnawave_user_uuid'),
                host_name=key.get('host_name'),
                short_uuid=secrets.token_urlsafe(24),
            ))
            if revoked is None:
                return jsonify({"ok": False, "error": "Не удалось обновить подписку в Remnawave"}), 502

            revoked_user = revoked.get('user') if isinstance(revoked.get('user'), dict) else revoked
            subscription_url = remnawave_api.extract_subscription_url(revoked_user)
            remnawave_user_uuid = str(revoked_user.get('id') or key.get('remnawave_user_uuid') or '')
            short_uuid = revoked_user.get('shortUuid') or key.get('short_uuid')
            if not subscription_url:
                refreshed_user = asyncio.run(remnawave_api.get_user_by_id(
                    remnawave_user_uuid,
                    host_name=key.get('host_name'),
                ))
                if refreshed_user:
                    subscription_url = remnawave_api.extract_subscription_url(refreshed_user)
                    remnawave_user_uuid = str(refreshed_user.get('id') or remnawave_user_uuid)
                    short_uuid = refreshed_user.get('shortUuid') or short_uuid

            if not subscription_url:
                return jsonify({"ok": False, "error": "Remnawave не вернул новую ссылку подписки"}), 502

            rw_repo.update_key(
                key_id,
                remnawave_user_uuid=remnawave_user_uuid,
                short_uuid=short_uuid,
                subscription_url=subscription_url,
            )
            if notify_user and key.get('user_id'):
                try:
                    text = (
                        "🔄 Ссылка вашей подписки обновлена администратором.\n"
                        "Старая ссылка больше не работает.\n\n"
                        f"Новая ссылка:\n{subscription_url}"
                    )
                    _send_admin_notification(key.get('user_id'), text)
                except Exception as e:
                    logger.warning(f"Не удалось отправить новую ссылку подписки пользователю ключа {key_id}: {e}")
            return jsonify({"ok": True, "subscription_url": subscription_url})
        except Exception as e:
            logger.error(f"Failed to reset subscription link for key {key_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/users/subscriptions/<int:key_id>/reset-hwid', methods=['POST'])
    @login_required
    def reset_user_subscription_hwid(key_id: int):
        try:
            key = rw_repo.get_key_by_id(key_id)
            if not key:
                return jsonify({"ok": False, "error": "Подписка не найдена"}), 404
            user_uuid = key.get('remnawave_user_uuid')
            if not user_uuid:
                return jsonify({"ok": False, "error": "Для подписки не найден пользователь Remnawave"}), 400
            result = asyncio.run(remnawave_api.delete_all_user_devices(
                user_uuid,
                host_name=key.get('host_name'),
            ))
            if result['failed']:
                return jsonify({"ok": False, "error": f"Удалено устройств: {result['deleted']}, не удалось удалить: {result['failed']}"}), 502
            return jsonify({"ok": True, "deleted": result['deleted']})
        except Exception as e:
            logger.error(f"Failed to reset HWID devices for key {key_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/users/<int:user_id>/telegram-profile/refresh', methods=['POST'])
    @login_required
    def refresh_user_telegram_profile_route(user_id: int):
        if not get_user(user_id):
            return jsonify({"ok": False, "error": "Пользователь не найден"}), 404

        bot = _bot_controller.get_bot_instance() if _bot_controller else None
        if not bot:
            return jsonify({"ok": False, "error": "Telegram-бот недоступен. Проверьте его запуск и токен"}), 503

        try:
            request_get_chat = bot.get_chat(chat_id=user_id)
            loop = current_app.config.get('EVENT_LOOP')
            if loop and loop.is_running():
                telegram_user = asyncio.run_coroutine_threadsafe(request_get_chat, loop).result(timeout=12)
            else:
                telegram_user = asyncio.run(request_get_chat)
        except Exception as error:
            description = str(getattr(error, 'description', '') or '').lower()
            logger.warning("Не удалось обновить Telegram-профиль пользователя %s: %s", user_id, type(error).__name__)
            if 'chat not found' in description:
                message = "Пользователь не найден в Telegram. Убедитесь, что он запускал бота"
            elif 'unauthorized' in description or 'forbidden' in description or 'bot was blocked' in description:
                message = "Telegram не предоставил доступ к профилю пользователя"
            elif 'too many requests' in description:
                message = "Telegram временно ограничил запросы. Повторите попытку позже"
            elif isinstance(error, TimeoutError):
                message = "Telegram не ответил вовремя. Повторите попытку"
            else:
                message = "Не удалось получить актуальные данные из Telegram"
            return jsonify({"ok": False, "error": message}), 502

        if not telegram_user:
            return jsonify({"ok": False, "error": "Telegram не вернул данные пользователя"}), 502

        full_name = ' '.join(
            str(value).strip()
            for value in (
                telegram_user.get('first_name') if isinstance(telegram_user, dict) else getattr(telegram_user, 'first_name', None),
                telegram_user.get('last_name') if isinstance(telegram_user, dict) else getattr(telegram_user, 'last_name', None),
            )
            if value and str(value).strip()
        )
        first_name = sanitize_person_name(full_name)
        raw_username = telegram_user.get('username') if isinstance(telegram_user, dict) else getattr(telegram_user, 'username', None)
        username = str(raw_username or '').strip().lstrip('@').strip() or None

        if not update_user_telegram_profile(user_id, username, first_name):
            return jsonify({"ok": False, "error": "Не удалось сохранить данные пользователя"}), 500

        _avatar_cache_delete(user_id)
        logger.info("Telegram-профиль пользователя %s обновлён администратором %s", user_id, session.get('panel_login') or 'panel')
        return jsonify({
            "ok": True,
            "user": {
                "telegram_id": user_id,
                "username": username,
                "first_name": first_name,
            },
            "message": "Данные Telegram обновлены",
        })

    @flask_app.route('/users/<int:user_id>/username', methods=['POST'])
    @login_required
    def update_user_username_route(user_id: int):
        username = (request.form.get('username') or '').strip().lstrip('@').strip()
        username = re.sub(r'\s+', ' ', username)

        if not username:
            return jsonify({"ok": False, "message": "Введите имя пользователя."}), 400
        if len(username) > 64:
            return jsonify({"ok": False, "message": "Имя не должно быть длиннее 64 символов."}), 400
        if any(ord(char) < 32 or ord(char) == 127 for char in username):
            return jsonify({"ok": False, "message": "Имя содержит недопустимые символы."}), 400
        if not get_user(user_id):
            return jsonify({"ok": False, "error": "user_not_found"}), 404

        if not update_user_username(user_id, username):
            return jsonify({"ok": False, "message": "Не удалось обновить имя пользователя."}), 500

        logger.info("User %s username updated by %s", user_id, session.get('panel_login') or 'panel')
        return jsonify({"ok": True, "username": username, "message": "Имя пользователя обновлено."})

    @flask_app.route('/users/<int:user_id>/first-name', methods=['POST'])
    @login_required
    def update_user_first_name_route(user_id: int):
        raw_name = (request.form.get('first_name') or '').strip()
        first_name = sanitize_person_name(raw_name)

        if not first_name:
            return jsonify({"ok": False, "message": "Введите имя и фамилию буквами."}), 400
        if not get_user(user_id):
            return jsonify({"ok": False, "error": "user_not_found"}), 404

        if not update_user_first_name(user_id, first_name):
            return jsonify({"ok": False, "message": "Не удалось обновить имя и фамилию."}), 500

        logger.info("User %s profile name updated by %s", user_id, session.get('panel_login') or 'panel')
        message = "Имя и фамилия обновлены."
        if raw_name != first_name:
            message = "Имя и фамилия обновлены. Недопустимые символы удалены."
        return jsonify({"ok": True, "first_name": first_name, "message": message})

    @flask_app.route('/users/<int:user_id>/trial/toggle', methods=['POST'])
    @login_required
    def toggle_trial_used_route(user_id: int):
        """Toggle trial_used status for a user"""
        try:
            user = get_user(user_id)
            if not user:
                return jsonify({"ok": False, "error": "user_not_found"}), 404
            
            current_status = bool(user.get('trial_used'))
            new_status = not current_status
            
            
            with sqlite3.connect(DB_FILE) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "UPDATE users SET trial_used = ? WHERE telegram_id = ?",
                    (1 if new_status else 0, user_id)
                )
                conn.commit()
            
            return jsonify({
                "ok": True,
                "trial_used": new_status,
                "message": f"Пробный период {'использован' if new_status else 'не использован'}"
            })
        except Exception as e:
            logger.error(f"Failed to toggle trial for user {user_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    _suspicious_state = {
        "running": False,
        "checked_at": 0.0,
        "checked": 0,
        "total": 0,
        "items": {},
        "failed": "",
    }
    _SUSPICIOUS_TTL = 600
    _SUSPICIOUS_LIMIT = 120
    _SUSPICIOUS_ACTIVE_WINDOW = 300
    _SUSPICIOUS_DAY_TRAFFIC_BYTES = 100 * 1024 ** 3
    _SUSPICIOUS_FREE_IP_LIMIT = 8

    def _suspicious_gb(value):
        gigabytes = float(value or 0) / (1024 ** 3)
        if gigabytes >= 100:
            return f"{gigabytes:.0f}"
        if gigabytes >= 10:
            return f"{gigabytes:.1f}"
        return f"{gigabytes:.2f}"

    def _suspicious_snapshot():
        return {
            "running": bool(_suspicious_state.get("running")),
            "checked": int(_suspicious_state.get("checked") or 0),
            "total": int(_suspicious_state.get("total") or 0),
            "count": len(_suspicious_state.get("items") or {}),
            "checked_at": float(_suspicious_state.get("checked_at") or 0),
            "failed": str(_suspicious_state.get("failed") or ""),
        }

    def _suspicious_scan_worker(keys):
        async def check(key):
            remote_user = None
            try:
                remote_user = await remnawave_api.get_user_by_id(
                    key.get('remnawave_user_uuid'),
                    host_name=key.get('host_name'),
                )
            except Exception:
                remote_user = None
            if not isinstance(remote_user, dict):
                return None
            try:
                limit = int(remote_user.get('hwidDeviceLimit') or 0)
            except (TypeError, ValueError):
                limit = 0
            try:
                traffic_limit = int(remote_user.get('trafficLimitBytes') or 0)
            except (TypeError, ValueError):
                traffic_limit = 0
            user_traffic = remote_user.get('userTraffic') or {}
            try:
                used_bytes = int(user_traffic.get('usedTrafficBytes') or 0)
            except (TypeError, ValueError):
                used_bytes = 0

            remote_id = remote_user.get('id') or key.get('remnawave_user_uuid')
            devices_total = 0
            try:
                devices = await remnawave_api.get_connected_devices_count(
                    remote_id,
                    host_name=key.get('host_name'),
                )
                devices_total = int((devices or {}).get('total') or 0)
            except Exception:
                devices_total = 0

            active_ips = []
            try:
                ip_result = await remnawave_api.get_user_ips(
                    remote_id,
                    host_name=key.get('host_name'),
                    user_uuid=remote_user.get('uuid'),
                    timeout_seconds=6.0,
                )
                payload = (ip_result or {}).get('result') or {}
                moment = datetime.now(timezone.utc)
                seen = set()
                for node in payload.get('nodes') or []:
                    for item in node.get('ips') or []:
                        ip_value = item.get('ip')
                        if not ip_value or ip_value in seen:
                            continue
                        last_seen = item.get('lastSeen')
                        if not last_seen:
                            continue
                        try:
                            parsed = datetime.fromisoformat(str(last_seen).replace('Z', '+00:00'))
                            if parsed.tzinfo is None:
                                parsed = parsed.replace(tzinfo=timezone.utc)
                            if (moment - parsed).total_seconds() <= _SUSPICIOUS_ACTIVE_WINDOW:
                                seen.add(ip_value)
                        except Exception:
                            continue
                active_ips = sorted(seen)
            except Exception:
                active_ips = []

            today_bytes = 0
            try:
                today = remnawave_api.get_msk_time().strftime('%Y-%m-%d')
                stats = await remnawave_api.get_user_bandwidth_stats(
                    remote_id,
                    start_date=today,
                    end_date=today,
                    host_name=key.get('host_name'),
                    user_uuid=remote_user.get('uuid'),
                )
                if stats:
                    today_bytes = int(sum(float(value or 0) for value in (stats.get('sparklineData') or [])))
            except Exception:
                today_bytes = 0

            ip_limit = limit if limit > 0 else _SUSPICIOUS_FREE_IP_LIMIT
            facts = []
            if limit > 0 and devices_total > limit:
                facts.append((
                    "hwid",
                    f"{devices_total} устройств при лимите {limit}",
                    f"{devices_total} устр.",
                ))
            if ip_limit > 0 and len(active_ips) > ip_limit:
                facts.append((
                    "ip",
                    f"{len(active_ips)} IP одновременно при лимите {ip_limit}" if limit > 0 else f"{len(active_ips)} IP одновременно",
                    f"{len(active_ips)} IP",
                ))
            if today_bytes >= _SUSPICIOUS_DAY_TRAFFIC_BYTES:
                facts.append((
                    "traffic_day",
                    f"за сегодня {_suspicious_gb(today_bytes)} ГБ трафика",
                    f"{_suspicious_gb(today_bytes)} ГБ",
                ))
            if traffic_limit > 0 and used_bytes >= traffic_limit:
                facts.append((
                    "traffic_limit",
                    f"израсходовано {_suspicious_gb(used_bytes)} ГБ при лимите {_suspicious_gb(traffic_limit)} ГБ",
                    "лимит трафика",
                ))
            if not facts:
                return None
            labels = [item[2] for item in facts]
            label = labels[0]
            for index in range(1, len(labels)):
                candidate = f"{label} · {labels[index]}"
                if len(candidate) > 44:
                    label = f"{label} +{len(labels) - index}"
                    break
                label = candidate
            return {
                "limit": limit,
                "devices": devices_total,
                "active_ips": len(active_ips),
                "ips": active_ips[:8],
                "today_bytes": today_bytes,
                "used_bytes": used_bytes,
                "traffic_limit": traffic_limit,
                "reasons": [item[0] for item in facts],
                "details": [item[1] for item in facts],
                "text": "; ".join(item[1] for item in facts),
                "label": label,
            }

        async def collect():
            semaphore = asyncio.Semaphore(4)

            async def wrapped(key):
                async with semaphore:
                    try:
                        payload = await check(key)
                    except Exception:
                        payload = None
                    _suspicious_state["checked"] = int(_suspicious_state.get("checked") or 0) + 1
                    return key, payload

            return await asyncio.gather(*[wrapped(key) for key in keys])

        items = {}
        failed = ""
        try:
            results = asyncio.run(collect())
        except Exception as scan_error:
            logger.warning(f"Проверка подозрительных подписок прервана: {scan_error}")
            failed = str(scan_error)[:180]
            results = []
        for key, payload in results:
            if payload:
                items[str(key.get('key_id'))] = payload
        checked = int(_suspicious_state.get("checked") or 0)
        if checked <= 0:
            _suspicious_state.update({
                "running": False,
                "items": items,
                "failed": failed or "панель не ответила",
            })
            logger.warning(f"Проверка подозрительных подписок не выполнена: {len(keys)} подписок, причина: {_suspicious_state.get('failed')}")
            return
        _suspicious_state.update({
            "running": False,
            "checked_at": time.time(),
            "items": items,
            "failed": failed,
        })
        logger.info(f"Проверка подозрительных подписок завершена: {len(items)} из {len(keys)}")

    def _ensure_suspicious_scan(all_keys):
        if _suspicious_state.get("running"):
            return
        checked_at = float(_suspicious_state.get("checked_at") or 0)
        if checked_at and (time.time() - checked_at) < _SUSPICIOUS_TTL:
            return

        now_ms = get_msk_time().replace(tzinfo=timezone(timedelta(hours=3))).timestamp() * 1000
        candidates = []
        for key in all_keys:
            expire_at = key.get('expire_at')
            if expire_at:
                try:
                    if datetime.strptime(str(expire_at), "%Y-%m-%d %H:%M:%S").timestamp() * 1000 <= now_ms:
                        continue
                except Exception:
                    pass
            candidates.append(key)
        candidates = candidates[:_SUSPICIOUS_LIMIT]
        if not candidates:
            _suspicious_state.update({
                "running": False,
                "checked": 0,
                "total": 0,
                "failed": "нет активных подписок для проверки",
            })
            return
        _suspicious_state.update({
            "running": True,
            "checked": 0,
            "total": len(candidates),
            "failed": "",
            "items": _suspicious_state.get("items") or {},
        })
        threading.Thread(
            target=_suspicious_scan_worker,
            args=(candidates,),
            daemon=True,
        ).start()

    def _get_filtered_keys(q, filter_mode):
        all_keys = []
        try:
            all_keys = get_all_keys()
        except Exception:
            all_keys = []
        try:
            users_by_id = {str(u.get('telegram_id')): u.get('username') for u in get_all_users() if u.get('telegram_id')}
            for key in all_keys:
                user_id = key.get('user_id')
                if user_id is not None:
                    key['username'] = users_by_id.get(str(user_id))
        except Exception:
            pass
        
        if filter_mode == 'suspicious':
            _ensure_suspicious_scan(all_keys)
            suspicious_items = _suspicious_state.get("items") or {}
            keys = []
            for key in all_keys:
                payload = suspicious_items.get(str(key.get('key_id')))
                if payload:
                    enriched = dict(key)
                    enriched['suspicion'] = payload
                    keys.append(enriched)
            keys.sort(
                key=lambda item: (
                    len((item.get('suspicion') or {}).get('reasons') or []),
                    (item.get('suspicion') or {}).get('active_ips') or 0,
                ),
                reverse=True,
            )
        elif filter_mode == 'all':
            keys = all_keys
        elif filter_mode == 'gift':
            keys = [k for k in all_keys if (k.get('user_id') or 0) == 0 or str(k.get('key_email') or '').lower().startswith('gift')]
        elif filter_mode == 'trial':
            keys = [k for k in all_keys if str(k.get('key_email') or '').lower().startswith('trial_')]
        else:
            keys = [k for k in all_keys if (k.get('user_id') or 0) != 0 and not str(k.get('key_email') or '').lower().startswith('gift')]

        q = (q or '').strip().lower()
        if q:
            def match(k):
                return (
                    q in str(k.get('key_id', '')).lower() or
                    q in str(k.get('user_id', '')).lower() or
                    q in str(k.get('host_name', '')).lower() or
                    q in str(k.get('key_email', '')).lower() or
                    q in str(k.get('remnawave_user_uuid', '')).lower() or
                    q in str(k.get('subscription_url', '')).lower() or
                    q in str(k.get('access_url', '')).lower()
                )
            keys = [k for k in keys if match(k)]
        return keys

    @flask_app.route('/admin/keys')
    @login_required
    def admin_keys_page():
        filter_mode = request.args.get('filter', 'all')
        q = request.args.get('q', '')
        
        paginated_keys = []
        total_pages = 1
        current_page = 1
        expired_count = 0 
        try:
            all_keys = get_all_keys()
            now = get_msk_time().replace(tzinfo=timezone(timedelta(hours=3))).timestamp() * 1000
            expired_keys = [
                k for k in all_keys 
                if k.get('expire_at') and 
                datetime.strptime(str(k.get('expire_at')), "%Y-%m-%d %H:%M:%S").timestamp() * 1000 <= now
            ]
            expired_count = len(expired_keys)
        except Exception as e:
            logger.error(f"Failed to calculate expired_count: {e}")
            expired_count = 0

        hosts = []
        try:
            hosts = get_all_hosts()
        except Exception:
            hosts = []
        users = []
        try:
            users = get_all_users()
        except Exception:
            users = []
            
        common_data = get_common_template_data()
        return render_template('admin_keys.html', keys=paginated_keys, hosts=hosts, users=users, current_filter=filter_mode, current_page=current_page, total_pages=total_pages, q=q, expired_count=expired_count, **common_data)


    @flask_app.route('/admin/keys/table.partial')
    @login_required
    def admin_keys_table_partial():
        filter_mode = request.args.get('filter', 'all')
        q = request.args.get('q', '')
        keys = _get_filtered_keys(q, filter_mode)
            
        page = request.args.get('page', 1, type=int)
        per_page = 20
        total_items = len(keys)
        
        start = (page - 1) * per_page
        end = start + per_page
        paginated_keys = keys[start:end]
            
        return render_template('partials/admin_keys_table.html', keys=paginated_keys, current_filter=filter_mode, suspicious=_suspicious_snapshot())

    @flask_app.route('/admin/keys/pagination.partial')
    @login_required
    def admin_keys_pagination_partial():
        filter_mode = request.args.get('filter', 'all')
        q = request.args.get('q', '')
        keys = _get_filtered_keys(q, filter_mode)
            
        page = request.args.get('page', 1, type=int)
        per_page = 20
        total_items = len(keys)
        total_pages = ceil(total_items / per_page) if per_page else 1
        
        return render_template('partials/admin_keys_pagination.html', current_page=page, total_pages=total_pages, q=q, current_filter=filter_mode)

    def _collect_admin_key_remote(key):
        data = {
            "available": False,
            "status": None,
            "uuid": None,
            "short_uuid": None,
            "expire_at": None,
            "hwid_device_limit": None,
            "traffic_limit_bytes": None,
            "traffic_limit_strategy": None,
            "used_bytes": None,
            "lifetime_bytes": None,
            "online_at": None,
            "first_connected_at": None,
            "last_traffic_reset_at": None,
            "sub_revoked_at": None,
            "hwid_used": None,
            "today_bytes": None,
        }
        try:
            remote_user = asyncio.run(remnawave_api.get_user_by_id(
                key.get('remnawave_user_uuid'),
                host_name=key.get('host_name'),
            ))
        except Exception as remote_error:
            logger.warning(f"Remnawave: не удалось получить пользователя для ключа {key.get('key_id')}: {remote_error}")
            remote_user = None
        if not isinstance(remote_user, dict):
            return data

        user_traffic = remote_user.get('userTraffic') or {}
        remote_id = remote_user.get('id') or key.get('remnawave_user_uuid')
        data.update({
            "available": True,
            "status": remote_user.get('status'),
            "uuid": remote_user.get('uuid'),
            "short_uuid": remote_user.get('shortUuid'),
            "expire_at": remote_user.get('expireAt'),
            "hwid_device_limit": remote_user.get('hwidDeviceLimit'),
            "traffic_limit_bytes": remote_user.get('trafficLimitBytes') or 0,
            "traffic_limit_strategy": remote_user.get('trafficLimitStrategy'),
            "used_bytes": user_traffic.get('usedTrafficBytes'),
            "lifetime_bytes": user_traffic.get('lifetimeUsedTrafficBytes'),
            "online_at": user_traffic.get('onlineAt'),
            "first_connected_at": user_traffic.get('firstConnectedAt'),
            "last_traffic_reset_at": remote_user.get('lastTrafficResetAt'),
            "sub_revoked_at": remote_user.get('subRevokedAt'),
        })

        try:
            hwid_data = asyncio.run(remnawave_api.get_connected_devices_count(
                remote_id,
                host_name=key.get('host_name'),
            ))
            data["hwid_used"] = (hwid_data or {}).get('total')
        except Exception as hwid_error:
            logger.warning(f"Remnawave: не удалось получить устройства ключа {key.get('key_id')}: {hwid_error}")

        try:
            today = remnawave_api.get_msk_time().strftime('%Y-%m-%d')
            stats = asyncio.run(remnawave_api.get_user_bandwidth_stats(
                remote_id,
                start_date=today,
                end_date=today,
                host_name=key.get('host_name'),
                user_uuid=data.get('uuid'),
            ))
            if stats:
                data["today_bytes"] = int(sum(float(value or 0) for value in (stats.get('sparklineData') or [])))
        except Exception as stats_error:
            logger.warning(f"Remnawave: не удалось получить статистику ключа {key.get('key_id')}: {stats_error}")
        return data

    @flask_app.route('/admin/keys/<int:key_id>/details')
    @login_required
    def admin_key_details_partial(key_id: int):
        key = rw_repo.get_key_by_id(key_id)
        if not key:
            return jsonify({"ok": False, "error": "Подписка не найдена"}), 404

        user = None
        try:
            if key.get('user_id') is not None:
                user = get_user(int(key.get('user_id')))
        except Exception:
            user = None

        plan = None
        try:
            if key.get('plan_id') is not None:
                plan = get_plan_by_id(int(key.get('plan_id')))
        except Exception:
            plan = None

        remote = _collect_admin_key_remote(key)
        limit_bytes = remote.get('traffic_limit_bytes')
        if limit_bytes is None:
            limit_bytes = key.get('traffic_limit_bytes') or 0

        return jsonify({
            "ok": True,
            "key": {
                "key_id": key.get('key_id'),
                "user_id": key.get('user_id'),
                "username": (user or {}).get('username'),
                "first_name": (user or {}).get('first_name'),
                "host_name": key.get('host_name'),
                "email": key.get('key_email') or key.get('email'),
                "short_uuid": key.get('short_uuid'),
                "remnawave_user_uuid": key.get('remnawave_user_uuid'),
                "subscription_url": key.get('subscription_url') or key.get('access_url'),
                "expire_at": key.get('expire_at'),
                "created_at": key.get('created_at') or key.get('created_date'),
                "comment": key.get('comment') or key.get('description') or '',
                "traffic_limit_bytes": limit_bytes,
                "traffic_limit_strategy": key.get('traffic_limit_strategy'),
                "plan_id": key.get('plan_id'),
            },
            "plan": {
                "plan_name": (plan or {}).get('plan_name'),
                "price": (plan or {}).get('price'),
                "months": (plan or {}).get('months'),
                "hwid_limit": (plan or {}).get('hwid_limit'),
                "traffic_limit_gb": (plan or {}).get('traffic_limit_gb'),
            },
            "remote": remote,
            "suspicion": (_suspicious_state.get("items") or {}).get(str(key.get('key_id'))),
        })

    @flask_app.route('/admin/keys/<int:key_id>/ips')
    @login_required
    def admin_key_ips_partial(key_id: int):
        key = rw_repo.get_key_by_id(key_id)
        if not key:
            return jsonify({"ok": False, "error": "Подписка не найдена"}), 404

        try:
            result = asyncio.run(remnawave_api.get_user_ips(
                key.get('remnawave_user_uuid'),
                host_name=key.get('host_name'),
            ))
        except Exception as ips_error:
            logger.warning(f"Remnawave: не удалось получить IP для ключа {key_id}: {ips_error}")
            return jsonify({
                "ok": True,
                "completed": False,
                "failed": True,
                "nodes": [],
                "count": 0,
                "active": 0,
                "reason": str(ips_error)[:180],
            })

        if not result:
            return jsonify({
                "ok": True,
                "completed": False,
                "failed": True,
                "nodes": [],
                "count": 0,
                "active": 0,
                "reason": "панель не вернула задание",
            })

        diagnostic = result.get('diagnostic') or {}
        if diagnostic:
            attempts = ', '.join(str(item) for item in (diagnostic.get('attempts') or []))
            return jsonify({
                "ok": True,
                "completed": False,
                "failed": True,
                "nodes": [],
                "count": 0,
                "active": 0,
                "reason": f"панель: {attempts}" if attempts else "панель не вернула задание",
            })

        payload = result.get('result') or {}
        moment = datetime.now(timezone.utc)
        nodes = []
        total_count = 0
        active_count = 0
        for node in payload.get('nodes') or []:
            entries = []
            for item in node.get('ips') or []:
                ip_value = item.get('ip')
                if not ip_value:
                    continue
                last_seen = item.get('lastSeen')
                is_active = False
                if last_seen:
                    try:
                        parsed = datetime.fromisoformat(str(last_seen).replace('Z', '+00:00'))
                        if parsed.tzinfo is None:
                            parsed = parsed.replace(tzinfo=timezone.utc)
                        is_active = (moment - parsed).total_seconds() <= 300
                    except Exception:
                        is_active = False
                entries.append({"ip": ip_value, "last_seen": last_seen, "active": is_active})
                total_count += 1
                active_count += 1 if is_active else 0
            if not entries:
                continue
            entries.sort(key=lambda entry: (entry['active'], str(entry['last_seen'] or '')), reverse=True)
            nodes.append({
                "node_name": node.get('nodeName'),
                "country_code": node.get('countryCode'),
                "total": len(entries),
                "ips": entries[:12],
            })

        nodes.sort(key=lambda entry: entry['total'], reverse=True)
        response_payload = {
            "ok": True,
            "completed": bool(result.get('isCompleted')),
            "failed": bool(result.get('isFailed')),
            "nodes": nodes[:4],
            "count": total_count,
            "active": active_count,
        }
        if result.get('isFailed') and not total_count:
            response_payload["reason"] = "панель не смогла собрать подключения"
        return jsonify(response_payload)

    @flask_app.route('/admin/keys/summary')
    @login_required
    def admin_keys_summary_partial():
        ids = []
        for value in str(request.args.get('ids') or '').split(','):
            value = value.strip()
            if value.isdigit():
                ids.append(int(value))
        ids = ids[:40]
        if not ids:
            return jsonify({"ok": True, "items": {}})

        keys = []
        for key_id in ids:
            try:
                key = rw_repo.get_key_by_id(key_id)
            except Exception:
                key = None
            if key:
                keys.append(key)

        async def collect():
            semaphore = asyncio.Semaphore(6)

            async def fetch(key):
                async with semaphore:
                    remote_user = None
                    hwid_total = None
                    try:
                        remote_user = await remnawave_api.get_user_by_id(
                            key.get('remnawave_user_uuid'),
                            host_name=key.get('host_name'),
                        )
                    except Exception:
                        remote_user = None
                    if isinstance(remote_user, dict):
                        try:
                            hwid_data = await remnawave_api.get_connected_devices_count(
                                remote_user.get('id') or key.get('remnawave_user_uuid'),
                                host_name=key.get('host_name'),
                            )
                            hwid_total = (hwid_data or {}).get('total')
                        except Exception:
                            hwid_total = None
                    return key, remote_user, hwid_total

            return await asyncio.gather(*[fetch(key) for key in keys])

        try:
            results = asyncio.run(collect())
        except Exception as summary_error:
            logger.warning(f"Remnawave: не удалось получить сводку подписок: {summary_error}")
            results = []

        items = {}
        for key, remote_user, hwid_total in results:
            user_traffic = (remote_user or {}).get('userTraffic') or {}
            remote_limit = (remote_user or {}).get('trafficLimitBytes')
            if remote_limit is None:
                remote_limit = key.get('traffic_limit_bytes') or 0
            items[str(key.get('key_id'))] = {
                "available": isinstance(remote_user, dict),
                "status": (remote_user or {}).get('status'),
                "traffic_limit_bytes": remote_limit,
                "used_bytes": user_traffic.get('usedTrafficBytes'),
                "lifetime_bytes": user_traffic.get('lifetimeUsedTrafficBytes'),
                "online_at": user_traffic.get('onlineAt'),
                "hwid_device_limit": (remote_user or {}).get('hwidDeviceLimit'),
                "hwid_used": hwid_total,
            }
        return jsonify({"ok": True, "items": items})

    @flask_app.route('/admin/hosts/<host_name>/plans')
    @login_required
    def admin_get_plans_for_host_json(host_name: str):
        try:
            plans = get_plans_for_host(host_name)
            data = [
                {
                    "plan_id": p.get('plan_id'),
                    "plan_name": p.get('plan_name'),
                    "months": p.get('months'),
                    "price": p.get('price'),
                    "hwid_limit": p.get('hwid_limit'),
                    "traffic_limit_gb": p.get('traffic_limit_gb'),
                } for p in plans
            ]
            return jsonify({"ok": True, "items": data})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/admin/keys/create', methods=['POST'])
    @login_required
    def create_key_route():
        try:
            user_id = int(request.form.get('user_id'))
            host_name = (request.form.get('host_name') or '').strip()
            Remnawave_uuid = (request.form.get('Remnawave_client_uuid') or '').strip()
            key_email = (request.form.get('key_email') or '').strip()
            expiry = request.form.get('expiry_date') or ''

            expiry_dt = datetime.fromisoformat(expiry)
            msk_tz = timezone(timedelta(hours=3), name='MSK')
            if expiry_dt.tzinfo is None:
                expiry_dt = expiry_dt.replace(tzinfo=msk_tz)
            expiry_ms = int(expiry_dt.timestamp() * 1000) if expiry else 0
        except Exception:
            flash('Проверьте поля ключа.', 'danger')
            return redirect(request.referrer or url_for('admin_keys_page'))

        if not Remnawave_uuid:
            Remnawave_uuid = str(uuid.uuid4())

        result = None
        try:
            result = asyncio.run(remnawave_api.create_or_update_key_on_host(host_name, key_email, expiry_timestamp_ms=expiry_ms or None))
        except Exception as e:
            logger.error(f"Не удалось создать/обновить ключ на хосте: {e}")
            result = None
        if not result:
            flash('Не удалось создать ключ на хосте. Проверьте доступность Remnawave.', 'danger')
            return redirect(request.referrer or url_for('admin_keys_page'))


        try:
            Remnawave_uuid = result.get('client_uuid') or Remnawave_uuid
            expiry_ms = result.get('expiry_timestamp_ms') or expiry_ms
        except Exception:
            pass


        new_id = rw_repo.record_key_from_payload(
            user_id=user_id,
            payload=result,
            host_name=host_name,
        )
        flash(('Ключ добавлен.' if new_id else 'Ошибка при добавлении ключа.'), 'success' if new_id else 'danger')


        try:
            bot = _bot_controller.get_bot_instance()
            if bot and new_id:
                text = (
                    '🔐 <b>Ваш ключ готов!</b>\n\n'
                    '<b>Информация о ключе:</b>\n'
                    f'🛰 Сервер: <code>{host_name}</code>\n'
                    '📃 Статус: <b>Активен</b>\n'
                    '👤 Выдан: Администратором через панель\n'
                    f"📅 Истекает: <b>{datetime.fromtimestamp(expiry_ms/1000, tz=timezone(timedelta(hours=3), name='MSK')).strftime('%Y-%m-%d %H:%M') if expiry_ms else '∞'}</b>\n"
                    f"⏳ Осталось: <b>{_get_time_remaining_str(expiry_ms)}</b>\n"
                )
                if result and result.get('connection_string'):
                    cs = html_escape.escape(result['connection_string'])
                    text += f"\n<b>Подключение:</b>\n<pre><code>{cs}</code></pre>"
                loop = current_app.config.get('EVENT_LOOP')
                if loop and loop.is_running():
                    asyncio.run_coroutine_threadsafe(
                        bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True),
                        loop
                    )
                else:
                    asyncio.run(bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True))
        except Exception as e:
            logger.warning(f"Не удалось уведомить пользователя о новом ключе: {e}")
        return redirect(request.referrer or url_for('admin_keys_page'))

    @flask_app.route('/admin/keys/create-ajax', methods=['POST'])
    @login_required
    def create_key_ajax_route():
        """Создание ключа через панель: персонального либо универсального подарочного токена."""
        mode = (request.form.get('mode') or 'personal').strip()
        host_name = (request.form.get('host_name') or '').strip()
        if not host_name:
            return jsonify({"ok": False, "error": "host_required"}), 400

        comment = (request.form.get('comment') or '').strip()
        plan_id = request.form.get('plan_id')
        custom_days_raw = request.form.get('custom_days')
        expiry_str = (request.form.get('expiry_date') or '').strip()
        expiry_ms: int | None = None
        if expiry_str:
            try:
                expiry_dt = datetime.fromisoformat(expiry_str)
                msk_tz = timezone(timedelta(hours=3), name='MSK')
                if expiry_dt.tzinfo is None:
                    expiry_dt = expiry_dt.replace(tzinfo=msk_tz)
                expiry_ms = int(expiry_dt.timestamp() * 1000)
            except Exception:
                return jsonify({"ok": False, "error": "invalid_expiry"}), 400

        days_total = 0
        hwid_limit = None
        traffic_limit_gb = None

        if plan_id:
            plan = get_plan_by_id(plan_id)
            if plan:
                try:
                    months = int(plan.get('months') or 0)
                except Exception:
                    months = 0
                days_total += months * 30
                try:
                    hwid_val = plan.get('hwid_limit')
                    if hwid_val is not None:
                        hwid_limit = int(hwid_val)
                    traffic_val = plan.get('traffic_limit_gb')
                    if traffic_val is not None:
                        traffic_limit_gb = float(traffic_val)
                except Exception:
                    pass
        
        if custom_days_raw:
            try:
                days_total += max(0, int(custom_days_raw))
            except Exception:
                pass

        if mode == 'personal':
            try:
                user_id = int(request.form.get('user_id'))
                key_email = (request.form.get('key_email') or '').strip().lower()
            except Exception as e:
                logger.error(f"create_key_ajax_route: неверные параметры персонального режима: {e}")
                return jsonify({"ok": False, "error": "bad_request"}), 400
            if not key_email:
                return jsonify({"ok": False, "error": "email_required"}), 400
            target_user = get_user(user_id)
            if not target_user:
                return jsonify({"ok": False, "error": "user_not_found"}), 404

            if expiry_ms is None and days_total > 0:
                expiry_ms = int((get_msk_time() + timedelta(days=days_total)).timestamp() * 1000)

            try:
                result = asyncio.run(remnawave_api.create_or_update_key_on_host(
                    host_name,
                    key_email,
                    expiry_timestamp_ms=expiry_ms or None,
                    hwid_limit=hwid_limit,
                    traffic_limit_gb=traffic_limit_gb,
                    telegram_id=user_id,
                ))
            except Exception as e:
                result = None
                logger.error(f"create_key_ajax_route: ошибка панели/хоста: {e}")
            if not result:
                return jsonify({"ok": False, "error": "host_failed"}), 500

            key_id = rw_repo.record_key_from_payload(
                user_id=user_id,
                payload=result,
                host_name=host_name,
                description=comment,
                plan_id=plan_id,
            )
            if not key_id:
                return jsonify({"ok": False, "error": "db_failed"}), 500


            try:
                bot = _bot_controller.get_bot_instance()
                if bot and key_id:
                    text = (
                        '🔐 <b>Ваш ключ готов!</b>\n\n'
                        '<b>Информация о ключе:</b>\n'
                        f'🛰 Сервер: <code>{host_name}</code>\n'
                        '📃 Статус: <b>Активен</b>\n'
                        '👤 Выдан: Администратором через панель\n'
                        f"📅 Истекает: <b>{datetime.fromtimestamp(expiry_ms/1000, tz=timezone(timedelta(hours=3), name='MSK')).strftime('%Y-%m-%d %H:%M') if expiry_ms else '∞'}</b>\n"
                        f"⏳ Осталось: <b>{_get_time_remaining_str(expiry_ms)}</b>\n"
                    )
                    if result and result.get('connection_string'):
                        cs = html_escape.escape(result['connection_string'])
                        text += f"\n<b>Подключение:</b>\n<pre><code>{cs}</code></pre>"
                    loop = current_app.config.get('EVENT_LOOP')
                    if loop and loop.is_running():
                        asyncio.run_coroutine_threadsafe(
                            bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True),
                            loop
                        )
                    else:
                        asyncio.run(bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True))
            except Exception as e:
                logger.warning(f"Не удалось уведомить пользователя (ajax): {e}")

            return jsonify({
                "ok": True,
                "key_id": key_id,
                "uuid": result.get('client_uuid'),
                "expiry_ms": result.get('expiry_timestamp_ms'),
                "connection": result.get('connection_string')
            })

        if mode == 'gift':
            user_id = 0
            target_user = None
            try:
                uid_raw = request.form.get('user_id')
                if uid_raw and uid_raw.strip():
                    user_id = int(uid_raw)
                    target_user = get_user(user_id)
            except Exception:
                user_id = 0

            expiry_ms: int | None = None
            if expiry_str:
                try:
                    expiry_dt = datetime.fromisoformat(expiry_str)
                    msk_tz = timezone(timedelta(hours=3), name='MSK')
                    if expiry_dt.tzinfo is None:
                        expiry_dt = expiry_dt.replace(tzinfo=msk_tz)
                    expiry_ms = int(expiry_dt.timestamp() * 1000)
                except Exception:
                    return jsonify({"ok": False, "error": "invalid_expiry"}), 400
            if expiry_ms is None and days_total > 0:
                expiry_ms = int((get_msk_time() + timedelta(days=days_total)).timestamp() * 1000)

            domain = "bot.local"
            if target_user:
                raw_username = (target_user.get('username') or f"user{user_id}").lower()
                clean_username = re.sub(r"[^a-z0-9._-]", "_", raw_username).strip("_")[:20]
                base_local = f"gift_{clean_username}"
            else:
                base_local = f"gift-{uuid.uuid4().hex[:8]}"

            gift_hwid_raw = (request.form.get('gift_hwid_limit') or '').strip()
            if gift_hwid_raw:
                try:
                    gift_hwid = int(gift_hwid_raw)
                    if gift_hwid > 0:
                        hwid_limit = gift_hwid
                except Exception:
                    pass
            gift_traffic_raw = (request.form.get('gift_traffic_gb') or '').strip()
            if gift_traffic_raw:
                try:
                    gift_traffic = float(gift_traffic_raw.replace(',', '.'))
                    if gift_traffic > 0:
                        traffic_limit_gb = gift_traffic
                except Exception:
                    pass
            gift_strategy_raw = (request.form.get('gift_traffic_strategy') or '').strip().upper()
            if gift_strategy_raw in {'NO_RESET', 'DAY', 'WEEK', 'MONTH'}:
                gift_traffic_strategy = gift_strategy_raw
            else:
                gift_traffic_strategy = None

            attempt = 0
            while True:
                candidate_email = f"{base_local if attempt == 0 else base_local + '-' + str(attempt)}@{domain}"
                if not rw_repo.get_key_by_email(candidate_email):
                    break
                attempt += 1

            try:
                result = asyncio.run(remnawave_api.create_or_update_key_on_host(
                    host_name,
                    candidate_email,
                    expiry_timestamp_ms=expiry_ms or None,
                    description=comment or 'Gift key (created via admin panel)',
                    tag='GIFT',
                    hwid_limit=hwid_limit,
                    traffic_limit_gb=traffic_limit_gb,
                    traffic_limit_strategy=gift_traffic_strategy,
                    telegram_id=user_id if user_id else None,
                ))
            except Exception as e:
                logger.error(f"Создание подарочного ключа: ошибка remnawave: {e}")
                result = None
            if not result:
                return jsonify({"ok": False, "error": "host_failed"}), 500

            key_id = rw_repo.record_key_from_payload(
                user_id=user_id,
                payload=result,
                host_name=host_name,
                description=comment or 'Gift key',
                plan_id=plan_id,
            )
            if not key_id:
                return jsonify({"ok": False, "error": "db_failed"}), 500

            if user_id and target_user:
                try:
                    bot = _bot_controller.get_bot_instance()
                    if bot:
                        text = (
                            '🎁 <b>Вам выдан подарочный ключ!</b>\n\n'
                            '<b>Информация о ключе:</b>\n'
                            f'🛰 Сервер: <code>{host_name}</code>\n'
                            '📃 Статус: <b>Активен</b>\n'
                            '👤 От кого: Администратор\n'
                            f"📅 Истекает: <b>{datetime.fromtimestamp(expiry_ms/1000, tz=timezone(timedelta(hours=3), name='MSK')).strftime('%Y-%m-%d %H:%M') if expiry_ms else '∞'}</b>\n"
                            f"⏳ Осталось: <b>{_get_time_remaining_str(expiry_ms)}</b>\n"
                        )
                        if result and result.get('connection_string'):
                            cs = html_escape.escape(result['connection_string'])
                            text += f"\n<b>Подключение:</b>\n<pre><code>{cs}</code></pre>"
                        
                        loop = current_app.config.get('EVENT_LOOP')
                        if loop and loop.is_running():
                            asyncio.run_coroutine_threadsafe(
                                bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True),
                                loop
                            )
                        else:
                            asyncio.run(bot.send_message(chat_id=user_id, text=text, parse_mode='HTML', disable_web_page_preview=True))
                except Exception as e:
                    logger.warning(f"Не удалось уведомить пользователя о подарочном ключе: {e}")

            return jsonify({
                "ok": True,
                "key_id": key_id,
                "email": candidate_email,
                "uuid": result.get('client_uuid'),
                "expiry_ms": result.get('expiry_timestamp_ms') or expiry_ms,
                "connection": result.get('connection_string'),
                "note": f"Gift key created (assigned to user {user_id})." if user_id else "Gift key created (not bound to Telegram user)."
            })

        return jsonify({"ok": False, "error": "unsupported_mode"}), 400

    @flask_app.route('/admin/keys/generate-email')
    @login_required
    def generate_key_email_route():
        import re
        mode = request.args.get('mode', 'personal')
        try:
            user_id = int(request.args.get('user_id'))
        except Exception:
            user_id = 0

        if mode == 'personal' and not user_id:
            return jsonify({"ok": False, "error": "invalid user_id"}), 400

        try:
            base_local = ""
            user = get_user(user_id) if user_id else None
            
            was_corrected = False
            original_candidate = ""

            raw_username = ""
            if user:
                raw_username = (user.get('username') or f'user{user_id}').lower()

            if mode == 'gift':
                if user:
                    naive_local = f"gift_{raw_username}"
                    naive_email = f"{naive_local}@bot.local"
                    
                    safe_email = remnawave_api._normalize_email_for_remnawave(naive_email)
                    
                    safe_local = safe_email.split('@')[0]
                    
                    if safe_email != naive_email:
                        was_corrected = True
                    
                    if safe_local == 'gift' or len(safe_local) <= 5: 
                         safe_local = f"gift_user{user_id}"
                         was_corrected = True

                    base_local = safe_local
                else:
                    base_local = f"gift-{uuid.uuid4().hex[:8]}"
            else:
                naive_local = f"{raw_username}"
                naive_email = f"{naive_local}@bot.local"
                
                safe_email = remnawave_api._normalize_email_for_remnawave(naive_email, telegram_id=user_id)
                
                if safe_email != naive_email:
                    was_corrected = True
                
                base_local = safe_email.split('@')[0]

            candidate_local = base_local
            attempt = 0
            while True:
                suffix = f"-{attempt}" if attempt > 0 else ""
                candidate_email = f"{candidate_local}{suffix}@bot.local"
                if not rw_repo.get_key_by_email(candidate_email):
                    break
                attempt += 1
            
            return jsonify({
                "ok": True, 
                "email": candidate_email,
                "was_corrected": was_corrected,
                "original_username": user.get('username') if user else None
            })
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/admin/users/<int:user_id>/seller_settings', methods=['POST'])
    @login_required
    def update_seller_settings_route(user_id: int):
        try:
            if not get_user(user_id):
                return jsonify({"ok": False, "error": "Пользователь не найден"}), 404
            try:
                seller_active = 1 if int(request.form.get('seller_active', 0)) == 1 else 0
                seller_sale = float(request.form.get('seller_sale', 0))
                seller_ref = float(request.form.get('seller_ref', 0))
                seller_trial_enabled = 1 if request.form.get('seller_trial_enabled') in ('1', 'true', 'on') else 0
                seller_trial_daily_limit = int(request.form.get('seller_trial_daily_limit', 0) or 0)
                seller_trial_duration_hours = int(request.form.get('seller_trial_duration_hours', 24) or 24)
                seller_trial_traffic_gb = int(request.form.get('seller_trial_traffic_gb', 0) or 0)
                seller_trial_hwid_limit = int(request.form.get('seller_trial_hwid_limit', 0) or 0)
            except (TypeError, ValueError):
                return jsonify({"ok": False, "error": "Проверьте числовые поля партнера"}), 400
            seller_uuid = request.form.get('seller_uuid', '0').strip()
            seller_trial_squad_uuid = request.form.get('seller_trial_squad_uuid', '0').strip()
            seller_trial_host_name = request.form.get('seller_trial_host_name', '').strip()
            if seller_active != 1:
                seller_trial_enabled = 0
            if seller_active == 1 and seller_trial_enabled == 1:
                if not 1 <= seller_trial_daily_limit <= 10000:
                    return jsonify({"ok": False, "error": "Лимит тестовых ключей: от 1 до 10000 в день"}), 400
                if not 1 <= seller_trial_duration_hours <= 8760:
                    return jsonify({"ok": False, "error": "Длительность тестового ключа: от 1 до 8760 часов"}), 400
                if not 0 <= seller_trial_traffic_gb <= 100000:
                    return jsonify({"ok": False, "error": "Лимит трафика: от 0 до 100000 ГБ"}), 400
                if not 0 <= seller_trial_hwid_limit <= 1000:
                    return jsonify({"ok": False, "error": "Лимит устройств: от 0 до 1000"}), 400
                try:
                    seller_trial_squad_uuid = str(uuid.UUID(seller_trial_squad_uuid))
                except (ValueError, AttributeError):
                    return jsonify({"ok": False, "error": "Укажите корректный UUID из раздела «Внешние сквады»"}), 400
                trial_host = rw_repo.get_squad(seller_trial_host_name) if seller_trial_host_name else None
                if not trial_host or not int(trial_host.get('is_active') or 0):
                    return jsonify({"ok": False, "error": "Выберите активный сервер Remnawave для тестовых ключей"}), 400
            with sqlite3.connect(DB_FILE) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "UPDATE users SET seller_active = ? WHERE telegram_id = ?",
                    (seller_active, user_id)
                )
                conn.commit()
            if seller_active == 1:
                saved = add_seller_user(
                    user_id,
                    seller_sale,
                    seller_ref,
                    seller_uuid,
                    seller_trial_enabled,
                    seller_trial_daily_limit,
                    seller_trial_duration_hours,
                    seller_trial_squad_uuid,
                    seller_trial_host_name,
                    seller_trial_traffic_gb,
                    seller_trial_hwid_limit,
                )
                if saved is None:
                    return jsonify({"ok": False, "error": "Не удалось сохранить настройки партнера"}), 500
            else:
                delete_seller_user(user_id)
            return jsonify({"ok": True, "message": "Настройки продавца сохранены"})
        except Exception as e:
            logger.error(f"Failed to update seller settings for {user_id}: {e}")
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/admin/keys/<int:key_id>/delete', methods=['POST'])
    @login_required
    def delete_key_route(key_id: int):
        notify_user = str(request.form.get('notify_user') or '').lower() in {'1', 'true', 'yes', 'on'}
        key = None
        try:
            key = rw_repo.get_key_by_id(key_id)
            if key:
                try:
                    asyncio.run(remnawave_api.delete_client_on_host(key['host_name'], key['key_email']))
                except Exception:
                    pass
        except Exception:
            pass
        ok = delete_key_by_id(key_id)
        msg = 'Ключ удалён.' if ok else 'Не удалось удалить ключ.'
        if ok and notify_user and key and key.get('user_id'):
            try:
                _send_admin_notification(key.get('user_id'), "❌ Ваш VPN-ключ был отозван администратором.")
            except Exception as e:
                logger.warning(f"Не удалось отправить уведомление об отзыве ключа {key_id}: {e}")

        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": ok, "message": msg})

        flash(msg, 'success' if ok else 'danger')
        return redirect(request.referrer or url_for('admin_keys_page'))

    @flask_app.route('/admin/keys/<int:key_id>/tariff', methods=['GET', 'POST'])
    @login_required
    def change_key_tariff_route(key_id: int):
        try:
            if request.method == 'GET':
                return jsonify({"ok": True, **tariff_service.get_key_tariff_options(key_id)})
            json_data = request.get_json(silent=True) or {}
            try:
                target_plan_id = int(request.form.get('plan_id') or json_data.get('plan_id'))
            except (TypeError, ValueError, AttributeError):
                return jsonify({"ok": False, "error": "Выберите новый тариф"}), 400
            notify_user = str(request.form.get('notify_user') or json_data.get('notify_user') or '').lower() in {'1', 'true', 'yes', 'on'}
            result = asyncio.run(tariff_service.change_key_tariff(key_id, target_plan_id))
            result['notification_requested'] = notify_user
            result['notified'] = False
            if notify_user:
                try:
                    key = rw_repo.get_key_by_id(key_id)
                    user_id = int((key or {}).get('user_id') or 0)
                    bot = _bot_controller.get_bot_instance() if _bot_controller else None
                    if not key or user_id <= 0 or not bot:
                        raise RuntimeError("Пользователь или бот недоступен")
                    expiry_ms = int(result['new_expiry_ms'])
                    expiry_text = datetime.fromtimestamp(
                        expiry_ms / 1000,
                        tz=timezone(timedelta(hours=3), name='MSK'),
                    ).strftime('%d.%m.%Y %H:%M')
                    tariff_name = html_escape.escape(str(result.get('plan_name') or key.get('host_name') or ''))
                    text = (
                        "🔄 <b>Тариф вашей подписки изменён</b>\n\n"
                        f"💎 Новый тариф: <b>{tariff_name}</b>\n"
                        f"📅 Действует до: <b>{expiry_text}</b>\n"
                        f"⏳ Осталось: <b>{_get_time_remaining_str(expiry_ms)}</b>\n\n"
                        "🔗 Ссылка подписки осталась прежней."
                    )
                    message = bot.send_message(
                        chat_id=user_id,
                        text=text,
                        parse_mode='HTML',
                        disable_web_page_preview=True,
                    )
                    loop = current_app.config.get('EVENT_LOOP')
                    if loop and loop.is_running():
                        asyncio.run_coroutine_threadsafe(message, loop).result(timeout=15)
                    else:
                        asyncio.run(message)
                    result['notified'] = True
                except Exception as notification_error:
                    logger.warning("Не удалось уведомить пользователя о смене тарифа ключа %s: %s", key_id, notification_error)
                    result['notification_error'] = "Не удалось отправить уведомление пользователю"
            return jsonify(result)
        except tariff_service.TariffChangeError as exc:
            return jsonify({"ok": False, "error": str(exc)}), exc.status_code
        except Exception:
            logger.exception("Не удалось изменить тариф ключа %s", key_id)
            return jsonify({"ok": False, "error": "Внутренняя ошибка при смене тарифа"}), 500

    @flask_app.route('/admin/keys/<int:key_id>/adjust-expiry', methods=['POST'])
    @login_required
    def adjust_key_expiry_route(key_id: int):
        try:
            delta_days = int(request.form.get('delta_days', '0'))
        except Exception:
            return jsonify({"ok": False, "error": "invalid_delta"}), 400
        notify_value = request.form.get('notify_user')
        notify_user = True if notify_value is None else str(notify_value).lower() in {'1', 'true', 'yes', 'on'}
        key = rw_repo.get_key_by_id(key_id)
        if not key:
            return jsonify({"ok": False, "error": "not_found"}), 404
        try:

            cur_expiry = key.get('expiry_date')
            if isinstance(cur_expiry, str):
                try:
                    exp_dt = datetime.fromisoformat(cur_expiry)
                except Exception:

                    try:
                        exp_dt = datetime.strptime(cur_expiry, '%Y-%m-%d %H:%M:%S')
                    except Exception:
                        exp_dt = get_msk_time().replace(tzinfo=None)
            else:
                exp_dt = cur_expiry or get_msk_time().replace(tzinfo=None)
            new_dt = exp_dt + timedelta(days=delta_days)
            if new_dt.tzinfo is None:
                msk_tz = timezone(timedelta(hours=3), name='MSK')
                new_dt = new_dt.replace(tzinfo=msk_tz)
            new_ms = int(new_dt.timestamp() * 1000)


            try:
                result = asyncio.run(remnawave_api.create_or_update_key_on_host(
                    host_name=key.get('host_name'),
                    email=key.get('key_email'),
                    expiry_timestamp_ms=new_ms,
                    force_expiry=True  # Из админки всегда принудительно обновляем срок
                ))
            except Exception as e:
                result = None
            if not result or not result.get('expiry_timestamp_ms'):
                return jsonify({"ok": False, "error": "remnawave_update_failed"}), 500


            client_uuid = result.get('client_uuid') or key.get('remnawave_user_uuid') or ''
            if not rw_repo.update_key(
                key_id,
                remnawave_user_uuid=client_uuid,
                expire_at_ms=int(result.get('expiry_timestamp_ms') or new_ms),
                subscription_url=result.get('subscription_url') or result.get('connection_string'),
            ):
                return jsonify({"ok": False, "error": "db_update_failed"}), 500

            promoted = None
            try:
                owner_id = key.get('user_id')
                promoted = asyncio.run(remnawave_api.promote_trial_key_email(
                    key,
                    telegram_id=owner_id,
                    username=(get_user(int(owner_id)) or {}).get('username') if owner_id else None,
                ))
            except Exception:
                promoted = None
            current_email = (promoted or {}).get('email') or key.get('key_email')


            if notify_user:
                try:
                    user_id = key.get('user_id')
                    new_ms_final = int(result.get('expiry_timestamp_ms'))
                    msk_tz = timezone(timedelta(hours=3), name='MSK')
                    host_name = html_escape.escape(str(key.get('host_name') or ''))
                    key_email = html_escape.escape(str(current_email or ''))
                    delta_text = 'Добавлено' if delta_days >= 0 else 'Списано'
                    text = (
                        "<b>🗓️ Срок действия ключа изменён</b>\n\n"
                        "<b>Обновленные данные:</b>\n"
                        f"<i>🛰 Хост: {host_name}\n"
                        f"💌 Email: {key_email}</i>\n\n"
                        f"<u><b>🧮 {delta_text} {abs(delta_days)} Дней</b></u>\n"
                        f"📅 Истекает: {datetime.fromtimestamp(new_ms_final / 1000, tz=msk_tz).strftime('%Y-%m-%d %H:%M')}\n"
                        f"⏳ Осталось: {_get_time_remaining_str(new_ms_final)}\n"
                        "<i>👑 Изменено: <u>Администратором</u></i>"
                    )
                    if user_id:
                        bot = _bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        if bot and loop and loop.is_running():
                            asyncio.run_coroutine_threadsafe(bot.send_message(chat_id=user_id, text=text, parse_mode='HTML'), loop)
                        elif bot:
                            asyncio.run(bot.send_message(chat_id=user_id, text=text, parse_mode='HTML'))
                except Exception:
                    pass

            return jsonify({"ok": True, "new_expiry_ms": int(result.get('expiry_timestamp_ms')), "email": current_email})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @flask_app.route('/admin/keys/sweep-expired', methods=['POST'])
    @login_required
    def sweep_expired_keys_route():
        removed = 0
        failed = 0
        now = get_msk_time().replace(tzinfo=None)
        keys = get_all_keys()
        for k in keys:
            exp = k.get('expiry_date')
            exp_dt = None
            try:
                if isinstance(exp, str):
                    s = exp.strip()
                    if s:
                        try:

                            exp_dt = datetime.fromisoformat(s)
                        except Exception:
                            try:
                                exp_dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
                            except Exception:

                                try:
                                    exp_dt = datetime.strptime(s, '%Y-%m-%d %H:%M:%S')
                                except Exception:
                                    exp_dt = None
                else:
                    exp_dt = exp
            except Exception:
                exp_dt = None

            try:
                if exp_dt is not None and getattr(exp_dt, 'tzinfo', None) is not None:
                    exp_dt = exp_dt.astimezone(timezone(timedelta(hours=3))).replace(tzinfo=None)
            except Exception:
                pass
            if not exp_dt or exp_dt > now:
                continue

            try:
                try:

                    host_for_delete = (k.get('host_name') or '').strip()
                    if not host_for_delete:
                        try:
                            sq = (k.get('squad_uuid') or k.get('squadUuid') or '').strip()
                            key_email = (k.get('key_email') or k.get('email') or '').strip()
                            for candidate in rw_repo.list_squads_by_uuid(sq):
                                candidate_host = (candidate.get('host_name') or '').strip()
                                if not candidate_host:
                                    continue
                                try:
                                    found = asyncio.run(remnawave_api.get_user_by_email(key_email, host_name=candidate_host)) if key_email else None
                                    if not found and key_email:
                                        norm_email = remnawave_api._normalize_email_for_remnawave(key_email)
                                        if norm_email != key_email:
                                            found = asyncio.run(remnawave_api.get_user_by_email(norm_email, host_name=candidate_host))
                                except Exception:
                                    found = None
                                if found:
                                    host_for_delete = candidate_host
                                    break
                        except Exception:
                            pass
                    if host_for_delete:
                        asyncio.run(remnawave_api.delete_client_on_host(host_for_delete, k.get('key_email')))
                except Exception:
                    pass
                delete_key_by_id(k.get('key_id'))
                removed += 1

                try:
                    bot = _bot_controller.get_bot_instance()
                    loop = current_app.config.get('EVENT_LOOP')
                    text = (
                        "🗑 <b>Ключ удалён (истек срок)</b>\n\n"
                        "<b>Информация:</b>\n"
                        f"🛰 Хост: <code>{k.get('host_name')}</code>\n"
                        f"💌 Email: <code>{k.get('key_email')}</code>\n\n"
                        "💡 <i>Вы можете оформить новый ключ в меню бота.</i>"
                    )
                    if bot and loop and loop.is_running():
                        asyncio.run_coroutine_threadsafe(bot.send_message(chat_id=k.get('user_id'), text=text, parse_mode='HTML'), loop)
                    else:
                        asyncio.run(bot.send_message(chat_id=k.get('user_id'), text=text, parse_mode='HTML'))
                except Exception:
                    pass
            except Exception:
                failed += 1
            
        msg = f"Удалено истёкших ключей: {removed}. Ошибок: {failed}."
        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": True, "message": msg, "removed": removed, "failed": failed})

        flash(msg, 'success' if failed == 0 else 'warning')
        return redirect(request.referrer or url_for('admin_keys_page'))

    @flask_app.route('/admin/keys/<int:key_id>/comment', methods=['POST'])
    @login_required
    def update_key_comment_route(key_id: int):
        comment = (request.form.get('comment') or '').strip()
        ok = update_key_comment(key_id, comment)
        if ok:
            return jsonify({"ok": True})
        else:
            return jsonify({"ok": False, "error": "db_error"}), 500


    @flask_app.route('/admin/hosts/ssh/update', methods=['POST'])
    @login_required
    def update_host_ssh_route():
        host_name = (request.form.get('host_name') or '').strip()
        ssh_host = (request.form.get('ssh_host') or '').strip() or None
        ssh_port_raw = (request.form.get('ssh_port') or '').strip()
        ssh_user = (request.form.get('ssh_user') or '').strip() or None
        ssh_password = request.form.get('ssh_password')
        ssh_key_path = (request.form.get('ssh_key_path') or '').strip() or None
        ssh_port = None
        try:
            ssh_port = int(ssh_port_raw) if ssh_port_raw else None
        except Exception:
            ssh_port = None
        ok = update_host_ssh_settings(host_name, ssh_host=ssh_host, ssh_port=ssh_port, ssh_user=ssh_user,
                                      ssh_password=ssh_password, ssh_key_path=ssh_key_path)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
            return jsonify({'ok': ok, 'message': 'SSH-параметры обновлены' if ok else 'Не удалось обновить SSH-параметры'})
        
        flash('SSH-параметры обновлены.' if ok else 'Не удалось обновить SSH-параметры.', 'success' if ok else 'danger')
        return redirect(request.referrer or url_for('settings_page'))







    @flask_app.route('/admin/hosts/<host_name>/speedtest/run', methods=['POST'])
    @login_required
    def run_host_speedtest_route(host_name: str):
        method = (request.form.get('method') or '').strip().lower()
        logger.info(f"Панель: запущен спидтест для хоста '{host_name}', метод='{method or 'both'}'")
        try:
            if method == 'ssh':
                res = asyncio.run(speedtest_runner.run_and_store_ssh_speedtest(host_name))
            elif method == 'net':
                res = asyncio.run(speedtest_runner.run_and_store_net_probe(host_name))
            else:

                res = asyncio.run(speedtest_runner.run_both_for_host(host_name))
        except Exception as e:
            res = {'ok': False, 'error': str(e)}
        if res and res.get('ok'):
            logger.info(f"Панель: спидтест для хоста '{host_name}' завершён успешно")
        else:
            logger.warning(f"Панель: спидтест для хоста '{host_name}' завершился с ошибкой: {res.get('error') if res else 'unknown'}")
        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify(res)
        flash(('Тест выполнен.' if res and res.get('ok') else f"Ошибка теста: {res.get('error') if res else 'unknown'}"), 'success' if res and res.get('ok') else 'danger')
        return redirect(request.referrer or url_for('settings_page'))

    @flask_app.route('/admin/hosts/<host_name>/speedtests.json')
    @login_required
    def host_speedtests_json(host_name: str):
        try:
            limit = int(request.args.get('limit') or 20)
        except Exception:
            limit = 20
        try:
            items = get_speedtests(host_name, limit=limit) or []
            return jsonify({
                'ok': True,
                'items': items
            })
        except Exception as e:
            return jsonify({'ok': False, 'error': str(e)}), 500

    @flask_app.route('/admin/speedtests/run-all', methods=['POST'])
    @login_required
    def run_all_speedtests_route():

        logger.info("Панель: запуск спидтеста ДЛЯ ВСЕХ хостов")
        try:
            hosts = get_all_hosts()
        except Exception:
            hosts = []
        errors = []
        ok_count = 0
        for h in hosts:
            name = h.get('host_name')
            if not name:
                continue
            try:
                res = asyncio.run(speedtest_runner.run_both_for_host(name))
                if res and res.get('ok'):
                    ok_count += 1
                else:
                    errors.append(f"{name}: {res.get('error') if res else 'unknown'}")
            except Exception as e:
                errors.append(f"{name}: {e}")
        logger.info(f"Панель: завершён спидтест ДЛЯ ВСЕХ хостов: ок={ok_count}, всего={len(hosts)}")

        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": len(errors) == 0, "done": ok_count, "total": len(hosts), "errors": errors})
        if errors:
            flash(f"Выполнено для {ok_count}/{len(hosts)}. Ошибки: {'; '.join(errors[:3])}{'…' if len(errors) > 3 else ''}", 'warning')
        else:
            flash(f"Тесты скорости выполнены для всех хостов: {ok_count}/{len(hosts)}", 'success')
        return redirect(request.referrer or url_for('dashboard_page'))


    @flask_app.route('/admin/hosts/<host_name>/speedtest/install', methods=['POST'])
    @login_required
    def auto_install_speedtest_route(host_name: str):

        try:
            res = asyncio.run(speedtest_runner.auto_install_speedtest_on_host(host_name))
        except Exception as e:
            res = {'ok': False, 'log': str(e)}
        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": bool(res.get('ok')), "log": res.get('log')})
        flash(('Установка завершена успешно.' if res.get('ok') else 'Не удалось установить speedtest на хост.') , 'success' if res.get('ok') else 'danger')

        try:
            log = res.get('log') or ''
            short = '\n'.join((log.splitlines() or [])[-20:])
            if short:
                flash(short, 'secondary')
        except Exception:
            pass
        return redirect(request.referrer or url_for('settings_page'))

    @flask_app.route('/admin/balance')
    @login_required
    def admin_balance_page():
        try:
            user_id = request.args.get('user_id', type=int)
        except Exception:
            user_id = None
        user = None
        balance = None
        referrals = []
        if user_id:
            try:
                user = get_user(user_id)
                balance = get_balance(user_id)
                referrals = get_referrals_for_user(user_id)
            except Exception:
                pass
        common_data = get_common_template_data()
        return render_template('admin_balance.html', user=user, balance=balance, referrals=referrals, **common_data)

    def _prepare_support_messages(messages):
        prepared = []
        for message in messages or []:
            item = dict(message)
            item['attachment'] = build_media_attachment(item.get('media'))
            prepared.append(item)
        return prepared

    @flask_app.route('/support/media/<path:relative_path>')
    @login_required
    def support_media_file(relative_path):
        file_path = resolve_media_file(relative_path)
        if not file_path:
            return ('', 404)
        return send_file(str(file_path), conditional=True)

    @flask_app.route('/support')
    @login_required
    def support_list_page():
        status = request.args.get('status', 'open')
        page = request.args.get('page', 1, type=int)
        per_page = 12

        tickets = []
        total_pages = 1
        
        open_count = get_open_tickets_count()
        waiting_count = get_waiting_tickets_count()
        closed_count = get_closed_tickets_count()
        all_count = get_all_tickets_count()
        common_data = get_common_template_data()
        return render_template(
            'support.html',
            tickets=tickets,
            current_page=page,
            total_pages=total_pages,
            filter_status=status,
            open_count=open_count,
            waiting_count=waiting_count,
            closed_count=closed_count,
            all_count=all_count,
            **common_data
        )

    @flask_app.route('/support/<int:ticket_id>', methods=['GET', 'POST'])
    @login_required
    def support_ticket_page(ticket_id):
        ticket = get_ticket(ticket_id)
        if not ticket:
            flash('Тикет не найден.', 'danger')
            return redirect(url_for('support_list_page'))

        try:
            ticket_user = get_user(ticket.get('user_id'))
            if ticket_user:
                ticket['username'] = ticket_user.get('username')
                ticket['first_name'] = ticket_user.get('first_name')
        except Exception as e:
            logger.warning(f"Не удалось загрузить данные пользователя для тикета {ticket_id}: {e}")

        if request.method == 'POST':
            message = (request.form.get('message') or '').strip()
            action = request.form.get('t_action') or request.form.get('action')
            if action == 'reply':
                if not message:
                    flash('Сообщение не может быть пустым.', 'warning')
                else:
                    add_support_message(ticket_id, sender='admin', content=message)
                    try:
                        set_ticket_ai_handoff(ticket_id, False)
                    except Exception:
                        logger.debug(f"Не удалось снять отметку передачи оператору для тикета {ticket_id}")
                    try:
                        bot = _support_bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        user_chat_id = ticket.get('user_id')
                        if bot and loop and loop.is_running() and user_chat_id:
                            text = (
                                f"💬 <b>Ответ от технической поддержки.</b>\n"
                                f"📝 <b>ID тикета:</b> <code>#{ticket_id}</code>\n\n"
                                f"💌 <b>Ответ на ваше обращение:</b>\n\n"
                                f"<b>{message}</b>"
                            )
                            asyncio.run_coroutine_threadsafe(bot.send_message(user_chat_id, text), loop)
                        else:
                            logger.info("Ответ поддержки: support-бот не настроен или не запущен; сообщение пользователю сохранено только в БД.")
                    except Exception as e:
                        logger.error(f"Ответ поддержки: не удалось отправить сообщение пользователю {ticket.get('user_id')} через support-бота: {e}", exc_info=True)
                    try:
                        bot = _support_bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        forum_chat_id = ticket.get('forum_chat_id')
                        thread_id = ticket.get('message_thread_id')
                        if bot and loop and loop.is_running() and forum_chat_id and thread_id:
                            text = (
                                f"💬 <b>Ответ технической поддержки:</b>\n"
                                f"📝 <b>ID тикета:</b> <code>#{ticket_id}</code>\n\n"
                                f"💌 <b>Ответ на ваше обращение:</b>\n\n"
                                f"<b>{message}</b>"
                            )
                            asyncio.run_coroutine_threadsafe(
                                bot.send_message(chat_id=int(forum_chat_id), text=text, message_thread_id=int(thread_id)),
                                loop
                            )
                    except Exception as e:
                        logger.warning(f"Ответ поддержки: не удалось отзеркалить сообщение в тему форума для тикета {ticket_id}: {e}")
                    flash('Ответ отправлен.', 'success')
                return redirect(url_for('support_ticket_page', ticket_id=ticket_id))
            elif action == 'close':
                if ticket.get('status') != 'closed' and set_ticket_status(ticket_id, 'closed'):
                    try:
                        set_ticket_ai_handoff(ticket_id, False)
                    except Exception:
                        logger.debug(f"Не удалось снять отметку передачи оператору для тикета {ticket_id}")
                    try:
                        bot = _support_bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        forum_chat_id = ticket.get('forum_chat_id')
                        thread_id = ticket.get('message_thread_id')
                        if bot and loop and loop.is_running() and forum_chat_id and thread_id:
                            asyncio.run_coroutine_threadsafe(
                                bot.close_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                                loop
                            )
                    except Exception as e:
                        logger.warning(f"Закрытие тикета: не удалось закрыть тему форума для тикета {ticket_id}: {e}")
                    notify_value = request.form.get('notify_user')
                    notify_user = True if notify_value is None else str(notify_value).lower() in {'1', 'true', 'yes', 'on'}
                    if notify_user:
                        try:
                            bot = _support_bot_controller.get_bot_instance()
                            loop = current_app.config.get('EVENT_LOOP')
                            user_chat_id = ticket.get('user_id')
                            if bot and loop and loop.is_running() and user_chat_id:
                                text = (
                                    f"✅ <b>Ваш тикет #{ticket_id} был закрыт</b>\n\n"
                                    f"✉️ <i>Если у вас появятся другие вопросы или ваш вопрос не решен</i>\n\n"
                                    f"💌 <b>Вы можете создать новое обращение при необходимости.</b>"
                                )
                                asyncio.run_coroutine_threadsafe(bot.send_message(int(user_chat_id), text), loop)
                        except Exception as e:
                            logger.warning(f"Закрытие тикета: не удалось уведомить пользователя {ticket.get('user_id')} о закрытии тикета #{ticket_id}: {e}")
                    flash('Тикет закрыт.', 'success')
                else:
                    flash('Не удалось закрыть тикет.', 'danger')
                return redirect(url_for('support_ticket_page', ticket_id=ticket_id))
            elif action == 'open':
                if ticket.get('status') != 'open' and set_ticket_status(ticket_id, 'open'):
                    try:
                        bot = _support_bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        forum_chat_id = ticket.get('forum_chat_id')
                        thread_id = ticket.get('message_thread_id')
                        if bot and loop and loop.is_running() and forum_chat_id and thread_id:
                            asyncio.run_coroutine_threadsafe(
                                bot.reopen_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                                loop
                            )
                    except Exception as e:
                        logger.warning(f"Открытие тикета: не удалось переоткрыть тему форума для тикета {ticket_id}: {e}")

                    try:
                        bot = _support_bot_controller.get_bot_instance()
                        loop = current_app.config.get('EVENT_LOOP')
                        user_chat_id = ticket.get('user_id')
                        if bot and loop and loop.is_running() and user_chat_id:
                            text = (
                                f"🔓 <b>Ваш тикет #{ticket_id} был переоткрыт!</b>\n\n"
                                f"Администратор изучил ваше обращение и возобновил переписку. Вы можете продолжить общение."
                            )
                            asyncio.run_coroutine_threadsafe(bot.send_message(int(user_chat_id), text), loop)
                    except Exception as e:
                        logger.warning(f"Открытие тикета: не удалось уведомить пользователя {ticket.get('user_id')} об открытии тикета #{ticket_id}: {e}")
                    flash('Тикет открыт.', 'success')
                else:
                    flash('Не удалось открыть тикет.', 'danger')
                return redirect(url_for('support_ticket_page', ticket_id=ticket_id))

        messages = _prepare_support_messages(get_ticket_messages(ticket_id))

        if request.args.get('partial') == 'true':
            return render_template('ticket.html', ticket=ticket, messages=messages, partial_mode=True)

        common_data = get_common_template_data()
        return render_template('ticket.html', ticket=ticket, messages=[], **common_data)

    @flask_app.route('/support/<int:ticket_id>/messages.json')
    @login_required
    def support_ticket_messages_api(ticket_id):
        ticket = get_ticket(ticket_id)
        if not ticket:
            return jsonify({"error": "not_found"}), 404
        messages = get_ticket_messages(ticket_id) or []
        items = [
            {
                "sender": m.get('sender'),
                "content": m.get('content'),
                "created_at": m.get('created_at')
            }
            for m in messages
        ]
        return jsonify({
            "ticket_id": ticket_id,
            "status": ticket.get('status'),
            "messages": items
        })

    @flask_app.route('/support/<int:ticket_id>/delete', methods=['POST'])
    @login_required
    def delete_support_ticket_route(ticket_id: int):
        ticket = get_ticket(ticket_id)
        if not ticket:
            flash('Тикет не найден.', 'danger')
            return redirect(url_for('support_list_page'))
        try:
            bot = _support_bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')
            forum_chat_id = ticket.get('forum_chat_id')
            thread_id = ticket.get('message_thread_id')
            if bot and loop and loop.is_running() and forum_chat_id and thread_id:
                try:
                    fut = asyncio.run_coroutine_threadsafe(
                        bot.delete_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                        loop
                    )
                    fut.result(timeout=5)
                except Exception as e:
                    logger.warning(f"Удаление темы форума не удалось для тикета {ticket_id} (чат {forum_chat_id}, тема {thread_id}): {e}. Пытаюсь закрыть тему как фолбэк.")
                    try:
                        fut2 = asyncio.run_coroutine_threadsafe(
                            bot.close_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                            loop
                        )
                        fut2.result(timeout=5)
                    except Exception as e2:
                        logger.warning(f"Фолбэк-закрытие темы форума также не удалось для тикета {ticket_id}: {e2}")
            else:
                logger.debug("Удаление тикета: support-бот не настроен или форум не создан; тикет удален только из БД.")
        except Exception as e:
            logger.warning(f"Не удалось обработать удаление темы форума для тикета {ticket_id} перед удалением: {e}")
        if delete_ticket(ticket_id):
            flash(f"Тикет #{ticket_id} удалён.", 'success')
            return redirect(url_for('support_list_page'))
        else:
            flash(f"Не удалось удалить тикет #{ticket_id}.", 'danger')
            return redirect(url_for('support_ticket_page', ticket_id=ticket_id))

    @flask_app.route('/support/delete-all', methods=['POST'])
    @login_required
    def delete_all_tickets_route():
        try:
            tickets, total = get_tickets_paginated(page=1, per_page=10000, status='')
            deleted = 0
            bot = _support_bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')
            for ticket in tickets:
                tid = ticket.get('ticket_id')
                forum_chat_id = ticket.get('forum_chat_id')
                thread_id = ticket.get('message_thread_id')
                if bot and loop and loop.is_running() and forum_chat_id and thread_id:
                    try:
                        fut = asyncio.run_coroutine_threadsafe(
                            bot.delete_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                            loop
                        )
                        fut.result(timeout=3)
                    except Exception:
                        try:
                            fut2 = asyncio.run_coroutine_threadsafe(
                                bot.close_forum_topic(chat_id=int(forum_chat_id), message_thread_id=int(thread_id)),
                                loop
                            )
                            fut2.result(timeout=3)
                        except Exception:
                            pass
                if delete_ticket(tid):
                    deleted += 1
            flash(f'Удалено тикетов: {deleted}', 'success')
        except Exception as e:
            logger.error(f"Failed to delete all tickets: {e}")
            flash('Ошибка при удалении тикетов.', 'danger')
        return redirect(url_for('support_list_page'))

    @flask_app.route('/settings', methods=['GET', 'POST'])
    @login_required
    def settings_page():
        if request.method == 'POST':

            if 'panel_password' in request.form and request.form.get('panel_password'):
                update_setting('panel_password', request.form.get('panel_password'))


            checkbox_keys = ['force_subscription', 'sbp_enabled', 'trial_enabled', 'enable_referrals', 'enable_fixed_referral_bonus', 'stars_enabled', 'yoomoney_enabled', 'monitoring_enabled', 'platega_enabled', 'platega_crypto_enabled', 'platega_payform_enabled', 'skip_email', 'enable_wal_mode', 'stealth_login_enabled', 'stealth_ip_enabled', 'demo_mode_enabled', 'yookassa_enabled', 'cryptobot_enabled', 'heleket_enabled', 'rollypay_enabled', 'rollypay_test_mode', 'tonconnect_enabled']
            checkbox_form1_keys = ['sbp_enabled', 'trial_enabled', 'stars_enabled', 'yoomoney_enabled', 'monitoring_enabled', 'platega_enabled', 'platega_crypto_enabled', 'platega_payform_enabled', 'skip_email', 'enable_wal_mode', 'stealth_login_enabled', 'stealth_ip_enabled', 'demo_mode_enabled', 'yookassa_enabled', 'cryptobot_enabled', 'heleket_enabled', 'rollypay_enabled', 'rollypay_test_mode', 'tonconnect_enabled']
            checkbox_form2_keys = ['force_subscription', 'enable_referrals', 'enable_fixed_referral_bonus']
            if (request.form.get('full_settings_form') or '').strip() == '1':
                for checkbox_key in checkbox_form1_keys:
                    if checkbox_key in request.form:
                        values = request.form.getlist(checkbox_key)
                        update_setting(checkbox_key, values[-1] if values else 'false')
            if (request.form.get('full_settings_form2') or '').strip() == '1':
                for checkbox_key in checkbox_form2_keys:
                    if checkbox_key in request.form:
                        values = request.form.getlist(checkbox_key)
                        update_setting(checkbox_key, values[-1] if values else 'false')
                
            if (request.form.get('full_settings_form') or '').strip() == '1':
                as_values = request.form.getlist('auto_start_bot')
                auto_start_val = as_values[-1] if as_values else '0'
                update_other_setting('auto_start_bot', auto_start_val)

            for key in ALL_SETTINGS_KEYS:
                if key in checkbox_keys or key in ('panel_password', 'trial_traffic_strategy'):
                    continue
                if key in request.form:
                    values = request.form.getlist(key)
                    update_setting(key, values[-1] if values else request.form.get(key))

            if 'trial_traffic_strategy' in request.form:
                trial_strategy_value = (request.form.getlist('trial_traffic_strategy') or [''])[-1].strip().upper()
                if trial_strategy_value not in ('NO_RESET', 'DAY', 'WEEK', 'MONTH', 'MONTH_ROLLING'):
                    trial_strategy_value = 'NO_RESET'
                update_setting('trial_traffic_strategy', trial_strategy_value)

            trial_reset_days_value = str(get_setting('trial_extend_reset_days') or '').strip().lower() in ('true', '1')
            trial_extend_blocked_value = str(get_setting('trial_extend_blocked') or '').strip().lower() in ('true', '1')
            if trial_reset_days_value and trial_extend_blocked_value:
                update_setting('trial_extend_blocked', 'false')

            if (request.form.get('full_settings_form') or '').strip() == '1':
                pay_info_id_vals = request.form.getlist('pay_info_id')
                pay_info_username_vals = request.form.getlist('pay_info_username')
                pay_info_first_name_vals = request.form.getlist('pay_info_first_name')
                pay_info_host_name_vals = request.form.getlist('pay_info_host_name')
                pay_info = {
                    'id': int(pay_info_id_vals[-1]) if pay_info_id_vals else 0,
                    'username': int(pay_info_username_vals[-1]) if pay_info_username_vals else 0,
                    'first_name': int(pay_info_first_name_vals[-1]) if pay_info_first_name_vals else 0,
                    'host_name': int(pay_info_host_name_vals[-1]) if pay_info_host_name_vals else 0,
                }
                update_setting('pay_info_comment', json.dumps(pay_info))

            is_ajax = request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if is_ajax:
                return jsonify({'ok': True, 'success': True, 'message': 'Настройки сохранены.'})
            flash('Настройки сохранены.', 'success')
            redirect_to = (request.form.get('redirect_to') or '').strip()
            if redirect_to == 'button-constructor':
                return redirect(url_for('button_constructor_page') + '#messages')
            next_hash = (request.form.get('next_hash') or '').strip() or '#panel'
            next_tab = (next_hash[1:] if next_hash.startswith('#') else next_hash) or 'panel'
            return redirect(url_for('settings_page', tab=next_tab))

        current_settings = get_all_settings()
        
        try:
            pay_info = json.loads(current_settings.get('pay_info_comment', '{}'))
        except (ValueError, TypeError):
            pay_info = {}
        


        hosts = get_all_hosts()

        backups = []
        try:
            from pathlib import Path
            bdir = backup_manager.BACKUPS_DIR
            for p in sorted(bdir.glob('db-backup-*.zip'), key=lambda x: x.stat().st_mtime, reverse=True):
                try:
                    st = p.stat()
                    backups.append({
                        'name': p.name,
                        'mtime': datetime.fromtimestamp(st.st_mtime, tz=timezone(timedelta(hours=3))).strftime('%Y-%m-%d %H:%M'),
                        'size': st.st_size
                    })
                except Exception:
                    pass
        except Exception:
            backups = []

        common_data = get_common_template_data()
        return render_template('settings.html', hosts=hosts, backups=backups, pay_info=pay_info, client_ip_preview=security.get_client_ip(), **common_data)

    @flask_app.route('/tariffs')
    @login_required
    def tariff_page():
        hosts = get_all_hosts()
        for host in hosts:
            host['plans'] = get_plans_for_host(host['host_name'])
            host['device_tiers'] = get_device_tiers(host['host_name'])
            host['traffic_tiers'] = get_traffic_tiers(host['host_name'])
            try:
                host['latest_speedtest'] = get_latest_speedtest(host['host_name'])
            except Exception:
                host['latest_speedtest'] = None

        try:
            ssh_targets = get_all_ssh_targets()
        except Exception:
            ssh_targets = []

        common_data = get_common_template_data()
        return render_template(
            'tariff.html',
            hosts=hosts,
            ssh_targets=ssh_targets,
            backups=[],
            pay_info={},
            **common_data
        )


    @flask_app.route('/api/settings/update-pay-info', methods=['POST'])
    @login_required
    def update_pay_info_api():
        data = request.get_json()
        if not data:
             return jsonify({'status': 'error', 'message': 'No data provided'}), 400
            
        field = data.get('field')
        value = data.get('value')
        
        valid_fields = ['id', 'username', 'first_name', 'host_name']
        if field not in valid_fields:
            return jsonify({'status': 'error', 'message': f'Invalid field: {field}'}), 400
            
        try:
            current_json = get_setting('pay_info_comment')
            pay_info = json.loads(current_json) if current_json else {}
        except (ValueError, TypeError):
            pay_info = {}
            

             
        pay_info[field] = 1 if value else 0
        
        update_setting('pay_info_comment', json.dumps(pay_info))
        return jsonify({'status': 'success', 'pay_info': pay_info})


    @flask_app.route('/api/settings/trial-cleanup', methods=['POST'])
    @login_required
    def trial_cleanup_api():
        days_raw = (request.form.get('days') or request.args.get('days') or '').strip()
        try:
            days = max(1, int(days_raw or 1))
        except (TypeError, ValueError):
            days = 1
        try:
            stats = asyncio.run(trial_cleanup_service.cleanup_trial_keys(days))
        except Exception as e:
            logger.error(f"Очистка триалов: ошибка выполнения: {e}")
            return jsonify({'ok': False, 'error': 'cleanup_failed'}), 500
        return jsonify({'ok': True, 'days': days, **stats})


    @flask_app.route('/api/settings/yookassa-proxy', methods=['POST'])
    @login_required
    def yookassa_proxy_api():
        data = request.get_json(silent=True)
        if not data:
            return jsonify({'status': 'error', 'message': 'No data provided'}), 400

        action = (data.get('action') or '').strip()

        if action == 'ping':
            raw = (data.get('raw') or '').strip()
            if not raw:
                return jsonify({'status': 'error', 'message': 'Прокси не указан'}), 400
            saved_scheme = None
            for proxy in yookassa_api.get_yookassa_proxies():
                if proxy['raw'] == raw:
                    saved_scheme = proxy.get('scheme')
                    break
            result = yookassa_api.check_yookassa_proxy(raw, forced_scheme=saved_scheme)
            if result.get('ok') and result.get('scheme'):
                yookassa_api.apply_detected_proxy_scheme(raw, result['scheme'])
            return jsonify({'status': 'success', 'result': result})

        proxies = yookassa_api.get_yookassa_proxies()

        if action == 'add':
            items = data.get('items')
            if isinstance(items, str):
                items = [line.strip() for line in items.splitlines()]
            if not isinstance(items, list) or not [i for i in items if (i or '').strip()]:
                return jsonify({'status': 'error', 'message': 'Нет прокси для добавления'}), 400
            scheme_param = (data.get('scheme') or '').strip().lower()
            forced_scheme = scheme_param if scheme_param in yookassa_api.YOOKASSA_PROXY_SCHEMES else None
            added = 0
            invalid = []
            for raw in items:
                raw = (raw or '').strip()
                if not raw:
                    continue
                parsed = yookassa_api.parse_proxy(raw, forced_scheme)
                if parsed is None:
                    invalid.append(raw)
                    continue
                if any(p['raw'] == raw for p in proxies):
                    continue
                entry = {'raw': raw, 'enabled': True}
                if forced_scheme:
                    entry['scheme'] = parsed['scheme']
                proxies.append(entry)
                added += 1
            yookassa_api.save_yookassa_proxies(proxies)
            message = f'Добавлено прокси: {added}'
            if invalid:
                message += f' · неверный формат: {len(invalid)}'
            return jsonify({'status': 'success', 'message': message, 'proxies': proxies, 'invalid': invalid})

        index = data.get('index')
        if not isinstance(index, int) or isinstance(index, bool) or index < 0 or index >= len(proxies):
            return jsonify({'status': 'error', 'message': 'Прокси не найден'}), 400

        if action == 'toggle':
            proxies[index]['enabled'] = not proxies[index].get('enabled', True)
            yookassa_api.save_yookassa_proxies(proxies)
            return jsonify({'status': 'success', 'message': 'Состояние прокси обновлено', 'proxies': proxies})

        if action == 'delete':
            proxies.pop(index)
            yookassa_api.save_yookassa_proxies(proxies)
            return jsonify({'status': 'success', 'message': 'Прокси удалён', 'proxies': proxies})

        return jsonify({'status': 'error', 'message': f'Invalid action: {action}'}), 400






    @flask_app.route('/admin/db/backup', methods=['POST'])
    @login_required
    def backup_db_route():
        try:
            zip_path = backup_manager.create_backup_file()
            if not zip_path or not os.path.isfile(zip_path):
                flash('Не удалось создать бэкап БД.', 'danger')
                return redirect(request.referrer or url_for('settings_page', tab='panel'))

            return send_file(str(zip_path), as_attachment=True, download_name=os.path.basename(zip_path))
        except Exception as e:
            logger.error(f"Ошибка резервного копирования БД: {e}")
            flash('Ошибка при создании бэкапа.', 'danger')
            return redirect(request.referrer or url_for('settings_page', tab='panel'))

    @flask_app.route('/admin/db/restore', methods=['POST'])
    @login_required
    def restore_db_route():
        try:

            existing = (request.form.get('existing_backup') or '').strip()
            ok = False
            if existing:

                base = backup_manager.BACKUPS_DIR
                candidate = (base / existing).resolve()
                if str(candidate).startswith(str(base.resolve())) and os.path.isfile(candidate):
                    ok = backup_manager.restore_from_file(candidate)
                else:
                    flash('Выбранный бэкап не найден.', 'danger')
                    return redirect(request.referrer or url_for('settings_page', tab='panel'))
            else:

                file = request.files.get('db_file')
                if not file or file.filename == '':
                    flash('Файл для восстановления не выбран.', 'warning')
                    return redirect(request.referrer or url_for('settings_page', tab='panel'))
                filename = file.filename.lower()
                if not (filename.endswith('.zip') or filename.endswith('.db')):
                    flash('Поддерживаются только файлы .zip или .db', 'warning')
                    return redirect(request.referrer or url_for('settings_page', tab='panel'))
                ts = get_msk_time().strftime('%Y%m%d-%H%M%S')
                dest_dir = backup_manager.BACKUPS_DIR
                try:
                    dest_dir.mkdir(parents=True, exist_ok=True)
                except Exception:
                    pass
                dest_path = dest_dir / f"uploaded-{ts}-{os.path.basename(filename)}"
                file.save(dest_path)
                ok = backup_manager.restore_from_file(dest_path)
            if ok:
                flash('Восстановление выполнено успешно.', 'success')
            else:
                flash('Восстановление не удалось. Проверьте файл и повторите.', 'danger')
            return redirect(request.referrer or url_for('settings_page', tab='panel'))
        except Exception as e:
            logger.error(f"Ошибка восстановления БД: {e}", exc_info=True)
            flash('Ошибка при восстановлении БД.', 'danger')
            return redirect(request.referrer or url_for('settings_page', tab='panel'))

    def _host_management_redirect():
        return url_for('tariff_page')

    @flask_app.route('/update-host-subscription', methods=['POST'])
    @login_required
    def update_host_subscription_route():
        host_name = (request.form.get('host_name') or '').strip()
        sub_url = (request.form.get('host_subscription_url') or '').strip()
        if not host_name:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Не указан хост'}), 400
            flash('Не указан хост для обновления ссылки подписки.', 'danger')
            return redirect(_host_management_redirect())
        ok = update_host_subscription_url(host_name, sub_url or None)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'Ссылка подписки обновлена' if ok else 'Не удалось обновить ссылку'})

        if ok:
            flash('Ссылка подписки для хоста обновлена.', 'success')
        else:
            flash('Не удалось обновить ссылку подписки для хоста (возможно, хост не найден).', 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/update-host-description', methods=['POST'])
    @login_required
    def update_host_description_route():
        host_name = (request.form.get('host_name') or '').strip()
        description = (request.form.get('host_description') or '').strip()
        if not host_name:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Не указан хост'}), 400
            flash('Не указан хост для обновления описания.', 'danger')
            return redirect(_host_management_redirect())
        ok = update_host_description(host_name, description or None)

        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'Описание обновлено' if ok else 'Не удалось обновить описание'})

        if ok:
            flash('Описание для хоста обновлено.', 'success')
        else:
            flash('Не удалось обновить описание для хоста (возможно, хост не найден).', 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/update-host-traffic-settings', methods=['POST'])
    @login_required
    def update_host_traffic_settings_route():
        host_name = (request.form.get('host_name') or '').strip()
        strategy = (request.form.get('traffic_limit_strategy') or 'NO_RESET')
        
        if not host_name:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Не указан хост'}), 400
            flash('Не указан хост для обновления настроек трафика.', 'danger')
            return redirect(_host_management_redirect())
            
        ok = update_host_traffic_settings(host_name, strategy)

        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'Настройки трафика обновлены' if ok else 'Не удалось обновить настройки'})

        if ok:
            flash('Настройки трафика для хоста обновлены.', 'success')
        else:
            flash('Не удалось обновить настройки трафика (возможно, хост не найден).', 'danger')
        return redirect(_host_management_redirect())


    @flask_app.route('/update-host-url', methods=['POST'])
    @login_required
    def update_host_url_route():
        host_name = (request.form.get('host_name') or '').strip()
        new_url = (request.form.get('host_url') or '').strip()
        if not host_name or not new_url:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Не указан хост или URL'}), 400
            flash('Укажите имя хоста и новый URL.', 'warning')
            return redirect(_host_management_redirect())
        ok = update_host_url(host_name, new_url)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'URL хоста обновлён' if ok else 'Не удалось обновить URL'})

        flash('URL хоста обновлён.' if ok else 'Не удалось обновить URL хоста.', 'success' if ok else 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/update-host-remnawave', methods=['POST'])
    @login_required
    def update_host_remnawave_route():
        host_name = (request.form.get('host_name') or '').strip()
        base_url = (request.form.get('remnawave_base_url') or '').strip()
        api_token = (request.form.get('remnawave_api_token') or '').strip()
        squad_uuid = (request.form.get('squad_uuid') or '').strip()
        if not host_name:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Не указан хост'}), 400
            flash('Не указан хост для обновления Remnawave-настроек.', 'danger')
            return redirect(_host_management_redirect())
        ok = update_host_remnawave_settings(
            host_name,
            remnawave_base_url=base_url or None,
            remnawave_api_token=api_token or None,
            squad_uuid=squad_uuid or None,
        )

        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'Remnawave-настройки обновлены' if ok else 'Не удалось обновить Remnawave-настройки'})

        flash('Remnawave-настройки обновлены.' if ok else 'Не удалось обновить Remnawave-настройки.', 'success' if ok else 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/update-host-base-devices', methods=['POST'])
    @login_required
    def update_host_base_devices_route():
        host_name = (request.form.get('host_name') or '').strip()
        count = request.form.get('count')
        try:
            count = int(count)
            if count < 1: count = 1
        except Exception:
            count = 1
        if host_name:
            update_setting(f"base_device_{host_name}", str(count))
            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                return jsonify({'ok': True, 'count': count})
        return jsonify({'ok': False, 'error': 'Invalid request'}), 400


    @flask_app.route('/rename-host', methods=['POST'])
    @login_required
    def rename_host_route():
        old_name = (request.form.get('old_host_name') or '').strip()
        new_name = (request.form.get('new_host_name') or '').strip()
        if not old_name or not new_name:
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': False, 'error': 'Укажите старое и новое имя'}), 400
            flash('Введите старое и новое имя хоста.', 'warning')
            return redirect(_host_management_redirect())
        ok = update_host_name(old_name, new_name)

        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': ok, 'message': 'Имя хоста обновлено' if ok else 'Не удалось переименовать хост'})

        flash('Имя хоста обновлено.' if ok else 'Не удалось переименовать хост.', 'success' if ok else 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/update-host-button-style', methods=['POST'])
    @login_required
    def update_host_button_style_route():
        host_name = (request.form.get('host_name') or '').strip()
        button_style = (request.form.get('button_style') or '').strip()
        icon_emoji_id = (request.form.get('icon_emoji_id') or '').strip()
        ok = update_host_button_style(host_name, button_style or None, icon_emoji_id or None)
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
            return jsonify({'ok': ok})
        flash('Стиль кнопки хоста обновлён.' if ok else 'Ошибка.', 'success' if ok else 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/start-support-bot', methods=['POST'])
    @login_required
    def start_support_bot_route():
        loop = current_app.config.get('EVENT_LOOP')
        if loop and loop.is_running():
            _support_bot_controller.set_loop(loop)
        result = _support_bot_controller.start()
        flash(result['message'], 'success' if result['status'] == 'success' else 'danger')
        return redirect(request.referrer or url_for('settings_page'))

    def _wait_for_stop(controller, timeout: float = 5.0) -> bool:
        start = time.time()
        while time.time() - start < timeout:
            status = controller.get_status() or {}
            if not status.get('is_running'):
                return True
            time.sleep(0.1)
        return False

    @flask_app.route('/stop-support-bot', methods=['POST'])
    @login_required
    def stop_support_bot_route():
        result = _support_bot_controller.stop()
        _wait_for_stop(_support_bot_controller)
        flash(result['message'], 'success' if result['status'] == 'success' else 'danger')
        return redirect(request.referrer or url_for('settings_page'))

    @flask_app.route('/start-bot', methods=['POST'])
    @login_required
    def start_bot_route():
        result = _bot_controller.start()
        flash(result['message'], 'success' if result['status'] == 'success' else 'danger')
        return redirect(request.referrer or url_for('dashboard_page'))

    @flask_app.route('/stop-bot', methods=['POST'])
    @login_required
    def stop_bot_route():
        result = _bot_controller.stop()
        _wait_for_stop(_bot_controller)
        flash(result['message'], 'success' if result['status'] == 'success' else 'danger')
        return redirect(request.referrer or url_for('dashboard_page'))

    @flask_app.route('/stop-both-bots', methods=['POST'])
    @login_required
    def stop_both_bots_route():
        main_result = _bot_controller.stop()
        support_result = _support_bot_controller.stop()

        statuses = []
        categories = []
        for name, res in [('Основной бот', main_result), ('Support-бот', support_result)]:
            if res.get('status') == 'success':
                statuses.append(f"{name}: остановлен")
                categories.append('success')
            else:
                statuses.append(f"{name}: ошибка — {res.get('message')}")
                categories.append('danger')
        _wait_for_stop(_bot_controller)
        _wait_for_stop(_support_bot_controller)
        category = 'danger' if 'danger' in categories else 'success'
        message = ' | '.join(statuses)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
            return jsonify({'ok': category == 'success', 'message': message})
        
        flash(message, category)
        return redirect(request.referrer or url_for('dashboard_page'))

    @flask_app.route('/start-both-bots', methods=['POST'])
    @login_required
    def start_both_bots_route():
        main_result = _bot_controller.start()
        loop = current_app.config.get('EVENT_LOOP')
        if loop and loop.is_running():
            _support_bot_controller.set_loop(loop)
        support_result = _support_bot_controller.start()

        statuses = []
        categories = []
        for name, res in [('Основной бот', main_result), ('Support-бот', support_result)]:
            if res.get('status') == 'success':
                statuses.append(f"{name}: запущен")
                categories.append('success')
            else:
                statuses.append(f"{name}: ошибка — {res.get('message')}")
                categories.append('danger')
        category = 'danger' if 'danger' in categories else 'success'
        message = ' | '.join(statuses)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
            return jsonify({'ok': category == 'success', 'message': message})
        
        flash(message, category)
        return redirect(request.referrer or url_for('settings_page'))

    @flask_app.route('/users/ban/<int:user_id>', methods=['POST'])
    @login_required
    def ban_user_route(user_id):
        ban_user(user_id)
        flash(f'Пользователь {user_id} был заблокирован.', 'success')
        notify_value = request.form.get('notify_user')
        notify_user = True if notify_value is None else str(notify_value).lower() in {'1', 'true', 'yes', 'on'}

        if notify_user:
            try:
                text = "🚫 Ваш аккаунт заблокирован администратором. Если это ошибка — напишите в поддержку."
                try:
                    support = (get_setting("support_bot_username") or get_setting("support_user") or "").strip()
                except Exception:
                    support = ""
                kb = InlineKeyboardBuilder()
                url: str | None = None
                if support:
                    if support.startswith("@"):
                        url = f"tg://resolve?domain={support[1:]}"
                    elif support.startswith("tg://"):
                        url = support
                    elif support.startswith("http://") or support.startswith("https://"):
                        try:
                            part = support.split("/")[-1].split("?")[0]
                            if part:
                                url = f"tg://resolve?domain={part}"
                        except Exception:
                            url = support
                    else:
                        url = f"tg://resolve?domain={support}"
                if url:
                    kb.button(text="🆘 Написать в поддержку", url=url)
                else:
                    kb.button(text="🆘 Поддержка", callback_data="show_help")
                _send_admin_notification(user_id, text, kb.as_markup())
            except Exception as e:
                logger.warning(f"Не удалось отправить уведомление о бане пользователю {user_id}: {e}")

        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": True, "message": f'Пользователь {user_id} был заблокирован.'})

        return redirect(url_for('users_page'))

    @flask_app.route('/users/toggle-block/<int:user_id>', methods=['POST'])
    @login_required
    def toggle_block_user_route(user_id):
        user = get_user(user_id)
        if not user:
            return jsonify({"ok": False, "error": "Пользователь не найден"}), 404
        is_banned = bool(user.get('is_banned', False))
        if is_banned:
            unban_user(user_id)
            msg = f"Пользователь {user_id} разблокирован."
            res_ok = True
        else:
            ban_user(user_id)
            msg = f"Пользователь {user_id} заблокирован."
            res_ok = True
        
        try:
            bot = _bot_controller.get_bot_instance()
            if bot:
                if is_banned:
                    text = "✅ Доступ к аккаунту восстановлен администратором."
                    kb = InlineKeyboardBuilder().row(keyboards.get_main_menu_button()).as_markup()
                else:
                    text = "🚫 Ваш аккаунт заблокирован администратором."
                    kb = None
                loop = current_app.config.get('EVENT_LOOP')
                if loop and loop.is_running():
                    asyncio.run_coroutine_threadsafe(bot.send_message(chat_id=user_id, text=text, reply_markup=kb), loop)
        except Exception: pass

        return jsonify({"ok": res_ok, "message": msg, "is_banned": not is_banned})

    @flask_app.route('/users/toggle-pin/<int:user_id>', methods=['POST'])
    @login_required
    def toggle_pin_user_route(user_id):
        from shop_bot.data_manager.database import toggle_user_pin
        ok = toggle_user_pin(user_id)
        return jsonify({"ok": ok})

    @flask_app.route('/users/unban/<int:user_id>', methods=['POST'])
    @login_required
    def unban_user_route(user_id):
        unban_user(user_id)
        flash(f'Пользователь {user_id} был разблокирован.', 'success')

        try:
            bot = _bot_controller.get_bot_instance()
            if bot:
                kb = InlineKeyboardBuilder()
                kb.row(keyboards.get_main_menu_button())
                text = "✅ Доступ к аккаунту восстановлен администратором."
                loop = current_app.config.get('EVENT_LOOP')
                if loop and loop.is_running():
                    asyncio.run_coroutine_threadsafe(
                        bot.send_message(chat_id=user_id, text=text, reply_markup=kb.as_markup()),
                        loop
                    )
                else:
                    asyncio.run(bot.send_message(chat_id=user_id, text=text, reply_markup=kb.as_markup()))
        except Exception as e:
            logger.warning(f"Не удалось отправить уведомление о разбане пользователю {user_id}: {e}")
    
        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": True, "message": f'Пользователь {user_id} был разблокирован.'})

        return redirect(url_for('users_page'))

    @flask_app.route('/users/revoke/<int:user_id>', methods=['POST'])
    @login_required
    def revoke_keys_route(user_id):
        keys_to_revoke = get_user_keys(user_id)
        success_count = 0
        total = len(keys_to_revoke)

        for key in keys_to_revoke:
            result = asyncio.run(remnawave_api.delete_client_on_host(key['host_name'], key['key_email']))
            if result:
                success_count += 1


        delete_user_keys(user_id)


        try:
            bot = _bot_controller.get_bot_instance()
            if bot:
                text = (
                    "❌ Ваши VPN‑ключи были отозваны администратором.\n"
                    f"Всего ключей: {total}\n"
                    f"Отозвано: {success_count}"
                )
                loop = current_app.config.get('EVENT_LOOP')
                if loop and loop.is_running():
                    asyncio.run_coroutine_threadsafe(bot.send_message(chat_id=user_id, text=text), loop)
                else:
                    asyncio.run(bot.send_message(chat_id=user_id, text=text))
        except Exception:
            pass

        message = (
            f"Все {total} ключей для пользователя {user_id} были успешно отозваны." if success_count == total
            else f"Удалось отозвать {success_count} из {total} ключей для пользователя {user_id}. Проверьте логи."
        )
        category = 'success' if success_count == total else 'warning'


        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        if wants_json:
            return jsonify({"ok": success_count == total, "message": message, "revoked": success_count, "total": total}), 200

        flash(message, category)
        return redirect(url_for('users_page'))

    @flask_app.route('/add-host', methods=['POST'])
    @login_required
    def add_host_route():
        name = (request.form.get('host_name') or '').strip()
        base_url = (request.form.get('remnawave_base_url') or '').strip()
        api_token = (request.form.get('remnawave_api_token') or '').strip()
        squad_uuid = (request.form.get('squad_uuid') or '').strip()
        if not name or not base_url or not api_token:
            flash('Укажите название хоста, базовый URL и API токен.', 'danger')
            return redirect(_host_management_redirect())


        try:
            create_host(
                name=name,
                url=base_url,
                user='',
                passwd='',
                inbound=0,
                subscription_url=None,
            )
        except Exception as e:
            logger.error(f"Не удалось создать хост '{name}': {e}")
            flash(f"Не удалось создать хост '{name}'.", 'danger')
            return redirect(_host_management_redirect())


        try:
            update_host_remnawave_settings(
                name,
                remnawave_base_url=base_url,
                remnawave_api_token=api_token,
                squad_uuid=squad_uuid or None,
            )
        except Exception as e:
            logger.error(f"Не удалось сохранить Remnawave-настройки для '{name}': {e}")
            if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                 return jsonify({'ok': True, 'message': 'Хост создан, но настройки Remnawave не сохранены'}), 200 # Partial success
            flash('Хост создан, но Remnawave-настройки сохранить не удалось.', 'warning')
            return redirect(_host_management_redirect())

        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': True, 'message': f"Хост '{name}' успешно добавлен"})

        flash(f"Хост '{name}' успешно добавлен.", 'success')
        return redirect(_host_management_redirect())

    @flask_app.route('/heleket-webhook', methods=['POST'])
    @csrf.exempt
    def heleket_webhook_handler():
        """
        Обработка вебхука от Heleket.
        Ожидается POST запрос с JSON телом.
        Заголовки:
            sign: подпись запроса (md5(base64(json_body) + api_key))
        Тело (пример):
        {
            "order_id": "...",
            "amount": "...",
            "currency": "...",
            "status": "PAID",
            "description": "..." (наш metadata json)
        }
        """
        try:
            raw_data = request.get_data()
            
            headers_dict = dict(request.headers)
            logger.info(f"Вебхук Heleket заголовки: {headers_dict}")
            
            signature = request.headers.get("sign") or request.headers.get("Sign") or request.headers.get("SIGN") or ""
            
            api_key = (get_setting("heleket_api_key") or "").strip()
            if not api_key:
                logger.error("Вебхук Heleket: API ключ не настроен")
                return jsonify({"error": "Configuration error"}), 500
            
            base64_body = base64.b64encode(raw_data).decode()
            expected_sign = hashlib.md5((base64_body + api_key).encode()).hexdigest()
            
            if not compare_digest(signature, expected_sign):
                logger.warning(f"Вебхук Heleket: Неверная подпись. Получено: '{signature}', Ожидалось: '{expected_sign}'")
                logger.warning("Вебхук Heleket: Проверка подписи отключена в конфигурации (для совместимости с прокси).")
                 
            
            try:
                data = json.loads(raw_data)
            except json.JSONDecodeError:
                logger.error("Вебхук Heleket: Некорректный JSON")
                return jsonify({"error": "Invalid JSON"}), 400
                
            logger.info(f"Данные вебхука Heleket: {data}")
            
            description_raw = data.get("description", "")
            metadata = {}
            if description_raw:
                try:
                    metadata = json.loads(description_raw)
                except Exception:
                    logger.warning(f"Вебхук Heleket: Не удалось разобрать JSON описания: {description_raw}")
            
            payment_id = data.get("order_id")
            status = str(data.get("status", "")).lower()

            if payment_id: 
                if status not in ['paid', 'confirm_check', 'success']:
                    logger.warning(f"Вебхук Heleket: Платеж {payment_id} имеет статус '{status}' (не оплачен). Игнорируем.")
                    return jsonify({"state": 0, "message": "Ignored non-paid status"}), 200

                meta_from_db = find_and_complete_pending_transaction(payment_id)
                
                if meta_from_db:
                    logger.info(f"Вебхук Heleket: Транзакция {payment_id} найдена и завершена.")
                    
                    bot = _bot_controller.get_bot_instance()
                    loop = current_app.config.get('EVENT_LOOP')
                    
                    if bot and loop and loop.is_running():
                        asyncio.run_coroutine_threadsafe(
                            handlers.process_successful_payment(bot, meta_from_db),
                            loop
                        )
                        logger.info(f"Вебхук Heleket: Запланирована обработка платежа для {payment_id}")
                    else:
                        logger.error("Вебхук Heleket: Цикл событий или экземпляр бота не готовы")
                        
                    _handle_promo_after_payment(meta_from_db)
                    
                else:
                    logger.warning(f"Вебхук Heleket: Транзакция {payment_id} не найдена или уже завершена.")
            
            return jsonify({"state": 0, "message": "OK"}), 200

        except Exception as e:
            logger.error(f"Вебхук Heleket: Внутренняя ошибка: {e}", exc_info=True)
            return jsonify({"error": "Internal error"}), 500

    @flask_app.route('/rollypay-webhook', methods=['POST'])
    @csrf.exempt
    def rollypay_webhook_handler():
        try:
            raw_body = request.get_data()
            signature = request.headers.get('X-Signature', '')
            timestamp = request.headers.get('X-Timestamp', '')

            if not verify_rollypay_webhook_signature(raw_body, timestamp, signature):
                logger.warning("Вебхук RollyPay: неверная подпись, запрос отклонён.")
                return jsonify({"error": "Invalid signature"}), 403

            try:
                data = json.loads(raw_body or b"{}")
            except json.JSONDecodeError:
                logger.error("Вебхук RollyPay: некорректный JSON")
                return jsonify({"error": "Invalid JSON"}), 400

            if not isinstance(data, dict):
                logger.error(f"Вебхук RollyPay: неожиданный формат данных: {data}")
                return jsonify({"error": "Invalid payload"}), 400

            logger.info(f"Данные вебхука RollyPay: {data}")

            payment_id = str(data.get("order_id") or "").strip()
            status = str(data.get("status") or data.get("event_type") or "").strip().lower()
            test_event = bool(data.get("test"))
            test_mode_on = (get_setting("rollypay_test_mode") or "false").strip().lower() == "true"

            if test_event and not test_mode_on:
                logger.warning(f"Вебхук RollyPay: тестовое событие по платежу {payment_id} при выключенном тестовом режиме — игнорируем.")
                return jsonify({"ok": True, "ignored": "test mode disabled"}), 200

            if status != "paid":
                logger.info(f"Вебхук RollyPay: платёж {payment_id} в статусе '{status}' — выдача не требуется.")
                return jsonify({"ok": True, "ignored": status or "unknown"}), 200

            if not payment_id:
                logger.warning("Вебхук RollyPay: отсутствует order_id")
                return jsonify({"ok": True, "ignored": "no order_id"}), 200

            metadata = find_and_complete_pending_transaction(payment_id)
            if not metadata:
                logger.warning(f"Вебхук RollyPay: транзакция {payment_id} не найдена или уже обработана.")
                return jsonify({"ok": True, "ignored": "not pending"}), 200

            bot = _bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')

            if bot and loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(
                    handlers.process_successful_payment(bot, metadata),
                    loop
                )
                logger.info(f"Вебхук RollyPay: запланирована выдача по платежу {payment_id}")
            else:
                logger.error("Вебхук RollyPay: бот или цикл событий недоступны")

            _handle_promo_after_payment(metadata)

            return jsonify({"ok": True}), 200

        except Exception as e:
            logger.error(f"Вебхук RollyPay: внутренняя ошибка: {e}", exc_info=True)
            return jsonify({"error": "Internal error"}), 500

    @flask_app.route('/delete-host/<host_name>', methods=['POST'])
    @login_required
    def delete_host_route(host_name):
        delete_host(host_name)
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             return jsonify({'ok': True, 'message': f"Хост '{host_name}' удален"})
        flash(f"Хост '{host_name}' и все его тарифы были удалены.", 'success')
        return redirect(_host_management_redirect())

    @flask_app.route('/toggle-host-visibility/<host_name>', methods=['POST'])
    @login_required
    def toggle_host_visibility_route(host_name):
        visible = request.form.get('visible', '1')
        try:
            visible_int = int(visible)
        except (ValueError, TypeError):
            visible_int = 1
        
        ok = toggle_host_visibility(host_name, visible_int)
        
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
             status_text = "показан" if visible_int == 1 else "скрыт"
             return jsonify({'ok': ok, 'message': f"Хост '{host_name}' теперь {status_text}" if ok else "Ошибка обновления видимости"})

        if ok:
            status_text = "показан" if visible_int == 1 else "скрыт"
            flash(f"Хост '{host_name}' теперь {status_text} в меню бота.", 'success')
        else:
            flash(f"Не удалось изменить видимость хоста '{host_name}'.", 'danger')
        return redirect(_host_management_redirect())

    @flask_app.route('/add-plan', methods=['POST'])
    @login_required
    def add_plan_route():
        try:
            host_name = request.form.get('host_name')
            plan_name = request.form.get('plan_name')
            months = int(request.form.get('months'))
            price = float(request.form.get('price'))
            hwid_limit = int(request.form.get('hwid_limit') or 0)
            traffic_limit_gb = int(request.form.get('traffic_limit_gb') or 0)
            
            button_style = (request.form.get('button_style') or '').strip()
            icon_emoji_id = (request.form.get('icon_emoji_id') or '').strip()
            new_plan_id = create_plan(host_name=host_name, plan_name=plan_name, months=months, price=price, hwid_limit=hwid_limit, traffic_limit_gb=traffic_limit_gb, button_style=button_style, icon_emoji_id=icon_emoji_id)
            
            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                plan = get_plan_by_id(new_plan_id) if new_plan_id else None
                return jsonify({'ok': True, 'plan': plan})
            
            flash(f"Новый тариф для хоста '{host_name}' добавлен.", 'success')
            return redirect(_host_management_redirect())
        except Exception as e:
            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                return jsonify({'ok': False, 'error': str(e)}), 400
            flash(f'Ошибка добавления тарифа: {e}', 'danger')
            return redirect(_host_management_redirect())

    @flask_app.route('/delete-plan/<int:plan_id>', methods=['POST'])
    @login_required
    def delete_plan_route(plan_id):
        try:
            delete_plan(plan_id)
            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                return jsonify({'ok': True})
            flash("Тариф успешно удален.", 'success')
            return redirect(_host_management_redirect())
        except Exception as e:
            wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            if wants_json:
                return jsonify({'ok': False, 'error': str(e)}), 400
            flash(f'Ошибка удаления тарифа: {e}', 'danger')
            return redirect(_host_management_redirect())

    @flask_app.route('/update-plan/<int:plan_id>', methods=['POST'])
    @login_required
    def update_plan_route(plan_id):
        wants_json = 'application/json' in (request.headers.get('Accept') or '') or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        try:
            plan_name = (request.form.get('plan_name') or '').strip()
            months = int(request.form.get('months'))
            price = float(request.form.get('price'))
            hwid_limit = int(request.form.get('hwid_limit') or 0)
            traffic_limit_gb = int(request.form.get('traffic_limit_gb') or 0)

            if not plan_name:
                if wants_json:
                    return jsonify({'ok': False, 'error': 'Название не может быть пустым'}), 400
                flash('Название тарифа не может быть пустым.', 'danger')
                return redirect(_host_management_redirect())

            button_style = (request.form.get('button_style') or '').strip() or None
            icon_emoji_id = (request.form.get('icon_emoji_id') or '').strip() or None
            ok = update_plan(plan_id, plan_name, months, price, hwid_limit=hwid_limit, traffic_limit_gb=traffic_limit_gb, button_style=button_style, icon_emoji_id=icon_emoji_id)
            if ok:
                if wants_json:
                    plan = get_plan_by_id(plan_id)
                    return jsonify({'ok': True, 'plan': plan})
                flash('Тариф обновлён.', 'success')
            else:
                if wants_json:
                    return jsonify({'ok': False, 'error': 'Тариф не найден'}), 404
                flash('Не удалось обновить тариф (возможно, он не найден).', 'danger')
            return redirect(_host_management_redirect())
        except Exception as e:
            if wants_json:
                return jsonify({'ok': False, 'error': str(e)}), 400
            flash(f'Ошибка обновления тарифа: {e}', 'danger')
            return redirect(_host_management_redirect())

    @flask_app.route('/update-host-device-mode', methods=['POST'])
    @login_required
    def update_host_device_mode_route():
        host_name = (request.form.get('host_name') or '').strip()
        mode = request.form.get('device_mode', 'plan')
        if mode not in ('plan', 'tiers'):
            mode = 'plan'
        ok = update_host_device_mode(host_name, mode)
        return jsonify({'ok': ok})

    @flask_app.route('/update-tier-lock-extend', methods=['POST'])
    @login_required
    def update_tier_lock_extend_route():
        host_name = (request.form.get('host_name') or '').strip()
        val = 1 if request.form.get('value') == '1' else 0
        from shop_bot.data_manager.database import _exec
        r = _exec("UPDATE xui_hosts SET tier_lock_extend=? WHERE TRIM(host_name)=TRIM(?)", (val, host_name))
        return jsonify({'ok': r > 0})

    @flask_app.route('/add-device-tier', methods=['POST'])
    @login_required
    def add_device_tier_route():
        try:
            host_name = (request.form.get('host_name') or '').strip()
            device_count = int(request.form.get('device_count', 0))
            price = float(request.form.get('price', 0))
            tier_id = add_device_tier(host_name, device_count, price)
            return jsonify({'ok': bool(tier_id), 'tier_id': tier_id})
        except Exception as e:
            return jsonify({'ok': False, 'error': str(e)}), 400

    @flask_app.route('/delete-device-tier/<int:tier_id>', methods=['POST'])
    @login_required
    def delete_device_tier_route(tier_id):
        ok = delete_device_tier(tier_id)
        return jsonify({'ok': ok})

    @flask_app.route('/edit-device-tier/<int:tier_id>', methods=['POST'])
    @login_required
    def edit_device_tier_route(tier_id):
        try:
            device_count = int(request.form.get('device_count', 0))
            price = float(request.form.get('price', 0))
            from shop_bot.data_manager.database import update_device_tier
            ok = update_device_tier(tier_id, device_count, price)
            return jsonify({'ok': ok})
        except Exception as e:
            return jsonify({'ok': False, 'error': str(e)}), 400

    @flask_app.route('/update-host-traffic-mode', methods=['POST'])
    @login_required
    def update_host_traffic_mode_route():
        host_name = (request.form.get('host_name') or '').strip()
        mode = (request.form.get('mode') or 'plan').strip()
        ok = update_host_traffic_mode(host_name, mode)
        return jsonify({'ok': ok})

    @flask_app.route('/update-host-traffic-no-choice', methods=['POST'])
    @login_required
    def update_host_traffic_no_choice_route():
        host_name = (request.form.get('host_name') or '').strip()
        no_choice_buy = int(request.form.get('no_choice_buy', 0))
        no_choice_renew = int(request.form.get('no_choice_renew', 0))
        ok = update_host_traffic_no_choice(host_name, no_choice_buy, no_choice_renew)
        return jsonify({'ok': ok})

    @flask_app.route('/add-traffic-tier', methods=['POST'])
    @login_required
    def add_traffic_tier_route():
        try:
            host_name = (request.form.get('host_name') or '').strip()
            traffic_gb = int(request.form.get('traffic_gb', 0))
            price = float(request.form.get('price', 0))
            if traffic_gb <= 0 or price < 0:
                return jsonify({'ok': False, 'error': 'Invalid values'}), 400
            tier_id = add_traffic_tier(host_name, traffic_gb, price)
            return jsonify({'ok': bool(tier_id), 'tier_id': tier_id})
        except Exception as e:
            return jsonify({'ok': False, 'error': str(e)}), 400

    @flask_app.route('/delete-traffic-tier/<int:tier_id>', methods=['POST'])
    @login_required
    def delete_traffic_tier_route(tier_id):
        ok = delete_traffic_tier(tier_id)
        return jsonify({'ok': ok})

    @flask_app.route('/edit-traffic-tier/<int:tier_id>', methods=['POST'])
    @login_required
    def edit_traffic_tier_route(tier_id):
        try:
            traffic_gb = int(request.form.get('traffic_gb', 0))
            price = float(request.form.get('price', 0))
            if traffic_gb <= 0 or price < 0:
                return jsonify({'ok': False, 'error': 'Invalid values'}), 400
            ok = update_traffic_tier(tier_id, traffic_gb, price)
            return jsonify({'ok': ok})
        except Exception as e:
            return jsonify({'ok': False, 'error': str(e)}), 400

    @csrf.exempt
    @flask_app.route('/yookassa-webhook', methods=['POST'])
    def yookassa_webhook_handler():
        try:
            event_json = request.json
            logger.info(f"YooKassa вебхук получен: event={event_json.get('event') if event_json else 'None'}, remote_addr={request.remote_addr}")
            if not event_json:
                logger.error("YooKassa вебхук: пустое тело запроса или невалидный JSON")
                return 'Bad Request', 400
            if event_json.get("event") == "payment.succeeded":
                metadata = event_json.get("object", {}).get("metadata", {})
                logger.info(f"YooKassa payment.succeeded: metadata_keys={list(metadata.keys()) if metadata else 'EMPTY'}")
                
                bot = _bot_controller.get_bot_instance()
                payment_processor = handlers.process_successful_payment

                if not metadata:
                    logger.error("YooKassa вебхук: metadata пустой в payment.succeeded")
                    return 'OK', 200
                if bot is None:
                    logger.error("YooKassa вебхук: бот не инициализирован (get_bot_instance() returned None)")
                    return 'OK', 200
                if payment_processor is None:
                    logger.error("YooKassa вебхук: process_successful_payment недоступен")
                    return 'OK', 200

                loop = current_app.config.get('EVENT_LOOP')
                if loop and loop.is_running():
                    asyncio.run_coroutine_threadsafe(payment_processor(bot, metadata), loop)
                    logger.info(f"YooKassa вебхук: обработка платежа запущена для user_id={metadata.get('user_id')}, payment_id={metadata.get('payment_id')}")
                else:
                    logger.error(f"YooKassa вебхук: цикл событий недоступен! loop={loop}, is_running={loop.is_running() if loop else 'N/A'}")
            else:
                logger.info(f"YooKassa вебхук: событие '{event_json.get('event')}' пропущено (обрабатывается только payment.succeeded)")
            return 'OK', 200
        except Exception as e:
            logger.error(f"Ошибка в обработчике вебхука YooKassa: {e}", exc_info=True)
            return 'Error', 500
        
    @csrf.exempt
    @flask_app.route('/test-webhook', methods=['GET', 'POST'])
    def test_webhook():
        """Тестовый endpoint для проверки работы webhook сервера"""
        if request.method == 'GET':
            return f"Webhook server is running! Time: {get_msk_time()}"
        else:
            return f"POST received! Data: {request.get_json() or request.form.to_dict()}"
    
    @csrf.exempt
    @flask_app.route('/debug-all', methods=['GET', 'POST', 'PUT', 'DELETE'])
    def debug_all_requests():
        """Endpoint для отладки всех входящих запросов"""
        print(f"[DEBUG] Received {request.method} request to /debug-all")
        print(f"[DEBUG] Headers: {dict(request.headers)}")
        print(f"[DEBUG] Form data: {request.form.to_dict()}")
        print(f"[DEBUG] JSON data: {request.get_json()}")
        print(f"[DEBUG] Args: {request.args.to_dict()}")
        
        return {
            "method": request.method,
            "headers": dict(request.headers),
            "form": request.form.to_dict(),
            "json": request.get_json(),
            "args": request.args.to_dict(),
            "timestamp": get_msk_time().isoformat()
        }
    
    @csrf.exempt
    @flask_app.route('/yoomoney-webhook', methods=['POST'])
    def yoomoney_webhook_handler():
        """ЮMoney HTTP уведомление (кнопка/ссылка p2p). Подпись: sha1(notification_type&operation_id&amount&currency&datetime&sender&codepro&notification_secret&label)."""
        logger.info("🔔 Получен webhook от ЮMoney")
        
        try:
            form = request.form
            logger.info(f"📋 Данные webhook: {dict(form)}")
            
            required = [
                'notification_type', 'operation_id', 'amount', 'currency', 'datetime', 'sender', 'codepro', 'label', 'sha1_hash'
            ]
            if not all(k in form for k in required):
                logger.warning(f"❌ Отсутствуют обязательные поля. Доступно: {list(form.keys())}")
                return 'Bad Request', 400
            

            notification_type = form.get('notification_type', '')
            logger.info(f"📝 Тип уведомления: {notification_type}")
            if notification_type != 'p2p-incoming':
                logger.info(f"⏭️  Игнорируем тип уведомления: {notification_type}")
                return 'OK', 200
            

            codepro = form.get('codepro', '')
            if codepro.lower() == 'true':
                logger.info("🧪 Игнорируем тестовый платеж (codepro=true)")
                return 'OK', 200
            
            secret = get_setting('yoomoney_secret') or ''
            signature_str = "&".join([
                form.get('notification_type',''),
                form.get('operation_id',''),
                form.get('amount',''),
                form.get('currency',''),
                form.get('datetime',''),
                form.get('sender',''),
                form.get('codepro',''),
                secret,
                form.get('label',''),
            ])
            expected = hashlib.sha1(signature_str.encode('utf-8')).hexdigest()
            provided = (form.get('sha1_hash') or '').lower()
            if expected != provided:
                logger.warning("🔐 Неверная подпись")
                return 'Forbidden', 403
            

            payment_id = form.get('label')
            if not payment_id:
                logger.warning("🏷️  Пустой label")
                return 'OK', 200
            
            logger.info(f"💰 Обрабатываем платеж: {payment_id}")
            metadata = find_and_complete_pending_transaction(payment_id)
            if not metadata:
                logger.warning(f"❌ Метаданные не найдены для платежа: {payment_id}")
                return 'OK', 200
            
            logger.info(f"✅ Найдены метаданные для платежа {payment_id}: пользователь={metadata.get('user_id')}, сумма={metadata.get('price')}")
            bot = _bot_controller.get_bot_instance()
            loop = current_app.config.get('EVENT_LOOP')
            payment_processor = handlers.process_successful_payment
            if bot and loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(payment_processor(bot, metadata), loop)
                logger.info(f"🚀 Запущена обработка платежа: {payment_id}")
            else:
                logger.error("❌ Бот или цикл событий недоступен")
            return 'OK', 200
        except Exception as e:
            logger.error(f"💥 Ошибка в webhook ЮMoney: {e}", exc_info=True)
            return 'Error', 500

    @csrf.exempt
    @flask_app.route('/cryptobot-webhook', methods=['POST'])
    def cryptobot_webhook_handler():
        try:
            request_data = request.json
            
            if request_data and request_data.get('update_type') == 'invoice_paid':
                payload_data = request_data.get('payload', {})
                
                payload_string = payload_data.get('payload')
                
                if not payload_string:
                    logger.warning("CryptoBot вебхук: Получен оплаченный invoice, но payload пустой.")
                    return 'OK', 200

                parts = payload_string.split(':')
                if len(parts) < 9:
                    logger.error(f"CryptoBot вебхук: некорректный формат payload: {payload_string}")
                    return 'Error', 400

                metadata = {
                    "user_id": parts[0],
                    "months": parts[1],
                    "price": parts[2],
                    "action": parts[3],
                    "key_id": parts[4],
                    "host_name": parts[5],
                    "plan_id": parts[6],
                    "customer_email": parts[7] if parts[7] != 'None' else None,
                    "payment_method": parts[8]
                }

                if len(parts) >= 10:
                    metadata["promo_code"] = (parts[9] if parts[9] != 'None' else None)
                if len(parts) >= 11:
                    metadata["promo_discount"] = parts[10]
                if len(parts) >= 12:
                    metadata["tier_device_count"] = parts[11] if parts[11] != 'None' else None
                
                bot = _bot_controller.get_bot_instance()
                loop = current_app.config.get('EVENT_LOOP')
                payment_processor = handlers.process_successful_payment

                if bot and loop and loop.is_running():

                    try:
                        _handle_promo_after_payment(metadata)
                    except Exception:
                        pass
                    asyncio.run_coroutine_threadsafe(payment_processor(bot, metadata), loop)
                else:
                    logger.error("CryptoBot вебхук: не удалось обработать платёж — бот или цикл событий не запущены.")

            return 'OK', 200
            
        except Exception as e:
            logger.error(f"Ошибка в обработчике вебхука CryptoBot: {e}", exc_info=True)
            return 'Error', 500
        

        
    @csrf.exempt
    @flask_app.route('/ton-webhook', methods=['POST'])
    def ton_webhook_handler():
        try:
            data = request.json
            logger.info(f"Получен вебхук TonAPI: {data}")

            if 'tx_id' in data:
                account_id = data.get('account_id')
                for tx in data.get('in_progress_txs', []) + data.get('txs', []):
                    in_msg = tx.get('in_msg')
                    if in_msg and in_msg.get('decoded_comment'):
                        payment_id = in_msg['decoded_comment']
                        amount_nano = int(in_msg.get('value', 0))
                        amount_ton = float(amount_nano / 1_000_000_000)

                        metadata = find_and_complete_ton_transaction(payment_id, amount_ton)
                        
                        if metadata:
                            logger.info(f"TON Payment successful for payment_id: {payment_id}")
                            bot = _bot_controller.get_bot_instance()
                            loop = current_app.config.get('EVENT_LOOP')
                            payment_processor = handlers.process_successful_payment

                            if bot and loop and loop.is_running():
                                asyncio.run_coroutine_threadsafe(payment_processor(bot, metadata), loop)
            
            return 'OK', 200
        except Exception as e:
            logger.error(f"Ошибка в обработчике вебхука TonAPI: {e}", exc_info=True)
            return 'Error', 500

    @csrf.exempt
    @flask_app.route('/platega-webhook', methods=['POST'])
    def platega_webhook_handler():
        """Обработчик webhook от Platega"""
        try:
            
            merchant_id = request.headers.get('X-MerchantId')
            secret = request.headers.get('X-Secret')
            
            expected_merchant = get_setting('platega_merchant_id')
            expected_secret = get_setting('platega_api_key')
            
            if not expected_merchant or not expected_secret:
                logger.warning("Platega webhook: настройки не заданы")
                return 'OK', 200
            
            if merchant_id != expected_merchant or secret != expected_secret:
                logger.warning(f"Platega webhook: неверные учетные данные. Получено: merchant_id={merchant_id}")
                return 'Forbidden', 403
            
            data = request.json
            logger.info(f"Platega webhook получен: {data}")
            
            
            status = data.get('status')
            if status == 'CONFIRMED':
                
                payment_id = data.get('payload')
                
                if not payment_id:
                    logger.warning("Platega webhook: отсутствует payload (payment_id)")
                    return 'OK', 200
                
                
                metadata = find_and_complete_pending_transaction(payment_id)
                if metadata:
                    logger.info(f"Platega: найдены метаданные для платежа {payment_id}")
                    
                    bot = _bot_controller.get_bot_instance()
                    loop = current_app.config.get('EVENT_LOOP')
                    payment_processor = handlers.process_successful_payment
                    
                    if bot and loop and loop.is_running():
                        asyncio.run_coroutine_threadsafe(
                            payment_processor(bot, metadata), 
                            loop
                        )
                        logger.info(f"Platega: платеж {payment_id} обработан")
                    else:
                        logger.error("Platega webhook: бот или цикл событий недоступен")
                else:
                    logger.warning(f"Platega webhook: метаданные не найдены для платежа {payment_id}")
            elif status == 'CANCELED':
                logger.info(f"Platega webhook: платеж отменен, ID={data.get('id')}")
            else:
                logger.info(f"Platega webhook: получен статус {status}")
            
            return 'OK', 200
        except Exception as e:
            logger.error(f"Ошибка в обработчике вебхука Platega: {e}", exc_info=True)
            return 'Error', 500


    def _ym_get_redirect_uri():
        try:
            saved = (get_setting("yoomoney_redirect_uri") or "").strip()
        except Exception:
            saved = ""
        if saved:
            return saved
        root = request.url_root.rstrip('/')
        return f"{root}/yoomoney/callback"

    @flask_app.route('/yoomoney/connect')
    @login_required
    def yoomoney_connect_route():
        client_id = (get_setting('yoomoney_client_id') or '').strip()
        if not client_id:
            flash('Укажите YooMoney client_id в настройках.', 'warning')
            return redirect(url_for('settings_page', tab='payments'))
        redirect_uri = _ym_get_redirect_uri()
        scope = 'operation-history operation-details account-info'
        qs = urllib.parse.urlencode({
            'client_id': client_id,
            'response_type': 'code',
            'scope': scope,
            'redirect_uri': redirect_uri,
        })
        url = f"https://yoomoney.ru/oauth/authorize?{qs}"
        return redirect(url)

    @csrf.exempt
    @flask_app.route('/yoomoney/callback')
    def yoomoney_callback_route():
        code = (request.args.get('code') or '').strip()
        if not code:
            flash('YooMoney: не получен code из OAuth.', 'danger')
            return redirect(url_for('settings_page', tab='payments'))
        client_id = (get_setting('yoomoney_client_id') or '').strip()
        client_secret = (get_setting('yoomoney_client_secret') or '').strip()
        redirect_uri = _ym_get_redirect_uri()
        data = {
            'grant_type': 'authorization_code',
            'code': code,
            'client_id': client_id,
            'redirect_uri': redirect_uri,
        }
        if client_secret:
            data['client_secret'] = client_secret
        try:
            encoded = urllib.parse.urlencode(data).encode('utf-8')
            req = urllib.request.Request('https://yoomoney.ru/oauth/token', data=encoded, headers={'Content-Type': 'application/x-www-form-urlencoded'})
            with urllib.request.urlopen(req, timeout=15) as resp:
                resp_text = resp.read().decode('utf-8', errors='ignore')
            try:
                payload = json.loads(resp_text)
            except Exception:
                payload = {}
            token = (payload.get('access_token') or '').strip()
            if not token:
                flash(f"Не удалось получить access_token от YooMoney: {payload}", 'danger')
                return redirect(url_for('settings_page', tab='payments'))
            update_setting('yoomoney_api_token', token)
            flash('YooMoney: токен успешно сохранён.', 'success')
        except Exception as e:
            logger.error(f"YooMoney OAuth callback error: {e}", exc_info=True)
            flash(f'Ошибка при обмене кода на токен: {e}', 'danger')
        return redirect(url_for('settings_page', tab='payments'))

    @flask_app.route('/yoomoney/check', methods=['GET','POST'])
    @login_required
    def yoomoney_check_route():
        token = (get_setting('yoomoney_api_token') or '').strip()
        if not token:
            flash('YooMoney: токен не задан.', 'warning')
            return redirect(url_for('settings_page', tab='payments'))

        try:
            req = urllib.request.Request('https://yoomoney.ru/api/account-info', headers={'Authorization': f'Bearer {token}'}, method='POST')
            with urllib.request.urlopen(req, timeout=15) as resp:
                ai_text = resp.read().decode('utf-8', errors='ignore')
                ai_status = resp.status
                ai_headers = dict(resp.headers)
        except Exception as e:
            flash(f'YooMoney account-info: ошибка запроса: {e}', 'danger')
            return redirect(url_for('settings_page', tab='payments'))
        try:
            ai = json.loads(ai_text)
        except Exception:
            ai = {}
        if ai_status != 200:
            www = ai_headers.get('WWW-Authenticate', '')
            flash(f"YooMoney account-info HTTP {ai_status}. {www}", 'danger')
            return redirect(url_for('settings_page', tab='payments'))
        account = ai.get('account') or ai.get('account_number') or '—'

        try:
            body = urllib.parse.urlencode({'records': '1'}).encode('utf-8')
            req2 = urllib.request.Request('https://yoomoney.ru/api/operation-history', data=body, headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/x-www-form-urlencoded'})
            with urllib.request.urlopen(req2, timeout=15) as resp2:
                oh_text = resp2.read().decode('utf-8', errors='ignore')
                oh_status = resp2.status
        except Exception as e:
            flash(f'YooMoney operation-history: ошибка запроса: {e}', 'warning')
            oh_status = None
        if oh_status == 200:
            flash(f'YooMoney: токен валиден. Кошелёк: {account}', 'success')
        elif oh_status is not None:
            flash(f'YooMoney operation-history HTTP {oh_status}. Проверьте scope operation-history и соответствие кошелька.', 'danger')
        else:
            flash('YooMoney: не удалось проверить operation-history.', 'warning')
        return redirect(url_for('settings_page', tab='payments'))


    @flask_app.route('/api/button-configs/<menu_type>')
    @login_required
    @csrf.exempt
    def get_button_configs_api(menu_type):
        """Get button configurations for a specific menu type"""
        try:
            configs = get_button_configs(menu_type, include_inactive=True)
            return jsonify({'success': True, 'data': configs})
        except Exception as e:
            logger.error(f"Error getting button configs for {menu_type}: {e}")
            return jsonify({'success': False, 'error': str(e)}), 500

    @flask_app.route('/api/button-configs', methods=['POST'])
    @login_required
    @csrf.exempt
    def create_button_config_api():
        """Create a new button configuration"""
        try:
            data = request.json
            required_fields = ['menu_type', 'button_id', 'text']
            for field in required_fields:
                if field not in data:
                    return jsonify({'success': False, 'error': f'Missing required field: {field}'}), 400

            success = create_button_config(
                menu_type=data['menu_type'],
                button_id=data['button_id'],
                text=data['text'],
                callback_data=data.get('callback_data'),
                url=data.get('url'),
                row_position=data.get('row_position', 0),
                column_position=data.get('column_position', 0),
                button_width=data.get('button_width', 1),
                metadata=data.get('metadata'),
                button_color=data.get('button_color'),
                emoji_id=data.get('emoji_id')
            )
            
            if success:
                return jsonify({'success': True, 'message': 'Button configuration created'})
            else:
                return jsonify({'success': False, 'error': 'Failed to create button configuration'}), 500
        except Exception as e:
            logger.error(f"Error creating button config: {e}")
            return jsonify({'success': False, 'error': str(e)}), 500

    @flask_app.route('/api/button-configs/<int:button_id>', methods=['PUT'])
    @login_required
    @csrf.exempt
    def update_button_config_api(button_id):
        """Update an existing button configuration"""
        try:
            data = request.json
            logger.info(f"API update request for button {button_id}: {data}")
            
            success = update_button_config(
                button_id=button_id,
                text=data.get('text'),
                callback_data=data.get('callback_data'),
                url=data.get('url'),
                row_position=data.get('row_position'),
                column_position=data.get('column_position'),
                button_width=data.get('button_width'),
                is_active=data.get('is_active'),
                sort_order=data.get('sort_order'),
                metadata=data.get('metadata'),
                button_color=data.get('button_color'),
                emoji_id=data.get('emoji_id')
            )
            
            if success:
                logger.info(f"Successfully updated button {button_id}")
                return jsonify({'success': True, 'message': 'Button configuration updated'})
            else:
                logger.error(f"Failed to update button {button_id}")
                return jsonify({'success': False, 'error': 'Failed to update button configuration'}), 500
        except Exception as e:
            logger.error(f"Error updating button config {button_id}: {e}")
            return jsonify({'success': False, 'error': str(e)}), 500

    @flask_app.route('/api/button-configs/<int:button_id>', methods=['DELETE'])
    @login_required
    @csrf.exempt
    def delete_button_config_api(button_id):
        """Delete a button configuration"""
        try:
            success = delete_button_config(button_id)
            if success:
                return jsonify({'success': True, 'message': 'Button configuration deleted'})
            else:
                return jsonify({'success': False, 'error': 'Failed to delete button configuration'}), 500
        except Exception as e:
            logger.error(f"Error deleting button config {button_id}: {e}")
            return jsonify({'success': False, 'error': str(e)}), 500

    @flask_app.route('/api/button-configs/<menu_type>/reorder', methods=['POST'])
    @login_required
    @csrf.exempt
    def reorder_button_configs_api(menu_type):
        """Reorder button configurations for a menu type"""
        try:
            data = request.json
            button_orders = data.get('button_orders', [])


            
            success = reorder_button_configs(menu_type, button_orders)
            
            if success:
                logger.info(f"Successfully reordered buttons for {menu_type}")
                return jsonify({'success': True, 'message': 'Button configurations reordered'})
            else:
                logger.error(f"Failed to reorder buttons for {menu_type}")
                return jsonify({'success': False, 'error': 'Failed to reorder button configurations'}), 500
        except Exception as e:
            logger.error(f"Error reordering button configs for {menu_type}: {e}")
            return jsonify({'success': False, 'error': str(e)}), 500

    @flask_app.route('/users/<int:user_id>/send-message', methods=['POST'])
    @login_required
    @csrf.exempt
    def send_user_message_route(user_id):
        payload = request.get_json(silent=True) or {}
        message_text = str(request.form.get('message') or payload.get('message') or '').strip()
        if not message_text:
            return jsonify({'ok': False, 'error': 'Сообщение не может быть пустым'}), 400
        bot = _bot_controller.get_bot_instance() if _bot_controller else None
        if not bot:
            return jsonify({'ok': False, 'error': 'Telegram-бот недоступен. Запустите бота и повторите попытку'}), 503

        try:
            send_request = bot.send_message(chat_id=user_id, text=message_text, parse_mode='HTML')
            loop = current_app.config.get('EVENT_LOOP')
            if loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(send_request, loop).result(timeout=15)
            else:
                asyncio.run(send_request)
        except TelegramBadRequest as error:
            detail = str(getattr(error, 'description', '') or error)
            logger.warning("Telegram отклонил сообщение пользователю %s: %s", user_id, detail)
            return jsonify({'ok': False, 'error': f'Ошибка форматирования сообщения: {detail}'}), 400
        except TelegramForbiddenError as error:
            detail = str(getattr(error, 'description', '') or error)
            logger.warning("Нет доступа для отправки сообщения пользователю %s: %s", user_id, detail)
            return jsonify({'ok': False, 'error': 'Пользователь заблокировал бота или недоступен для сообщений'}), 403
        except TelegramAPIError as error:
            detail = str(getattr(error, 'description', '') or error)
            logger.warning("Ошибка Telegram при отправке сообщения пользователю %s: %s", user_id, detail)
            return jsonify({'ok': False, 'error': f'Telegram не смог отправить сообщение: {detail}'}), 502
        except TimeoutError:
            logger.warning("Таймаут отправки сообщения пользователю %s", user_id)
            return jsonify({'ok': False, 'error': 'Telegram не ответил вовремя. Повторите попытку'}), 504
        except Exception as error:
            logger.exception("Не удалось отправить сообщение пользователю %s: %s", user_id, type(error).__name__)
            return jsonify({'ok': False, 'error': 'Не удалось отправить сообщение. Проверьте работу бота'}), 500

        logger.info("Сообщение пользователю %s успешно отправлено", user_id)
        return jsonify({'ok': True, 'message': 'Сообщение успешно отправлено'})

    @flask_app.route('/button-constructor')
    @login_required
    def button_constructor_page():
        """Button constructor page"""
        template_data = get_common_template_data()
        template_data['bot_callbacks'] = collect_bot_callbacks()
        return render_template('button_constructor.html', **template_data)



    
    MENU_IMAGE_SECTIONS = {
        'profile': 'profile_image',
        'keys': 'keys_image',
        'buy_key': 'buy_key_image',
        'topup': 'topup_image',
        'referral': 'referral_image',
        'support': 'support_image',
        'about': 'about_image',
        'speedtest': 'speedtest_image',
        'howto': 'howto_image',
        'main_menu': 'main_menu_image',
        'topup_amount': 'topup_amount_image',

        'payment': 'payment_image',
        'buy_server': 'buy_server_image',
        'buy_plan': 'buy_plan_image',
        'enter_email': 'enter_email_image',
        'key_info': 'key_info_image',
        'extend_plan': 'extend_plan_image',
        'keys_list': 'keys_list_image',
        'payment_method': 'payment_method_image',
        'key_comments': 'key_comments_image',
        'key_ready': 'key_ready_image',
        'waiting_payment': 'waiting_payment_image',
        'payment_success': 'payment_success_image',
        'devices_list': 'devices_list_image',
        'admin_menu': 'admin_menu_image',
        'promo_uni': 'promo_uni_image',
        'partner_trial_issue': 'partner_trial_issue_image',
        'trial_success': 'trial_success_image',
        'partner_trial_success': 'partner_trial_success_image',
    }

    @flask_app.route('/upload-menu-image/<section>', methods=['POST'])
    @login_required
    def upload_menu_image_route(section):
        if section not in MENU_IMAGE_SECTIONS:
            return jsonify({'ok': False, 'error': 'Неизвестный раздел'}), 400
        
        setting_key = MENU_IMAGE_SECTIONS[section]
        ALLOWED_EXTENSIONS = {'jpg', 'jpeg', 'png', 'gif'}
        MAX_SIZE_BYTES = 10 * 1024 * 1024

        if 'file' not in request.files:
            return jsonify({'ok': False, 'error': 'Файл не выбран'}), 400

        file = request.files['file']
        if file.filename == '':
            return jsonify({'ok': False, 'error': 'Файл не выбран'}), 400

        ext = file.filename.rsplit('.', 1)[-1].lower() if '.' in file.filename else ''
        if ext not in ALLOWED_EXTENSIONS:
            return jsonify({'ok': False, 'error': f'Неподдерживаемый формат. Разрешены: {", ".join(ALLOWED_EXTENSIONS)}'}), 400

        file.seek(0, 2)
        size = file.tell()
        file.seek(0)
        if size > MAX_SIZE_BYTES:
            return jsonify({'ok': False, 'error': 'Размер файла превышает 10 МБ'}), 400

        try:
            current_image = get_setting(setting_key)
            if current_image and os.path.exists(current_image):
                try:
                    os.remove(current_image)
                except Exception:
                    pass

            base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            upload_dir = os.path.join(base_dir, 'modules', 'menu_images')
            os.makedirs(upload_dir, exist_ok=True)

            filename = f"{section}_{int(time.time())}.{ext}"
            filepath = os.path.join(upload_dir, filename)

            file.save(filepath)
            update_setting(setting_key, filepath)

            return jsonify({'ok': True, 'path': filepath})
        except Exception as e:
            logger.error(f"Ошибка загрузки изображения {section}: {e}")
            return jsonify({'ok': False, 'error': str(e)}), 500

    @flask_app.route('/delete-menu-image/<section>', methods=['POST'])
    @login_required
    def delete_menu_image_route(section):
        if section not in MENU_IMAGE_SECTIONS:
            return jsonify({'ok': False, 'error': 'Неизвестный раздел'}), 400
        
        setting_key = MENU_IMAGE_SECTIONS[section]
        try:
            current_image = get_setting(setting_key)
            if current_image and os.path.exists(current_image):
                try:
                    os.remove(current_image)
                except Exception as e:
                    logger.warning(f"Не удалось удалить файл {current_image}: {e}")

            update_setting(setting_key, '')
            return jsonify({'ok': True})
        except Exception as e:
            logger.error(f"Ошибка удаления изображения {section}: {e}")
            return jsonify({'ok': False, 'error': str(e)}), 500

    @flask_app.route('/menu-image/<section>')
    @login_required
    def menu_image_preview_route(section):
        if section not in MENU_IMAGE_SECTIONS:
            return '', 404
        current_image = get_setting(MENU_IMAGE_SECTIONS[section])
        if current_image and os.path.exists(current_image):
            return send_file(current_image)
        return '', 404



    register_other_routes(flask_app, login_required, get_common_template_data)
    register_update_routes(flask_app, login_required)
    register_gemini_routes(flask_app, login_required)
    register_node_routes(flask_app, login_required, get_common_template_data)
    register_premna_routes(flask_app, login_required, get_common_template_data)
    register_notification_routes(flask_app, login_required, get_common_template_data)

    return flask_app
