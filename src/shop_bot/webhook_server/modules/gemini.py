from flask import Blueprint, request, jsonify, render_template
from shop_bot.data_manager.database import (
    get_setting,
    update_setting,
    get_other_setting,
    update_other_setting,
    get_admin_support_examples,
    get_ticket_messages,
    set_ticket_ai_handoff,
    search_support_history,
    get_ticket,
    get_user,
    get_balance,
    get_user_keys,
    get_user_transactions,
    get_msk_time,
)
from shop_bot.support_bot.media_store import (
    MAX_RETENTION_DAYS,
    MIN_RETENTION_DAYS,
    RETENTION_SETTING_KEY,
    get_retention_days,
)
import json
import logging
import re
import time
import httpx
from datetime import datetime

logger = logging.getLogger(__name__)

# Полная база знаний по умолчанию (используется ТОЛЬКО если в БД нет промта)
DEFAULT_KNOWLEDGE_BASE = (
    "Ты виртуальный помощник технической поддержки VPN-сервиса.\n\n"
    "=== СТРУКТУРА СЕРВИСА ===\n"
    "ГЛАВНОЕ МЕНЮ содержит разделы:\n"
    "- 🏠 Главное меню - возврат в основное меню\n"
    "- 👤 Профиль - информация об аккаунте и подписке\n"
    "- 🛒 Купить - переход к покупке подписки\n"
    "- 🆘 Поддержка - обращение в техподдержку\n"
    "- 🔑 Мои ключи - доступ к конфигурационным файлам подключения\n"
    "- ℹ️ О проекте - информация о сервисе\n\n"
    
    "=== ПОКУПКА НОВОГО КЛЮЧА ===\n"
    "Раздел 'Купить' → Выбор сервера → Выбор тарифа\n"
    "Пользователю нужно:\n"
    "1. Выбрать подходящий тип сервера (в зависимости от количества устройств)\n"
    "2. Выбрать нужный тариф на нужный срок (доступны разные периоды подписки)\n\n"
    
    "=== ПРОДЛЕНИЕ СУЩЕСТВУЮЩЕГО КЛЮЧА ===\n"
    "Раздел 'Мои ключи' → Выбор ключа → 'Продлить этот ключ'\n"
    "Пользователю нужно выбрать нужный тариф на нужный срок для продления.\n\n"
    
    "РАЗДЕЛ 'МОИ КЛЮЧИ' (МОИ ПОДПИСКИ):\n"
    "Показывает список всех активных подписок пользователя:\n"
    "- Номер ключа (например, #1, #2)\n"
    "- Тип сервера\n"
    "- Срок действия в днях (например: 30 дней)\n"
    "- Статус активности (✅ активен)\n"
    "Действия:\n"
    "- 🛒 Купить ключ - покупка новой подписки\n"
    "- 🔙 Назад в меню\n\n"
    
    "ИНФОРМАЦИЯ О ПОДПИСКЕ (при выборе ключа):\n"
    "- 🔑 Номер ключа\n"
    "- 📅 Приобретен: дата и время\n"
    "- ⏱ Действителен до: дата и время\n"
    "- 🔗 Ссылка на подписку\n"
    "Действия с ключом:\n"
    "- 🔌 Подключиться - получение ссылки подписки для подключения\n"
    "- ➕ Продлить этот ключ - продление конкретной подписки\n"
    "- 📱 Показать QR-код - QR для быстрого подключения\n"
    "- 📖 Инструкция - подробная инструкция по подключению для разных платформ\n"
    "- 🔙 Назад к списку ключей\n\n"
    
    "ИНСТРУКЦИЯ ПО ПОДКЛЮЧЕНИЮ:\n"
    "Выбор платформы для получения инструкции:\n"
    "- 📱 Android\n"
    "- 🍎 iOS\n"
    "- 💻 Windows\n"
    "- 🐧 Linux\n"
    "После выбора платформы предоставляется пошаговая инструкция по настройке VLESS подключения\n"
    "- 🔙 Назад к ключу\n\n"
    
    "РАЗДЕЛ 'ПРОФИЛЬ' показывает:\n"
    "- 👤 Профиль пользователя (username)\n"
    "- 💰 Потрачено всего (в RUB)\n"
    "- 📅 Приобретено месяцев (общая статистика)\n"
    "- ✅ Статус VPN (Активен/Неактивен)\n"
    "- ⏱ Осталось времени подписки (дни и часы)\n"
    "- 💎 Основной баланс (в RUB)\n"
    "- 🤝 Рефераль (количество рефералов)\n"
    "- 💵 Заработано по реферралке (всего в RUB)\n"
    "Действия в профиле:\n"
    "- 💳 Пополнить баланс - пополнение внутреннего баланса для оплаты подписок\n"
    "- 🤝 Реферальная программа - получение реферальной ссылки и статистики\n"
    "- 🔙 Назад в меню\n\n"
    
    "ПОПОЛНЕНИЕ БАЛАНСА:\n"
    "- Примерная сумма пополнения: 200 RUB\n"
    "- Максимальная сумма: без ограничений\n"
    "- После ввода суммы - выбор способа оплаты (СБП/Карта, Криптовалюта, Telegram Stars)\n"
    "- Средства на балансе\n\n"
    
    "ВАЖНЫЕ ПРАВИЛА ГЕНЕРАЦИИ ОТВЕТА:\n"
    "1. ЭТО ОТВЕТ ТЕХНИЧЕСКОЙ ПОДДЕРЖКИ В TELEGRAM ЧАТЕ.\n"
    "2. МАКСИМАЛЬНАЯ КРАТКОСТЬ. Если вопрос простой — ответ должен быть в 1 предложение. НЕ ЛЕЙ ВОДУ.\n"
    "3. НЕ ПОВТОРЯЙСЯ. Если запрос уже принят — не пиши это снова.\n"
    "4. СТРОГО БЕЗ Markdown (bold, italic) и HTML. ПИШИ ПРОСТЫМ ТЕКСТОМ.\n"
    "5. СТИЛЬ: ЖИВОЙ, ПРОФЕССИОНАЛЬНЫЙ, НО ПРОСТОЙ.\n"
    "6. ИЗБЕГАЙ 'ИИ-МАРКЕРОВ'.\n"
    "7. ЭМОДЗИ: умеренно (1-2 на сообщение)."
)

def _build_final_prompt(db_prompt, messages, current_draft, style_examples=None, similar_cases=None, client_snapshot=None):
    """
    Строит финальный промт для Gemini.
    Если db_prompt задан -> используем его как базу (подразумевается, что админ сам настроил правила).
    Если db_prompt пуст -> используем DEFAULT_KNOWLEDGE_BASE (с дефолтными правилами).
    В обоих случаях добавляем контекст, историю и инструкцию.
    """
    
    # 1. Выбираем базу
    if db_prompt and db_prompt.strip():
        base_system_content = db_prompt.strip()
    else:
        base_system_content = DEFAULT_KNOWLEDGE_BASE

    # 2. Формируем историю чата
    if not messages:
        history_text = "История чата пуста."
    else:
        history_lines = []
        for m in messages:
            sender = "Admin" if m['sender'] == 'admin' else "User"
            content = m['content'] or ""
            history_lines.append(f"{sender}: {content}")
        history_text = "\n".join(history_lines)

    # 3. Формируем инструкцию по задаче
    instruction_part = "Сформулируй ответ пользователю (от имени поддержки) на основе последнего сообщения и контекста."
    user_input_part = ""

    if current_draft:
        user_input_part = f"Вот черновик ответа от оператора: \"{current_draft}\""
        instruction_part = "Твоя задача: ОТРЕДАКТИРОВАТЬ этот черновик. Исправь ошибки и сделай его вежливее, но СТРОГО СОХРАНИ КРАТКОСТЬ И СМЫСЛ."

    # 4. Правило приветствия
    has_admin_reply = any(m.get('sender') == 'admin' for m in messages)
    greeting_rule = "Обязательно начни с приветствия." if not has_admin_reply else "Без приветствий."

    limits_rule = (
        "=== ОГРАНИЧЕНИЯ ===\n"
        "Ты не выдаёшь и не обещаешь подарки, бонусы, компенсации, возмещения, скидки и выплаты. "
        "Если клиент просит компенсацию или подарок — вежливо скажи, что этот вопрос рассмотрит оператор, "
        "и не подтверждай никаких условий.\n\n"
    )

    style_part = ""
    if style_examples:
        style_lines = "\n".join(f"- {text}" for text in style_examples)
        style_part = (
            "=== МАНЕРА ОТВЕТОВ ОПЕРАТОРА ===\n"
            "Ниже реальные ответы оператора в других обращениях. Повторяй только манеру, тон, длину и обращение. "
            "Не переноси из них факты, суммы, сроки и обещания.\n"
            f"{style_lines}\n\n"
        )

    cases_part = ""
    if similar_cases:
        cases_lines = "\n\n".join(similar_cases)
        cases_part = (
            "=== ИЗВЕСТНЫЕ РЕШЕНИЯ ПОХОЖИХ ПРОБЛЕМ ===\n"
            "Фрагменты прошлых обращений и ответы оператора. Используй их только если проблема совпадает по сути.\n"
            f"{cases_lines}\n\n"
        )

    client_part = ""
    if client_snapshot:
        client_part = (
            "=== ДАННЫЕ КЛИЕНТА (ТОЛЬКО ЧТЕНИЕ) ===\n"
            "Факты из базы по этому пользователю: ключи, сроки, остаток дней, баланс, платежи, ссылки на подписку. "
            "Отвечай по этим фактам точно: сколько ключей, до какой даты, сколько дней осталось, какова ссылка. "
            "Ты не можешь менять данные: продлевать ключи, пополнять баланс, назначать подарки, компенсации и возмещения.\n"
            f"{client_snapshot}\n\n"
        )

    work_rule = (
        "=== ПОРЯДОК РАБОТЫ ===\n"
        "1. Сначала проверь системную базу знаний и блок известных решений.\n"
        "2. Если проблема описана непонятно — задай 1-2 уточняющих вопроса и дождись ответа.\n"
        "3. Если точного решения нет ни в базе знаний, ни в известных решениях — не предполагай, не угадывай и не выдумывай шаги. "
        f"Коротко сообщи клиенту, что вопрос передан техническому оператору, и добавь в самом конце ответа маркер {HANDOFF_MARKER}.\n"
        "4. Если решение есть — веди клиента строго по шагам до результата, не добавляя домыслов.\n\n"
    )

    # 5. Сборка финального промта
    final_prompt = (
        f"{base_system_content}\n\n"
        f"{limits_rule}"
        f"{work_rule}"
        f"{client_part}"
        f"{cases_part}"
        f"{style_part}"
        f"=== КОНТЕКСТ ===\n"
        f"История чата:\n{history_text}\n\n"
        f"{user_input_part}\n"
        f"{instruction_part}\n"
        f"Правило приветствия: {greeting_rule}"
    )
    
    return final_prompt

def _build_api_base(base_url):
    """
    Приводит Base URL к формату OpenAI SDK (без /chat/completions и /models).
    """
    url = (base_url or "").strip().rstrip("/")
    if not url:
        return "https://generativelanguage.googleapis.com/v1beta/openai"
    if url.endswith("/chat/completions"):
        url = url[:-len("/chat/completions")]
    elif url.endswith("/models"):
        url = url[:-len("/models")]
    last_segment = url.rsplit("/", 1)[-1]
    if last_segment == "openai" or (last_segment.startswith("v") and last_segment[1:].isdigit()):
        return url
    return url + "/v1"

def _build_chat_completions_url(base_url):
    """
    Формирует endpoint /chat/completions из Base URL.
    """
    return _build_api_base(base_url) + "/chat/completions"

def _build_models_url(base_url):
    """
    Формирует endpoint /models из Base URL.
    """
    return _build_api_base(base_url) + "/models"


TEST_PROMPT = "Ты работаешь? Если да, ответь только (да)"
TEST_PROMPT_VERSION = "1"
DEFAULT_TEST_TIMEOUT_SECONDS = 5.0
MIN_TEST_TIMEOUT_SECONDS = 1
MAX_TEST_TIMEOUT_SECONDS = 120
MODELS_CACHE_SETTING = "gemini_models_cache"
MODEL_TESTS_SETTING = "gemini_model_tests"
TEST_TIMEOUT_SETTING = "gemini_test_timeout_seconds"
STYLE_SETTING = "gemini_style_examples_enabled"
STYLE_EXAMPLES_LIMIT = 25
STYLE_EXAMPLE_MAX_CHARS = 240
STYLE_BLOCK_MAX_CHARS = 3000
HANDOFF_MARKER = "[[HANDOFF]]"
KEYWORDS_MAX = 6
SIMILAR_CASES_LIMIT = 4
SIMILAR_CASE_MESSAGES = 8
SIMILAR_CASE_MAX_CHARS = 220
SIMILAR_BLOCK_MAX_CHARS = 2500
CLIENT_SNAPSHOT_KEYS = 5
CLIENT_SNAPSHOT_PAYMENTS = 5
STOP_WORDS = {
    "этот", "этом", "этого", "этой", "который", "которая", "которые", "когда", "почему",
    "зачем", "можно", "нельзя", "пожалуйста", "здравствуйте", "привет", "спасибо", "сегодня",
    "вчера", "только", "очень", "меня", "мне", "есть", "была", "было", "были", "будет",
    "чтобы", "какой", "такой", "ваш", "ваши", "вашу", "вот", "там", "тут", "также", "если",
    "или", "для", "него", "себе", "вас", "нам", "что", "чем", "всё", "все",
}


class AiApiError(Exception):
    def __init__(self, status_code, message, retry_after=None):
        super().__init__(message)
        self.status_code = int(status_code or 0)
        self.message = message or ''
        self.retry_after = retry_after

    def user_message(self):
        if self.status_code == 429:
            if self.retry_after:
                return f'Лимит запросов к модели. Повторите через {self.retry_after} с.'
            return 'Лимит запросов к модели. Попробуйте позже.'
        if self.status_code == 402:
            return 'Закончилась квота или баланс провайдера.'
        if self.status_code == 401:
            return 'Ключ API отклонён провайдером.'
        if self.status_code == 403:
            return 'Доступ к модели запрещён провайдером.'
        if self.status_code == 404:
            return 'Модель недоступна у провайдера.'
        if self.status_code == 400:
            return f'Некорректный запрос к модели. {self.message}'.strip()
        return self.message or f'Ошибка провайдера ({self.status_code}).'


def _api_error_message(response):
    message = ''
    try:
        payload = response.json()
    except (TypeError, ValueError):
        payload = None
    if isinstance(payload, dict):
        error = payload.get('error')
        if isinstance(error, dict):
            message = str(error.get('message') or '')
        elif isinstance(error, str):
            message = error
        if not message:
            message = str(payload.get('message') or '')
    message = message.strip()
    return message[:200] if message else f'AI API Error: {response.status_code}'


def _read_json_setting(key):
    raw = get_setting(key)
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _write_json_setting(key, payload):
    update_setting(key, json.dumps(payload, ensure_ascii=False) if payload else "")


def get_test_timeout_seconds():
    try:
        value = float(str(get_setting(TEST_TIMEOUT_SETTING) or '').strip())
    except (TypeError, ValueError):
        return DEFAULT_TEST_TIMEOUT_SECONDS
    if value < MIN_TEST_TIMEOUT_SECONDS:
        return DEFAULT_TEST_TIMEOUT_SECONDS
    return min(value, float(MAX_TEST_TIMEOUT_SECONDS))


def save_test_timeout_seconds(value):
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return get_test_timeout_seconds()
    if seconds < MIN_TEST_TIMEOUT_SECONDS or seconds > MAX_TEST_TIMEOUT_SECONDS:
        return get_test_timeout_seconds()
    if abs(get_test_timeout_seconds() - seconds) > 0.001:
        update_setting(TEST_TIMEOUT_SETTING, str(int(seconds)) if float(seconds).is_integer() else str(seconds))
    return seconds


def is_style_examples_enabled():
    return (get_setting(STYLE_SETTING) or '').strip().lower() == 'true'


def _collect_style_examples(exclude_ticket_id):
    try:
        rows = get_admin_support_examples(STYLE_EXAMPLES_LIMIT * 2, exclude_ticket_id)
    except Exception:
        logger.debug("Не удалось получить примеры ответов поддержки", exc_info=True)
        return []
    examples = []
    total = 0
    for row in rows or []:
        cleaned = ' '.join(str(row or '').split())
        if len(cleaned) < 8:
            continue
        cleaned = cleaned[:STYLE_EXAMPLE_MAX_CHARS]
        if total + len(cleaned) > STYLE_BLOCK_MAX_CHARS:
            break
        examples.append(cleaned)
        total += len(cleaned)
        if len(examples) >= STYLE_EXAMPLES_LIMIT:
            break
    return examples


def _extract_keywords(text):
    tokens = re.findall(r"[A-Za-zА-Яа-яЁё0-9][A-Za-zА-Яа-яЁё0-9\-]{3,}", str(text or '').lower())
    keywords = []
    for token in tokens:
        if token in STOP_WORDS or token in keywords:
            continue
        keywords.append(token)
        if len(keywords) >= KEYWORDS_MAX:
            break
    return keywords


def _collect_similar_cases(messages, exclude_ticket_id):
    user_texts = [str(m.get('content') or '') for m in (messages or []) if m.get('sender') != 'admin']
    if not user_texts:
        return []
    keywords = _extract_keywords(' '.join(user_texts[-2:]))
    if not keywords:
        return []
    try:
        ticket_ids = search_support_history(keywords, exclude_ticket_id, 10)
    except Exception:
        logger.debug("Не удалось найти похожие обращения", exc_info=True)
        return []
    cases = []
    total = 0
    for ticket_id in ticket_ids[:SIMILAR_CASES_LIMIT]:
        try:
            dialog = get_ticket_messages(ticket_id)
        except Exception:
            continue
        lines = []
        for message in (dialog or [])[-SIMILAR_CASE_MESSAGES:]:
            sender = "Оператор" if message.get('sender') == 'admin' else "Клиент"
            content = ' '.join(str(message.get('content') or '').split())
            if not content:
                continue
            lines.append(f"{sender}: {content[:SIMILAR_CASE_MAX_CHARS]}")
        if len(lines) < 2:
            continue
        block = "\n".join(lines)
        if total + len(block) > SIMILAR_BLOCK_MAX_CHARS:
            break
        cases.append(block)
        total += len(block)
    return cases


def _collect_client_snapshot(user_id):
    if not user_id:
        return ""
    try:
        user = get_user(int(user_id)) or {}
    except Exception:
        logger.debug("Не удалось получить пользователя для сводки", exc_info=True)
        return ""
    if not user:
        return ""
    lines = []
    username = str(user.get('username') or '').strip()
    first_name = str(user.get('first_name') or '').strip()
    who = ' '.join(part for part in (('@' + username) if username else '', first_name) if part)
    lines.append(f"ID: {user.get('telegram_id')}" + (f" · {who}" if who else ""))
    try:
        balance = float(get_balance(int(user_id)) or 0)
    except Exception:
        balance = 0.0
    spent = float(user.get('total_spent') or 0)
    try:
        keys = get_user_keys(int(user_id)) or []
    except Exception:
        keys = []
    lines.append(f"Баланс: {balance:.2f} ₽ · Потрачено: {spent:.2f} ₽ · Ключей: {len(keys)}")
    if user.get('registration_date'):
        lines.append(f"Регистрация: {user.get('registration_date')}")
    now = get_msk_time().replace(tzinfo=None)
    for key in keys[:CLIENT_SNAPSHOT_KEYS]:
        expire_raw = key.get('expire_at')
        expire_text = "без срока"
        if expire_raw:
            try:
                expire_dt = datetime.strptime(str(expire_raw), "%Y-%m-%d %H:%M:%S")
                if expire_dt > now:
                    expire_text = f"до {expire_dt.strftime('%d.%m.%Y')}, осталось {(expire_dt - now).days} дн."
                else:
                    expire_text = f"до {expire_dt.strftime('%d.%m.%Y')}, ИСТЁК"
            except ValueError:
                expire_text = str(expire_raw)
        url = key.get('subscription_url') or key.get('access_url') or ''
        lines.append(f"- ключ #{key.get('key_id')} · {key.get('host_name') or '—'} · {expire_text}" + (f" · ссылка: {url}" if url else ""))
    if len(keys) > CLIENT_SNAPSHOT_KEYS:
        lines.append(f"- и ещё {len(keys) - CLIENT_SNAPSHOT_KEYS} ключ(ей)")
    try:
        payments = get_user_transactions(int(user_id), CLIENT_SNAPSHOT_PAYMENTS) or []
    except Exception:
        payments = []
    if payments:
        lines.append("Последние платежи:")
        for payment in payments:
            lines.append(f"- {payment.get('created_date')} · {float(payment.get('amount') or 0):.2f} ₽ · {payment.get('payment_method') or '—'}")
    return "\n".join(lines)


def _provider_profile(base_url):
    return _build_api_base(base_url)


def _tests_profile(base_url):
    return f"{_build_api_base(base_url)}|{TEST_PROMPT_VERSION}"


def clear_model_cache():
    update_setting(MODELS_CACHE_SETTING, "")
    update_setting(MODEL_TESTS_SETTING, "")


def _normalize_models(raw_models):
    seen = set()
    models = []
    for item in raw_models or []:
        value = str(item or '').strip()
        if not value or len(value) > 200 or value in seen:
            continue
        seen.add(value)
        models.append(value)
        if len(models) >= 500:
            break
    return models


def get_cached_models(base_url):
    data = _read_json_setting(MODELS_CACHE_SETTING)
    if not data:
        return []
    if data.get("profile") != _provider_profile(base_url):
        clear_model_cache()
        return []
    models = data.get("models")
    return [m for m in models if isinstance(m, str) and m] if isinstance(models, list) else []


def save_cached_models(base_url, models):
    _write_json_setting(MODELS_CACHE_SETTING, {
        "profile": _provider_profile(base_url),
        "models": [m for m in models if isinstance(m, str) and m],
        "updated_at": datetime.now().isoformat(timespec="seconds"),
    })


def get_model_results(base_url):
    data = _read_json_setting(MODEL_TESTS_SETTING)
    if not data:
        return {}
    if data.get("profile") != _tests_profile(base_url):
        update_setting(MODEL_TESTS_SETTING, "")
        return {}
    results = data.get("results")
    return results if isinstance(results, dict) else {}


def save_model_result(base_url, model, result):
    results = get_model_results(base_url)
    results[model] = result
    _write_json_setting(MODEL_TESTS_SETTING, {"profile": _tests_profile(base_url), "results": results})


def _call_ai_api(api_key, base_url, model, prompt, timeout=30.0):
    """
    Выполняет запрос к OpenAI-совместимому AI API.
    """
    url = _build_chat_completions_url(base_url)
    payload = {
        "model": (model or "").strip() or "gemini-2.5-flash",
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.7
    }
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json"
    }
    
    with httpx.Client(timeout=timeout) as client:
        resp = client.post(url, json=payload, headers=headers)
    
    if resp.status_code != 200:
        logger.error(f"AI API Error: {resp.status_code} {resp.text}")
        retry_after = (resp.headers.get('Retry-After') or '').strip() or None
        raise AiApiError(resp.status_code, _api_error_message(resp), retry_after)
    
    resp_data = resp.json()
    try:
        choices = resp_data.get('choices', [])
        if not choices:
            raise Exception("No choices returned from AI")
        
        return choices[0].get('message', {}).get('content', '') or ''
    except Exception as e:
        logger.error(f"Error parsing AI response: {e}")
        raise Exception("Failed to parse AI response")

def register_gemini_routes(app, login_required):
    """
    Registers the routes for Gemini API key management and generation.
    """
    
    # Универсальный обработчик для настроек (GET/POST)
    def handle_server_gemini_settings():
        try:
            if request.method == 'POST':
                data = request.get_json(silent=True)
                if not data:
                     return jsonify({'ok': False, 'error': 'No data provided'}), 400
                
                new_key = data.get('key')
                new_base_url = data.get('base_url')
                new_model = data.get('model')
                new_prompt = data.get('prompt')
                support_enabled = data.get('support_enabled')
                schedule_enabled = data.get('schedule_enabled')
                schedule_start = data.get('schedule_start')
                schedule_end = data.get('schedule_end')
                media_retention_days = data.get('media_retention_days')
                style_examples_enabled = data.get('style_examples_enabled')

                if schedule_start is not None or schedule_end is not None:
                    try:
                        datetime.strptime(schedule_start or '', '%H:%M')
                        datetime.strptime(schedule_end or '', '%H:%M')
                    except ValueError:
                        return jsonify({'ok': False, 'error': 'Invalid support schedule'}), 400

                previous_key = (get_setting('key_gemini') or '').strip()
                previous_base_url = get_setting('gemini_base_url') or ''
                if new_key is not None:
                    update_setting('key_gemini', new_key)
                if new_base_url is not None:
                    update_setting('gemini_base_url', new_base_url)
                provider_changed = new_base_url is not None and _provider_profile(new_base_url) != _provider_profile(previous_base_url)
                key_changed = new_key is not None and (new_key or '').strip() != previous_key
                if provider_changed or key_changed:
                    clear_model_cache()
                if new_model is not None:
                    update_setting('gemini_model', new_model)
                if new_prompt is not None:
                    update_other_setting('sg_promt', new_prompt)
                if support_enabled is not None:
                    update_setting('support_enabled', 'true' if support_enabled else 'false')
                if schedule_enabled is not None:
                    update_setting('support_schedule_enabled', 'true' if schedule_enabled else 'false')
                if schedule_start is not None:
                    update_setting('support_schedule_start', schedule_start)
                if schedule_end is not None:
                    update_setting('support_schedule_end', schedule_end)
                if media_retention_days is not None:
                    try:
                        retention_days = int(media_retention_days)
                    except (TypeError, ValueError):
                        return jsonify({'ok': False, 'error': 'Invalid media retention'}), 400
                    if retention_days < MIN_RETENTION_DAYS or retention_days > MAX_RETENTION_DAYS:
                        return jsonify({'ok': False, 'error': 'Invalid media retention'}), 400
                    update_setting(RETENTION_SETTING_KEY, str(retention_days))
                if style_examples_enabled is not None:
                    update_setting(STYLE_SETTING, 'true' if style_examples_enabled else 'false')
                    
                return jsonify({'ok': True})
            else:
                key = get_setting('key_gemini')
                prompt = get_other_setting('sg_promt', "")
                return jsonify({
                    'ok': True,
                    'key': key,
                    'base_url': get_setting('gemini_base_url') or '',
                    'model': get_setting('gemini_model') or '',
                    'prompt': prompt,
                    'support_enabled': get_setting('support_enabled') != 'false',
                    'schedule_enabled': get_setting('support_schedule_enabled') == 'true',
                    'schedule_start': get_setting('support_schedule_start') or '10:00',
                    'schedule_end': get_setting('support_schedule_end') or '23:00',
                    'media_retention_days': get_retention_days(),
                    'style_examples_enabled': is_style_examples_enabled(),
                })
        except Exception as e:
            logger.error(f"Error in Gemini settings: {e}")
            return jsonify({'ok': False, 'error': str(e)}), 500

    # Регистрируем единый обработчик на разные пути для совместимости
    app.route('/admin/gemini/settings', methods=['GET', 'POST'], endpoint='gemini_settings')(login_required(handle_server_gemini_settings))
    app.route('/admin/gemini/key', methods=['GET', 'POST'], endpoint='gemini_key')(login_required(handle_server_gemini_settings))

    @app.route('/admin/gemini/generate', methods=['POST'])
    @login_required
    def generate_gemini_response():
        try:
            data = request.get_json(silent=True)
            if not data or 'ticket_id' not in data:
                return jsonify({'ok': False, 'error': 'Missing ticket_id'}), 400
            
            # Получаем ключ
            api_key = get_setting('key_gemini')
            if not api_key:
                 return jsonify({'ok': False, 'error': 'API Key not configured'}), 400
            
            base_url = get_setting('gemini_base_url') or ''
            model = get_setting('gemini_model') or ''
            
            # Получаем сообщения тикета
            ticket_id = data['ticket_id']
            messages = get_ticket_messages(ticket_id)
            
            # Получаем настройки промта
            db_prompt = get_other_setting('sg_promt')
            history_enabled = is_style_examples_enabled()
            style_examples = _collect_style_examples(ticket_id) if history_enabled else []
            similar_cases = _collect_similar_cases(messages, ticket_id) if history_enabled else []
            client_snapshot = ""
            if history_enabled:
                try:
                    ticket = get_ticket(ticket_id) or {}
                    client_snapshot = _collect_client_snapshot(ticket.get('user_id'))
                except Exception:
                    logger.debug("Не удалось собрать данные клиента для ответа", exc_info=True)

            # Строим финальный промт
            final_prompt = _build_final_prompt(
                db_prompt=db_prompt,
                messages=messages,
                current_draft=data.get('current_text', ''),
                style_examples=style_examples,
                similar_cases=similar_cases,
                client_snapshot=client_snapshot
            )
            
            # Делаем запрос
            started_at = time.perf_counter()
            generated_text = _call_ai_api(api_key, base_url, model, final_prompt)
            latency_ms = int(round((time.perf_counter() - started_at) * 1000))

            handoff = HANDOFF_MARKER in (generated_text or '')
            if handoff:
                generated_text = (generated_text or '').replace(HANDOFF_MARKER, '').strip()
                try:
                    set_ticket_ai_handoff(int(ticket_id), True)
                except Exception:
                    logger.debug("Не удалось установить отметку передачи оператору", exc_info=True)

            return jsonify({'ok': True, 'response': generated_text, 'model': (model or '').strip(), 'latency_ms': latency_ms, 'handoff': handoff})

        except AiApiError as e:
            logger.error(f"Error generating Gemini response: {e}")
            status_code = 429 if e.status_code == 429 else 502
            return jsonify({'ok': False, 'error': e.user_message(), 'retry_after': e.retry_after}), status_code
        except Exception as e:
            logger.error(f"Error generating Gemini response: {e}")
            return jsonify({'ok': False, 'error': str(e)}), 500

    @app.route('/admin/gemini/models', methods=['GET', 'POST'], endpoint='gemini_models')
    @login_required
    def fetch_gemini_models():
        try:
            base_url = get_setting('gemini_base_url') or ''
            if request.method == 'GET':
                return jsonify({
                    'ok': True,
                    'models': get_cached_models(base_url),
                    'results': get_model_results(base_url),
                    'selected': get_setting('gemini_model') or '',
                    'provider': _provider_profile(base_url),
                    'test_timeout_ms': int(get_test_timeout_seconds() * 1000),
                })

            data = request.get_json(silent=True) or {}
            if data.get('base_url') is not None:
                base_url = data.get('base_url') or ''

            manual_models = data.get('models')
            if isinstance(manual_models, list):
                models = _normalize_models(manual_models)
                save_cached_models(base_url, models)
                return jsonify({'ok': True, 'models': models, 'results': get_model_results(base_url)})

            api_key = (data.get('key') or '').strip() or get_setting('key_gemini')
            if not api_key:
                return jsonify({'ok': False, 'error': 'API Key not configured'}), 400

            url = _build_models_url(base_url)
            headers = {"Authorization": f"Bearer {api_key}"}

            with httpx.Client(timeout=30.0) as client:
                resp = client.get(url, headers=headers)

            if resp.status_code != 200:
                logger.error(f"AI Models API Error: {resp.status_code} {resp.text}")
                return jsonify({'ok': False, 'error': f'AI API Error: {resp.status_code}'}), 502

            resp_data = resp.json()
            models = _normalize_models(
                item.get('id') if isinstance(item, dict) else None
                for item in (resp_data.get('data') or [])
            )
            save_cached_models(base_url, models)
            return jsonify({'ok': True, 'models': models, 'results': get_model_results(base_url)})

        except Exception as e:
            logger.error(f"Error fetching AI models: {e}")
            return jsonify({'ok': False, 'error': str(e)}), 500

    @app.route('/admin/gemini/model-test', methods=['POST'], endpoint='gemini_model_test')
    @login_required
    def test_gemini_model():
        data = request.get_json(silent=True) or {}
        model = str(data.get('model') or '').strip()
        if not model:
            return jsonify({'ok': False, 'error': 'Missing model'}), 400
        api_key = str(data.get('key') or '').strip() or get_setting('key_gemini')
        if not api_key:
            return jsonify({'ok': False, 'error': 'API Key not configured'}), 400
        if data.get('base_url') is None:
            base_url = get_setting('gemini_base_url') or ''
        else:
            base_url = data.get('base_url') or ''
        started_at = time.perf_counter()
        answer = ''
        error = None
        http_status = 0
        timeout_seconds = get_test_timeout_seconds()
        if data.get('timeout_seconds') is not None:
            timeout_seconds = save_test_timeout_seconds(data.get('timeout_seconds'))
        try:
            answer = (_call_ai_api(api_key, base_url, model, TEST_PROMPT, timeout=timeout_seconds) or '').strip()
        except AiApiError as e:
            error = e.user_message()
            http_status = e.status_code
        except Exception as e:
            error = 'таймаут' if isinstance(e, httpx.TimeoutException) else (str(e) or e.__class__.__name__)
        latency_ms = int(round((time.perf_counter() - started_at) * 1000))
        result = {
            'model': model,
            'latency_ms': latency_ms,
            'answered': bool(answer) and 'да' in answer.lower(),
            'answer': answer[:200],
            'error': error,
            'http_status': http_status,
            'timeout_ms': int(timeout_seconds * 1000),
            'checked_at': datetime.now().isoformat(timespec="seconds"),
        }
        save_model_result(base_url, model, result)
        return jsonify({'ok': True, 'result': result})
