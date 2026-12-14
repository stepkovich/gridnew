import asyncio
import logging
import logging.handlers
import os
import sys
import time
from collections import deque
from decimal import Decimal, ROUND_DOWN

from dotenv import load_dotenv

from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    DerivativesTradingUsdsFutures,
    ConfigurationRestAPI,
    ConfigurationWebSocketAPI,
    ConfigurationWebSocketStreams,
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_PROD_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_WS_API_PROD_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_WS_STREAMS_PROD_URL,
)
from binance_sdk_derivatives_trading_usds_futures import (
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_TESTNET_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_WS_API_TESTNET_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_WS_STREAMS_TESTNET_URL,
    ClientError,
    TooManyRequestsError,
    ServerError,
    NetworkError,
    BadRequestError,
)
# IMPORTANT: BadRequestError is NOT a subclass of ClientError! They are siblings.
# Both inherit from binance_common.errors.Error. Catching ClientError alone
# misses all HTTP 400 errors — we catch both via tuple: except (ClientError, BadRequestError)
from binance_common.constants import (
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_DEMO_URL,
)

# REST API enums (batch grid orders, margin/leverage config)
from binance_sdk_derivatives_trading_usds_futures.rest_api.models import (
    ChangeMarginTypeMarginTypeEnum,
    PlaceMultipleOrdersBatchOrdersParameterInner,
)
# WS API enums (per-level TP, market close, SL)
from binance_sdk_derivatives_trading_usds_futures.websocket_api.models import (
    NewOrderSideEnum,
    NewOrderPositionSideEnum,
    NewAlgoOrderSideEnum,
    NewAlgoOrderPositionSideEnum,
    NewAlgoOrderWorkingTypeEnum,
)

from config import (
    ENVIRONMENT, SYMBOLS, SYMBOL_SETTINGS, HEDGE_MODE,
    MIN_ORDER_USD, MAX_ORDER_USD, NOTIONAL_PER_SIDE_PERCENT,
    SL_PAD_PERCENT,
    CHASE_ENABLED, CHASE_PCT,
    EMA_FILTER_ENABLED, EMA_SPAN_D,
    CRASH_RULE_ENABLED, CRASH_PERCENT, CRASH_WINDOW_MIN,
    CRASH_RECOVERY_PERCENT, CRASH_CAP_HOURS,
    WATCHDOG_TIMEOUT,
    TIME_SYNC_INTERVAL_S, TIME_SYNC_WARN_MS,
)

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-5s | %(message)s")

# =========================================================================
# File logging — RotatingFileHandler (50 MB x 5)
# =========================================================================
LOG_DIR = os.environ.get("BOT_LOG_DIR", "/app/logs")
try:
    os.makedirs(LOG_DIR, exist_ok=True)
    _file_handler = logging.handlers.RotatingFileHandler(
        os.path.join(LOG_DIR, "bot.log"),
        maxBytes=50 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    _file_handler.setLevel(logging.INFO)
    _file_handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)-5s | %(message)s")
    )
    logging.getLogger().addHandler(_file_handler)
    logging.info(f"File logging enabled: {LOG_DIR}/bot.log (50MB x5 rotated)")
except Exception as _log_setup_err:
    logging.warning(
        f"File logging setup failed: {_log_setup_err} — falling back to stdout only"
    )

# =========================================================================
# WS API death detection (как в исходном боте)
# =========================================================================
_ws_reconnect_flag_ref = None


def _is_transport_error(error: Exception) -> bool:
    error_str = str(error).lower()
    transport_markers = [
        "cannot write to closing transport",
        "connection closed",
        "ws closed",
        "connection reset",
        "session is closing",
        "server disconnected",
        "clientconnectorerror",
        "connectionlost",
        "asyncio.timeout",
        "timeouterror",
    ]
    return any(marker in error_str for marker in transport_markers)


def _signal_ws_api_death(reason: str):
    if _ws_reconnect_flag_ref is not None:
        _ws_reconnect_flag_ref[0] = True
        logging.critical(
            f"[WS_API] Connection death detected: {reason} — reconnect flagged"
        )


# =========================================================================
# Синхронизация часов с биржей (v2.2)
# =========================================================================
# SDK берёт локальное время ПК (binance_common.utils.get_timestamp) для
# timestamp каждого подписанного запроса. Если часы спешат больше чем на
# 1с, биржа отклоняет запрос с -1021 и вешает ВСЁ: баланс, позиции, ордера.
# Подменяем функцию времени SDK на "локальное время + поправка".
# =========================================================================
_TIME_OFFSET_MS = [0]          # server_time - local_time, мс
_TIME_SYNC_DIRTY = [False]     # поймали -1021 -> нужна пересинхронизация
_LAST_TIME_SYNC = [0.0]        # время последней успешной синхронизации
_REST_CLIENT_REF = [None]       # REST-клиент для resync из обработчиков ошибок

import binance_common.utils as _bc_utils

_ORIG_GET_TIMESTAMP = _bc_utils.get_timestamp


def _synced_get_timestamp() -> int:
    """Локальное время с поправкой на дрейф часов относительно биржи."""
    return int(time.time() * 1000) + _TIME_OFFSET_MS[0]


# патчим и сам utils, и все модули, которые уже успели импортировать функцию
# (binance_common.websocket и др. держат собственную ссылку)
_bc_utils.get_timestamp = _synced_get_timestamp
for _module in list(sys.modules.values()):
    if getattr(_module, "get_timestamp", None) is _ORIG_GET_TIMESTAMP:
        try:
            _module.get_timestamp = _synced_get_timestamp
        except Exception:
            pass


def _is_timestamp_error(e) -> bool:
    """-1021: часы разошлись с биржей (ошибка и в REST, и в WS API)."""
    s = str(e)
    return "-1021" in s or "Timestamp for this request" in s


def sync_server_time(client, log_level=logging.INFO):
    """Сверить часы с биржей через GET /fapi/v1/time (без подписи).

    Вызывается: на старте, по флагу -1021, периодически из keepalive.
    Возвращает offset в мс или None при неудаче.
    """
    try:
        local_before = int(time.time() * 1000)
        response = client.rest_api.check_server_time()
        server_time = int(response.data().server_time)
        local_after = int(time.time() * 1000)
        # server_time был выдан где-то между local_before и local_after
        local_mid = (local_before + local_after) // 2
        offset = server_time - local_mid
        old = _TIME_OFFSET_MS[0]
        _TIME_OFFSET_MS[0] = offset
        _TIME_SYNC_DIRTY[0] = False
        _LAST_TIME_SYNC[0] = time.time()
        rtt = local_after - local_before
        logging.log(log_level,
                    f"[TIME] синхронизация: offset={offset:+d}ms "
                    f"(был {old:+d}ms, RTT {rtt}ms)")
        if abs(offset) > TIME_SYNC_WARN_MS:
            side = "СПЕШАТ" if offset < 0 else "отстают"
            logging.warning(
                f"[TIME] ВНИМАНИЕ: часы компьютера {side} на {abs(offset)}ms "
                f"относительно биржи — именно это даёт ошибки -1021. "
                f"Бот работает с поправкой; включи в Windows автосинхронизацию "
                f"времени (Параметры > Время и язык).")
        return offset
    except Exception as e:
        logging.warning(f"[TIME] check_server_time не удался: {e} — "
                        f"работаю с прежним offset {_TIME_OFFSET_MS[0]:+d}ms")
        return None


def flag_time_resync(reason: str):
    """Отметить, что часы разошлись (-1021). Главный цикл пересинхронизирует."""
    _TIME_SYNC_DIRTY[0] = True
    logging.warning(f"[TIME] {reason} — будет пересинхронизация часов")


def maybe_resync(client, min_interval=10.0):
    """Пересинхронизация по флагу, не чаще раза в min_interval секунд."""
    if _TIME_SYNC_DIRTY[0] and time.time() - _LAST_TIME_SYNC[0] >= min_interval:
        sync_server_time(client, log_level=logging.WARNING)


def _resync_now_if_possible():
    """Немедленная пересинхронизация, если REST-клиент доступен."""
    if _REST_CLIENT_REF[0] is not None:
        sync_server_time(_REST_CLIENT_REF[0], log_level=logging.WARNING)


async def _ws_call(make_call, op_name: str):
    """Вызов WS API с аккуратной обработкой ошибок и лечением -1021.

    Ошибка биржи приходит словарём {"error": {...}} (а не исключением),
    response.data() в этом случае — dict; раньше код падал с
    "'dict' object has no attribute 'result'". Теперь: -1021 -> resync
    часов + повтор (1 раз), прочие ошибки -> лог; None = неудача.
    """
    for attempt in (1, 2):
        try:
            response = await make_call()
            data = response.data()
            if isinstance(data, dict) and "error" in data:
                raise RuntimeError(str(data["error"]))
            return data
        except Exception as e:
            if _is_timestamp_error(e):
                flag_time_resync(f"{op_name}: -1021 ({e})")
                await asyncio.sleep(1.5)
                _resync_now_if_possible()
                if attempt == 1:
                    continue
            if _is_transport_error(e):
                _signal_ws_api_death(f"{op_name}: {e}")
            else:
                logging.error(f"{op_name} error: {e}")
            return None
    logging.error(f"{op_name}: не удалось после повторной попытки")
    return None


def get_urls():
    if ENVIRONMENT == "demo":
        return (
            DERIVATIVES_TRADING_USDS_FUTURES_REST_API_DEMO_URL,
            DERIVATIVES_TRADING_USDS_FUTURES_WS_API_TESTNET_URL,
            DERIVATIVES_TRADING_USDS_FUTURES_WS_STREAMS_TESTNET_URL,
        )
    if ENVIRONMENT == "testnet":
        return (
            DERIVATIVES_TRADING_USDS_FUTURES_REST_API_TESTNET_URL,
            DERIVATIVES_TRADING_USDS_FUTURES_WS_API_TESTNET_URL,
            DERIVATIVES_TRADING_USDS_FUTURES_WS_STREAMS_TESTNET_URL,
        )
    return (
        DERIVATIVES_TRADING_USDS_FUTURES_REST_API_PROD_URL,
        DERIVATIVES_TRADING_USDS_FUTURES_WS_API_PROD_URL,
        DERIVATIVES_TRADING_USDS_FUTURES_WS_STREAMS_PROD_URL,
    )


def get_api_keys():
    if ENVIRONMENT in ("demo", "testnet"):
        return (
            os.getenv("BINANCE_API_KEY_TESTNET", ""),
            os.getenv("BINANCE_API_SECRET_TESTNET", ""),
        )
    return (
        os.getenv("BINANCE_API_KEY", ""),
        os.getenv("BINANCE_API_SECRET", ""),
    )


def round_price(price: Decimal, tick_size: Decimal) -> str:
    rounded = (price / tick_size).to_integral_value(rounding=ROUND_DOWN) * tick_size
    decimal_places = max(0, -tick_size.as_tuple().exponent)
    return format(rounded, f'.{decimal_places}f')


def round_quantity(quantity: Decimal, step_size: Decimal) -> str:
    rounded = (quantity / step_size).to_integral_value(rounding=ROUND_DOWN) * step_size
    decimal_places = max(0, -step_size.as_tuple().exponent)
    return format(rounded, f'.{decimal_places}f')


# =========================================================================
# Grid geometry (равные шаги, равный объём)
# =========================================================================
def grid_params(symbol: str) -> dict:
    """step/band/K для символа из SYMBOL_SETTINGS."""
    st = SYMBOL_SETTINGS[symbol]
    step = Decimal(str(st["step_pct"])) / Decimal("100")
    band = Decimal(str(st["band_pct"])) / Decimal("100")
    K = max(3, int((band / step).to_integral_value(rounding=ROUND_DOWN)))
    return {"step": step, "band": band, "K": K}


# =========================================================================
# EMA-фильтр тренда (v3.0)
# =========================================================================
class EmaSideFilter:
    """EMA по цене с периодом span_d дней; обновление не чаще раза в минуту.

    Правило из бэктеста: лонг-сетка ставится только когда цена выше EMA,
    шорт — ниже (выключенная сторона не держит grid-ордеров; открытые
    лоты и их TP не трогаем — они закрываются своими TP). Именно связка
    chase + этот фильтр дала плюс во всех 10 месяцах DOGE 2021-2026,
    включая май-2021; chase без фильтра в мае-2021 умирал (мешок шорта
    $483 на $100 капитала).
    """

    def __init__(self, span_d: float):
        self.span_d = float(span_d)
        self.alpha = 2.0 / (self.span_d * 1440.0 + 1.0)  # шаг — 1 минута
        self.ema = None
        self.last_min = -1
        self.last_long = True
        self.last_short = True
        self.last_why = "ema не прогрета"

    def check_state(self) -> dict:
        """Текущее решение фильтра без обновления EMA (для главного цикла)."""
        if self.ema is None:
            return {"long": True, "short": True, "why": "ema не прогрета"}
        return {"long": self.last_long, "short": self.last_short,
                "why": self.last_why}

    def update_and_check(self, price: Decimal, now_ms: int) -> dict:
        """Скопить EMA по минутным отсчётам; вернуть {'long': bool, 'short': bool}."""
        p = float(price)
        minute = now_ms // 60000
        if self.last_min < 0:
            self.ema = p
            self.last_min = minute
        elif minute != self.last_min:
            self.ema += self.alpha * (p - self.ema)
            self.last_min = minute
        # цена строго выше EMA -> лонг разрешён; строго ниже -> шорт.
        # Равенство (в т.ч. самое первое обновление) -> обе стороны: фас
        # сетки не останавливаем полностью
        if p > self.ema:
            ok_long, ok_short, why = True, False, "цена выше EMA"
        elif p < self.ema:
            ok_long, ok_short, why = False, True, "цена ниже EMA"
        else:
            ok_long, ok_short, why = True, True, "цена = EMA"
        self.last_long, self.last_short, self.last_why = ok_long, ok_short, why
        return {"long": ok_long, "short": ok_short, "why": why}


def level_price(anchor: Decimal, step: Decimal, i: int, position_side: str) -> Decimal:
    """Цена i-го уровня (i=1..K) от якоря. LONG ниже, SHORT выше."""
    if position_side == "LONG":
        return anchor * (Decimal("1") - step * Decimal(i))
    return anchor * (Decimal("1") + step * Decimal(i))


def tp_price_for_level(anchor: Decimal, step: Decimal, i: int, position_side: str) -> Decimal:
    """TP лота, открытого на уровне i: на один шаг ближе к якорю (уровень i-1)."""
    return level_price(anchor, step, max(i - 1, 0), position_side)


def calculate_order_quantity(
    available_balance: Decimal,
    symbol: str,
    leverage: int,
    mark_price: Decimal,
    step_size: Decimal,
    min_qty: Decimal,
    min_notional: Decimal,
    K_levels: int,
) -> tuple:
    """Объём УРОВНЯ (равный на всех уровнях; v3.0 — от НОМИНАЛА, не от плеча).

    v2.2 считала маржу (balance*usage) * leverage / 2 стороны и получала
    номинал 2.5x баланса — бэктест показал, что 2.5x хуже 1x во всех
    месяцах (минус множится на трендах). Теперь: номинал стороны =
    NOTIONAL_PER_SIDE_PERCENT % баланса НА СИМВОЛ (как в бэктесте:
    $50/сторону на $100 баланса, $6.25/уровень при K=8). Несколько
    символов дают пропорционально больше суммарного номинала — при
    leverage 5x худший случай маржи = 20% * число символов от баланса.
    Плечо leverage остаётся только для маржи.
    Returns: (qty_str, notional, skipped)
    """
    min_order_usd = Decimal(MIN_ORDER_USD)
    max_order_usd = Decimal(MAX_ORDER_USD)

    if available_balance is None:
        # защита: баланс неизвестен (запрос упал) — считать объём нельзя
        logging.warning(f"  {symbol}: баланс неизвестен (запрос упал) — sizing отложен")
        return ("", Decimal("0"), True)

    side_notional = (available_balance
                     * Decimal(NOTIONAL_PER_SIDE_PERCENT) / Decimal("100"))
    # равный объём: бюджет стороны делится на K уровней поровну
    base_notional = side_notional / Decimal(K_levels)

    logging.info(f"  {symbol}: available={available_balance} "
                 f"notional_side={NOTIONAL_PER_SIDE_PERCENT}% | side notional="
                 f"{side_notional:.2f} over {K_levels} levels "
                 f"-> per level {base_notional:.2f} (margin lev={leverage}x)")

    if base_notional > max_order_usd:
        logging.info(f"  {symbol}: per-level {base_notional:.2f} > MAX {max_order_usd} -> clamped")
        base_notional = max_order_usd
    if base_notional < min_order_usd:
        logging.warning(f"  {symbol}: per-level {base_notional:.2f} < MIN {min_order_usd} -> CANNOT place")
        return ("", base_notional, True)

    quantity = base_notional / mark_price
    quantity_str = round_quantity(quantity, step_size)
    actual_qty = Decimal(quantity_str)
    if actual_qty < min_qty:
        logging.warning(f"  {symbol}: qty {quantity_str} < min_qty {min_qty} -> CANNOT place")
        return ("", base_notional, True)
    actual_notional = actual_qty * mark_price
    if actual_notional < max(Decimal("5"), min_notional or Decimal("0")):
        logging.warning(f"  {symbol}: notional {actual_notional} < min {min_notional} -> CANNOT place")
        return ("", base_notional, True)

    logging.info(f"  {symbol}: level qty={quantity_str} (~${actual_notional:.2f}); "
                 f"full side worst-case inventory = ${actual_notional * K_levels:.0f}")
    return (quantity_str, base_notional, False)


def _slot_tolerance(price: Decimal, step: Decimal, tick_size: Decimal) -> Decimal:
    """Допуск сличения уровня: четверть шага, но не меньше тика.

    Соседние уровни отстоят на полный шаг, поэтому четверть шага не может
    захватить чужой слот, зато прощает сдвиг якоря на несколько тиков при
    восстановлении после рестарта/реконнекта (раньше сличение было точным
    по цене, и сдвиг якоря на 1 тик приводил к задвоению всей сетки).
    """
    return max(price * step / Decimal("4"), tick_size)


def build_grid_orders(symbol: str, anchor: Decimal, current_mark: Decimal,
                      tick_size: Decimal, level_qty_str: str, step_size: Decimal,
                      K: int, min_notional: Decimal, position_side: str,
                      covered_prices=None):
    """Все K уровней одной стороны от якоря. GTX post-only; лимитка каждого уровня.

    covered_prices: список цен (Decimal) уже стоящих grid-ордеров и входов
    открытых TP-лотов. Уровень не ставится, если что-то из списка попадает
    в пределы допуска (четверть шага) от его цены.
    """
    step = grid_params(symbol)["step"]
    grid_side = "BUY" if position_side == "LONG" else "SELL"
    notional_floor = max(Decimal("5"), min_notional or Decimal("0"))
    covered_prices = covered_prices or []

    orders = []
    for i in range(1, K + 1):
        price = level_price(anchor, step, i, position_side)
        price_str = round_price(price, tick_size)
        price_dec = Decimal(price_str)

        tol = _slot_tolerance(price_dec, step, tick_size)
        if any(abs(price_dec - p) <= tol for p in covered_prices):
            continue
        # GTX: пост-онли ордер не должен пересекать спред
        if position_side == "LONG" and price_dec >= current_mark:
            continue
        if position_side == "SHORT" and price_dec <= current_mark:
            continue
        qty_dec = Decimal(level_qty_str)
        if qty_dec * price_dec < notional_floor:
            continue

        orders.append(PlaceMultipleOrdersBatchOrdersParameterInner(
            symbol=symbol,
            side=grid_side,
            position_side=position_side,
            type="LIMIT",
            time_in_force="GTX",
            quantity=level_qty_str,
            price=price_str,
            new_order_resp_type="ACK",
        ))
        logging.info(f"  {position_side} #{i}: {grid_side} GTX @ {price_str} x {level_qty_str}")
    return orders


# =========================================================================
# Order placement / cancellation infrastructure
# =========================================================================
def place_orders_batched(client, symbol: str, orders: list) -> int:
    """Пакетная установка лимиток (по 5 за запрос — лимит API)."""
    total_orders = len(orders)
    if not orders:
        return 0
    batch_size = 5
    placed = 0
    rejected = 0

    for batch_start in range(0, total_orders, batch_size):
        batch = orders[batch_start:batch_start + batch_size]
        try:
            response = client.rest_api.place_multiple_orders(batch_orders=batch)
            data = response.data()
            for item in data:
                if item.code is not None and item.code != 200:
                    rejected += 1
                    logging.info(f"  Order rejected (GTX post-only): code={item.code} "
                                 f"msg={item.msg} price={item.price} — would cross spread")
                else:
                    placed += 1
                    logging.info(f"  Order placed: id={item.order_id} {item.side} "
                                 f"{item.position_side} @ {item.price} x {item.orig_qty}")
        except (ClientError, BadRequestError) as e:
            if _is_timestamp_error(e):
                flag_time_resync(f"place_multiple_orders: -1021")
                _resync_now_if_possible()
            logging.error(f"place_multiple_orders error: {e}")
        except Exception as e:
            logging.error(f"place_multiple_orders error: {e}")

    if rejected:
        logging.warning(f"[GRID] {symbol}: {placed}/{total_orders} placed, "
                        f"{rejected} rejected (GTX) — grid INCOMPLETE")
    return placed


async def cancel_grid_side(client, symbol: str, position_side: str) -> int:
    """Снять GRID-ордера (GTX LIMIT, сторона = направление сетки) одной стороны.

    TP-лотов (GTC, противоположная сторона) НЕ касается.
    После снятия — контрольный проход (до 3 раз): если что-то осталось,
    снимаем повторно. Это гарантия, что recenter не оставит старых ордеров
    рядом с новыми (иначе получатся дубли).
    """
    grid_side = "BUY" if position_side == "LONG" else "SELL"
    cancelled_total = 0

    for _round in range(3):
        data = None
        for attempt in range(3):
            try:
                response = client.rest_api.current_all_open_orders(
                    symbol=symbol, recv_window=5000)
                data = response.data()
                break
            except Exception as e:
                logging.warning(f"current_all_open_orders({symbol}) attempt {attempt+1}: {e}")
                if _is_timestamp_error(e):
                    flag_time_resync(f"current_all_open_orders({symbol}): -1021")
                    _resync_now_if_possible()
                if attempt < 2:
                    await asyncio.sleep(2)
        if data is None:
            logging.error(f"current_all_open_orders({symbol}) failed after 3 attempts")
            break

        order_ids = []
        for item in data:
            if (item.position_side == position_side
                    and item.side == grid_side
                    and item.type == "LIMIT"
                    and getattr(item, "time_in_force", "GTX") == "GTX"
                    and item.status not in ("CANCELED", "EXPIRED", "EXPIRED_IN_MATCH")):
                order_ids.append(item.order_id)

        if not order_ids:
            return cancelled_total

        cancelled = 0
        for batch_start in range(0, len(order_ids), 10):
            batch_ids = order_ids[batch_start:batch_start + 10]
            try:
                response = client.rest_api.cancel_multiple_orders(
                    symbol=symbol, order_id_list=batch_ids)
                for item in response.data():
                    code = getattr(item, "code", None)
                    if code is not None and code not in (200, -2011):
                        logging.warning(f"  Cancel error: code={code} "
                                        f"msg={getattr(item, 'msg', '')}")
                    else:
                        cancelled += 1
            except Exception as e:
                if _is_timestamp_error(e):
                    flag_time_resync(f"cancel_multiple_orders: -1021")
                    _resync_now_if_possible()
                logging.error(f"cancel_multiple_orders: {e}")
        cancelled_total += cancelled
        logging.info(f"[GRID] {symbol} {position_side}: cancelled {cancelled}/"
                     f"{len(order_ids)} grid orders"
                     + (f" (контрольный проход {_round+1})" if _round else ""))

    if cancelled_total:
        logging.warning(f"[GRID] {symbol} {position_side}: снято {cancelled_total}; "
                        f"если что-то осталось — дубли уберёт следующая сверка")
    return cancelled_total


async def get_positions_for_symbol(ws_api_connection, symbol: str):
    """Позиции сторон LONG/SHORT. None = запрос не удался (НЕ "позиций нет")."""
    data = await _ws_call(
        lambda: ws_api_connection.position_information_v2(
            symbol=symbol, recv_window=5000),
        f"position_information_v2({symbol})")
    if data is None:
        return None
    result = {"LONG": None, "SHORT": None}
    items = data.result if data.result else []
    for item in items:
        if item.symbol == symbol and item.position_side in ("LONG", "SHORT"):
            entry_price_str = item.entry_price
            position_amt_str = item.position_amt
            if entry_price_str and position_amt_str:
                position_amt = Decimal(position_amt_str)
                if position_amt != Decimal("0"):
                    result[item.position_side] = {
                        "entry_price": Decimal(entry_price_str),
                        "position_amt": position_amt,
                    }
    return result


async def get_available_balance(ws_api_connection):
    """Доступный USDT. None = запрос не удался (раньше возвращался 0
    и бот вечно писал "per level 0.00 -> CANNOT place")."""
    data = await _ws_call(
        lambda: ws_api_connection.futures_account_balance_v2(recv_window=5000),
        "futures_account_balance_v2")
    if data is None:
        return None
    items = data.result if data.result else []
    for item in items:
        if item.asset == "USDT" and item.available_balance is not None:
            return Decimal(item.available_balance)
    logging.warning("USDT not found in futures_account_balance_v2 response")
    return Decimal("0")


def compute_sl_trigger(symbol: str, anchor: Decimal, tick_size: Decimal,
                       position_side: str) -> str:
    """Катастрофический SL: за пределами коридора (band+pad) от ЯКОРЯ."""
    gp = grid_params(symbol)
    trigger_dist = gp["band"] + Decimal(SL_PAD_PERCENT) / Decimal("100")
    if position_side == "LONG":
        trigger = anchor * (Decimal("1") - trigger_dist)
        side = NewAlgoOrderSideEnum["SELL"].value
        ps = NewAlgoOrderPositionSideEnum["LONG"].value
    else:
        trigger = anchor * (Decimal("1") + trigger_dist)
        side = NewAlgoOrderSideEnum["BUY"].value
        ps = NewAlgoOrderPositionSideEnum["SHORT"].value
    trigger_str = round_price(trigger, tick_size)
    logging.info(f"SL trigger {symbol} {position_side}: anchor={anchor} "
                 f"dist={trigger_dist*100:.0f}% trigger={trigger_str}")
    return trigger_str


async def place_stop_loss(ws_api_connection, symbol: str, position_side: str,
                          trigger_price: str) -> int:
    """STOP_MARKET closePosition (страховка от смерти бота; см. исходный бот)."""
    if position_side == "LONG":
        side = NewAlgoOrderSideEnum["SELL"].value
        ps = NewAlgoOrderPositionSideEnum["LONG"].value
    else:
        side = NewAlgoOrderSideEnum["BUY"].value
        ps = NewAlgoOrderPositionSideEnum["SHORT"].value
    try:
        response = await ws_api_connection.new_algo_order(
            algo_type="CONDITIONAL",
            symbol=symbol,
            side=side,
            type="STOP_MARKET",
            position_side=ps,
            trigger_price=float(trigger_price),
            close_position="true",
            working_type=NewAlgoOrderWorkingTypeEnum["MARK_PRICE"].value,
            price_protect="true",
            new_order_resp_type="ACK",
            recv_window=5000,
        )
        data = response.data()
        result = getattr(data, "result", None)
        algo_id = result.algo_id if result and result.algo_id else 0
        logging.info(f"STOP_MARKET placed: algoId={algo_id} {symbol} {position_side} "
                     f"trigger={trigger_price}")
        return algo_id
    except (ClientError, BadRequestError) as e:
        # -4015: уже есть такой ордер — не ошибка
        if "-4015" in str(e) or "Duplicate" in str(e):
            logging.info(f"SL already exists for {symbol} {position_side}")
            return -1
        if _is_timestamp_error(e):
            flag_time_resync(f"new_algo_order: -1021")
            _resync_now_if_possible()
        logging.error(f"new_algo_order STOP_MARKET error: {e}")
        return 0
    except Exception as e:
        if _is_timestamp_error(e):
            flag_time_resync(f"new_algo_order STOP_MARKET: -1021")
            _resync_now_if_possible()
        if _is_transport_error(e):
            _signal_ws_api_death(f"new_algo_order STOP_MARKET: {e}")
        else:
            logging.error(f"new_algo_order STOP_MARKET error: {e}")
        return 0


async def cancel_algo_sl(client, symbol: str, algo_id) -> bool:
    """Снять SL-алго ордер. Best effort: если в SDK нет метода — просто лог."""
    try:
        response = client.rest_api.cancel_algo_order(
            symbol=symbol, algo_id=algo_id, recv_window=5000)
        logging.info(f"SL cancelled: algoId={algo_id} {symbol}")
        return True
    except AttributeError:
        logging.warning("rest_api.cancel_algo_order отсутствует в SDK — "
                        "устаревший SL не снят (не критично, health check заменит)")
        return False
    except Exception as e:
        # -4124: не существует / уже сработал
        if "-4124" in str(e) or "does not exist" in str(e):
            return True
        logging.warning(f"cancel_algo_order({algo_id}): {e}")
        return False


async def place_level_take_profit(ws_api_connection, symbol: str, position_side: str,
                                  entry_price: Decimal, qty_str: str,
                                  tp_price: Decimal, tick_size: Decimal,
                                  step_size: Decimal) -> int:
    """TP одного лота: лимитка GTC на шаг ближе к якорю.

    entry_price: уровень, где открылся лот. tp_price = entry*(1±step).
    """
    if position_side == "LONG":
        side = NewOrderSideEnum["SELL"].value
        ps = NewOrderPositionSideEnum["LONG"].value
    else:
        side = NewOrderSideEnum["BUY"].value
        ps = NewOrderPositionSideEnum["SHORT"].value
    tp_price_str = round_price(tp_price, tick_size)
    tp_qty_str = round_quantity(Decimal(qty_str), step_size)
    try:
        response = await ws_api_connection.new_order(
            symbol=symbol,
            side=side,
            type="LIMIT",
            time_in_force="GTC",
            position_side=ps,
            quantity=float(tp_qty_str),
            price=float(tp_price_str),
            new_order_resp_type="ACK",
            recv_window=5000,
        )
        data = response.data()
        result = getattr(data, "result", None)
        order_id = result.order_id if result and result.order_id else 0
        logging.info(f"[TP] {symbol} {position_side} level TP placed: id={order_id} "
                     f"@ {tp_price_str} x {tp_qty_str} (entry {entry_price})")
        return order_id
    except (ClientError, BadRequestError) as e:
        # дубликат по цене (уже есть TP на этом уровне) — не трагедия
        if "-4015" in str(e) or "Duplicate" in str(e):
            logging.info(f"[TP] {symbol} {position_side} duplicate — уже стоит")
            return -1
        if _is_timestamp_error(e):
            flag_time_resync(f"place TP: -1021")
            _resync_now_if_possible()
        logging.error(f"[TP] place error {symbol} {position_side}: {e}")
        return 0
    except Exception as e:
        if _is_timestamp_error(e):
            flag_time_resync(f"place TP: -1021")
            _resync_now_if_possible()
        if _is_transport_error(e):
            _signal_ws_api_death(f"new_order TP: {e}")
        else:
            logging.error(f"[TP] place error {symbol} {position_side}: {e}")
        return 0


async def market_close_position(ws_api_connection, symbol: str, position_side: str,
                                qty_str: str) -> int:
    """Закрыть позицию стороны по рынку (taker)."""
    if position_side == "LONG":
        side = NewOrderSideEnum["SELL"].value
        ps = NewOrderPositionSideEnum["LONG"].value
    else:
        side = NewOrderSideEnum["BUY"].value
        ps = NewOrderPositionSideEnum["SHORT"].value
    try:
        response = await ws_api_connection.new_order(
            symbol=symbol,
            side=side,
            type="MARKET",
            position_side=ps,
            quantity=float(qty_str),
            new_order_resp_type="ACK",
            recv_window=5000,
        )
        data = response.data()
        result = getattr(data, "result", None)
        order_id = result.order_id if result and result.order_id else 0
        logging.info(f"[CLOSE] market close {symbol} {position_side} qty={qty_str} id={order_id}")
        return order_id
    except (ClientError, BadRequestError) as e:
        if _is_timestamp_error(e):
            flag_time_resync(f"market close: -1021")
            _resync_now_if_possible()
        logging.error(f"[CLOSE] market close {symbol} {position_side}: {e}")
        return 0
    except Exception as e:
        if _is_timestamp_error(e):
            flag_time_resync(f"market close: -1021")
            _resync_now_if_possible()
        if _is_transport_error(e):
            _signal_ws_api_death(f"market close: {e}")
        else:
            logging.error(f"[CLOSE] market close {symbol} {position_side}: {e}")
        return 0


async def cancel_tp_order(ws_api_connection, symbol: str, order_id: int) -> bool:
    try:
        response = await ws_api_connection.cancel_order(
            symbol=symbol, order_id=order_id, recv_window=5000)
        logging.info(f"[TP] cancelled: id={order_id} {symbol}")
        return True
    except Exception as e:
        if "-2011" in str(e) or "Unknown order" in str(e):
            return True
        if _is_timestamp_error(e):
            flag_time_resync(f"cancel_order (TP {order_id}): -1021")
            _resync_now_if_possible()
        if _is_transport_error(e):
            _signal_ws_api_death(f"cancel_order (TP {order_id}): {e}")
        else:
            logging.warning(f"cancel_order {order_id}: {e}")
        return False


# =========================================================================
# API Error Handling with Retry (из исходного бота)
# =========================================================================
async def retry_api_call(coro_func, max_retries=3, base_delay=1.0,
                         operation_name="API call", verify_already_placed=None):
    for attempt in range(max_retries):
        try:
            result = await coro_func()
            if result:
                return result
            if attempt < max_retries - 1:
                if verify_already_placed:
                    try:
                        if await verify_already_placed():
                            logging.info(f"[RETRY] {operation_name}: already exists, skip")
                            return 0
                    except Exception as e:
                        logging.warning(f"[RETRY] {operation_name}: verify failed: {e}")
                delay = base_delay * (2 ** attempt)
                logging.warning(f"[RETRY] {operation_name}: attempt {attempt+1}/{max_retries} "
                                f"failed, retrying in {delay:.1f}s")
                await asyncio.sleep(delay)
            else:
                logging.error(f"[RETRY] {operation_name}: all attempts failed")
                return result
        except TooManyRequestsError as e:
            if attempt < max_retries - 1:
                await asyncio.sleep(base_delay * 4)
            else:
                logging.error(f"[RETRY] {operation_name}: rate limited, exhausted")
                return 0
        except (ServerError, NetworkError) as e:
            if attempt < max_retries - 1:
                delay = base_delay * (2 ** attempt)
                logging.warning(f"[RETRY] {operation_name}: {type(e).__name__}: {e}")
                await asyncio.sleep(delay)
            else:
                logging.error(f"[RETRY] {operation_name}: exhausted")
                return 0
        except (BadRequestError, ClientError) as e:
            if _is_timestamp_error(e):
                # -1021 не "постоянная" ошибка: пересинхронизируем часы и повторяем
                flag_time_resync(f"{operation_name}: -1021")
                _resync_now_if_possible()
                if attempt < max_retries - 1:
                    await asyncio.sleep(1.5)
                    continue
                logging.error(f"[RETRY] {operation_name}: -1021 даже после пересинхронизации")
                return 0
            logging.error(f"[RETRY] {operation_name}: permanent: {e}")
            return 0
        except Exception as e:
            if attempt < max_retries - 1:
                delay = base_delay * (2 ** attempt)
                logging.warning(f"[RETRY] {operation_name}: {e}")
                await asyncio.sleep(delay)
            else:
                logging.error(f"[RETRY] {operation_name}: exhausted")
                return 0
    return 0


def _make_verify_sl_exists(client, symbol: str, position_side: str):
    async def verify():
        try:
            response = client.rest_api.current_all_algo_open_orders(
                symbol=symbol, recv_window=5000)
            data = response.data()
            for item in data:
                if (item.symbol == symbol
                        and item.position_side == position_side
                        and item.order_type == "STOP_MARKET"):
                    return True
        except Exception as e:
            logging.warning(f"verify SL {symbol} {position_side}: {e}")
        return False
    return verify


# =========================================================================
# Recovery / placement (единая функция для старта и реконнекта)
# =========================================================================
def _side_orders(open_orders, position_side):
    """Разложить открытые ордера стороны на grid (GTX same-side) и TP (GTC opposite)."""
    grid_side = "BUY" if position_side == "LONG" else "SELL"
    tp_side = "SELL" if position_side == "LONG" else "BUY"
    grid, tps = [], []
    for o in open_orders:
        if o.position_side != position_side:
            continue
        if o.status in ("CANCELED", "EXPIRED", "EXPIRED_IN_MATCH"):
            continue
        if (o.type == "LIMIT" and getattr(o, "time_in_force", "") == "GTX"
                and o.side == grid_side):
            grid.append(o)
        elif (o.type == "LIMIT" and getattr(o, "time_in_force", "") == "GTC"
                and o.side == tp_side):
            tps.append(o)
    return grid, tps


def _fit_anchor(obs_by_side, step, K):
    """Подобрать якорь к наблюдаемым ценам уровней обеих сторон.

    Цены уровней стороны LONG: anchor*(1-i*step), SHORT: anchor*(1+i*step),
    i=1..K; соседние уровни отстоят на anchor*step. Кандидаты порождаются
    каждым наблюдением (каким уровнем оно могло быть), каждый кандидат
    оценивается на решётках ОБОИХ сторон: считаем совпадения (в пределах
    четверти шага) и сумму отклонений. Побеждает максимум совпадений, при
    равенстве — минимальная сумма отклонений.

    Почему так: раньше якорь получался делением цены ближайшего ордера на
    (1-step) — т.е. молча считалось, что ближайший ордер это уровень #1.
    Если верхние уровни уже исполнены (стоят TP-лоты), ошибка доходила до
    целых шагов, и вся геометрия сетки ехала. Подбор по решётке устойчив
    к любому набору живых ордеров и TP-лотов.

    Возвращает Decimal-якорь или None (меньше 2 совпадений — не по чему).
    """
    cand_set = []
    for ps, obs in obs_by_side.items():
        for p in obs:
            if p is None:
                continue
            for i in range(1, K + 1):
                if ps == "LONG":
                    base = Decimal("1") - step * Decimal(i)
                else:
                    base = Decimal("1") + step * Decimal(i)
                if base > 0:
                    cand_set.append(p / base)
    if not cand_set:
        return None

    best_key, best_anchor = None, None
    for cand in cand_set:
        d = cand * step
        if d <= 0:
            continue
        count = 0
        residual = Decimal("0")
        for ps, obs in obs_by_side.items():
            for q in obs:
                if q is None:
                    continue
                s = ((cand - q) if ps == "LONG" else (q - cand)) / d
                k = s.to_integral_value()
                if 1 <= k <= K and abs(s - k) <= Decimal("0.25"):
                    count += 1
                    residual += abs(s - k)
                else:
                    residual += Decimal("1")
        key = (count, -residual)
        if best_key is None or key > best_key:
            best_key, best_anchor = key, cand
    if best_key is None or best_key[0] < 2:
        return None
    return best_anchor


async def _dedupe_side_grid(client, symbol, position_side, grid_orders,
                            anchor, gp, tick_size, occupied_prices=None):
    """Снять лишние grid-ордера стороны: дубли в слоте, ордера вне слотов,
    ордера на слотах, занятых открытыми TP-лотами.

    Слот i = цена уровня i от якоря; ордер принадлежит слоту, если его цена
    в пределах допуска (четверть шага) от цены слота. В слоте оставляем
    ордер, ближайший к расчётной цене уровня (при равенстве — старейший по
    id). Благодаря этому recovery идемпотентен: сколько бы раз он ни
    выполнялся, на каждом слоте остаётся ровно один ордер (или ни одного,
    если слот занят TP-лотом).

    Возвращает (kept_orders, n_cancelled).
    """
    if not grid_orders:
        return grid_orders, 0
    step = gp["step"]
    K = gp["K"]
    occupied_prices = occupied_prices or []
    desired = [Decimal(round_price(level_price(anchor, step, i, position_side), tick_size))
               for i in range(1, K + 1)]

    slot_map, orphans = {}, []
    for o in grid_orders:
        p = Decimal(str(o.price))
        best_dp, best_d = None, None
        for dp in desired:
            d = abs(p - dp)
            if best_d is None or d < best_d:
                best_dp, best_d = dp, d
        if best_dp is not None and best_d <= _slot_tolerance(best_dp, step, tick_size):
            slot_map.setdefault(best_dp, []).append(o)
        else:
            orphans.append(o)

    kept, cancel_ids = [], []
    for dp, orders in slot_map.items():
        orders.sort(key=lambda o: (abs(Decimal(str(o.price)) - dp), o.order_id))
        kept.append(orders[0])
        cancel_ids.extend(o.order_id for o in orders[1:])
    cancel_ids.extend(o.order_id for o in orphans)

    # grid-ордер на слоте, где уже открыт TP-лот, — лишний (уровень занят лотом)
    final_kept = []
    for o in kept:
        p = Decimal(str(o.price))
        if any(abs(p - q) <= _slot_tolerance(p, step, tick_size) for q in occupied_prices):
            cancel_ids.append(o.order_id)
        else:
            final_kept.append(o)
    kept = final_kept

    if not cancel_ids:
        return kept, 0

    logging.warning(f"[DEDUP] {symbol} {position_side}: лишних grid-ордеров "
                    f"{len(cancel_ids)} (дубли в слотах / вне слотов / под TP-лотами) — снимаю")
    cancelled = 0
    for batch_start in range(0, len(cancel_ids), 10):
        batch_ids = cancel_ids[batch_start:batch_start + 10]
        try:
            response = client.rest_api.cancel_multiple_orders(
                symbol=symbol, order_id_list=batch_ids)
            for item in response.data():
                code = getattr(item, "code", None)
                if code is not None and code not in (200, -2011):
                    logging.warning(f"  [DEDUP] cancel error: code={code} "
                                    f"msg={getattr(item, 'msg', '')}")
                else:
                    cancelled += 1
        except Exception as e:
            logging.error(f"[DEDUP] cancel_multiple_orders {symbol}: {e}")
    logging.info(f"[DEDUP] {symbol} {position_side}: снято {cancelled}/{len(cancel_ids)}, "
                 f"осталось ордеров сетки {len(kept)}")
    return kept, cancelled


async def recovery_and_place_symbol(client, ws_api_connection, symbol, sf,
                                    state, latest_prices, available_balance=None):
    """Восстановить/поставить сетку символа. Возвращает "ok" | "recenter" | "skip"."""
    gp = grid_params(symbol)
    step, band, K = gp["step"], gp["band"], gp["K"]
    tick = sf[symbol]["tick_size"]
    step_size = sf[symbol]["step_size"]
    min_notional = sf[symbol].get("min_notional", Decimal("0"))
    settings = SYMBOL_SETTINGS[symbol]
    leverage = settings["leverage"]

    # --- текущее состояние с биржи ---
    try:
        response = client.rest_api.current_all_open_orders(symbol=symbol, recv_window=5000)
        open_orders = response.data()
    except Exception as e:
        logging.error(f"[RECOVER] {symbol}: open orders: {e}")
        if _is_timestamp_error(e):
            flag_time_resync(f"[RECOVER] {symbol}: -1021")
            _resync_now_if_possible()
        return "skip"
    try:
        response = client.rest_api.current_all_algo_open_orders(symbol=symbol, recv_window=5000)
        algo_orders = response.data() or []
    except Exception as e:
        logging.error(f"[RECOVER] {symbol}: algo orders: {e}")
        if _is_timestamp_error(e):
            flag_time_resync(f"[RECOVER] {symbol} algo: -1021")
        algo_orders = []
    positions = await get_positions_for_symbol(ws_api_connection, symbol)
    if positions is None:
        # запрос позиций упал (например, -1021): считать "позиций нет" нельзя —
        # иначе бот поставил бы сетку поверх живых лотов. Откладываем.
        logging.warning(f"[RECOVER] {symbol}: позиции недоступны — сетка отложена на 60с")
        state["next_place_retry"][symbol] = time.time() + 60
        return "skip"

    sides_info = {}
    for ps in ("LONG", "SHORT"):
        grid, tps = _side_orders(open_orders, ps)
        pos = positions.get(ps)
        sl = None
        for a in algo_orders:
            if (getattr(a, "position_side", None) == ps
                    and getattr(a, "order_type", None) == "STOP_MARKET"):
                sl = a
                break
        sides_info[ps] = dict(grid=grid, tps=tps, pos=pos, sl=sl)

    # --- позиция без TP-лотов = битое состояние -> полный сброс ---
    for ps in ("LONG", "SHORT"):
        info = sides_info[ps]
        if info["pos"] and not info["tps"]:
            logging.warning(f"[RECOVER] {symbol} {ps}: позиция без TP -> recenter")
            return "recenter"

    # --- якорь: подбор по решётке уровней обеих сторон (grid + входы TP-лотов) ---
    obs_by_side = {}
    for ps in ("LONG", "SHORT"):
        grid, tps = sides_info[ps]["grid"], sides_info[ps]["tps"]
        obs = [Decimal(str(o.price)) for o in grid]
        for t in tps:
            tp_price = Decimal(str(t.price))
            if ps == "LONG":
                obs.append(tp_price / (Decimal("1") + step))
            else:
                obs.append(tp_price / (Decimal("1") - step))
        obs_by_side[ps] = obs
    anchor = _fit_anchor(obs_by_side, step, K)
    if anchor is None:
        if symbol not in latest_prices:
            logging.warning(f"[RECOVER] {symbol}: нет цены — skip")
            return "skip"
        anchor = Decimal(latest_prices[symbol])
    anchor = Decimal(round_price(anchor, tick))
    logging.info(f"[RECOVER] {symbol}: anchor={anchor} (step={step*100:.2f}% band=±{band*100:.0f}% K={K})")

    # --- объём уровня: от существующих ордеров, иначе пересчитать ---
    level_qty_str = None
    for ps in ("LONG", "SHORT"):
        info = sides_info[ps]
        if info["grid"]:
            src = (max(info["grid"], key=lambda o: Decimal(str(o.price))) if ps == "LONG"
                   else min(info["grid"], key=lambda o: Decimal(str(o.price))))
            level_qty_str = str(src.orig_qty)
            break
        if info["tps"] and level_qty_str is None:
            level_qty_str = str(info["tps"][0].orig_qty)
    if level_qty_str is None:
        if available_balance is None:
            available_balance = await get_available_balance(ws_api_connection)
        if available_balance is None:
            logging.warning(f"[RECOVER] {symbol}: баланс недоступен (биржа не ответила) "
                            f"— сетка отложена на 60с")
            state["next_place_retry"][symbol] = time.time() + 60
            return "skip"
        level_qty_str, _n, skipped = calculate_order_quantity(
            available_balance, symbol, leverage, anchor,
            step_size, sf[symbol].get("min_qty", Decimal("0")), min_notional, K)
        if skipped:
            logging.warning(f"[RECOVER] {symbol}: объём уровня ниже минимума — сетка не ставится")
            state["next_place_retry"][symbol] = time.time() + 60
            return "skip"

    # --- пересобрать level_tps из биржевых TP-ордеров ---
    for ps in ("LONG", "SHORT"):
        info = sides_info[ps]
        entries = []
        for t in info["tps"]:
            tp_price = Decimal(str(t.price))
            if ps == "LONG":
                entry = tp_price / (Decimal("1") + step)
            else:
                entry = tp_price / (Decimal("1") - step)
            entries.append({
                "order_id": t.order_id,
                "entry_price": Decimal(round_price(entry, tick)),
                "tp_price": tp_price,
                "qty_str": str(t.orig_qty),
            })
        state["level_tps"][(symbol, ps)] = entries
        if info["pos"]:
            state["position_cache"][(symbol, ps)] = info["pos"]
        else:
            state["position_cache"].pop((symbol, ps), None)

    # --- SL: пересоздать по якорю, если нет / не тот ---
    for ps in ("LONG", "SHORT"):
        info = sides_info[ps]
        expected = compute_sl_trigger(symbol, anchor, tick, ps)
        expected_dec = Decimal(expected)
        if info["pos"]:
            existing_dec = (Decimal(str(info["sl"].trigger_price))
                             if info["sl"] and info["sl"].trigger_price else None)
            if existing_dec is None:
                algo_id = await retry_api_call(
                    lambda: place_stop_loss(ws_api_connection, symbol, ps, expected),
                    operation_name=f"place SL {symbol} {ps}",
                    verify_already_placed=_make_verify_sl_exists(client, symbol, ps))
                state["sl_tracking"][(symbol, ps)] = algo_id
            elif abs(existing_dec - expected_dec) > tick:
                logging.warning(f"[RECOVER] {symbol} {ps}: SL не по якорю "
                                f"({existing_dec} vs {expected_dec}) -> заменить")
                if info["sl"]:
                    await cancel_algo_sl(client, symbol, info["sl"].algo_id)
                algo_id = await retry_api_call(
                    lambda: place_stop_loss(ws_api_connection, symbol, ps, expected),
                    operation_name=f"replace SL {symbol} {ps}")
                state["sl_tracking"][(symbol, ps)] = algo_id
            else:
                state["sl_tracking"][(symbol, ps)] = (info["sl"].algo_id if info["sl"] else 0)
        else:
            # позы нет — висящий SL не нужен
            if info["sl"]:
                await cancel_algo_sl(client, symbol, info["sl"].algo_id)
            state["sl_tracking"].pop((symbol, ps), None)

    # --- почистить дубли, затем поставить недостающие уровни ---
    for ps in ("LONG", "SHORT"):
        info = sides_info[ps]
        occupied = [e["entry_price"] for e in state["level_tps"].get((symbol, ps), [])]
        kept_grid, n_dup = await _dedupe_side_grid(
            client, symbol, ps, info["grid"], anchor, gp, tick, occupied)
        covered = [Decimal(str(o.price)) for o in kept_grid] + occupied
        current_mark = (Decimal(latest_prices[symbol])
                        if symbol in latest_prices else anchor)
        orders = build_grid_orders(symbol, anchor, current_mark, tick,
                                   level_qty_str, step_size, K, min_notional, ps,
                                   covered_prices=covered)
        if orders:
            place_orders_batched(client, symbol, orders)
        state["anchors"][(symbol, ps)] = anchor
        logging.info(f"[RECOVER] {symbol} {ps}: уровней на бирже {len(kept_grid)} "
                     f"(дублей снято {n_dup}), новых {len(orders)}, "
                     f"TP-лотов {len(info['tps'])}, "
                     f"поза {'%.4f' % info['pos']['position_amt'] if info['pos'] else 'flat'}")
    return "ok"


# =========================================================================
# Recenter: полный сброс и перестановка сеток символа
# =========================================================================
async def do_recenter(client, ws_api_connection, symbol, sf, state, latest_prices,
                      reason="band exit", skip_sides=frozenset()):
    """Снять всё по символу, закрыть позиции по рынку, переставить сетки.

    skip_sides: стороны, которые НЕ переставлять (заморозка crash-правила).
    """
    gp = grid_params(symbol)
    K = gp["K"]
    tick = sf[symbol]["tick_size"]
    step_size = sf[symbol]["step_size"]
    min_notional = sf[symbol].get("min_notional", Decimal("0"))

    logging.info(f"[RECENTER] {symbol}: {reason} -> полный сброс "
                 f"(skip_sides={skip_sides or '-'})")

    # 1. снять grid-ордера и TP-лоты обеих сторон
    for ps in ("LONG", "SHORT"):
        await cancel_grid_side(client, symbol, ps)
        for e in state["level_tps"].get((symbol, ps), []):
            if e.get("order_id"):
                await cancel_tp_order(ws_api_connection, symbol, e["order_id"])
        state["level_tps"][(symbol, ps)] = []
        state["pending_grid_fills"][(symbol, ps)] = []
        state["completed_tp_fills"][(symbol, ps)] = []
        state["sl_fired"].discard((symbol, ps))
        state["pos_zero_flag"].discard((symbol, ps))
        # снять висящий SL (позиции сейчас не будет)
        sl_id = state["sl_tracking"].pop((symbol, ps), None)
        if sl_id:
            await cancel_algo_sl(client, symbol, sl_id)

    # 2. закрыть позиции по рынку (если есть)
    positions = await get_positions_for_symbol(ws_api_connection, symbol)
    if positions is None:
        # ордера уже сняты, но состояние позиций неизвестно — закрывать вслепую
        # нельзя; следующая попытка через 60с дочитает и закроет как надо
        logging.warning(f"[RECENTER] {symbol}: позиции недоступны (биржа не ответила) "
                        f"— сетка отложена на 60с")
        state["anchors"].pop((symbol, "LONG"), None)
        state["anchors"].pop((symbol, "SHORT"), None)
        state["next_place_retry"][symbol] = time.time() + 60
        return
    for ps in ("LONG", "SHORT"):
        pos = positions.get(ps)
        if pos:
            qty_str = round_quantity(abs(pos["position_amt"]), step_size)
            if Decimal(qty_str) > 0:
                await retry_api_call(
                    lambda q=qty_str, p=ps: market_close_position(
                        ws_api_connection, symbol, p, q),
                    operation_name=f"market close {symbol} {ps}")
        state["position_cache"].pop((symbol, ps), None)

    # опоздавшие события заполнения (между cancel и market close) выкинуть
    for ps in ("LONG", "SHORT"):
        state["pending_grid_fills"][(symbol, ps)] = []
        state["completed_tp_fills"][(symbol, ps)] = []

    # 3. переставить сетки вокруг текущей цены
    if symbol not in latest_prices:
        logging.warning(f"[RECENTER] {symbol}: нет цены — откладываю")
        state["anchors"].pop((symbol, "LONG"), None)
        state["anchors"].pop((symbol, "SHORT"), None)
        state["next_place_retry"][symbol] = time.time() + 30
        return
    anchor = Decimal(latest_prices[symbol])
    anchor = Decimal(round_price(anchor, tick))

    balance = await get_available_balance(ws_api_connection)
    if balance is None:
        logging.warning(f"[RECENTER] {symbol}: баланс недоступен (биржа не ответила) "
                        f"— сетка отложена на 60с")
        state["anchors"].pop((symbol, "LONG"), None)
        state["anchors"].pop((symbol, "SHORT"), None)
        state["next_place_retry"][symbol] = time.time() + 60
        return
    level_qty_str, _n, skipped = calculate_order_quantity(
        balance, symbol, SYMBOL_SETTINGS[symbol]["leverage"], anchor,
        step_size, sf[symbol].get("min_qty", Decimal("0")), min_notional, K)
    if skipped:
        logging.warning(f"[RECENTER] {symbol}: объём ниже минимума — сетка отложена")
        state["anchors"].pop((symbol, "LONG"), None)
        state["anchors"].pop((symbol, "SHORT"), None)
        state["next_place_retry"][symbol] = time.time() + 60
        return

    for ps in ("LONG", "SHORT"):
        if ps in skip_sides:
            state["anchors"].pop((symbol, ps), None)
            continue
        orders = build_grid_orders(symbol, anchor, anchor, tick,
                                   level_qty_str, step_size, K, min_notional, ps)
        if orders:
            place_orders_batched(client, symbol, orders)
        state["anchors"][(symbol, ps)] = anchor
    logging.info(f"[RECENTER] {symbol}: обе сетки переставлены, якорь {anchor}")


# =========================================================================
# Periodic health check (SL по якорю; потерянные TP)
# =========================================================================
async def health_check(client, ws_api_connection, state, symbol_filters):
    """Раз в 60с: SL существует и по якорю; TP-лоты на месте."""
    for symbol in SYMBOLS:
        if symbol not in symbol_filters:
            continue
        # ключи anchors — кортежи (symbol, ps); проверять надо по сторонам,
        # иначе строка никогда не совпадает с кортежем и проверка всегда
        # заканчивалась continue (health_check молча не работал)
        if ((symbol, "LONG") not in state["anchors"]
                and (symbol, "SHORT") not in state["anchors"]):
            continue
        anchor = state["anchors"].get((symbol, "LONG")) or state["anchors"].get((symbol, "SHORT"))
        if anchor is None:
            continue
        gp = grid_params(symbol)
        tick = symbol_filters[symbol]["tick_size"]
        step_size = symbol_filters[symbol]["step_size"]

        try:
            response = client.rest_api.current_all_open_orders(symbol=symbol, recv_window=5000)
            open_orders = response.data()
        except Exception as e:
            logging.warning(f"[HEALTH] {symbol}: open orders: {e}")
            if _is_timestamp_error(e):
                flag_time_resync(f"[HEALTH] {symbol}: -1021")
                _resync_now_if_possible()
            continue
        try:
            response = client.rest_api.current_all_algo_open_orders(symbol=symbol, recv_window=5000)
            algo_orders = response.data() or []
        except Exception as e:
            algo_orders = []

        open_ids = {o.order_id for o in open_orders}

        # --- TP-лоты: ордер исчез? ---
        for ps in ("LONG", "SHORT"):
            entries = state["level_tps"].get((symbol, ps), [])
            survivors = []
            pos = state["position_cache"].get((symbol, ps))
            for e in entries:
                oid = e.get("order_id")
                if oid and oid in open_ids:
                    survivors.append(e)
                    continue
                # ордера нет: либо заполнился без события, либо снят кем-то
                if pos and abs(pos["position_amt"]) >= Decimal(e["qty_str"]) * Decimal("0.5"):
                    # позиция всё ещё держит этот лот -> перепоставить TP
                    new_id = await place_level_take_profit(
                        ws_api_connection, symbol, ps, e["entry_price"],
                        e["qty_str"], e["tp_price"], tick, step_size)
                    if new_id:
                        e["order_id"] = new_id
                        survivors.append(e)
                        continue
                # лот закрыт (TP исполнился тихо) -> круг замкнут, уровень свободен
                state["circles_count"][(symbol, ps)] = \
                    state["circles_count"].get((symbol, ps), 0) + 1
                await _regen_grid_order(client, symbol, ps, e, tick, step_size, gp)
            state["level_tps"][(symbol, ps)] = survivors

        # --- SL: по якорю и только при позиции ---
        for ps in ("LONG", "SHORT"):
            pos = state["position_cache"].get((symbol, ps))
            existing = None
            for a in algo_orders:
                if (getattr(a, "position_side", None) == ps
                        and getattr(a, "order_type", None) == "STOP_MARKET"):
                    existing = a
                    break
            expected = compute_sl_trigger(symbol, anchor, tick, ps)
            if pos:
                exp_dec = Decimal(expected)
                cur_dec = (Decimal(str(existing.trigger_price))
                           if existing and existing.trigger_price else None)
                if cur_dec is None:
                    algo_id = await retry_api_call(
                        lambda: place_stop_loss(ws_api_connection, symbol, ps, expected),
                        operation_name=f"health SL {symbol} {ps}",
                        verify_already_placed=_make_verify_sl_exists(client, symbol, ps))
                    state["sl_tracking"][(symbol, ps)] = algo_id
                elif abs(cur_dec - exp_dec) > tick:
                    if existing:
                        await cancel_algo_sl(client, symbol, existing.algo_id)
                    algo_id = await retry_api_call(
                        lambda: place_stop_loss(ws_api_connection, symbol, ps, expected),
                        operation_name=f"health replace SL {symbol} {ps}")
                    state["sl_tracking"][(symbol, ps)] = algo_id
            else:
                if existing:
                    await cancel_algo_sl(client, symbol, existing.algo_id)
                state["sl_tracking"].pop((symbol, ps), None)


async def _regen_grid_order(client, symbol, position_side, entry, tick, step_size, gp):
    """После замкнутого круга вернуть BUY/SELL-ордер на освободившийся уровень.

    Перед постановкой сверяемся с биржей: если в пределах допуска (четверть
    шага) уже стоит grid-ордер этого уровня — не ставим (анти-дубль).
    """
    grid_side = "BUY" if position_side == "LONG" else "SELL"
    price_str = round_price(entry["entry_price"], tick)
    qty_str = round_quantity(Decimal(entry["qty_str"]), step_size)
    step = gp["step"]
    price_dec = Decimal(price_str)

    try:
        response = client.rest_api.current_all_open_orders(
            symbol=symbol, recv_window=5000)
        for o in response.data():
            if (o.position_side == position_side and o.side == grid_side
                    and o.type == "LIMIT"
                    and getattr(o, "time_in_force", "") == "GTX"):
                if abs(Decimal(str(o.price)) - price_dec) <= _slot_tolerance(
                        price_dec, step, tick):
                    logging.info(f"[CIRCLE] {symbol} {position_side}: уровень {price_str} "
                                 f"уже стоит (id={o.order_id}) — не дублируем")
                    return
    except Exception as e:
        logging.warning(f"[CIRCLE] {symbol} {position_side}: проверка ордеров "
                        f"не удалась ({e}) — ставлю без проверки")

    order = PlaceMultipleOrdersBatchOrdersParameterInner(
        symbol=symbol,
        side=grid_side,
        position_side=position_side,
        type="LIMIT",
        time_in_force="GTX",
        quantity=qty_str,
        price=price_str,
        new_order_resp_type="ACK",
    )
    logging.info(f"[CIRCLE] {symbol} {position_side}: уровень {price_str} свободен "
                 f"-> ордер уровня ставится заново")
    place_orders_batched(client, symbol, [order])


# =========================================================================
# Chase: перенос якоря за ценой БЕЗ закрытия лотов (v3.0)
# =========================================================================
async def do_chase(client, ws_api_connection, symbol, sf, state, latest_prices,
                   ema_filters=None):
    """Цена ушла от якоря на CHASE_PCT% -> перенести якорь на текущую цену.

    Отличие от коридорного recenter: grid-ордера снимаются и ставятся
    заново вокруг новой цены, но позиции и TP-лоты НЕ закрываются —
    их TP стоят на ценах входа*(1±step) и доживают самостоятельно.
    Это главная правка по бэктесту: коридорный сброс тейкером съедал
    -$53 на $100 за 5 месяцев (хронический убыток при каждом выходе
    из коридора), chase на тех же данных дал +$58.
    """
    gp = grid_params(symbol)
    K = gp["K"]
    tick = sf[symbol]["tick_size"]
    step_size = sf[symbol]["step_size"]
    min_notional = sf[symbol].get("min_notional", Decimal("0"))
    chase_dist = Decimal(str(CHASE_PCT)) / Decimal("100")

    old_anchor = state["anchors"].get((symbol, "LONG")) or \
        state["anchors"].get((symbol, "SHORT"))
    anchor = Decimal(round_price(Decimal(latest_prices[symbol]), tick))

    # 1. снять grid-ордера обеих сторон (GTX), TP-лоты (GTC) не трогаем
    for ps in ("LONG", "SHORT"):
        await cancel_grid_side(client, symbol, ps)

    # 2. SL пересоздаётся по новому якорю (пока есть позиции)
    for ps in ("LONG", "SHORT"):
        pos = state["position_cache"].get((symbol, ps))
        if pos:
            old_trig = state["sl_tracking"].get((symbol, ps))
            if old_trig:
                await cancel_algo_sl(client, symbol, old_trig)
            trig = compute_sl_trigger(symbol, anchor, tick, ps)
            algo_id = await retry_api_call(
                lambda tr=trig: place_stop_loss(ws_api_connection, symbol, ps, tr),
                operation_name=f"chase replace SL {symbol} {ps}",
                verify_already_placed=_make_verify_sl_exists(client, symbol, ps))
            state["sl_tracking"][(symbol, ps)] = algo_id
        else:
            sl_id = state["sl_tracking"].pop((symbol, ps), None)
            if sl_id:
                await cancel_algo_sl(client, symbol, sl_id)

    # 3. переставить grid-уровни вокруг нового якоря (емкость уровня —
    #    от существующих живых ордеров и лотов, иначе от баланса)
    level_qty_str = None
    for ps in ("LONG", "SHORT"):
        for e in state["level_tps"].get((symbol, ps), []):
            level_qty_str = e["qty_str"]
            break
        if level_qty_str:
            break
    if level_qty_str is None:
        balance = await get_available_balance(ws_api_connection)
        if balance is None:
            logging.warning(f"[CHASE] {symbol}: баланс недоступен — сетка отложена на 60с")
            state["next_place_retry"][symbol] = time.time() + 60
            state["anchors"].pop((symbol, "LONG"), None)
            state["anchors"].pop((symbol, "SHORT"), None)
            return
        level_qty_str, _n, skipped = calculate_order_quantity(
            balance, symbol, SYMBOL_SETTINGS[symbol]["leverage"], anchor,
            step_size, sf[symbol].get("min_qty", Decimal("0")), min_notional, K)
        if skipped:
            logging.warning(f"[CHASE] {symbol}: объём ниже минимума — сетка отложена")
            state["next_place_retry"][symbol] = time.time() + 60
            state["anchors"].pop((symbol, "LONG"), None)
            state["anchors"].pop((symbol, "SHORT"), None)
            return

    for ps in ("LONG", "SHORT"):
        if ema_filters and symbol in ema_filters:
            ok = ema_filters[symbol].check_state()
            allowed = ok["long"] if ps == "LONG" else ok["short"]
            if not allowed:
                logging.info(f"[CHASE] {symbol} {ps}: сторона против EMA "
                             f"({ok['why']}) — сетка этой стороны не ставится")
                state["anchors"].pop((symbol, ps), None)
                continue
        orders = build_grid_orders(symbol, anchor, anchor, tick,
                                   level_qty_str, step_size, K, min_notional, ps)
        if orders:
            place_orders_batched(client, symbol, orders)
        state["anchors"][(symbol, ps)] = anchor

    logging.info(f"[CHASE] {symbol}: якорь {old_anchor} -> {anchor} "
                 f"(цена ушла на {CHASE_PCT}%), сетки переставлены, "
                 f"лоты и TP не тронуты")


# =========================================================================
# Main
# =========================================================================
async def main():
    rest_url, ws_api_url, ws_streams_url = get_urls()
    api_key, api_secret = get_api_keys()

    logging.info("Binance USDS-M Futures GRID v3.0 (dual, self-regenerating, "
                 "chase-anchor, EMA-side-filter, notional-sizing, anti-dup, time-sync)")
    logging.info(f"environment: {ENVIRONMENT} | REST: {rest_url}")
    for s in SYMBOLS:
        gp = grid_params(s)
        st = SYMBOL_SETTINGS[s]
        logging.info(f"  {s}: step {st['step_pct']}% band ±{st['band_pct']}% "
                     f"-> K={gp['K']} уровней/сторону, leverage {st['leverage']}x")

    # --- shared state (живёт через реконнекты) ---
    state = {
        "anchors": {},             # (sym, ps) -> Decimal
        "level_tps": {},           # (sym, ps) -> [{order_id, entry_price, tp_price, qty_str}]
        "pending_grid_fills": {},  # (sym, ps) -> [(price_str, qty_str, order_id)]
        "completed_tp_fills": {},  # (sym, ps) -> [(order_id, tp_price_str, qty_str)]
        "sl_fired": set(),         # (sym, ps)
        "pos_zero_flag": set(),    # (sym, ps)
        "position_cache": {},      # (sym, ps) -> {"entry_price","position_amt"}
        "sl_tracking": {},         # (sym, ps) -> algo_id
        "circles_count": {},       # (sym, ps) -> int
        "next_place_retry": {},    # sym -> ts
        "crash_freeze": {},        # (sym, ps) -> {"extreme": Decimal, "since": ts}
        "price_window": {},        # sym -> deque[(ts, Decimal)]
        "latest_prices": {},       # sym -> Decimal
    }

    # --- Configuration ---
    configuration_rest_api = ConfigurationRestAPI(
        api_key=api_key, api_secret=api_secret, base_path=rest_url,
        timeout=10000, retries=5, backoff=2000,
    )
    configuration_ws_api = ConfigurationWebSocketAPI(
        api_key=api_key, api_secret=api_secret, stream_url=ws_api_url,
        timeout=10000, reconnect_delay=3000, session_re_logon=True,
        return_rate_limits=True,
    )
    configuration_ws_streams = ConfigurationWebSocketStreams(
        stream_url=ws_streams_url, reconnect_delay=3000,
    )
    client = DerivativesTradingUsdsFutures(
        config_rest_api=configuration_rest_api,
        config_ws_api=configuration_ws_api,
        config_ws_streams=configuration_ws_streams,
    )

    # --- STEP 0: синхронизация часов с биржей (v2.2) ---
    # Часы ПК, спешащие > 1с, дают -1021 на каждом подписанном запросе.
    # Сверяемся ДО любых подписанных вызовов (баланс, позиции, ордера).
    _REST_CLIENT_REF[0] = client
    sync_ok = False
    for _try in range(5):
        if sync_server_time(client) is not None:
            sync_ok = True
            break
        logging.warning(f"[TIME] попытка {_try+1}/5 не удалась — жду 3с")
        await asyncio.sleep(3)
    if not sync_ok:
        logging.warning("[TIME] часы не сверены на старте — продолжаю с локальным "
                        "временем; синхронизация повторится в фоне")

    # --- STEP 1: exchange information (фильтры) ---
    symbol_filters = {}
    try:
        response = client.rest_api.exchange_information()
        data = response.data()
        if data and data.symbols:
            for symbol_info in data.symbols:
                if symbol_info.symbol in SYMBOLS:
                    tick_size = step_size = min_qty = min_notional = None
                    if symbol_info.filters:
                        for f in symbol_info.filters:
                            if f.filter_type == "PRICE_FILTER" and f.tick_size is not None:
                                tick_size = Decimal(f.tick_size)
                            if f.filter_type == "LOT_SIZE":
                                if f.step_size is not None:
                                    step_size = Decimal(f.step_size)
                                if f.min_qty is not None:
                                    min_qty = Decimal(f.min_qty)
                            if f.filter_type == "MIN_NOTIONAL" and f.notional is not None:
                                min_notional = Decimal(f.notional)
                    fd = {}
                    if tick_size is not None: fd["tick_size"] = tick_size
                    if step_size is not None: fd["step_size"] = step_size
                    if min_qty is not None: fd["min_qty"] = min_qty
                    if min_notional is not None: fd["min_notional"] = min_notional
                    if fd:
                        symbol_filters[symbol_info.symbol] = fd
                        logging.info(f"{symbol_info.symbol}: filters {fd}")
    except Exception as e:
        logging.error(f"exchange_information() error: {e}")

    for symbol in SYMBOLS:
        if symbol not in symbol_filters:
            logging.error(f"No filters for {symbol} — cannot run")
            return
        sf = symbol_filters[symbol]
        sf.setdefault("min_qty", Decimal("0"))
        sf.setdefault("min_notional", Decimal("0"))

    # --- STEP 2: WS API connection ---
    ws_api_connection = None
    try:
        ws_api_connection = await client.websocket_api.create_connection()
        logging.info("WS API connection established")
    except Exception as e:
        logging.error(f"websocket_api connection error: {e}")
    if ws_api_connection is None:
        logging.error("Failed to create WS API connection. Exiting.")
        return

    # --- STEP 3: position mode ---
    try:
        response = client.rest_api.get_current_position_mode()
        current_hedge = response.data().dual_side_position
        if current_hedge != HEDGE_MODE:
            client.rest_api.change_position_mode(
                dual_side_position="true" if HEDGE_MODE else "false")
        logging.info(f"Position mode: {'Hedge' if HEDGE_MODE else 'One-way'} OK")
    except (ClientError, BadRequestError) as e:
        if "No need to change" in str(e) or "-4046" in str(e):
            logging.info("Position mode already set")
        else:
            logging.error(f"position_mode error: {e}")
    except Exception as e:
        logging.error(f"position_mode error: {e}")

    # --- STEP 4: margin type + leverage per symbol ---
    for symbol in SYMBOLS:
        settings = SYMBOL_SETTINGS.get(symbol)
        if not settings:
            continue
        try:
            response = client.rest_api.symbol_configuration(symbol=symbol)
            current = next((i for i in response.data() if i.symbol == symbol), None)
            if current:
                if current.margin_type != settings["margin_type"]:
                    try:
                        client.rest_api.change_margin_type(
                            symbol=symbol,
                            margin_type=ChangeMarginTypeMarginTypeEnum[settings["margin_type"]].value)
                    except (ClientError, BadRequestError) as e:
                        if not ("No need to change" in str(e) or "-4028" in str(e)):
                            logging.error(f"{symbol} change_margin_type: {e}")
                if current.leverage != settings["leverage"]:
                    try:
                        client.rest_api.change_initial_leverage(
                            symbol=symbol, leverage=settings["leverage"])
                    except (ClientError, BadRequestError) as e:
                        if not ("No need to change" in str(e) or "-4046" in str(e)):
                            logging.error(f"{symbol} change_initial_leverage: {e}")
            logging.info(f"{symbol}: margin={settings['margin_type']} "
                         f"leverage={settings['leverage']}x OK")
        except Exception as e:
            logging.error(f"symbol_configuration({symbol}) error: {e}")

    # --- STEP 5: initial mark prices ---
    for symbol in SYMBOLS:
        try:
            response = client.rest_api.mark_price(symbol=symbol)
            mp_str = response.data().actual_instance.mark_price
            state["latest_prices"][symbol] = Decimal(mp_str)
            logging.info(f"{symbol} mark price: {mp_str}")
        except Exception as e:
            logging.error(f"mark_price({symbol}) error: {e}")
    if not state["latest_prices"]:
        logging.error("No mark prices — cannot place grid. Exiting.")
        return

    # --- EMA-фильтры по символам (v3.0) ---
    ema_filters = {}
    if EMA_FILTER_ENABLED:
        for symbol in SYMBOLS:
            ema_filters[symbol] = EmaSideFilter(EMA_SPAN_D)
            if symbol in state["latest_prices"]:
                ema_filters[symbol].update_and_check(
                    state["latest_prices"][symbol],
                    int(time.time() * 1000))
        logging.info(f"EMA-фильтр включён: span={EMA_SPAN_D} д "
                     f"(лонг выше EMA, шорт ниже; открытые лоты не трогаем)")

    # --- STEP 6: balance + начальная установка/восстановление сеток ---
    available_balance = None
    for _try in range(5):
        available_balance = await get_available_balance(ws_api_connection)
        if available_balance is not None:
            break
        logging.warning(f"Баланс недоступен (попытка {_try+1}/5) — жду 3с")
        await asyncio.sleep(3)
    if available_balance is None:
        logging.error("Не удалось получить баланс (WS API не отвечает). Выход.")
        return
    if available_balance <= Decimal("0"):
        logging.error("No available USDT balance. Exiting.")
        return
    logging.info(f"=== Available balance: {available_balance} USDT ===")

    # НАЧАЛЬНУЮ установку сеток здесь НЕ делаем (v2.1). Раньше здесь стояла
    # recovery-установка, а затем "синхронизация после (ре)коннекта" ниже
    # выполняла её ПОВТОРНО (~через 10 секунд) — из-за сдвига восстановленного
    # якоря на 1 тик ордера задваивались. Теперь единственная точка
    # установки/восстановления — синхронизация после подписки на стримы:
    # один раз за запуск/реконнект и уже ПОСЛЕ user data stream, так что ни
    # одно исполнение не проходит мимо бота.

    # --- STEP 7: listen key ---
    listen_key = None
    try:
        response = client.rest_api.start_user_data_stream()
        listen_key = response.data().listen_key
        logging.info(f"Listen key created: {listen_key}")
    except Exception as e:
        logging.error(f"start_user_data_stream() error: {e}")
    if not listen_key:
        logging.error("Cannot create listen key. Exiting.")
        return

    ws_reconnect_flag = [False]
    global _ws_reconnect_flag_ref
    _ws_reconnect_flag_ref = ws_reconnect_flag
    reconnect_delay = 5
    last_health_check = time.time()
    last_ws_update = [time.time()]

    # =====================================================================
    # Внешний цикл реконнектов (как в исходном боте)
    # =====================================================================
    while True:
        try:
            if ws_api_connection is None:
                try:
                    ws_api_connection = await client.websocket_api.create_connection()
                    logging.info("WS API connection re-established")
                except Exception as e:
                    logging.error(f"Failed to re-create WS API connection: {e}")
                    await asyncio.sleep(min(reconnect_delay, 60))
                    reconnect_delay = min(reconnect_delay * 2, 60)
                    continue

            ws_streams_connection = await client.websocket_streams.create_connection()

            def on_mark_price(data):
                symbol = data.s
                price_str = data.p
                if symbol and price_str:
                    price = Decimal(price_str)
                    state["latest_prices"][symbol] = price
                    last_ws_update[0] = time.time()
                    w = state["price_window"].setdefault(symbol, deque())
                    now = time.time()
                    w.append((now, price))
                    horizon = CRASH_WINDOW_MIN * 60 + 5
                    while w and w[0][0] < now - horizon:
                        w.popleft()
                    if symbol in ema_filters:
                        ema_filters[symbol].update_and_check(
                            price, int(time.time() * 1000))

            for symbol in SYMBOLS:
                stream = await ws_streams_connection.mark_price_stream(symbol=symbol.lower())
                stream.on("message", on_mark_price)
            logging.info("Mark price streams subscribed")

            def on_user_data(data):
                """ORDER_TRADE_UPDATE / ACCOUNT_UPDATE / listenKeyExpired (raw dict)."""
                if not isinstance(data, dict):
                    return
                last_ws_update[0] = time.time()
                event_type = data.get("e")

                if event_type == "ORDER_TRADE_UPDATE":
                    o = data.get("o")
                    if o is None:
                        return
                    symbol = o.get("s")
                    side = o.get("S")
                    ps = o.get("ps")
                    status = o.get("X")
                    otype = o.get("o")
                    tif = o.get("f")
                    order_id = o.get("i")
                    price = o.get("p")
                    qty = o.get("q")
                    rp = o.get("rp")
                    logging.info(
                        f"[ORDER] {symbol} {side} {ps} id={order_id} {otype}/{tif} "
                        f"{status} @ {price} x {qty} last={o.get('l')}@{o.get('L')} "
                        f"fee={o.get('n')} rp={rp} maker={o.get('m')}")

                    if symbol not in SYMBOLS or ps not in ("LONG", "SHORT"):
                        return

                    # --- заполнение уровня сетки (GTX LIMIT) ---
                    is_grid_fill = (
                        status == "FILLED"
                        and otype == "LIMIT" and tif == "GTX"
                        and ((ps == "LONG" and side == "BUY")
                             or (ps == "SHORT" and side == "SELL"))
                        and qty != "0"
                    )
                    # --- закрытие TP-лота (GTC LIMIT, противоположная сторона) ---
                    is_tp_fill = (
                        status == "FILLED"
                        and otype == "LIMIT" and tif == "GTC"
                        and ((ps == "LONG" and side == "SELL")
                             or (ps == "SHORT" and side == "BUY"))
                    )
                    # --- сработал катастрофический SL ---
                    is_sl_fill = (otype == "STOP_MARKET"
                                  and status in ("FILLED", "TRIGGERED"))

                    if is_grid_fill:
                        state["pending_grid_fills"].setdefault((symbol, ps), []).append(
                            (price, qty, order_id))
                        logging.info(f"[FILL] {symbol} {ps} уровень {price} x {qty} "
                                     f"-> в очереди на TP")

                    elif is_tp_fill:
                        state["completed_tp_fills"].setdefault((symbol, ps), []).append(
                            (order_id, price, qty))
                        logging.info(f"[TP-FILL] {symbol} {ps} TP {price} x {qty} "
                                     f"-> круг замыкается")

                    elif is_sl_fill:
                        state["sl_fired"].add((symbol, ps))
                        logging.warning(f"[SL] {symbol} {ps}: катастрофический SL "
                                        f"сработал @ {price} -> будет сброс сетки")

                elif event_type == "ACCOUNT_UPDATE":
                    a = data.get("a")
                    if a is None:
                        return
                    balances = a.get("B")
                    if balances:
                        for b in balances:
                            if b.get("a") == "USDT":
                                logging.info(f"  [BAL] wb={b.get('wb')} cw={b.get('cw')}")
                    positions = a.get("P") or []
                    for p in positions:
                        if p.get("s") in SYMBOLS and p.get("ps") in ("LONG", "SHORT"):
                            pa = p.get("pa")
                            amt = Decimal(pa) if pa else Decimal("0")
                            key = (p.get("s"), p.get("ps"))
                            if amt == Decimal("0"):
                                state["position_cache"].pop(key, None)
                                state["pos_zero_flag"].add(key)
                                logging.info(f"  [POS] {key[0]} {key[1]} закрыта")
                            else:
                                ep = p.get("ep")
                                state["position_cache"][key] = {
                                    "entry_price": Decimal(ep) if ep else Decimal("0"),
                                    "position_amt": amt,
                                }
                                logging.info(f"  [POS] {key[0]} {key[1]} amt={amt} entry={ep}")

                elif event_type == "listenKeyExpired":
                    logging.warning("[LISTEN_KEY_EXPIRED] — reconnect")
                    ws_reconnect_flag[0] = True
                else:
                    logging.info(f"[USER_DATA] {event_type}: {data}")

            user_stream = await ws_streams_connection.user_data(listen_key)
            user_stream.on("message", on_user_data)
            logging.info("User Data Stream subscribed")

            async def keepalive_listen_key():
                """Раз в 30 мин — продление listen key; по расписанию и по
                флагу -1021 — пересинхронизация часов с биржей (v2.2)."""
                last_time_resync = time.time()
                while True:
                    await asyncio.sleep(60)
                    now_ts = time.time()
                    try:
                        if now_ts - last_time_resync >= TIME_SYNC_INTERVAL_S:
                            sync_server_time(client)
                            last_time_resync = time.time()
                    except Exception as e:
                        logging.warning(f"[TIME] плановая синхронизация не удалась: {e}")
                    if int(now_ts) % (30 * 60) < 60:
                        try:
                            client.rest_api.keepalive_user_data_stream()
                            logging.info("Listen key keepalive sent")
                        except Exception as e:
                            if _is_timestamp_error(e):
                                flag_time_resync(f"keepalive: -1021")
                                _resync_now_if_possible()
                            logging.error(f"keepalive_user_data_stream() error: {e}")

            keepalive_task = asyncio.create_task(keepalive_listen_key())

            # синхронизация после (ре)коннекта — ЕДИНСТВЕННАЯ точка установки сеток
            for symbol in SYMBOLS:
                if symbol not in symbol_filters:
                    continue
                res = await recovery_and_place_symbol(
                    client, ws_api_connection, symbol, symbol_filters, state,
                    state["latest_prices"])
                if res == "recenter":
                    await do_recenter(client, ws_api_connection, symbol, symbol_filters,
                                      state, state["latest_prices"],
                                      reason="восстановление после реконнекта")
            last_ws_update[0] = time.time()

            # =============================================================
            # Главный цикл (1 раз в секунду)
            # =============================================================
            while True:
                await asyncio.sleep(1)

                # пересинхронизация часов, если где-то поймали -1021 (v2.2)
                maybe_resync(client)

                # данные реально идут — можно сбросить бэкофф реконнектов
                if reconnect_delay > 5 and time.time() - last_ws_update[0] < 15:
                    reconnect_delay = 5

                if ws_reconnect_flag[0]:
                    logging.warning("[RECONNECT] flag set — breaking main loop")
                    break

                ws_silence = time.time() - last_ws_update[0]
                if ws_silence > WATCHDOG_TIMEOUT:
                    logging.critical(f"[WATCHDOG] No WS data for {ws_silence:.0f}s — reconnect")
                    ws_reconnect_flag[0] = True
                    break

                # ---------- A. замкнутые круги: TP лота исполнен ----------
                for key in list(state["completed_tp_fills"].keys()):
                    queue = state["completed_tp_fills"].get(key) or []
                    if not queue:
                        continue
                    state["completed_tp_fills"][key] = []
                    symbol, ps = key
                    if symbol not in symbol_filters:
                        continue
                    gp = grid_params(symbol)
                    tick = symbol_filters[symbol]["tick_size"]
                    ssize = symbol_filters[symbol]["step_size"]
                    entries = state["level_tps"].setdefault(key, [])
                    for (oid, tp_price_str, qty_ev) in queue:
                        ent = next((e for e in entries if e.get("order_id") == oid), None)
                        if ent is None:
                            ent = next((e for e in entries
                                        if e["tp_price"] == Decimal(tp_price_str)), None)
                        if ent is None:
                            logging.warning(f"[TP-FILL] {symbol} {ps}: нет лота для "
                                            f"TP {tp_price_str} — пропуск")
                            continue
                        entries.remove(ent)
                        n = state["circles_count"].get(key, 0) + 1
                        state["circles_count"][key] = n
                        profit = (ent["tp_price"] - ent["entry_price"]) * Decimal(ent["qty_str"])
                        logging.info(f"[CIRCLE #{n}] {symbol} {ps}: {ent['entry_price']} -> "
                                     f"{ent['tp_price']} (~${profit:.2f} брутто)")
                        await _regen_grid_order(client, symbol, ps, ent, tick, ssize, gp)

                # ---------- B. заполнения уровней: поставить TP лота ----------
                for key in list(state["pending_grid_fills"].keys()):
                    queue = state["pending_grid_fills"].get(key) or []
                    if not queue:
                        continue
                    state["pending_grid_fills"][key] = []
                    symbol, ps = key
                    if symbol not in symbol_filters or symbol not in state["latest_prices"]:
                        # нет цены — вернуть в очередь
                        state["pending_grid_fills"][key].extend(queue)
                        continue
                    gp = grid_params(symbol)
                    step = gp["step"]
                    tick = symbol_filters[symbol]["tick_size"]
                    ssize = symbol_filters[symbol]["step_size"]
                    entries = state["level_tps"].setdefault(key, [])
                    retry_later = []
                    for (price_str, qty_str, oid) in queue:
                        entry_dec = Decimal(price_str)
                        qty_r = round_quantity(Decimal(qty_str), ssize)
                        if Decimal(qty_r) <= 0:
                            continue
                        if ps == "LONG":
                            tp = entry_dec * (Decimal("1") + step)
                        else:
                            tp = entry_dec * (Decimal("1") - step)
                        tp_str = round_price(tp, tick)
                        if any(e["tp_price"] == Decimal(tp_str) for e in entries):
                            logging.info(f"[TP] {symbol} {ps}: TP {tp_str} уже стоит — дубль")
                            continue
                        new_id = await retry_api_call(
                            lambda p=entry_dec, q=qty_r, t=Decimal(tp_str):
                                place_level_take_profit(
                                    ws_api_connection, symbol, ps, p, q, t, tick, ssize),
                            operation_name=f"place level TP {symbol} {ps}")
                        if new_id:
                            entries.append({
                                "order_id": new_id if new_id > 0 else None,
                                "entry_price": entry_dec,
                                "tp_price": Decimal(tp_str),
                                "qty_str": qty_r,
                            })
                        else:
                            retry_later.append((price_str, qty_str, oid))
                    if retry_later:
                        state["pending_grid_fills"][key].extend(retry_later)

                    # SL один на сторону (пока есть позиция)
                    if (state["position_cache"].get(key)
                            and key not in state["sl_tracking"]
                            and symbol in state["anchors"]):
                        anchor = state["anchors"].get(key) or state["anchors"].get(
                            (symbol, "SHORT" if ps == "LONG" else "LONG"))
                        if anchor:
                            trig = compute_sl_trigger(symbol, anchor, tick, ps)
                            algo_id = await retry_api_call(
                                lambda tr=trig: place_stop_loss(
                                    ws_api_connection, symbol, ps, tr),
                                operation_name=f"place SL {symbol} {ps}",
                                verify_already_placed=_make_verify_sl_exists(client, symbol, ps))
                            state["sl_tracking"][key] = algo_id

                # ---------- C. сбросы: SL / внешнее закрытие / коридор ----------
                for symbol in SYMBOLS:
                    if symbol not in symbol_filters or symbol not in state["latest_prices"]:
                        continue
                    price = state["latest_prices"][symbol]

                    # внешнее закрытие позиции при живых TP-лотах
                    for ps in ("LONG", "SHORT"):
                        key = (symbol, ps)
                        if key in state["pos_zero_flag"]:
                            if state["level_tps"].get(key):
                                logging.warning(f"[RESET] {symbol} {ps}: позиция закрыта "
                                                f"извне при живых TP -> сброс")
                                state["pos_zero_flag"].discard(key)
                                await do_recenter(client, ws_api_connection, symbol,
                                                  symbol_filters, state, state["latest_prices"],
                                                  reason="внешнее закрытие позиции")
                                break
                            state["pos_zero_flag"].discard(key)

                    if any((symbol, ps) in state["sl_fired"] for ps in ("LONG", "SHORT")):
                        await do_recenter(client, ws_api_connection, symbol,
                                          symbol_filters, state, state["latest_prices"],
                                          reason="SL сработал")
                        continue

                    # выход из коридора
                    gp = grid_params(symbol)
                    band = gp["band"]
                    chase_dist = Decimal(str(CHASE_PCT)) / Decimal("100")
                    for ps in ("LONG", "SHORT"):
                        a = state["anchors"].get((symbol, ps))
                        if a is None or (symbol, ps) in state["crash_freeze"]:
                            continue
                        # v3.0 chase: цена ушла от якоря на CHASE_PCT% ->
                        # переносим якорь на цену, сетки переставляем,
                        # лоты и TP НЕ закрываем (это и есть правка)
                        if CHASE_ENABLED and abs(price / a - Decimal("1")) >= chase_dist:
                            await do_chase(client, ws_api_connection, symbol,
                                           symbol_filters, state, state["latest_prices"],
                                           ema_filters)
                            break
                        if price >= a * (Decimal("1") + band) or price <= a * (Decimal("1") - band):
                            await do_recenter(client, ws_api_connection, symbol,
                                              symbol_filters, state, state["latest_prices"],
                                              reason=f"выход из коридора ±{band*100:.0f}%")
                            break

                    # v3.0 EMA-фильтр: сторона против тренда не держит
                    # grid-ордеров (лоты и TP живут; когда цена вернётся
                    # к EMA, секция E переставит сетку заново)
                    if EMA_FILTER_ENABLED and symbol in ema_filters:
                        ok = ema_filters[symbol].check_state()
                        for ps in ("LONG", "SHORT"):
                            key = (symbol, ps)
                            if key not in state["anchors"]:
                                continue
                            allowed = ok["long"] if ps == "LONG" else ok["short"]
                            if not allowed and key not in state["crash_freeze"]:
                                n_cancelled = await cancel_grid_side(
                                    client, symbol, ps)
                                if n_cancelled:
                                    logging.info(
                                        f"[EMA] {symbol} {ps}: сторона против EMA "
                                        f"({ok['why']}) — grid-ордера сняты "
                                        f"({n_cancelled}), лоты и TP живут")
                                    state["anchors"].pop(key, None)

                # ---------- D. правило пролива (если включено) ----------
                if CRASH_RULE_ENABLED:
                    crash_d = Decimal(str(CRASH_PERCENT)) / Decimal("100")
                    rec = Decimal(str(CRASH_RECOVERY_PERCENT)) / Decimal("100")
                    now = time.time()
                    for symbol in SYMBOLS:
                        if symbol not in symbol_filters or symbol not in state["latest_prices"]:
                            continue
                        w = state["price_window"].get(symbol)
                        if not w or len(w) < 5:
                            continue
                        price = state["latest_prices"][symbol]
                        hi = max(p for _, p in w)
                        lo = min(p for _, p in w)

                        # LONG страдает при проливе вниз
                        fz = state["crash_freeze"].get((symbol, "LONG"))
                        if fz is None:
                            if (state["anchors"].get((symbol, "LONG"))
                                    and price <= hi * (Decimal("1") - crash_d)):
                                logging.warning(f"[CRASH] {symbol}: пролив "
                                                f"-{CRASH_PERCENT}%/{CRASH_WINDOW_MIN}м -> сторона LONG на паузу")
                                await do_recenter(client, ws_api_connection, symbol,
                                                  symbol_filters, state, state["latest_prices"],
                                                  reason="пролив (LONG)", skip_sides={"LONG"})
                                state["crash_freeze"][(symbol, "LONG")] = {
                                    "extreme": price, "since": now}
                        else:
                            fz["extreme"] = min(fz["extreme"], price)
                            if (price >= fz["extreme"] * (Decimal("1") + rec)
                                    or now - fz["since"] > CRASH_CAP_HOURS * 3600):
                                del state["crash_freeze"][(symbol, "LONG")]
                                logging.info(f"[CRASH] {symbol}: отскок LONG — ставим сетку")
                                await _place_side_at(client, ws_api_connection, symbol,
                                                     "LONG", symbol_filters, state,
                                                     ema_filters)

                        # SHORT страдает при пампе вверх
                        fz = state["crash_freeze"].get((symbol, "SHORT"))
                        if fz is None:
                            if (state["anchors"].get((symbol, "SHORT"))
                                    and price >= lo * (Decimal("1") + crash_d)):
                                logging.warning(f"[CRASH] {symbol}: памп "
                                                f"+{CRASH_PERCENT}%/{CRASH_WINDOW_MIN}м -> сторона SHORT на паузу")
                                await do_recenter(client, ws_api_connection, symbol,
                                                  symbol_filters, state, state["latest_prices"],
                                                  reason="памп (SHORT)", skip_sides={"SHORT"})
                                state["crash_freeze"][(symbol, "SHORT")] = {
                                    "extreme": price, "since": now}
                        else:
                            fz["extreme"] = max(fz["extreme"], price)
                            if (price <= fz["extreme"] * (Decimal("1") - rec)
                                    or now - fz["since"] > CRASH_CAP_HOURS * 3600):
                                del state["crash_freeze"][(symbol, "SHORT")]
                                logging.info(f"[CRASH] {symbol}: откат SHORT — ставим сетку")
                                await _place_side_at(client, ws_api_connection, symbol,
                                                     "SHORT", symbol_filters, state,
                                                     ema_filters)

                # ---------- E. отложенная установка (после неудачного sizing) ----------
                now = time.time()
                for symbol in SYMBOLS:
                    if symbol not in symbol_filters or symbol not in state["latest_prices"]:
                        continue
                    has_l = ((symbol, "LONG") in state["anchors"]
                             or (symbol, "LONG") in state["crash_freeze"])
                    has_s = ((symbol, "SHORT") in state["anchors"]
                             or (symbol, "SHORT") in state["crash_freeze"])
                    if (not has_l and not has_s
                            and state.get("next_place_retry", {}).get(symbol, 0) <= now):
                        await do_recenter(client, ws_api_connection, symbol,
                                          symbol_filters, state, state["latest_prices"],
                                          reason="повторная установка")

                # ---------- F. статистика + health check ----------
                if now - last_health_check >= 60:
                    await health_check(client, ws_api_connection, state, symbol_filters)
                    tot = sum(state["circles_count"].values())
                    if tot:
                        logging.info(f"[STATS] кругов замкнуто: {tot} "
                                     f"({ {f'{s} {p}': n for (s, p), n in state['circles_count'].items()} })")
                    last_health_check = now

            # === реконнект (как в исходном боте) ===
            logging.info("[RECONNECT] Starting reconnection sequence...")
            if keepalive_task and not keepalive_task.done():
                keepalive_task.cancel()
                try:
                    await keepalive_task
                except asyncio.CancelledError:
                    pass
            if ws_streams_connection:
                try:
                    # close_session=False (v2.2): сессия живёт дальше, иначе
                    # внутренние реконнекты SDK падали с NoneType/Connector closed
                    await ws_streams_connection.close_connection(close_session=False)
                except Exception:
                    pass
                ws_streams_connection = None
            if ws_api_connection:
                try:
                    await ws_api_connection.close_connection(close_session=False)
                    logging.info("[RECONNECT] Old WS API connection closed")
                except Exception:
                    pass
                ws_api_connection = None
            try:
                client.rest_api.close_user_data_stream()
                logging.info("[RECONNECT] Old listen key closed")
            except Exception as e:
                logging.warning(f"[RECONNECT] close_user_data_stream: {e}")
            try:
                response = client.rest_api.start_user_data_stream()
                listen_key = response.data().listen_key
                logging.info(f"[RECONNECT] Fresh listen key: {listen_key}")
            except Exception as e:
                logging.error(f"[RECONNECT] start_user_data_stream: {e}")
                await asyncio.sleep(min(reconnect_delay, 60))
                reconnect_delay = min(reconnect_delay * 2, 60)
                continue
            ws_reconnect_flag[0] = False
            # reconnect_delay НЕ сбрасываем сразу: сброс произойдёт, когда
            # после реконнекта реально пойдут данные (см. главный цикл)
            logging.info("[RECONNECT] setup complete")
            continue

        except Exception as e:
            logging.error(f"[RECONNECT] WebSocket error: {e}")
            try:
                if ws_api_connection:
                    await ws_api_connection.close_connection(close_session=False)
            except Exception:
                pass
            ws_api_connection = None
            try:
                client.rest_api.close_user_data_stream()
            except Exception:
                pass
            try:
                response = client.rest_api.start_user_data_stream()
                listen_key = response.data().listen_key
            except Exception as e2:
                logging.error(f"[RECONNECT] start_user_data_stream: {e2}")
            ws_reconnect_flag[0] = False
            await asyncio.sleep(min(reconnect_delay, 60))
            reconnect_delay = min(reconnect_delay * 2, 60)
            continue


async def _place_side_at(client, ws_api_connection, symbol, ps, symbol_filters, state,
                         ema_filters=None):
    """Поставить одну сторону сетки вокруг текущей цены (после отскока).

    v3.0: если сторона против EMA-тренда — не ставить (лоты живут,
    сетка вернётся, когда цена развернётся к EMA).
    """
    if symbol not in symbol_filters or symbol not in state["latest_prices"]:
        return
    gp = grid_params(symbol)
    sf = symbol_filters[symbol]
    tick, ssize = sf["tick_size"], sf["step_size"]
    min_notional = sf.get("min_notional", Decimal("0"))
    anchor = Decimal(round_price(Decimal(state["latest_prices"][symbol]), tick))

    if ema_filters and symbol in ema_filters:
        ok = ema_filters[symbol].check_state()
        allowed = ok["long"] if ps == "LONG" else ok["short"]
        if not allowed:
            logging.info(f"[GRID] {symbol} {ps}: сторона против EMA ({ok['why']}) "
                         f"— сетка не ставится, ждём возврата к EMA")
            state["next_place_retry"][symbol] = time.time() + 60
            return

    balance = await get_available_balance(ws_api_connection)
    if balance is None:
        logging.warning(f"[GRID] {symbol} {ps}: баланс недоступен — сетка отложена на 60с")
        state["next_place_retry"][symbol] = time.time() + 60
        return
    level_qty_str, _n, skipped = calculate_order_quantity(
        balance, symbol, SYMBOL_SETTINGS[symbol]["leverage"], anchor,
        ssize, sf.get("min_qty", Decimal("0")), min_notional, gp["K"])
    if skipped:
        state["next_place_retry"][symbol] = time.time() + 60
        return
    orders = build_grid_orders(symbol, anchor, anchor, tick, level_qty_str,
                               ssize, gp["K"], min_notional, ps)
    if orders:
        place_orders_batched(client, symbol, orders)
    state["anchors"][(symbol, ps)] = anchor
    logging.info(f"[GRID] {symbol} {ps}: сетка поставлена, якорь {anchor}")


if __name__ == "__main__":
    asyncio.run(main())
