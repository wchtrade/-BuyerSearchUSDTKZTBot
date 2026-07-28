import asyncio
import aiohttp
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TOKEN = os.environ.get("ARBITRAGE_BOT_TOKEN", "")
CHAT_ID = None
MIN_MARGIN = 1.0
CURRENCIES = ["KZT"]
MIN_ORDERS = 10        # Минимум сделок у трейдера
MIN_COMPLETION = 0.90  # Минимум 90% завершённых сделок

# История сигналов
signal_history = []
stats = {"total_signals": 0, "best_margin": 0, "best_fiat": "", "scans": 0}

# ═══════════════════════════════════════════════
# BINANCE P2P
# ═══════════════════════════════════════════════
async def get_binance(session, trade_type, fiat):
    url = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
    try:
        async with session.post(url, json={
            "asset": "USDT", "fiat": fiat,
            "tradeType": trade_type, "page": 1, "rows": 10,
            "merchantCheck": False
        }, headers={"Content-Type": "application/json"},
        timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                ads = data.get("data", [])
                results = []
                for a in ads:
                    adv = a.get("adv", {})
                    adv_info = a.get("advertiser", {})
                    price = float(adv.get("price", 0))
                    orders = int(adv_info.get("monthOrderCount", 0))
                    completion = float(adv_info.get("monthFinishRate", 0))
                    nick = adv_info.get("nickName", "?")
                    min_amt = float(adv.get("minSingleTransAmount", 0))
                    max_amt = float(adv.get("dynamicMaxSingleTransAmount", 0))
                    payments = [m.get("identifier", "") for m in adv.get("tradeMethods", [])]
                    is_merchant = adv_info.get("userType", "") == "merchant"

                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": nick,
                            "orders": orders,
                            "completion": completion,
                            "min_amt": min_amt,
                            "max_amt": max_amt,
                            "payments": payments,
                            "is_merchant": is_merchant,
                            "exchange": "Binance",
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"Binance {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# KUCOIN P2P
# ═══════════════════════════════════════════════
async def get_kucoin(session, trade_type, fiat):
    url = "https://www.kucoin.com/_api/otc/ad/list"
    try:
        async with session.get(url, params={
            "currency": "USDT", "legal": fiat,
            "side": trade_type, "page": 1, "pageSize": 10,
            "status": "PUTUP"
        }, headers={"User-Agent": "Mozilla/5.0"},
        timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                items = data.get("data", {}).get("items", [])
                results = []
                for item in items:
                    price = float(item.get("floatPrice", 0) or item.get("price", 0))
                    orders = int(item.get("completedOrderQuantity", 0))
                    completion_str = item.get("completionRate", "0%").replace("%", "")
                    try:
                        completion = float(completion_str) / 100
                    except:
                        completion = 0
                    nick = item.get("nickName", "?")
                    min_amt = float(item.get("minOrderAmt", 0))
                    max_amt = float(item.get("maxOrderAmt", 0))
                    payments = item.get("payTypes", [])

                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": nick,
                            "orders": orders,
                            "completion": completion,
                            "min_amt": min_amt,
                            "max_amt": max_amt,
                            "payments": payments,
                            "is_merchant": False,
                            "exchange": "KuCoin",
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"KuCoin {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# HTX P2P
# ═══════════════════════════════════════════════
async def get_htx(session, trade_type, fiat):
    url = "https://otc-api.htx.com/v1/data/trade-market"
    side = 1 if trade_type == "BUY" else 2
    try:
        async with session.get(url, params={
            "coinId": 2, "currency": fiat.lower(),
            "tradeType": side, "currPage": 1,
            "payMethod": 0, "acceptOrder": 0,
            "online": 1, "range": 0
        }, headers={"User-Agent": "Mozilla/5.0"},
        timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                items = data.get("data", [])
                results = []
                for item in items[:10]:
                    price = float(item.get("price", 0))
                    orders = int(item.get("tradeMonthTimes", 0))
                    completion_str = str(item.get("orderCompleteRate", "0")).replace("%", "")
                    try:
                        completion = float(completion_str) / 100 if float(completion_str) > 1 else float(completion_str)
                    except:
                        completion = 0
                    nick = item.get("userName", "?")
                    min_amt = float(item.get("minTradeLimit", 0))
                    max_amt = float(item.get("maxTradeLimit", 0))

                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": nick,
                            "orders": orders,
                            "completion": completion,
                            "min_amt": min_amt,
                            "max_amt": max_amt,
                            "payments": [],
                            "is_merchant": False,
                            "exchange": "HTX",
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"HTX {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# ЛУЧШАЯ ЦЕНА С РЕЙТИНГОМ
# ═══════════════════════════════════════════════
async def get_best(session, trade_type, fiat, require_rating=True):
    all_ads = []
    b = await get_binance(session, trade_type, fiat)
    all_ads.extend(b)
    await asyncio.sleep(0.5)
    k = await get_kucoin(session, trade_type, fiat)
    all_ads.extend(k)
    await asyncio.sleep(0.5)
    h = await get_htx(session, trade_type, fiat)
    all_ads.extend(h)

    if not all_ads:
        return None

    # Фильтр по рейтингу
    rated = [a for a in all_ads if a["rating_ok"]] if require_rating else all_ads
    pool = rated if rated else all_ads

    if trade_type == "BUY":
        return min(pool, key=lambda x: x["price"])
    else:
        return max(pool, key=lambda x: x["price"])

# ═══════════════════════════════════════════════
# СКАНИРОВАНИЕ
# ═══════════════════════════════════════════════
async def scan_all(session):
    global stats
    stats["scans"] += 1
    results = []

    for fiat in CURRENCIES:
        try:
            buy_ad = await get_best(session, "BUY", fiat)
            sell_ad = await get_best(session, "SELL", fiat)

            if not buy_ad or not sell_ad:
                continue

            gross = ((sell_ad["price"] - buy_ad["price"]) / buy_ad["price"]) * 100
            net = gross - 0.6

            result = {
                "fiat": fiat,
                "buy": buy_ad,
                "sell": sell_ad,
                "gross": round(gross, 2),
                "net": round(net, 2),
                "profitable": net >= MIN_MARGIN,
                "time": datetime.now().strftime("%H:%M:%S")
            }
            results.append(result)

            # Обновить статистику
            if net > stats["best_margin"]:
                stats["best_margin"] = round(net, 2)
                stats["best_fiat"] = fiat

            await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"Scan {fiat}: {e}")

    return results

# ═══════════════════════════════════════════════
# ФОРМАТИРОВАНИЕ
# ═══════════════════════════════════════════════
def rating_stars(orders, completion):
    if orders >= 1000 and completion >= 0.98:
        return "⭐⭐⭐⭐⭐"
    elif orders >= 500 and completion >= 0.95:
        return "⭐⭐⭐⭐"
    elif orders >= 100 and completion >= 0.92:
        return "⭐⭐⭐"
    elif orders >= 50 and completion >= 0.90:
        return "⭐⭐"
    else:
        return "⭐"

def format_signal(r):
    buy = r["buy"]
    sell = r["sell"]
    profit_500 = round((sell["price"] - buy["price"]) * 500 * 0.994, 2)
    profit_1000 = round((sell["price"] - buy["price"]) * 1000 * 0.994, 2)
    buy_stars = rating_stars(buy["orders"], buy["completion"])
    sell_stars = rating_stars(sell["orders"], sell["completion"])
    buy_merchant = "👑 Мерчант" if buy.get("is_merchant") else ""
    sell_merchant = "👑 Мерчант" if sell.get("is_merchant") else ""
    buy_rating_warn = "" if buy["rating_ok"] else "⚠️ Низкий рейтинг\n"
    sell_rating_warn = "" if sell["rating_ok"] else "⚠️ Низкий рейтинг\n"
    buy_payments = " · ".join(buy["payments"][:3]) if buy["payments"] else "—"
    sell_payments = " · ".join(sell["payments"][:3]) if sell["payments"] else "—"

    return (
        f"🚨 *СИГНАЛ — {r['fiat']} | Маржа {r['net']}%*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📥 *КУПИТЬ USDT* ({buy['exchange']})\n"
        f"   Цена: `{buy['price']} {r['fiat']}`\n"
        f"   Продавец: {buy['nick']} {buy_merchant}\n"
        f"   Рейтинг: {buy_stars} | Сделок: {buy['orders']} | Успех: {round(buy['completion']*100)}%\n"
        f"   Лимит: {buy['min_amt']}–{buy['max_amt']} {r['fiat']}\n"
        f"   Оплата: {buy_payments}\n"
        f"   {buy_rating_warn}\n"
        f"📤 *ПРОДАТЬ USDT* ({sell['exchange']})\n"
        f"   Цена: `{sell['price']} {r['fiat']}`\n"
        f"   Покупатель: {sell['nick']} {sell_merchant}\n"
        f"   Рейтинг: {sell_stars} | Сделок: {sell['orders']} | Успех: {round(sell['completion']*100)}%\n"
        f"   Лимит: {sell['min_amt']}–{sell['max_amt']} {r['fiat']}\n"
        f"   Оплата: {sell_payments}\n"
        f"   {sell_rating_warn}\n"
        f"💰 *Расчёт прибыли:*\n"
        f"   500 USDT → ~{profit_500} {r['fiat']}\n"
        f"   1000 USDT → ~{profit_1000} {r['fiat']}\n\n"
        f"🛡 *Правила:*\n"
        f"   ✅ Жди реального зачисления в банке\n"
        f"   ✅ Имя отправителя = имя на бирже\n"
        f"   ❌ Не отпускай USDT по скрину\n\n"
        f"🕐 {r['time']} {datetime.now().strftime('%d.%m.%Y')}"
    )

def format_rates(results):
    text = f"📊 *КУРСЫ USDT — {datetime.now().strftime('%H:%M')}*\n"
    text += "Биржи: Binance · KuCoin · HTX\n"
    text += "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    if not results:
        return text + "Нет данных"
    for r in results:
        icon = "🟢" if r["profitable"] else "🔴"
        buy_stars = rating_stars(r["buy"]["orders"], r["buy"]["completion"])
        sell_stars = rating_stars(r["sell"]["orders"], r["sell"]["completion"])
        text += (
            f"{icon} *{r['fiat']}* — маржа *{r['net']}%*\n"
            f"  📥 `{r['buy']['price']}` ({r['buy']['exchange']}) {buy_stars}\n"
            f"  📤 `{r['sell']['price']}` ({r['sell']['exchange']}) {sell_stars}\n\n"
        )
    return text

def format_stats():
    return (
        f"📈 *СТАТИСТИКА БОТА*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🔍 Сканирований: *{stats['scans']}*\n"
        f"🚨 Сигналов отправлено: *{stats['total_signals']}*\n"
        f"🏆 Лучшая маржа: *{stats['best_margin']}%* ({stats['best_fiat']})\n"
        f"⚙️ Мин. маржа для сигнала: *{MIN_MARGIN}%*\n"
        f"👤 Мин. сделок трейдера: *{MIN_ORDERS}*\n"
        f"✅ Мин. % завершения: *{int(MIN_COMPLETION*100)}%*\n\n"
        f"🕐 {datetime.now().strftime('%H:%M:%S %d.%m.%Y')}"
    )

def format_top_traders(results):
    text = "🏆 *ТОП ТРЕЙДЕРЫ ПРЯМО СЕЙЧАС*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    all_ads = []
    for r in results:
        all_ads.append(("BUY", r["fiat"], r["buy"]))
        all_ads.append(("SELL", r["fiat"], r["sell"]))

    # Сортировка по количеству сделок
    all_ads.sort(key=lambda x: x[2]["orders"], reverse=True)

    seen = set()
    count = 0
    for side, fiat, ad in all_ads:
        if ad["nick"] in seen:
            continue
        seen.add(ad["nick"])
        stars = rating_stars(ad["orders"], ad["completion"])
        merchant = "👑" if ad.get("is_merchant") else ""
        text += (
            f"{stars} {merchant} *{ad['nick']}*\n"
            f"   Биржа: {ad['exchange']} | {fiat}\n"
            f"   Сделок: {ad['orders']} | Успех: {round(ad['completion']*100)}%\n"
            f"   Цена: `{ad['price']}` | {'Продаёт' if side=='BUY' else 'Покупает'}\n\n"
        )
        count += 1
        if count >= 8:
            break

    return text if count > 0 else text + "Нет данных"

HELP_TEXT = (
    "🤖 *USDT АРБИТРАЖ — Binance + KuCoin + HTX*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "/start — запустить мониторинг\n"
    "/scan — сканировать все биржи сейчас\n"
    "/rates — текущие курсы по всем валютам\n"
    "/best — лучшая возможность прямо сейчас\n"
    "/top — топ трейдеры по рейтингу\n"
    "/stats — статистика бота\n"
    "/safety — правила безопасности\n"
    "/setmargin X — изменить мин. маржу\n"
    "/setorders X — мин. сделок у трейдера\n"
    "/help — помощь\n\n"
    "Мониторинг каждые 5 минут автоматически.\n"
    "Только трейдеры с рейтингом ≥90% и ≥10 сделок."
)

SAFETY_TEXT = (
    "🛡 *ПРАВИЛА БЕЗОПАСНОСТИ*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "✅ ВСЕГДА:\n"
    "• Ждать реального зачисления в банке\n"
    "• Имя отправителя = имя на бирже\n"
    "• Работать только через escrow биржи\n"
    "• Выбирать трейдеров с рейтингом ⭐⭐⭐+\n\n"
    "❌ НИКОГДА:\n"
    "• Не отпускать USDT по скрину\n"
    "• Не принимать деньги от третьих лиц\n"
    "• Не работать через Telegram-обменники\n"
    "• Не делать сделки с новыми трейдерами (<10 сделок)\n\n"
    "⚠️ ЛИМИТЫ НА СТАРТЕ:\n"
    "• Неделя 1: 1 сделка/день, до 200 USDT\n"
    "• Неделя 2: до 2 сделок, до 500 USDT\n"
    "• После 20+ чистых сделок — масштабировать\n\n"
    "💀 Главный риск:\n"
    "Фальшивый платёж = потеря ВСЕЙ суммы"
)

# ═══════════════════════════════════════════════
# TELEGRAM API
# ═══════════════════════════════════════════════
async def send_message(session, text):
    if not CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    try:
        await session.post(url, json={
            "chat_id": CHAT_ID,
            "text": text,
            "parse_mode": "Markdown"
        }, timeout=aiohttp.ClientTimeout(total=10))
    except Exception as e:
        logger.error(f"Send error: {e}")

async def get_updates(session, offset=0):
    url = f"https://api.telegram.org/bot{TOKEN}/getUpdates"
    try:
        async with session.get(url, params={
            "offset": offset, "timeout": 25
        }, timeout=aiohttp.ClientTimeout(total=30)) as r:
            data = await r.json()
            return data.get("result", [])
    except:
        return []

# ═══════════════════════════════════════════════
# ОБРАБОТКА КОМАНД
# ═══════════════════════════════════════════════
async def handle_command(session, text):
    global MIN_MARGIN, MIN_ORDERS, MIN_COMPLETION
    parts = text.strip().split()
    cmd = parts[0].lower()

    if cmd == "/start":
        await send_message(session,
            f"✅ *Мониторинг запущен!*\n\n"
            f"Биржи: Binance · KuCoin · HTX\n"
            f"Валюты: {' · '.join(CURRENCIES)}\n"
            f"Мин. маржа: *{MIN_MARGIN}%*\n"
            f"Мин. рейтинг трейдера: *{MIN_ORDERS} сделок, {int(MIN_COMPLETION*100)}% успех*\n\n"
            + HELP_TEXT
        )

    elif cmd == "/scan":
        await send_message(session, "🔍 Сканирую Binance · KuCoin · HTX... подожди 60 сек")
        results = await scan_all(session)
        if not results:
            await send_message(session, "❌ Нет данных. Попробуй позже.")
            return
        profitable = [r for r in results if r["profitable"]]
        if profitable:
            stats["total_signals"] += len(profitable)
            await send_message(session, f"✅ Найдено *{len(profitable)}* прибыльных связок!")
            for r in profitable:
                await send_message(session, format_signal(r))
        else:
            best = max(results, key=lambda x: x["net"])
            await send_message(session,
                f"😔 Прибыльных связок нет.\n"
                f"Лучшая маржа: *{best['net']}%* ({best['fiat']})\n"
                f"Порог: *{MIN_MARGIN}%*\n\n"
                f"Продолжаю мониторинг каждые 5 минут."
            )

    elif cmd == "/rates":
        await send_message(session, "📊 Получаю курсы со всех бирж...")
        results = await scan_all(session)
        await send_message(session, format_rates(results))

    elif cmd == "/best":
        await send_message(session, "🏆 Ищу лучшую возможность...")
        results = await scan_all(session)
        if results:
            best = max(results, key=lambda x: x["net"])
            await send_message(session, format_signal(best))
        else:
            await send_message(session, "❌ Нет данных")

    elif cmd == "/top":
        await send_message(session, "🏆 Анализирую трейдеров...")
        results = await scan_all(session)
        await send_message(session, format_top_traders(results))

    elif cmd == "/stats":
        await send_message(session, format_stats())

    elif cmd == "/safety":
        await send_message(session, SAFETY_TEXT)

    elif cmd == "/help":
        await send_message(session, HELP_TEXT)

    elif cmd == "/setmargin":
        try:
            MIN_MARGIN = float(parts[1])
            await send_message(session, f"✅ Мин. маржа: *{MIN_MARGIN}%*")
        except:
            await send_message(session, "❌ Используй: `/setmargin 1.5`")

    elif cmd == "/setorders":
        try:
            MIN_ORDERS = int(parts[1])
            await send_message(session, f"✅ Мин. сделок трейдера: *{MIN_ORDERS}*")
        except:
            await send_message(session, "❌ Используй: `/setorders 50`")

# ═══════════════════════════════════════════════
# ОСНОВНЫЕ ЦИКЛЫ
# ═══════════════════════════════════════════════
async def polling_loop(session):
    global CHAT_ID
    offset = 0
    while True:
        try:
            updates = await get_updates(session, offset)
            for update in updates:
                offset = update["update_id"] + 1
                msg = update.get("message", {})
                if msg:
                    CHAT_ID = msg["chat"]["id"]
                    text = msg.get("text", "")
                    if text.startswith("/"):
                        await handle_command(session, text)
        except Exception as e:
            logger.error(f"Polling error: {e}")
        await asyncio.sleep(1)

async def monitor_loop(session):
    await asyncio.sleep(60)
    while True:
        if CHAT_ID:
            try:
                results = await scan_all(session)
                profitable = [r for r in results if r["profitable"]]
                if profitable:
                    stats["total_signals"] += len(profitable)
                    for r in profitable:
                        await send_message(session, format_signal(r))
                    logger.info(f"Signals sent: {len(profitable)}")
                else:
                    best_net = max((r["net"] for r in results), default=0)
                    logger.info(f"No signals. Best: {best_net:.2f}%")
            except Exception as e:
                logger.error(f"Monitor error: {e}")
        await asyncio.sleep(300)

async def main():
    if not TOKEN:
        logger.error("ARBITRAGE_BOT_TOKEN не установлен!")
        return
    logger.info("Бот v3.0 запущен — Binance + KuCoin + HTX + Rating")
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(
            polling_loop(session),
            monitor_loop(session)
        )

if __name__ == "__main__":
    asyncio.run(main())
