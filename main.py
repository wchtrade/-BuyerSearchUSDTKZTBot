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
MIN_ORDERS = 10
MIN_COMPLETION = 0.90

# Конфигурация бирж и валют
EXCHANGE_CONFIG = {
    "Binance": {"currencies": ["KZT"], "asset": "USDT"},
    "KuCoin":  {"currencies": ["RUB"], "asset": "USDT"},
    "HTX":     {"currencies": ["RUB"], "asset": "USDT"},
}

stats = {"total_signals": 0, "best_margin": 0, "best_fiat": "", "best_exchange": "", "scans": 0}

# ═══════════════════════════════════════════════
# BINANCE P2P — KZT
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
                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": adv_info.get("nickName", "?"),
                            "orders": orders,
                            "completion": completion,
                            "min_amt": float(adv.get("minSingleTransAmount", 0)),
                            "max_amt": float(adv.get("dynamicMaxSingleTransAmount", 0)),
                            "payments": [m.get("identifier", "") for m in adv.get("tradeMethods", [])],
                            "is_merchant": adv_info.get("userType", "") == "merchant",
                            "exchange": "Binance",
                            "fiat": fiat,
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"Binance {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# KUCOIN P2P — RUB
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
                    try:
                        completion = float(str(item.get("completionRate", "0%")).replace("%", "")) / 100
                    except:
                        completion = 0
                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": item.get("nickName", "?"),
                            "orders": orders,
                            "completion": completion,
                            "min_amt": float(item.get("minOrderAmt", 0)),
                            "max_amt": float(item.get("maxOrderAmt", 0)),
                            "payments": item.get("payTypes", []),
                            "is_merchant": False,
                            "exchange": "KuCoin",
                            "fiat": fiat,
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"KuCoin {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# HTX P2P — RUB
# ═══════════════════════════════════════════════
async def get_htx(session, trade_type, fiat):
    url = "https://otc-api.htx.com/v1/data/trade-market"
    side = 1 if trade_type == "BUY" else 2
    try:
        async with session.get(url, params={
            "coinId": 2, "currency": fiat.lower(),
            "tradeType": side, "currPage": 1,
            "payMethod": 0, "online": 1, "range": 0
        }, headers={"User-Agent": "Mozilla/5.0"},
        timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                items = data.get("data", [])
                results = []
                for item in items[:10]:
                    price = float(item.get("price", 0))
                    orders = int(item.get("tradeMonthTimes", 0))
                    try:
                        comp_raw = float(str(item.get("orderCompleteRate", "0")).replace("%",""))
                        completion = comp_raw / 100 if comp_raw > 1 else comp_raw
                    except:
                        completion = 0
                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": item.get("userName", "?"),
                            "orders": orders,
                            "completion": completion,
                            "min_amt": float(item.get("minTradeLimit", 0)),
                            "max_amt": float(item.get("maxTradeLimit", 0)),
                            "payments": [],
                            "is_merchant": False,
                            "exchange": "HTX",
                            "fiat": fiat,
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"HTX {trade_type} {fiat}: {e}")
    return []

# ═══════════════════════════════════════════════
# ПОЛУЧИТЬ ЛУЧШУЮ ЦЕНУ ПО БИРЖЕ И ВАЛЮТЕ
# ═══════════════════════════════════════════════
async def get_best(session, exchange, trade_type, fiat):
    if exchange == "Binance":
        ads = await get_binance(session, trade_type, fiat)
    elif exchange == "KuCoin":
        ads = await get_kucoin(session, trade_type, fiat)
    elif exchange == "HTX":
        ads = await get_htx(session, trade_type, fiat)
    else:
        return None

    if not ads:
        return None

    rated = [a for a in ads if a["rating_ok"]]
    pool = rated if rated else ads

    if trade_type == "BUY":
        return min(pool, key=lambda x: x["price"])
    else:
        return max(pool, key=lambda x: x["price"])

# ═══════════════════════════════════════════════
# СКАНИРОВАНИЕ — КАЖДАЯ БИРЖА СВОЯ ВАЛЮТА
# ═══════════════════════════════════════════════
async def scan_all(session):
    global stats
    stats["scans"] += 1
    results = []

    # Задания: (биржа, валюта, метка)
    tasks = [
        ("Binance", "KZT", "Binance KZT"),
        ("KuCoin",  "RUB", "KuCoin RUB"),
        ("HTX",     "RUB", "HTX RUB"),
    ]

    for exchange, fiat, label in tasks:
        try:
            buy_ad = await get_best(session, exchange, "BUY", fiat)
            await asyncio.sleep(0.5)
            sell_ad = await get_best(session, exchange, "SELL", fiat)
            await asyncio.sleep(0.5)

            if not buy_ad or not sell_ad:
                logger.info(f"{label}: нет данных")
                continue

            gross = ((sell_ad["price"] - buy_ad["price"]) / buy_ad["price"]) * 100
            net = gross - 0.6

            result = {
                "label": label,
                "exchange": exchange,
                "fiat": fiat,
                "buy": buy_ad,
                "sell": sell_ad,
                "gross": round(gross, 2),
                "net": round(net, 2),
                "profitable": net >= MIN_MARGIN,
                "time": datetime.now().strftime("%H:%M:%S")
            }
            results.append(result)

            if net > stats["best_margin"]:
                stats["best_margin"] = round(net, 2)
                stats["best_fiat"] = fiat
                stats["best_exchange"] = exchange

            logger.info(f"{label}: buy={buy_ad['price']} sell={sell_ad['price']} net={net:.2f}%")

        except Exception as e:
            logger.error(f"Scan {label}: {e}")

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
    buy_merchant = " 👑" if buy.get("is_merchant") else ""
    sell_merchant = " 👑" if sell.get("is_merchant") else ""
    buy_warn = "⚠️ Низкий рейтинг\n   " if not buy["rating_ok"] else ""
    sell_warn = "⚠️ Низкий рейтинг\n   " if not sell["rating_ok"] else ""
    buy_pay = " · ".join(buy["payments"][:3]) if buy["payments"] else "—"
    sell_pay = " · ".join(sell["payments"][:3]) if sell["payments"] else "—"

    return (
        f"🚨 *СИГНАЛ — {r['label']} | Маржа {r['net']}%*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📥 *КУПИТЬ USDT* ({r['exchange']})\n"
        f"   Цена: `{buy['price']} {r['fiat']}`\n"
        f"   Продавец: {buy['nick']}{buy_merchant}\n"
        f"   {buy_stars} | Сделок: {buy['orders']} | Успех: {round(buy['completion']*100)}%\n"
        f"   Лимит: {buy['min_amt']}–{buy['max_amt']} {r['fiat']}\n"
        f"   Оплата: {buy_pay}\n"
        f"   {buy_warn}\n"
        f"📤 *ПРОДАТЬ USDT* ({r['exchange']})\n"
        f"   Цена: `{sell['price']} {r['fiat']}`\n"
        f"   Покупатель: {sell['nick']}{sell_merchant}\n"
        f"   {sell_stars} | Сделок: {sell['orders']} | Успех: {round(sell['completion']*100)}%\n"
        f"   Лимит: {sell['min_amt']}–{sell['max_amt']} {r['fiat']}\n"
        f"   Оплата: {sell_pay}\n"
        f"   {sell_warn}\n"
        f"💰 *Расчёт прибыли:*\n"
        f"   500 USDT → ~{profit_500} {r['fiat']}\n"
        f"   1000 USDT → ~{profit_1000} {r['fiat']}\n\n"
        f"🛡 Жди зачисления · Проверь имя\n"
        f"🕐 {r['time']} {datetime.now().strftime('%d.%m.%Y')}"
    )

def format_rates(results):
    text = (
        f"📊 *КУРСЫ USDT — {datetime.now().strftime('%H:%M')}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
    )
    if not results:
        return text + "Нет данных"
    for r in results:
        icon = "🟢" if r["profitable"] else "🔴"
        buy_stars = rating_stars(r["buy"]["orders"], r["buy"]["completion"])
        sell_stars = rating_stars(r["sell"]["orders"], r["sell"]["completion"])
        text += (
            f"{icon} *{r['label']}* — маржа *{r['net']}%*\n"
            f"  📥 Купить: `{r['buy']['price']}` {buy_stars}\n"
            f"  📤 Продать: `{r['sell']['price']}` {sell_stars}\n\n"
        )
    return text

def format_stats():
    return (
        f"📈 *СТАТИСТИКА БОТА*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🔍 Сканирований: *{stats['scans']}*\n"
        f"🚨 Сигналов: *{stats['total_signals']}*\n"
        f"🏆 Лучшая маржа: *{stats['best_margin']}%*\n"
        f"   {stats['best_exchange']} / {stats['best_fiat']}\n"
        f"⚙️ Мин. маржа: *{MIN_MARGIN}%*\n"
        f"👤 Мин. сделок: *{MIN_ORDERS}*\n"
        f"✅ Мин. успех: *{int(MIN_COMPLETION*100)}%*\n\n"
        f"📡 Биржи:\n"
        f"  • Binance → KZT\n"
        f"  • KuCoin  → RUB\n"
        f"  • HTX     → RUB\n\n"
        f"🕐 {datetime.now().strftime('%H:%M:%S %d.%m.%Y')}"
    )

def format_top(results):
    text = "🏆 *ТОП ТРЕЙДЕРЫ*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    all_ads = []
    for r in results:
        all_ads.append(r["buy"])
        all_ads.append(r["sell"])
    all_ads.sort(key=lambda x: x["orders"], reverse=True)
    seen = set()
    count = 0
    for ad in all_ads:
        if ad["nick"] in seen:
            continue
        seen.add(ad["nick"])
        stars = rating_stars(ad["orders"], ad["completion"])
        merchant = " 👑" if ad.get("is_merchant") else ""
        text += (
            f"{stars}{merchant} *{ad['nick']}*\n"
            f"   {ad['exchange']} / {ad['fiat']}\n"
            f"   Сделок: {ad['orders']} | Успех: {round(ad['completion']*100)}%\n\n"
        )
        count += 1
        if count >= 8:
            break
    return text if count > 0 else text + "Нет данных"

HELP_TEXT = (
    "🤖 *USDT АРБИТРАЖ*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n"
    "📡 Binance → KZT\n"
    "📡 KuCoin  → RUB\n"
    "📡 HTX     → RUB\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "/start — запустить\n"
    "/scan — сканировать сейчас\n"
    "/rates — текущие курсы\n"
    "/best — лучшая возможность\n"
    "/top — топ трейдеры\n"
    "/stats — статистика\n"
    "/safety — правила безопасности\n"
    "/setmargin X — мин. маржа\n"
    "/setorders X — мин. сделок трейдера\n"
    "/help — помощь\n\n"
    "Мониторинг каждые 5 минут."
)

SAFETY_TEXT = (
    "🛡 *ПРАВИЛА БЕЗОПАСНОСТИ*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "✅ ВСЕГДА:\n"
    "• Ждать реального зачисления в банке\n"
    "• Имя отправителя = имя на бирже\n"
    "• Только через escrow биржи\n"
    "• Трейдеры ⭐⭐⭐+ и 50+ сделок\n\n"
    "❌ НИКОГДА:\n"
    "• Не отпускать USDT по скрину\n"
    "• Не принимать деньги от третьих лиц\n"
    "• Не работать через Telegram\n\n"
    "⚠️ ЛИМИТЫ:\n"
    "• Неделя 1: 1 сделка/день, до 200 USDT\n"
    "• Неделя 2: до 2 сделок, до 500 USDT\n"
    "• После 20+ сделок — масштабировать"
)

# ═══════════════════════════════════════════════
# TELEGRAM
# ═══════════════════════════════════════════════
async def send_message(session, text):
    if not CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    try:
        await session.post(url, json={
            "chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"
        }, timeout=aiohttp.ClientTimeout(total=10))
    except Exception as e:
        logger.error(f"Send: {e}")

async def get_updates(session, offset=0):
    url = f"https://api.telegram.org/bot{TOKEN}/getUpdates"
    try:
        async with session.get(url, params={
            "offset": offset, "timeout": 25
        }, timeout=aiohttp.ClientTimeout(total=30)) as r:
            return (await r.json()).get("result", [])
    except:
        return []

async def handle_command(session, text):
    global MIN_MARGIN, MIN_ORDERS, MIN_COMPLETION
    parts = text.strip().split()
    cmd = parts[0].lower()

    if cmd == "/start":
        await send_message(session,
            "✅ *Мониторинг запущен!*\n\n"
            "📡 Binance → KZT\n"
            "📡 KuCoin  → RUB\n"
            "📡 HTX     → RUB\n\n"
            f"Мин. маржа: *{MIN_MARGIN}%*\n"
            f"Мин. сделок: *{MIN_ORDERS}*\n\n"
            + HELP_TEXT
        )
    elif cmd == "/scan":
        await send_message(session, "🔍 Сканирую Binance(KZT) · KuCoin(RUB) · HTX(RUB)...")
        results = await scan_all(session)
        if not results:
            await send_message(session, "❌ Нет данных. Попробуй позже.")
            return
        profitable = [r for r in results if r["profitable"]]
        if profitable:
            stats["total_signals"] += len(profitable)
            await send_message(session, f"✅ Найдено *{len(profitable)}* сигналов!")
            for r in profitable:
                await send_message(session, format_signal(r))
        else:
            best = max(results, key=lambda x: x["net"])
            await send_message(session,
                f"😔 Прибыльных связок нет.\n"
                f"Лучшая: *{best['net']}%* ({best['label']})\n"
                f"Порог: *{MIN_MARGIN}%*"
            )
    elif cmd == "/rates":
        await send_message(session, "📊 Получаю курсы...")
        results = await scan_all(session)
        await send_message(session, format_rates(results))
    elif cmd == "/best":
        await send_message(session, "🏆 Ищу лучшую...")
        results = await scan_all(session)
        if results:
            best = max(results, key=lambda x: x["net"])
            await send_message(session, format_signal(best))
        else:
            await send_message(session, "❌ Нет данных")
    elif cmd == "/top":
        await send_message(session, "🏆 Анализирую трейдеров...")
        results = await scan_all(session)
        await send_message(session, format_top(results))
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
            await send_message(session, "❌ Пример: `/setmargin 1.5`")
    elif cmd == "/setorders":
        try:
            MIN_ORDERS = int(parts[1])
            await send_message(session, f"✅ Мин. сделок: *{MIN_ORDERS}*")
        except:
            await send_message(session, "❌ Пример: `/setorders 50`")

# ═══════════════════════════════════════════════
# ЦИКЛЫ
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
            logger.error(f"Polling: {e}")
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
                    logger.info(f"Signals: {len(profitable)}")
                else:
                    best = max((r["net"] for r in results), default=0)
                    logger.info(f"No signals. Best: {best:.2f}%")
            except Exception as e:
                logger.error(f"Monitor: {e}")
        await asyncio.sleep(300)

async def main():
    if not TOKEN:
        logger.error("ARBITRAGE_BOT_TOKEN не установлен!")
        return
    logger.info("Бот v5 — Binance(KZT) + KuCoin(RUB) + HTX(RUB)")
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(polling_loop(session), monitor_loop(session))

if __name__ == "__main__":
    asyncio.run(main())
