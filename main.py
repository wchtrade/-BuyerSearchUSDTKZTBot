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


stats = {"total_signals": 0, "best_margin": 0, "scans": 0}


# ═══════════════════════════════════════════════
# ЗАЩИТА ОТ ПОВТОРОВ
# Храним последний сигнал — если купить/продать
# те же люди по той же цене — не отправляем
# ═══════════════════════════════════════════════
last_signal = {
    "buy_nick": None,
    "sell_nick": None,
    "buy_price": None,
    "sell_price": None,
    "net": None,
}


def is_duplicate(buy_ad, sell_ad, net):
    """Проверить что сигнал новый а не повтор"""
    # Считаем дублем если те же трейдеры И цена отличается менее чем на 0.5 KZT
    same_buy = (
        last_signal["buy_nick"] == buy_ad["nick"] and
        abs((last_signal["buy_price"] or 0) - buy_ad["price"]) < 0.5
    )
    same_sell = (
        last_signal["sell_nick"] == sell_ad["nick"] and
        abs((last_signal["sell_price"] or 0) - sell_ad["price"]) < 0.5
    )
    return same_buy and same_sell


def save_signal(buy_ad, sell_ad, net):
    """Запомнить последний отправленный сигнал"""
    last_signal["buy_nick"] = buy_ad["nick"]
    last_signal["sell_nick"] = sell_ad["nick"]
    last_signal["buy_price"] = buy_ad["price"]
    last_signal["sell_price"] = sell_ad["price"]
    last_signal["net"] = net


# ═══════════════════════════════════════════════
# BINANCE P2P — KZT
# ═══════════════════════════════════════════════
async def get_binance(session, trade_type):
    url = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
    try:
        async with session.post(url, json={
            "asset": "USDT", "fiat": "KZT",
            "tradeType": trade_type, "page": 1, "rows": 10,
            "merchantCheck": False
        }, headers={"Content-Type": "application/json"},
        timeout=aiohttp.ClientTimeout(total=8)) as r:
            if r.status == 200:
                data = await r.json()
                results = []
                for a in data.get("data", []):
                    adv = a.get("adv", {})
                    info = a.get("advertiser", {})
                    price = float(adv.get("price", 0))
                    orders = int(info.get("monthOrderCount", 0))
                    completion = float(info.get("monthFinishRate", 0))
                    if price > 0:
                        results.append({
                            "price": price,
                            "nick": info.get("nickName", "?"),
                            "orders": orders,
                            "completion": completion,
                            "min_amt": float(adv.get("minSingleTransAmount", 0)),
                            "max_amt": float(adv.get("dynamicMaxSingleTransAmount", 0)),
                            "payments": [m.get("identifier", "") for m in adv.get("tradeMethods", [])],
                            "is_merchant": info.get("userType", "") == "merchant",
                            "rating_ok": orders >= MIN_ORDERS and completion >= MIN_COMPLETION
                        })
                return results
    except Exception as e:
        logger.error(f"Binance {trade_type}: {e}")
    return []


async def get_best(session, trade_type):
    ads = await get_binance(session, trade_type)
    if not ads:
        return None
    rated = [a for a in ads if a["rating_ok"]]
    pool = rated if rated else ads
    return min(pool, key=lambda x: x["price"]) if trade_type == "SELL" else max(pool, key=lambda x: x["price"])


# ═══════════════════════════════════════════════
# СКАНИРОВАНИЕ
# ═══════════════════════════════════════════════
async def scan(session):
    stats["scans"] += 1
    try:
        # ИСПРАВЛЕНИЕ 08.08: tradeType в API Binance P2P описывает роль
        # АВТОРА объявления, не то, что хочет пользователь. tradeType="SELL"
        # — это объявления людей, которые ПРОДАЮТ USDT (у них покупаете вы,
        # нужна МИНИМАЛЬНАЯ цена среди них). tradeType="BUY" — объявления
        # людей, которые ПОКУПАЮТ USDT (им продаёте вы, нужна МАКСИМАЛЬНАЯ
        # цена). Раньше эти две роли были перепутаны местами — бот считал
        # маржу отрицательной там, где реально был плюс, и наоборот.
        buy_ad = await asyncio.wait_for(get_best(session, "SELL"), timeout=20)
        await asyncio.sleep(0.5)
        sell_ad = await asyncio.wait_for(get_best(session, "BUY"), timeout=20)


        if not buy_ad or not sell_ad:
            return None


        gross = ((sell_ad["price"] - buy_ad["price"]) / buy_ad["price"]) * 100
        net = round(gross - 0.6, 2)


        if net > stats["best_margin"]:
            stats["best_margin"] = net


        return {
            "buy": buy_ad,
            "sell": sell_ad,
            "gross": round(gross, 2),
            "net": net,
            "profitable": net >= MIN_MARGIN,
            "time": datetime.now().strftime("%H:%M:%S")
        }
    except Exception as e:
        logger.error(f"Scan error: {e}")
        return None


# ═══════════════════════════════════════════════
# ФОРМАТИРОВАНИЕ
# ═══════════════════════════════════════════════
def stars(orders, completion):
    if orders >= 1000 and completion >= 0.98: return "⭐⭐⭐⭐⭐"
    elif orders >= 500 and completion >= 0.95: return "⭐⭐⭐⭐"
    elif orders >= 100 and completion >= 0.92: return "⭐⭐⭐"
    elif orders >= 50 and completion >= 0.90: return "⭐⭐"
    else: return "⭐"


def format_signal(r):
    buy = r["buy"]
    sell = r["sell"]
    p500 = round((sell["price"] - buy["price"]) * 500 * 0.994, 2)
    p1000 = round((sell["price"] - buy["price"]) * 1000 * 0.994, 2)
    p3000 = round((sell["price"] - buy["price"]) * 3000 * 0.994, 2)
    pay_b = " · ".join(buy["payments"][:3]) if buy["payments"] else "—"
    pay_s = " · ".join(sell["payments"][:3]) if sell["payments"] else "—"
    return (
        f"🚨 *СИГНАЛ — Binance KZT*\n"
        f"💰 Маржа: *{r['net']}%* (валовая {r['gross']}%)\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📥 *КУПИТЬ USDT*\n"
        f"   Цена: `{buy['price']} KZT`\n"
        f"   {'👑 ' if buy.get('is_merchant') else ''}{buy['nick']}\n"
        f"   {stars(buy['orders'], buy['completion'])} | {buy['orders']} сделок | {round(buy['completion']*100)}%\n"
        f"   Лимит: {buy['min_amt']}–{buy['max_amt']} KZT\n"
        f"   Оплата: {pay_b}\n"
        f"   {'⚠️ Низкий рейтинг!' if not buy['rating_ok'] else '✅ Рейтинг OK'}\n\n"
        f"📤 *ПРОДАТЬ USDT*\n"
        f"   Цена: `{sell['price']} KZT`\n"
        f"   {'👑 ' if sell.get('is_merchant') else ''}{sell['nick']}\n"
        f"   {stars(sell['orders'], sell['completion'])} | {sell['orders']} сделок | {round(sell['completion']*100)}%\n"
        f"   Лимит: {sell['min_amt']}–{sell['max_amt']} KZT\n"
        f"   Оплата: {pay_s}\n"
        f"   {'⚠️ Низкий рейтинг!' if not sell['rating_ok'] else '✅ Рейтинг OK'}\n\n"
        f"💵 *Расчёт прибыли:*\n"
        f"   500 USDT  → ~{p500} KZT\n"
        f"   1000 USDT → ~{p1000} KZT\n"
        f"   3000 USDT → ~{p3000} KZT\n\n"
        f"✅ Жди зачисления в банке\n"
        f"✅ Имя отправителя = имя на бирже\n"
        f"❌ Не отпускай USDT по скрину\n\n"
        f"🕐 {r['time']} {datetime.now().strftime('%d.%m.%Y')}"
    )


def format_rates(r):
    if not r:
        return "❌ Нет данных"
    buy = r["buy"]
    sell = r["sell"]
    icon = "🟢" if r["profitable"] else "🔴"
    return (
        f"📊 *КУРС USDT/KZT — {datetime.now().strftime('%H:%M')}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"{icon} Маржа: *{r['net']}%*\n\n"
        f"📥 Купить: `{buy['price']} KZT`\n"
        f"   {stars(buy['orders'], buy['completion'])} {buy['nick']}\n"
        f"   {buy['orders']} сделок | {round(buy['completion']*100)}%\n\n"
        f"📤 Продать: `{sell['price']} KZT`\n"
        f"   {stars(sell['orders'], sell['completion'])} {sell['nick']}\n"
        f"   {sell['orders']} сделок | {round(sell['completion']*100)}%\n\n"
        f"{'🟢 ПРИБЫЛЬНО' if r['profitable'] else f'🔴 Ниже порога {MIN_MARGIN}%'}"
    )


def format_stats():
    dup = last_signal
    last_str = (
        f"Последний: {dup['buy_nick']} → {dup['sell_nick']}"
        if dup['buy_nick'] else "Сигналов ещё не было"
    )
    return (
        f"📈 *СТАТИСТИКА — Binance KZT*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🔍 Сканирований: *{stats['scans']}*\n"
        f"🚨 Сигналов отправлено: *{stats['total_signals']}*\n"
        f"🏆 Лучшая маржа: *{stats['best_margin']}%*\n\n"
        f"⚙️ Настройки:\n"
        f"   Мин. маржа: *{MIN_MARGIN}%*\n"
        f"   Мин. сделок: *{MIN_ORDERS}*\n"
        f"   Мин. успех: *{int(MIN_COMPLETION*100)}%*\n\n"
        f"🔄 Защита от повторов: ВКЛ\n"
        f"   {last_str}\n\n"
        f"🕐 {datetime.now().strftime('%H:%M:%S %d.%m.%Y')}"
    )


def format_top_traders(buy_ads, sell_ads):
    text = "🏆 *ТОП ТРЕЙДЕРЫ — Binance KZT*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    text += "📥 *Лучшие продавцы USDT:*\n"
    for ad in sorted(buy_ads, key=lambda x: x["orders"], reverse=True)[:5]:
        text += (
            f"{'👑 ' if ad.get('is_merchant') else ''}"
            f"{stars(ad['orders'], ad['completion'])} *{ad['nick']}*\n"
            f"   Цена: `{ad['price']}` | {ad['orders']} сделок | {round(ad['completion']*100)}%\n\n"
        )
    text += "📤 *Лучшие покупатели USDT:*\n"
    for ad in sorted(sell_ads, key=lambda x: x["orders"], reverse=True)[:5]:
        text += (
            f"{'👑 ' if ad.get('is_merchant') else ''}"
            f"{stars(ad['orders'], ad['completion'])} *{ad['nick']}*\n"
            f"   Цена: `{ad['price']}` | {ad['orders']} сделок | {round(ad['completion']*100)}%\n\n"
        )
    return text


HELP_TEXT = (
    "🤖 *USDT/KZT АРБИТРАЖ — Binance P2P*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "/start — запустить мониторинг\n"
    "/scan — сканировать сейчас\n"
    "/rates — текущий курс\n"
    "/best — лучшая возможность\n"
    "/top — топ трейдеры\n"
    "/stats — статистика\n"
    "/safety — правила безопасности\n"
    "/setmargin X — мин. маржа (сейчас {min_margin}%)\n"
    "/setorders X — мин. сделок трейдера\n"
    "/help — помощь\n\n"
    "🔄 Дубли отфильтрованы — одинаковые\n"
    "сигналы не повторяются.\n"
    "⏱ Мониторинг каждые 5 минут."
)


SAFETY_TEXT = (
    "🛡 *ПРАВИЛА БЕЗОПАСНОСТИ*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "✅ ВСЕГДА:\n"
    "• Ждать реального зачисления в банке\n"
    "• Имя отправителя = имя на бирже\n"
    "• Работать через escrow Binance\n"
    "• Выбирать ⭐⭐⭐+ и 50+ сделок\n\n"
    "❌ НИКОГДА:\n"
    "• Не отпускать USDT по скрину\n"
    "• Не принимать деньги от третьих лиц\n"
    "• Не работать в Telegram-обменниках\n\n"
    "⚠️ ЛИМИТЫ НА СТАРТЕ:\n"
    "• Неделя 1: 1 сделка/день, 200 USDT\n"
    "• Неделя 2: 2 сделки/день, 500 USDT\n"
    "• После 20+ чистых сделок — масштабировать\n\n"
    "💀 Главный риск:\n"
    "Фальшивый платёж = потеря всей суммы"
)


# ═══════════════════════════════════════════════
# TELEGRAM
# ═══════════════════════════════════════════════
async def send_msg(session, text):
    if not CHAT_ID:
        return
    try:
        await session.post(
            f"https://api.telegram.org/bot{TOKEN}/sendMessage",
            json={"chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"},
            timeout=aiohttp.ClientTimeout(total=10)
        )
    except Exception as e:
        logger.error(f"Send: {e}")


async def get_updates(session, offset=0):
    try:
        async with session.get(
            f"https://api.telegram.org/bot{TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 25},
            timeout=aiohttp.ClientTimeout(total=30)
        ) as r:
            return (await r.json()).get("result", [])
    except:
        return []


async def handle(session, text):
    global MIN_MARGIN, MIN_ORDERS, MIN_COMPLETION
    parts = text.strip().split()
    cmd = parts[0].lower()


    if cmd == "/start":
        await send_msg(session,
            "✅ *Мониторинг запущен!*\n\n"
            "📡 Binance P2P — USDT/KZT\n"
            f"Мин. маржа: *{MIN_MARGIN}%*\n"
            f"Мин. сделок: *{MIN_ORDERS}*\n"
            "🔄 Защита от дублей: ВКЛ\n\n"
            + HELP_TEXT.format(min_margin=MIN_MARGIN)
        )


    elif cmd == "/scan":
        await send_msg(session, "🔍 Сканирую Binance KZT...")
        try:
            r = await asyncio.wait_for(scan(session), timeout=30)
        except asyncio.TimeoutError:
            await send_msg(session, "⏱ Таймаут — Binance не отвечает. Попробуй через минуту.")
            return
        except Exception as e:
            await send_msg(session, f"❌ Ошибка: {str(e)[:100]}")
            return
        if not r:
            await send_msg(session, "❌ Нет данных. Попробуй позже.")
            return
        if r["profitable"]:
            if is_duplicate(r["buy"], r["sell"], r["net"]):
                await send_msg(session,
                    f"🔄 *Сигнал тот же что и предыдущий*\n"
                    f"Маржа: *{r['net']}%*\n"
                    f"Купить у: {r['buy']['nick']} по {r['buy']['price']}\n"
                    f"Продать: {r['sell']['nick']} по {r['sell']['price']}\n\n"
                    f"Ожидаю изменений рынка..."
                )
            else:
                stats["total_signals"] += 1
                save_signal(r["buy"], r["sell"], r["net"])
                await send_msg(session, format_signal(r))
        else:
            await send_msg(session,
                f"😔 Прибыльных связок нет.\n"
                f"Маржа сейчас: *{r['net']}%*\n"
                f"Порог: *{MIN_MARGIN}%*\n\n"
                f"Продолжаю мониторинг каждые 5 минут."
            )


    elif cmd == "/rates":
        await send_msg(session, "📊 Получаю курс...")
        try:
            r = await asyncio.wait_for(scan(session), timeout=30)
        except asyncio.TimeoutError:
            await send_msg(session, "⏱ Таймаут — Binance не отвечает. Попробуй через минуту.")
            return
        except Exception as e:
            await send_msg(session, f"❌ Ошибка: {str(e)[:100]}")
            return
        await send_msg(session, format_rates(r))


    elif cmd == "/best":
        await send_msg(session, "🏆 Ищу лучшую возможность...")
        r = await scan(session)
        if r:
            await send_msg(session, format_signal(r))
        else:
            await send_msg(session, "❌ Нет данных")


    elif cmd == "/top":
        await send_msg(session, "🏆 Загружаю трейдеров...")
        buy_ads = await get_binance(session, "SELL")
        sell_ads = await get_binance(session, "BUY")
        await send_msg(session, format_top_traders(buy_ads, sell_ads))


    elif cmd == "/stats":
        await send_msg(session, format_stats())


    elif cmd == "/safety":
        await send_msg(session, SAFETY_TEXT)


    elif cmd == "/help":
        await send_msg(session, HELP_TEXT.format(min_margin=MIN_MARGIN))


    elif cmd == "/setmargin":
        try:
            MIN_MARGIN = float(parts[1])
            await send_msg(session, f"✅ Мин. маржа: *{MIN_MARGIN}%*")
        except:
            await send_msg(session, "❌ Пример: `/setmargin 1.5`")


    elif cmd == "/setorders":
        try:
            MIN_ORDERS = int(parts[1])
            await send_msg(session, f"✅ Мин. сделок: *{MIN_ORDERS}*")
        except:
            await send_msg(session, "❌ Пример: `/setorders 50`")


# ═══════════════════════════════════════════════
# ЦИКЛЫ
# ═══════════════════════════════════════════════
async def polling_loop(session):
    global CHAT_ID
    offset = 0
    while True:
        try:
            for upd in await get_updates(session, offset):
                offset = upd["update_id"] + 1
                msg = upd.get("message", {})
                if msg:
                    CHAT_ID = msg["chat"]["id"]
                    txt = msg.get("text", "")
                    if txt.startswith("/"):
                        await handle(session, txt)
        except Exception as e:
            logger.error(f"Polling: {e}")
        await asyncio.sleep(1)


async def monitor_loop(session):
    await asyncio.sleep(60)
    while True:
        if CHAT_ID:
            try:
                r = await scan(session)
                if r and r["profitable"]:
                    if is_duplicate(r["buy"], r["sell"], r["net"]):
                        logger.info(f"Дубль — пропускаю. Маржа: {r['net']}%")
                    else:
                        stats["total_signals"] += 1
                        save_signal(r["buy"], r["sell"], r["net"])
                        await send_msg(session, format_signal(r))
                        logger.info(f"Сигнал отправлен: {r['net']}%")
                elif r:
                    logger.info(f"Нет сигнала. Маржа: {r['net']}%")
            except Exception as e:
                logger.error(f"Monitor: {e}")
        await asyncio.sleep(300)


async def main():
    if not TOKEN:
        logger.error("ARBITRAGE_BOT_TOKEN не установлен!")
        return
    logger.info("Бот FINAL — Binance KZT, защита от дублей")
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=False)
    ) as session:
        await asyncio.gather(polling_loop(session), monitor_loop(session))


if __name__ == "__main__":
    asyncio.run(main())
