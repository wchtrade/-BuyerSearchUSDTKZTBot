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
CURRENCIES = ["KZT", "AED", "TRY", "INR", "USDT"]

# ═══════════════════════════════════════════════
# BINANCE P2P
# ═══════════════════════════════════════════════
async def get_binance(session, trade_type, fiat):
    url = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
    try:
        async with session.post(url, json={
            "asset": "USDT", "fiat": fiat,
            "tradeType": trade_type, "page": 1, "rows": 5,
            "merchantCheck": False
        }, headers={"Content-Type": "application/json"},
        timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                ads = data.get("data", [])
                if ads:
                    prices = [float(a["adv"]["price"]) for a in ads if a.get("adv", {}).get("price")]
                    nicks = [a["advertiser"].get("nickName", "?") for a in ads]
                    if prices:
                        if trade_type == "BUY":
                            idx = prices.index(min(prices))
                            return min(prices), nicks[idx]
                        else:
                            idx = prices.index(max(prices))
                            return max(prices), nicks[idx]
    except Exception as e:
        logger.error(f"Binance {trade_type} {fiat}: {e}")
    return None, None

# ═══════════════════════════════════════════════
# KUCOIN P2P
# ═══════════════════════════════════════════════
async def get_kucoin(session, trade_type, fiat):
    """KuCoin P2P API"""
    url = "https://www.kucoin.com/_api/otc/ad/list"
    side = "BUY" if trade_type == "BUY" else "SELL"
    try:
        async with session.get(url, params={
            "currency": "USDT",
            "legal": fiat,
            "side": side,
            "page": 1,
            "pageSize": 5,
            "status": "PUTUP"
        }, headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json"
        }, timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                items = data.get("data", {}).get("items", [])
                if items:
                    prices = [float(item.get("floatPrice", 0) or item.get("price", 0)) for item in items]
                    nicks = [item.get("nickName", "?") for item in items]
                    prices = [p for p in prices if p > 0]
                    if prices:
                        if trade_type == "BUY":
                            idx = prices.index(min(prices))
                            return min(prices), nicks[idx] if idx < len(nicks) else "?"
                        else:
                            idx = prices.index(max(prices))
                            return max(prices), nicks[idx] if idx < len(nicks) else "?"
    except Exception as e:
        logger.error(f"KuCoin {trade_type} {fiat}: {e}")
    return None, None

# ═══════════════════════════════════════════════
# HTX (Huobi) P2P
# ═══════════════════════════════════════════════
async def get_htx(session, trade_type, fiat):
    """HTX P2P API"""
    url = "https://otc-api.htx.com/v1/data/trade-market"
    side = 1 if trade_type == "BUY" else 2  # 1=buy, 2=sell
    try:
        async with session.get(url, params={
            "coinId": 2,       # USDT
            "currency": fiat.lower(),
            "tradeType": side,
            "currPage": 1,
            "payMethod": 0,
            "acceptOrder": 0,
            "country": "",
            "blockType": "general",
            "online": 1,
            "range": 0,
            "amount": "",
            "isThumbsUp": False,
            "isMerchant": False,
            "isTraded": False,
            "onlyTradable": False,
            "isFollowed": False
        }, headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json"
        }, timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                data = await r.json()
                items = data.get("data", [])
                if items:
                    prices = [float(item.get("price", 0)) for item in items[:5]]
                    nicks = [item.get("userName", "?") for item in items[:5]]
                    prices_valid = [p for p in prices if p > 0]
                    if prices_valid:
                        if trade_type == "BUY":
                            idx = prices.index(min(prices_valid))
                            return min(prices_valid), nicks[idx] if idx < len(nicks) else "?"
                        else:
                            idx = prices.index(max(prices_valid))
                            return max(prices_valid), nicks[idx] if idx < len(nicks) else "?"
    except Exception as e:
        logger.error(f"HTX {trade_type} {fiat}: {e}")
    return None, None

# ═══════════════════════════════════════════════
# ПОЛУЧИТЬ ЛУЧШУЮ ЦЕНУ СО ВСЕХ БИРЖ
# ═══════════════════════════════════════════════
async def get_best_price(session, trade_type, fiat):
    """Опросить все три биржи и вернуть лучшую цену"""
    results = []

    b_price, b_nick = await get_binance(session, trade_type, fiat)
    if b_price:
        results.append({"price": b_price, "nick": b_nick, "exchange": "Binance"})
    await asyncio.sleep(0.5)

    k_price, k_nick = await get_kucoin(session, trade_type, fiat)
    if k_price:
        results.append({"price": k_price, "nick": k_nick, "exchange": "KuCoin"})
    await asyncio.sleep(0.5)

    h_price, h_nick = await get_htx(session, trade_type, fiat)
    if h_price:
        results.append({"price": h_price, "nick": h_nick, "exchange": "HTX"})

    if not results:
        return None, None, None

    if trade_type == "BUY":
        best = min(results, key=lambda x: x["price"])
    else:
        best = max(results, key=lambda x: x["price"])

    return best["price"], best["nick"], best["exchange"]

# ═══════════════════════════════════════════════
# СКАНИРОВАНИЕ
# ═══════════════════════════════════════════════
async def scan_all(session):
    results = []
    for fiat in CURRENCIES:
        try:
            buy_price, buy_nick, buy_ex = await get_best_price(session, "BUY", fiat)
            sell_price, sell_nick, sell_ex = await get_best_price(session, "SELL", fiat)

            if not buy_price or not sell_price:
                continue

            gross = ((sell_price - buy_price) / buy_price) * 100
            net = gross - 0.6

            results.append({
                "fiat": fiat,
                "buy": buy_price, "buy_nick": buy_nick, "buy_ex": buy_ex,
                "sell": sell_price, "sell_nick": sell_nick, "sell_ex": sell_ex,
                "gross": round(gross, 2),
                "net": round(net, 2),
                "profitable": net >= MIN_MARGIN
            })
            await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"Scan {fiat}: {e}")

    return results

# ═══════════════════════════════════════════════
# ФОРМАТИРОВАНИЕ
# ═══════════════════════════════════════════════
def format_signal(r):
    profit_500 = round((r["sell"] - r["buy"]) * 500 * 0.994, 2)
    profit_1000 = round((r["sell"] - r["buy"]) * 1000 * 0.994, 2)
    return (
        f"🚨 *СИГНАЛ — {r['fiat']} | Маржа {r['net']}%*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📥 *КУПИТЬ USDT* ({r['buy_ex']})\n"
        f"   Цена: `{r['buy']} {r['fiat']}`\n"
        f"   Продавец: {r['buy_nick']}\n\n"
        f"📤 *ПРОДАТЬ USDT* ({r['sell_ex']})\n"
        f"   Цена: `{r['sell']} {r['fiat']}`\n"
        f"   Покупатель: {r['sell_nick']}\n\n"
        f"💰 *Расчёт прибыли:*\n"
        f"   500 USDT → ~{profit_500} {r['fiat']}\n"
        f"   1000 USDT → ~{profit_1000} {r['fiat']}\n\n"
        f"⚠️ Проверь имя плательщика!\n"
        f"⚠️ Жди реального зачисления!\n\n"
        f"🕐 {datetime.now().strftime('%H:%M:%S %d.%m.%Y')}"
    )

def format_rates(results):
    text = f"📊 *КУРСЫ USDT — {datetime.now().strftime('%H:%M')}*\n"
    text += "Биржи: Binance · KuCoin · HTX\n"
    text += "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    if not results:
        return text + "Нет данных"
    for r in results:
        icon = "🟢" if r["profitable"] else "🔴"
        text += (
            f"{icon} *{r['fiat']}*\n"
            f"  📥 Купить: `{r['buy']}` ({r['buy_ex']})\n"
            f"  📤 Продать: `{r['sell']}` ({r['sell_ex']})\n"
            f"  💰 Чистая маржа: *{r['net']}%*\n\n"
        )
    return text

def format_best(results):
    """Показать лучшую возможность"""
    if not results:
        return "Нет данных"
    best = max(results, key=lambda x: x["net"])
    return (
        f"🏆 *ЛУЧШАЯ ВОЗМОЖНОСТЬ СЕЙЧАС*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"Валюта: *{best['fiat']}*\n"
        f"Маржа: *{best['net']}%*\n"
        f"Купить на: *{best['buy_ex']}* по `{best['buy']}`\n"
        f"Продать на: *{best['sell_ex']}* по `{best['sell']}`\n\n"
        f"{'🟢 ПРИБЫЛЬНО' if best['profitable'] else '🔴 Маржа ниже порога'}"
    )

HELP_TEXT = (
    "🤖 *USDT АРБИТРАЖ — Binance + KuCoin + HTX*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "/start — запустить мониторинг\n"
    "/scan — сканировать все биржи сейчас\n"
    "/rates — текущие курсы по всем валютам\n"
    "/best — лучшая возможность прямо сейчас\n"
    "/safety — правила безопасности\n"
    "/setmargin X — изменить мин. маржу (сейчас 1%)\n"
    "/help — помощь\n\n"
    "Мониторинг каждые 5 минут автоматически."
)

SAFETY_TEXT = (
    "🛡 *ПРАВИЛА БЕЗОПАСНОСТИ*\n"
    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    "✅ ВСЕГДА:\n"
    "• Ждать реального зачисления в банке\n"
    "• Имя отправителя = имя на бирже\n"
    "• Только через escrow биржи\n\n"
    "❌ НИКОГДА:\n"
    "• Не отпускать USDT по скрину\n"
    "• Не принимать деньги от третьих лиц\n"
    "• Не работать через Telegram-обменники\n\n"
    "⚠️ ЛИМИТЫ НА СТАРТЕ:\n"
    "• Неделя 1: 1 сделка/день, до 200 USDT\n"
    "• Неделя 2: до 2 сделок, до 500 USDT\n"
    "• После 20+ чистых сделок — масштабировать"
)

# ═══════════════════════════════════════════════
# TELEGRAM API
# ═══════════════════════════════════════════════
async def send_message(session, text, chat_id=None):
    cid = chat_id or CHAT_ID
    if not cid:
        return
    url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    try:
        await session.post(url, json={
            "chat_id": cid,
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
    global MIN_MARGIN
    cmd = text.strip().lower().split()[0]
    args = text.strip().split()

    if cmd == "/start":
        await send_message(session,
            "✅ *Мониторинг запущен!*\n\n"
            "Сканирую Binance · KuCoin · HTX\n"
            "каждые 5 минут по валютам:\n"
            "KZT · AED · TRY · INR\n\n"
            f"Мин. маржа для сигнала: *{MIN_MARGIN}%*\n\n"
            + HELP_TEXT
        )

    elif cmd == "/scan":
        await send_message(session, "🔍 Сканирую все три биржи... подожди 60 сек")
        results = await scan_all(session)
        if not results:
            await send_message(session, "❌ Нет данных. Попробуй позже.")
            return
        profitable = [r for r in results if r["profitable"]]
        if profitable:
            await send_message(session, f"✅ Найдено {len(profitable)} прибыльных связок!")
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
        await send_message(session, format_best(results))

    elif cmd == "/safety":
        await send_message(session, SAFETY_TEXT)

    elif cmd == "/help":
        await send_message(session, HELP_TEXT)

    elif cmd == "/setmargin":
        try:
            val = float(args[1])
            MIN_MARGIN = val
            await send_message(session, f"✅ Минимальная маржа установлена: *{val}%*")
        except:
            await send_message(session, "❌ Используй: `/setmargin 1.5`")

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
                    for r in profitable:
                        await send_message(session, format_signal(r))
                    logger.info(f"Signals: {len(profitable)}")
                else:
                    best_net = max((r["net"] for r in results), default=0)
                    logger.info(f"No signals. Best margin: {best_net:.2f}%")
            except Exception as e:
                logger.error(f"Monitor error: {e}")
        await asyncio.sleep(300)

async def main():
    if not TOKEN:
        logger.error("ARBITRAGE_BOT_TOKEN не установлен!")
        return
    logger.info("Бот v2.0 запущен — Binance + KuCoin + HTX")
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(
            polling_loop(session),
            monitor_loop(session)
        )

if __name__ == "__main__":
    asyncio.run(main())
