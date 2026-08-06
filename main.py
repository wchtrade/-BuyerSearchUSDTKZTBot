import asyncio
import aiohttp
import logging
import os
from datetime import datetime
from typing import Dict, List, Optional, Tuple

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

TG_TOKEN = os.environ.get("ARB_BOT_TOKEN", "")
CHAT_ID = None

# ══════════════════════════════════════════════════════════════
# НАЗНАЧЕНИЕ: ТРЕУГОЛЬНЫЙ АРБИТРАЖ ВНУТРИ ОДНОЙ БИРЖИ (KuCoin), ТОЛЬКО
# МОНИТОРИНГ — реальных ордеров эта система не отправляет, физически
# такой возможности в коде нет.
#
# Идея отличается от межбиржевого арбитража (WorkerArbBot): здесь не
# сравниваются цены одной монеты МЕЖДУ биржами (Binance vs KuCoin — там
# рынок вычищен профессиональными маркет-мейкерами почти всегда), а
# ищется рассинхрон МЕЖДУ ТРЕМЯ СВЯЗАННЫМИ ПАРАМИ на ОДНОЙ бирже:
#
#   USDT → COIN → BRIDGE (BTC/ETH) → USDT
#
# Если конвертировать по кругу и в конце получилось больше USDT, чем
# было в начале (за вычетом трёх комиссий) — вот и возможность. За
# такими внутренними рассинхронами на менее популярных парах следят
# меньше ботов, чем за прямым сравнением Binance/KuCoin, поэтому шанс
# найти что-то реальное здесь в принципе другой.
#
# KuCoin выбрана из трёх ваших бирж намеренно: у нее больше листингов
# мелких альткоинов, чем у Binance (потенциально больше некому
# выравнивать), и заметно более глубокие стаканы на большинстве пар,
# чем у HTX (которая в WorkerArbBot неоднократно подводила именно
# тонкой ликвидностью).
#
# ВСЕ уроки, полученные на WorkerArbBot и ArbScreenerBot, применены
# здесь сразу, с первого дня, а не добавлены постфактум:
#   - реальная глубина стакана (walk-the-book) на каждой из трёх ног,
#     а не наивная top-of-book цена;
#   - потолок правдоподобности спреда — маршрут с итоговой чистой
#     маржой выше SUSPICIOUS_SPREAD_PCT считается подозрительным
#     (устаревшие/рассинхронные данные), а не золотой находкой;
#   - минимум уровней стакана на каждой ноге для доверия сигналу.
# ══════════════════════════════════════════════════════════════

config = {
    "min_profit_pct":  float(os.environ.get("MIN_PROFIT_PCT", "0.3")),
    "lot_usdt":        float(os.environ.get("LOT_USDT", "100")),
    "scan_interval":   8,
}

SUSPICIOUS_SPREAD_PCT = 5.0   # см. объяснение выше и весь опыт с ZIL/COTI
MIN_DEPTH_LEVELS = 10         # минимум уровней стакана с каждой стороны на КАЖДОЙ ноге

FEES = {"KuCoin": 0.10}  # % за одну ногу (taker), три ноги = 0.30% суммарно за круг

BRIDGES = ["BTC", "ETH"]  # через какие валюты строим треугольник
QUOTE = "USDT"

# Список монет-кандидатов — те же, что в скрининге ArbScreenerBot, для
# единообразия и чтобы не изобретать новый список с нуля.
SYMBOLS = [
    "BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "TRX", "DOT", "AVAX",
    "LINK", "NEAR", "ATOM", "LTC", "BCH", "ETC", "BNB",
    "MATIC", "ARB", "OP", "SUI", "APT", "ZK", "STRK", "MANTA", "SEI",
    "TIA", "INJ", "WLD", "IMX", "METIS", "BLAST",
    "UNI", "AAVE", "CRV", "COMP", "MKR", "SNX", "YFI", "SUSHI", "CAKE",
    "DYDX", "LDO", "GMX", "RUNE", "1INCH", "BAL", "ZRX",
    "FET", "AGIX", "OCEAN", "RENDER", "TAO", "ARKM", "RLC",
    "SHIB", "PEPE", "FLOKI", "BONK", "WIF", "BOME", "MEME",
    "SAND", "MANA", "AXS", "GALA", "ENJ", "APE", "ILV", "MAGIC",
    "VET", "HBAR", "ALGO", "XLM", "EOS", "FTM", "ROSE", "ONE", "KAVA",
    "CELO", "ZIL", "QTUM", "WAVES", "KSM", "ICP", "KAS", "EGLD", "FLOW",
    "XTZ", "NEO", "IOTA", "IOST", "ONT", "CKB",
    "GRT", "ANKR", "SKL", "STORJ", "FIL", "AR",
    "CHZ", "GMT", "RVN", "THETA", "MASK", "GAL", "PYTH", "JUP", "JTO",
    "TON", "ORDI", "WOO", "PERP", "LRC", "BAT", "COTI",
]

coin_stats: Dict[str, dict] = {
    s: {"signals": 0, "trades": 0, "profit_usdt": 0.0, "best_net_pct": 0.0}
    for s in SYMBOLS
}
stats = {
    "scans": 0, "signals": 0, "trades_sim": 0, "profit_sim": 0.0,
    "suspicious_skipped": 0, "thin_book_skipped": 0,
    "errors": 0, "start_time": datetime.now(),
}
trade_history: List[dict] = []
last_signal_time: Dict[str, float] = {}


async def send_tg(session, text):
    if not CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    try:
        async with session.post(url, json={
            "chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"
        }, timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status != 200:
                body = await r.text()
                logger.error(f"TG sendMessage HTTP {r.status}: {body}")
                async with session.post(url, json={
                    "chat_id": CHAT_ID, "text": text
                }, timeout=aiohttp.ClientTimeout(total=10)) as r2:
                    if r2.status != 200:
                        logger.error(f"TG повтор без Markdown тоже не прошёл: {r2.status}")
    except Exception as e:
        logger.error(f"TG: {e}")


async def get_updates(session, offset=0):
    url = f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates"
    try:
        async with session.get(url, params={"offset": offset, "timeout": 30},
                                timeout=aiohttp.ClientTimeout(total=35)) as r:
            return (await r.json()).get("result", [])
    except Exception:
        return []


# ═══════════════════════════════════════
# KUCOIN: стакан по конкретной паре
# ═══════════════════════════════════════

def kucoin_symbol(base: str, quote: str) -> str:
    return f"{base}-{quote}"


async def get_orderbook_kucoin(session, base: str, quote: str) -> Optional[Dict]:
    symbol = kucoin_symbol(base, quote)
    try:
        async with session.get("https://api.kucoin.com/api/v1/market/orderbook/level2_20",
                                params={"symbol": symbol}, timeout=aiohttp.ClientTimeout(total=8)) as r:
            d = await r.json()
            data = d.get("data", {}) or {}
            bids = [[float(p), float(q)] for p, q in data.get("bids", [])]
            asks = [[float(p), float(q)] for p, q in data.get("asks", [])]
            if not bids or not asks:
                return None
            return {"bids": bids, "asks": asks}
    except Exception as e:
        logger.error(f"KuCoin orderbook {symbol}: {e}")
        return None


# ═══════════════════════════════════════
# WALK-THE-BOOK — честная цена исполнения по реальной глубине
# ═══════════════════════════════════════

def walk_by_notional(levels: List[list], target_notional: float):
    """Покупка: тратим target_notional единиц котируемой валюты, получаем
    базовую монету. Возвращает (кол-во базовой монеты, заполнено ли полностью)."""
    remaining = target_notional
    base_qty = 0.0
    levels_used = 0
    for price, qty in levels:
        if price <= 0 or qty <= 0:
            continue
        levels_used += 1
        level_notional = price * qty
        if level_notional <= remaining:
            base_qty += qty
            remaining -= level_notional
        else:
            base_qty += remaining / price
            remaining = 0.0
            break
    return base_qty, remaining <= 1e-9, levels_used


def walk_by_qty(levels: List[list], target_qty: float):
    """Продажа: отдаём target_qty базовой монеты, получаем котируемую
    валюту. Возвращает (кол-во котируемой валюты, заполнено ли полностью)."""
    remaining = target_qty
    quote_out = 0.0
    levels_used = 0
    for price, qty in levels:
        if price <= 0 or qty <= 0:
            continue
        levels_used += 1
        take = min(qty, remaining)
        quote_out += take * price
        remaining -= take
        if remaining <= 1e-12:
            break
    return quote_out, remaining <= 1e-9, levels_used


# ═══════════════════════════════════════
# ТРЕУГОЛЬНИК: USDT -> COIN -> BRIDGE -> USDT (и обратное направление)
# ═══════════════════════════════════════

async def calc_triangle(session, coin: str, bridge: str, lot_usdt: float) -> List[dict]:
    """Считает ОБА направления треугольника для (coin, bridge) с реальной
    глубиной стакана на всех трёх ногах. Возвращает список найденных
    возможностей (может быть 0, 1 или 2 — по одной на направление)."""
    ob_coin_usdt = await get_orderbook_kucoin(session, coin, QUOTE)
    ob_coin_bridge = await get_orderbook_kucoin(session, coin, bridge)
    ob_bridge_usdt = await get_orderbook_kucoin(session, bridge, QUOTE)

    if not ob_coin_usdt or not ob_coin_bridge or not ob_bridge_usdt:
        return []  # какой-то из трёх пар нет на KuCoin — это нормально, не для всех монет есть мост

    fee = FEES.get("KuCoin", 0.1) / 100
    results = []
    books = {"coin_usdt": ob_coin_usdt, "coin_bridge": ob_coin_bridge, "bridge_usdt": ob_bridge_usdt}

    # Проверка глубины — если хоть одна из трёх ног тонкая, весь маршрут
    # считается непроверенным независимо от того, что покажет расчёт спреда.
    thin = False
    for name, ob in books.items():
        if len(ob["bids"]) < MIN_DEPTH_LEVELS or len(ob["asks"]) < MIN_DEPTH_LEVELS:
            thin = True

    # --- Путь A: USDT -> COIN -> BRIDGE -> USDT ---
    coins, full1, lv1 = walk_by_notional(ob_coin_usdt["asks"], lot_usdt)
    if full1 and coins > 0:
        coins_after_fee = coins * (1 - fee)
        bridge_out, full2, lv2 = walk_by_qty(ob_coin_bridge["bids"], coins_after_fee)
        if full2 and bridge_out > 0:
            bridge_after_fee = bridge_out * (1 - fee)
            final_usdt, full3, lv3 = walk_by_qty(ob_bridge_usdt["bids"], bridge_after_fee)
            if full3 and final_usdt > 0:
                final_after_fee = final_usdt * (1 - fee)
                profit = final_after_fee - lot_usdt
                net_pct = profit / lot_usdt * 100
                results.append({
                    "coin": coin, "bridge": bridge,
                    "path": f"USDT→{coin}→{bridge}→USDT",
                    "net_pct": round(net_pct, 4), "profit_usdt": round(profit, 4),
                    "levels": [lv1, lv2, lv3], "thin_book": thin,
                })

    # --- Путь B: USDT -> BRIDGE -> COIN -> USDT ---
    bridge_qty, full1b, lv1b = walk_by_notional(ob_bridge_usdt["asks"], lot_usdt)
    if full1b and bridge_qty > 0:
        bridge_after_fee = bridge_qty * (1 - fee)
        coin_qty, full2b, lv2b = walk_by_notional(ob_coin_bridge["asks"], bridge_after_fee)
        if full2b and coin_qty > 0:
            coin_after_fee = coin_qty * (1 - fee)
            final_usdt, full3b, lv3b = walk_by_qty(ob_coin_usdt["bids"], coin_after_fee)
            if full3b and final_usdt > 0:
                final_after_fee = final_usdt * (1 - fee)
                profit = final_after_fee - lot_usdt
                net_pct = profit / lot_usdt * 100
                results.append({
                    "coin": coin, "bridge": bridge,
                    "path": f"USDT→{bridge}→{coin}→USDT",
                    "net_pct": round(net_pct, 4), "profit_usdt": round(profit, 4),
                    "levels": [lv1b, lv2b, lv3b], "thin_book": thin,
                })

    return results


async def scan_triangles(session) -> List[dict]:
    found = []
    for coin in SYMBOLS:
        for bridge in BRIDGES:
            if coin == bridge:
                continue
            try:
                results = await calc_triangle(session, coin, bridge, config["lot_usdt"])
            except Exception as e:
                logger.error(f"Triangle {coin}/{bridge}: {e}")
                continue
            for r in results:
                if r["net_pct"] < config["min_profit_pct"]:
                    continue
                found.append(r)
    found.sort(key=lambda x: x["net_pct"], reverse=True)
    return found


def format_signal(opp: dict) -> str:
    warning = ""
    if opp["thin_book"]:
        warning += (
            f"\n⚠️⚠️ *Хотя бы одна из трёх ног имеет меньше {MIN_DEPTH_LEVELS} уровней стакана "
            f"с какой-то стороны — доверять этому сигналу нельзя, проверь `/depthcheck {opp['coin']} "
            f"{opp['bridge']}` перед тем, как на него полагаться.*\n"
        )
    if opp["net_pct"] >= SUSPICIOUS_SPREAD_PCT:
        warning += (
            f"\n⚠️⚠️ *Маржа {opp['net_pct']}% ОЧЕНЬ большая для треугольника на одной бирже — "
            f"скорее всего одна из трёх котировок устарела/рассинхронна, а не настоящая "
            f"возможность.*\n"
        )
    return (
        f"🔺 *ТРЕУГОЛЬНИК (KuCoin): {opp['path']}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔵 ТОЛЬКО МОНИТОРИНГ (реальных ордеров нет)\n\n"
        f"Чистая маржа за круг: `{opp['net_pct']}%`\n"
        f"Прибыль на лот (~{config['lot_usdt']} USDT): `~{opp['profit_usdt']} USDT`\n"
        f"Уровней стакана задействовано на трёх ногах: {opp['levels']}\n"
        f"{warning}\n"
        f"⚠️ Цена актуальна только в момент скана — три последовательные сделки "
        f"занимают время, за которое рынок может сдвинуться.\n\n"
        f"🕐 {datetime.now().strftime('%H:%M:%S')}"
    )


async def scan_cycle(session) -> List[dict]:
    stats["scans"] += 1
    opps = await scan_triangles(session)
    trustworthy = []
    for o in opps:
        if o["thin_book"]:
            stats["thin_book_skipped"] += 1
            continue
        if o["net_pct"] >= SUSPICIOUS_SPREAD_PCT:
            stats["suspicious_skipped"] += 1
            continue
        trustworthy.append(o)
        cs = coin_stats.setdefault(o["coin"], {"signals": 0, "trades": 0, "profit_usdt": 0.0, "best_net_pct": 0.0})
        cs["signals"] += 1
        cs["best_net_pct"] = max(cs["best_net_pct"], o["net_pct"])
    if opps:
        stats["signals"] += len(opps)
    return trustworthy


async def execute_sim(opp: dict):
    trade = {
        "id": len(trade_history) + 1,
        "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "coin": opp["coin"], "path": opp["path"],
        "net_pct": opp["net_pct"], "profit_usdt": opp["profit_usdt"],
    }
    trade_history.append(trade)
    stats["trades_sim"] += 1
    stats["profit_sim"] += opp["profit_usdt"]
    cs = coin_stats.setdefault(opp["coin"], {"signals": 0, "trades": 0, "profit_usdt": 0.0, "best_net_pct": 0.0})
    cs["trades"] += 1
    cs["profit_usdt"] += opp["profit_usdt"]
    logger.info(f"SIM #{trade['id']}: {opp['path']} +{opp['net_pct']}% (~{opp['profit_usdt']} USDT)")


# ═══════════════════════════════════════
# КОМАНДЫ
# ═══════════════════════════════════════

async def handle_command(session, text, chat_id):
    global CHAT_ID
    CHAT_ID = chat_id
    parts = text.strip().split()
    cmd = parts[0].lower()

    if cmd == "/start":
        await send_tg(session,
            f"✅ *TriangleKuCoinBot — треугольный арбитраж внутри KuCoin*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"Только мониторинг — реальных ордеров эта система НЕ отправляет, "
            f"такой возможности физически нет в коде.\n\n"
            f"Ищет рассинхрон по кругу USDT→МОНЕТА→МОСТ→USDT на одной бирже "
            f"(KuCoin), а не между биржами.\n\n"
            f"Монет-кандидатов: {len(SYMBOLS)} | Мосты: {', '.join(BRIDGES)}\n"
            f"⚙️ Лот: `{config['lot_usdt']} USDT` | Порог маржи: `{config['min_profit_pct']}%`\n"
            f"⚙️ Порог подозрительного спреда: `{SUSPICIOUS_SPREAD_PCT}%`\n"
            f"⚙️ Минимум уровней стакана на ногу: `{MIN_DEPTH_LEVELS}`\n\n"
            f"*Команды:*\n"
            f"/scan — скан сейчас\n"
            f"/depthcheck МОНЕТА МОСТ — подробный разбор одного треугольника "
            f"(пример: `/depthcheck SUSHI BTC`)\n"
            f"/top — топ маршрутов без порога прямо сейчас\n"
            f"/leaderboard — какие монеты чаще всего дают сигналы\n"
            f"/stats — статистика | /history — последние сигналы\n"
            f"/setprofit 0.15 — порог маржи | /setlot 100 — размер лота\n"
        )

    elif cmd == "/scan":
        await send_tg(session, f"🔍 Считаю треугольники по {len(SYMBOLS)} монетам × {len(BRIDGES)} мостам на KuCoin...")
        opps = await scan_cycle(session)
        if not opps:
            await send_tg(session,
                f"😔 Нет надёжных сигналов (порог {config['min_profit_pct']}%).\n"
                f"Сканов: {stats['scans']} | Отклонено как тонкий стакан: {stats['thin_book_skipped']} | "
                f"Отклонено как неправдоподобное: {stats['suspicious_skipped']}\n"
                f"/top — маршруты без порога, /depthcheck — разбор конкретной пары"
            )
        else:
            await send_tg(session, f"✅ Найдено {len(opps)} надёжных сигналов! Топ-3:")
            for opp in opps[:3]:
                await send_tg(session, format_signal(opp))
                await execute_sim(opp)

    elif cmd == "/depthcheck":
        if len(parts) < 3:
            await send_tg(session, "Пример: `/depthcheck SUSHI BTC` — разбор треугольника "
                                    "USDT→SUSHI→BTC→USDT и обратного направления")
            return
        coin, bridge = parts[1].upper(), parts[2].upper()
        await send_tg(session, f"🔍 Считаю треугольник {coin}/{bridge} на KuCoin с реальной глубиной...")
        results = await calc_triangle(session, coin, bridge, config["lot_usdt"])
        if not results:
            await send_tg(session, f"❌ Не удалось посчитать — вероятно, пары {coin}-{bridge} "
                                    f"или {bridge}-USDT нет на KuCoin.")
            return
        msg = f"📏 *ТРЕУГОЛЬНИК {coin}/{bridge} (KuCoin)*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        for r in results:
            icon = "✅" if not r["thin_book"] and r["net_pct"] < SUSPICIOUS_SPREAD_PCT else "❌"
            msg += (f"{icon} *{r['path']}*\n"
                    f"   Маржа: `{r['net_pct']}%` | Прибыль на лот: `~{r['profit_usdt']} USDT`\n"
                    f"   Уровней на ногах: {r['levels']}\n")
            if r["thin_book"]:
                msg += f"   ⚠️ тонкий стакан на одной из ног (<{MIN_DEPTH_LEVELS} уровней)\n"
            if r["net_pct"] >= SUSPICIOUS_SPREAD_PCT:
                msg += f"   ⚠️ маржа подозрительно велика (≥{SUSPICIOUS_SPREAD_PCT}%)\n"
            msg += "\n"
        await send_tg(session, msg)

    elif cmd == "/top":
        await send_tg(session, "📊 Считаю все треугольники без порога (может занять время)...")
        saved = config["min_profit_pct"]
        config["min_profit_pct"] = -999
        opps = await scan_triangles(session)
        config["min_profit_pct"] = saved
        if not opps:
            await send_tg(session, "❌ Нет данных вообще ни по одному маршруту.")
            return
        msg = f"📊 *ТОП-20 ТРЕУГОЛЬНИКОВ — {datetime.now().strftime('%H:%M:%S')}*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        for i, o in enumerate(opps[:20], 1):
            flags = ""
            if o["thin_book"]:
                flags += " 🔴тонкий стакан"
            if o["net_pct"] >= SUSPICIOUS_SPREAD_PCT:
                flags += " ⚠️подозрительно"
            icon = "🟢" if o["net_pct"] >= saved and not flags else "🔴"
            msg += f"{icon} *{i}. {o['path']}*\n   Маржа: `{o['net_pct']}%`{flags}\n"
        msg += f"\n_Порог сигнала: {saved}%_"
        await send_tg(session, msg)

    elif cmd == "/leaderboard":
        ranked = sorted(coin_stats.items(), key=lambda kv: kv[1]["signals"], reverse=True)
        ranked = [r for r in ranked if r[1]["signals"] > 0][:20]
        if not ranked:
            await send_tg(session, "Пока нет ни одного надёжного сигнала. Дай боту поработать подольше.")
            return
        msg = "🏆 *РЕЙТИНГ КАНДИДАТОВ*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        for i, (sym, cs) in enumerate(ranked, 1):
            msg += (f"{i}. *{sym}* — сигналов: `{cs['signals']}` | сделок: `{cs['trades']}` | "
                    f"P&L: `{round(cs['profit_usdt'],3)} USDT` | лучшая маржа: `{cs['best_net_pct']}%`\n")
        await send_tg(session, msg)

    elif cmd == "/stats":
        uptime = datetime.now() - stats["start_time"]
        h = int(uptime.total_seconds() // 3600)
        m = int((uptime.total_seconds() % 3600) // 60)
        await send_tg(session,
            f"📈 *СТАТИСТИКА*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"🔵 ТОЛЬКО МОНИТОРИНГ — реальных ордеров нет\n"
            f"Аптайм: {h}ч {m}м\n\n"
            f"🔍 Сканов: {stats['scans']}\n"
            f"🎯 Надёжных сигналов: {stats['signals']}\n"
            f"✅ Сделок (симуляция): {stats['trades_sim']}\n"
            f"💰 Прибыль (симуляция): {round(stats['profit_sim'], 4)} USDT\n"
            f"🚫 Отклонено — тонкий стакан: {stats['thin_book_skipped']}\n"
            f"🚫 Отклонено — неправдоподобный спред: {stats['suspicious_skipped']}\n"
            f"❌ Ошибок: {stats['errors']}\n\n"
            f"⚙️ Лот: {config['lot_usdt']} USDT | Порог маржи: {config['min_profit_pct']}%\n"
            f"⚙️ Порог подозрительного спреда: {SUSPICIOUS_SPREAD_PCT}%\n"
            f"⚙️ Минимум уровней стакана: {MIN_DEPTH_LEVELS}\n"
            f"⚙️ Монет в скрининге: {len(SYMBOLS)} | Мосты: {', '.join(BRIDGES)}\n"
        )

    elif cmd == "/history":
        if not trade_history:
            await send_tg(session, "📋 Нет сигналов в этой сессии.")
            return
        msg = "📋 *ПОСЛЕДНИЕ НАДЁЖНЫЕ СИГНАЛЫ*\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        for t in trade_history[-10:][::-1]:
            msg += f"#{t['id']} *{t['path']}*\n   +{t['net_pct']}% | ~{t['profit_usdt']} USDT | {t['time']}\n\n"
        await send_tg(session, msg)

    elif cmd == "/setprofit":
        if len(parts) < 2:
            await send_tg(session, "Пример: `/setprofit 0.15`")
            return
        try:
            config["min_profit_pct"] = float(parts[1])
            await send_tg(session, f"✅ Порог маржи: `{config['min_profit_pct']}%`")
        except Exception:
            await send_tg(session, "❌ Пример: `/setprofit 0.15`")

    elif cmd == "/setlot":
        if len(parts) < 2:
            await send_tg(session, "Пример: `/setlot 100`")
            return
        try:
            config["lot_usdt"] = float(parts[1])
            await send_tg(session, f"✅ Лот: `{config['lot_usdt']} USDT`")
        except Exception:
            await send_tg(session, "❌ Пример: `/setlot 100`")

    else:
        await send_tg(session,
            "/start /scan /top /depthcheck МОНЕТА МОСТ\n"
            "/leaderboard /stats /history\n"
            "/setprofit 0.15 /setlot 100\n\n"
            "Это только монитор — реальных ордеров тут нет и не будет."
        )


async def polling_loop(session):
    offset = 0
    while True:
        updates = await get_updates(session, offset)
        for update in updates:
            offset = update["update_id"] + 1
            msg = update.get("message", {})
            if msg:
                chat_id = msg["chat"]["id"]
                text = msg.get("text", "")
                if text.startswith("/"):
                    try:
                        await handle_command(session, text, chat_id)
                    except Exception as e:
                        logger.error(f"handle_command упал на '{text}': {e}")
                        try:
                            await send_tg(session, f"⚠️ Ошибка при обработке `{text.split()[0]}`: `{e}`\nБот продолжает работать.")
                        except Exception:
                            pass
        await asyncio.sleep(1)


async def scan_loop(session):
    await asyncio.sleep(15)
    while True:
        try:
            opps = await scan_cycle(session)
            logger.info(f"Scan #{stats['scans']}: {len(opps)} надёжных сигналов")
            for opp in opps[:5]:
                key = f"{opp['coin']}-{opp['bridge']}-{opp['path']}"
                now = datetime.now().timestamp()
                if now - last_signal_time.get(key, 0) > 180:
                    last_signal_time[key] = now
                    if CHAT_ID:
                        await send_tg(session, format_signal(opp))
                        await asyncio.sleep(0.7)
                    await execute_sim(opp)
        except Exception as e:
            stats["errors"] += 1
            logger.error(f"Scan error: {e}")
        await asyncio.sleep(config["scan_interval"])


async def main():
    if not TG_TOKEN:
        logger.error("ARB_BOT_TOKEN не установлен!")
        return
    logger.info(
        f"TriangleKuCoinBot (только мониторинг) | {len(SYMBOLS)} монет × {len(BRIDGES)} мостов | "
        f"лот {config['lot_usdt']} USDT | порог {config['min_profit_pct']}% | "
        f"подозрительный спред >{SUSPICIOUS_SPREAD_PCT}% | мин. уровней стакана {MIN_DEPTH_LEVELS}"
    )
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        results = await asyncio.gather(
            polling_loop(session),
            scan_loop(session),
            return_exceptions=True,
        )
        names = ["polling_loop", "scan_loop"]
        for name, result in zip(names, results):
            if isinstance(result, Exception):
                logger.error(f"Фоновая задача {name} упала с исключением: {result}")


if __name__ == "__main__":
    asyncio.run(main())
