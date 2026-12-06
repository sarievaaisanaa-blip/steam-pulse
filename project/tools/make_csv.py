"""
Создаёт два CSV-файла проекта в папке project/data/:

  games.csv  - СПРАВОЧНИК: каталог магазина, 30 реальных игр Steam
               (название, цена берутся из Steam прямо сейчас)
  orders.csv - СОБЫТИЯ С ДАТОЙ: заказы магазина за сентябрь-декабрь 2026.
               Настоящих заказов у учебного магазина нет, поэтому они
               сгенерированы: на реальные игры и по реальным ценам.

Запуск в терминале:
    cd ~/work/dags/project/tools
    python make_csv.py

Пароль не нужен: скрипт обращается только к открытому API Steam.
Скрипт запускается ОДИН раз: при повторном запуске заказы немного
изменятся (они зависят от текущего онлайна игр).
"""

import csv
import random
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DATA_DIR.mkdir(exist_ok=True)

HEADERS = {"User-Agent": "Mozilla/5.0 (student data engineering project)"}

# Период заказов: с запасом вокруг предзащиты и защиты,
# чтобы преподаватель мог выбрать любую дату в этом диапазоне
START = date(2026, 9, 1)
END = date(2026, 12, 31)

GAMES = [
    730, 570, 578080, 1172470, 271590, 1086940, 1245620, 252490, 1091500, 440,
    230410, 359550, 105600, 413150, 892970, 1623730, 553850, 2358720, 236390, 381210,
    252950, 238960, 1966720, 1145360, 4000, 2050650, 945360, 739630, 322330, 2357570,
]

# служебные "жанры" Steam, которые не описывают саму игру
NOT_A_GENRE = {"Free To Play", "Early Access", "Massively Multiplayer"}

# Жанр в каталоге магазина. Steam перечисляет жанры по алфавиту, и почти у всех
# игр первым идёт "Action", поэтому магазин задаёт основной жанр сам.
STORE_GENRE = {
    730: "Shooter", 570: "MOBA", 578080: "Shooter", 1172470: "Shooter",
    271590: "Action", 1086940: "RPG", 1245620: "RPG", 252490: "Survival",
    1091500: "RPG", 440: "Shooter", 230410: "Action", 359550: "Shooter",
    105600: "Sandbox", 413150: "Simulation", 892970: "Survival", 1623730: "Survival",
    553850: "Shooter", 2358720: "Action", 236390: "Simulation", 381210: "Horror",
    252950: "Sports", 238960: "RPG", 1966720: "Horror", 1145360: "Action",
    4000: "Sandbox", 2050650: "Horror", 945360: "Party", 739630: "Horror",
    322330: "Survival", 2357570: "Shooter",
}


# ---------------------------------------------------------------------------
# 1. Справочник игр из Steam
# ---------------------------------------------------------------------------
def fetch_game(appid):
    resp = requests.get(
        "https://store.steampowered.com/api/appdetails",
        params={"appids": appid, "cc": "us"}, headers=HEADERS, timeout=30,
    )
    resp.raise_for_status()
    item = resp.json()[str(appid)]
    if not item.get("success"):
        raise ValueError(f"Steam не отдал карточку игры {appid}")
    d = item["data"]

    genres = [g["description"] for g in d.get("genres", [])]
    main = [g for g in genres if g not in NOT_A_GENRE]
    price = (d.get("price_overview") or {}).get("initial", 0) / 100  # центы -> доллары

    return {
        "appid": appid,
        "name": d.get("name"),
        "genre": STORE_GENRE.get(appid) or (main[0] if main else "Other"),
        "is_free": d.get("is_free", False),
        "price_usd": f"{price:.2f}",
        "release_date": (d.get("release_date") or {}).get("date", ""),
    }


def fetch_online(appid):
    resp = requests.get(
        "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/",
        params={"appid": appid}, headers=HEADERS, timeout=30,
    )
    resp.raise_for_status()
    return resp.json().get("response", {}).get("player_count") or 0


def build_games():
    games, online = [], {}
    for appid in GAMES:
        g = fetch_game(appid)
        online[appid] = fetch_online(appid)
        games.append(g)
        print(f"  {g['name']:<30} {g['genre']:<12} ${g['price_usd']:>6}  онлайн {online[appid]}")
        time.sleep(1.5)  # магазин Steam не любит частые запросы
    return games, online


# ---------------------------------------------------------------------------
# 2. Заказы магазина (генерация)
# ---------------------------------------------------------------------------
def build_orders(games, online):
    random.seed(42)  # фиксируем случайность

    # Продаём только платные игры. Чем популярнее игра (онлайн),
    # тем чаще её покупают; дорогие игры покупают чуть реже.
    paid = [g for g in games if float(g["price_usd"]) > 0]
    weights = [
        (online[g["appid"]] + 1000) ** 0.5 / float(g["price_usd"]) ** 0.3
        for g in paid
    ]

    weekday_factor = {0: 0.9, 1: 0.85, 2: 0.9, 3: 0.95, 4: 1.1, 5: 1.3, 6: 1.25}

    orders = []
    order_id = 100001
    day = START
    while day <= END:
        n = int(120 * weekday_factor[day.weekday()] * random.uniform(0.8, 1.2))
        for _ in range(n):
            g = random.choices(paid, weights=weights)[0]
            ts = datetime(day.year, day.month, day.day) + timedelta(
                seconds=random.randint(0, 86399)
            )
            status = random.choices(["paid", "refunded", "pending"], weights=[88, 7, 5])[0]
            orders.append({
                "order_id": order_id,
                "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "customer_id": random.randint(1, 3000),
                "appid": g["appid"],
                "price_usd": g["price_usd"],
                "status": status,
            })
            order_id += 1
        day += timedelta(days=1)

    orders.sort(key=lambda o: o["order_ts"])

    # Немного "грязи", как в реальных выгрузках. Её исправит слой ods:
    #  - статус с пробелами и в другом регистре
    #  - пустой customer_id
    #  - повторы строк (одна выгрузка попала в файл дважды)
    for o in random.sample(orders, k=len(orders) * 3 // 100):
        o["status"] = random.choice([o["status"].upper(), f" {o['status']} ", o["status"].title()])
    for o in random.sample(orders, k=len(orders) // 200):
        o["customer_id"] = ""
    dups = [dict(o) for o in random.sample(orders, k=len(orders) // 100)]
    for d in dups:
        orders.insert(random.randint(0, len(orders)), d)

    return orders


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    print("1) Скачиваю каталог игр из Steam (около минуты)...")
    games, online = build_games()
    write_csv(DATA_DIR / "games.csv", games)

    print("\n2) Генерирую заказы...")
    orders = build_orders(games, online)
    write_csv(DATA_DIR / "orders.csv", orders)

    paid = sum(1 for g in games if float(g["price_usd"]) > 0)
    print(f"\ngames.csv:  {len(games)} игр (платных {paid})")
    print(f"orders.csv: {len(orders)} строк, с {START} по {END}")
    print(f"Файлы лежат в {DATA_DIR}")