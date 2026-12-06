"""
Создаёт (или обновляет) оба CDC-коннектора в Kafka Connect и показывает их статус.

Запуск в терминале:
    cd ~/work/dags/project/cdc
    read -s SARIEVA_PG_PASS && export SARIEVA_PG_PASS
    python register_connectors.py

В JSON-файлах вместо секрета стоит заглушка ${SARIEVA_PG_PASS}.
Скрипт подставляет значение из переменной окружения только в момент отправки,
поэтому в файлах проекта секрет не хранится.

Только посмотреть статус, ничего не меняя:
    python register_connectors.py status
"""

import json
import os
import sys
import time
from pathlib import Path

import requests

CONNECT_URL = "http://kafka-connect:8083"
HERE = Path(__file__).resolve().parent
CONNECTORS = ["prices-source-sarieva.json", "sink-sarieva.json"]


def show_status(name):
    resp = requests.get(f"{CONNECT_URL}/connectors/{name}/status", timeout=10)
    if resp.status_code == 404:
        print(f"  {name}: не найден")
        return
    st = resp.json()
    tasks = ", ".join(t["state"] for t in st.get("tasks", [])) or "задач пока нет"
    print(f"  {name}: коннектор {st['connector']['state']}, задачи: {tasks}")
    for t in st.get("tasks", []):
        if t["state"] == "FAILED":
            print("    ошибка:", t.get("trace", "")[:800])


def register(filename, secret):
    text = (HERE / filename).read_text(encoding="utf-8")
    cfg = json.loads(text.replace("${SARIEVA_PG_PASS}", secret))
    name = cfg["name"]
    # PUT .../config создаёт коннектор, а если он уже есть - обновляет (можно запускать повторно)
    resp = requests.put(f"{CONNECT_URL}/connectors/{name}/config", json=cfg["config"], timeout=30)
    if resp.status_code >= 400:
        raise RuntimeError(f"{name}: Kafka Connect вернул {resp.status_code}: {resp.text[:800]}")
    print(f"  {name}: отправлен ({'создан' if resp.status_code == 201 else 'обновлён'})")


if __name__ == "__main__":
    names = [json.loads((HERE / f).read_text(encoding="utf-8"))["name"] for f in CONNECTORS]

    if len(sys.argv) > 1 and sys.argv[1] == "status":
        for n in names:
            show_status(n)
        sys.exit(0)

    secret = os.environ.get("SARIEVA_PG_PASS")
    if not secret:
        sys.exit("Сначала задайте переменную: read -s SARIEVA_PG_PASS && export SARIEVA_PG_PASS")

    print("Отправляю коннекторы:")
    for f in CONNECTORS:
        register(f, secret)

    print("\nЖду 10 секунд и проверяю статус:")
    time.sleep(10)
    for n in names:
        show_status(n)
    print("\nОба должны быть RUNNING.")
