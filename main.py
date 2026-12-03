import time
from contextlib import asynccontextmanager

import psycopg
import structlog
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Histogram,
    generate_latest,
)

from pydantic import BaseModel

from config import settings

structlog.configure( # настраиваем библиотеку один раз при старте файла (не внутри функций).
    processors=[ # список обработчиков, через которые проходит каждая запись лога, по порядку:
        structlog.processors.add_log_level, # добавляет поле уровня ( info , warning , error );
        structlog.processors.TimeStamper(fmt="iso"), # добавляет метку времени в стандартном формате;
        structlog.processors.JSONRenderer(), # превращает всё в одну JSON-строку.
    ],
)
logger = structlog.get_logger() # создаём объект logger , которым будем пользоваться дальше по всему файлу.

REQUESTS = Counter(
    "http_requests_total",
    "Всего HTTP-запросов",
    ["method", "path", "status"],
) # создаём счётчик с именем http_requests_total , коротким описанием
# и тремя метками. Метки — это как колонки в таблице: каждая уникальная комбинация
# метода/пути/кода получит свой собственный отсчёт.

LATENCY = Histogram(
    "http_request_duration_seconds",
    "Время ответа в секундах",
    ["method", "path"],
)
# Histogram — то же самое что и Counter, но для времени: у гистограммы метки только method
# и path (без status — нас интересует скорость независимо от кода ответа).

def connect():
    return psycopg.connect(settings.database_url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    with connect() as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS messages ("
            "id SERIAL PRIMARY KEY, author TEXT, text TEXT)"
        )
    yield

app = FastAPI(lifespan=lifespan)

class Message(BaseModel):
    author: str
    text: str


@app.get("/")
def index():
    return {"message": settings.greeting}

@app.middleware("http") # говорит FastAPI «пропускай через эту функцию вообще любой HTTP-запрос
async def observe_requests(request: Request, call_next):
    start = time.perf_counter() # засекаем время до обработки запроса.
    response = await call_next(request) # передать запрос дальше, к нужному эндпоинту, и подождать ответ.
    duration = time.perf_counter() - start # — считаем время после, когда ответ уже готов

    REQUESTS.labels(request.method, request.url.path, #говорим: «эта метрика — про GET, про /ready , про код 200» (конкретную комбинацию значений меток).
response.status_code).inc() #.inc() — увеличить счётчик на 1.
    LATENCY.labels(request.method, request.url.path).observe(duration) # .observe(duration) — положить очередной замер времени в гистограмму.

    logger.info(
        "http_request",
        method=request.method,
        path=request.url.path,
        status=response.status_code,
    )
    return response

@app.get("/health")
def health():
    return {"status": "alive"} #было ok стало alive

@app.get("/ready")
def readiness():
    try:
        with psycopg.connect(settings.database_url, connect_timeout=2) as conn: #пробуем подключиться к базе, но не ждём вечно: connect_timeout=2 сдаётся через 2 секунды.
            conn.execute("SELECT 1") # запрос, чтобы убедиться, что база не просто «слушает порт», а реально отвечает.
    except psycopg.Error: # ловим именно ошибки базы данных (а не вообще любую ошибку в коде)
        logger.warning("readiness_failed", reason="database_unavailable") # записываем в лог предупреждение с причиной.
        raise HTTPException(status_code=503, detail="not ready") #возвращаем клиенту стандартный код 503 «сервис временно недоступен».
    return {"status": "ready"}


@app.get("/messages")
def list_messages():
    with connect() as conn:
        rows = conn.execute(
            "SELECT author, text FROM messages ORDER BY id DESC"
        ).fetchall()
    return [{"author": author, "text": text} for author, text in rows]


@app.post("/messages")
def add_message(message: Message):
    with connect() as conn:
        conn.execute(
            "INSERT INTO messages (author, text) VALUES (%s, %s)",
            (message.author, message.text),
        )
    return {"ok": True}

class Alert(BaseModel): # Pydantic-модель одного алерта.
    status: str
    labels: dict[str, str]
    annotations: dict[str, str] = {} # со значением по умолчанию {} , на случай если у алерта аннотаций не будет вовсе.

class AlertmanagerWebhook(BaseModel): # — модель всего тела запроса: общий status и список alerts .
    status: str
    alerts: list[Alert]

@app.post("/alerts/webhook") # новый маршрут, принимающий POST
def alerts_webhook(payload: AlertmanagerWebhook): # FastAPI сам разберёт входящий JSON в объект payload по описанной модели.
    for alert in payload.alerts: # Alertmanager может прислать сразу несколько алертов в одной группе, поэтому логируем каждый по отдельности.
        logger.warning( # используем уровень warning , а не info : это не рядовое событие, а сигнал о проблеме.
            "alert_received", # позиционный аргумент, определяющий название события (event message).
            alertname=alert.labels.get("alertname"), # безопасное извлечение имени алерта из словаря labels
            severity=alert.labels.get("severity"), # аналогичный безопасный забор уровня критичности (например, critical или warning ) из словаря labels .
            status=alert.status, # прямое обращение к полю status Pydantic-модели (показывает состояние алерта: "firing" — горит, или "resolved" — потух).
            summary=alert.annotations.get("summary"), # безопасное чтение краткого текстового описания проблемы из словаря annotations .
        )
    return {"received": len(payload.alerts)} # Alertmanager ожидает от вебхука код 200 в ответ, иначе будет считать доставку неудачной и повторять попытку.

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
# generate_latest() — функция из prometheus_client , которая собирает все
# заведённые в файле метрики (у нас пока REQUESTS и LATENCY ) в специальный текстовый формат.
# Response(..., media_type=CONTENT_TYPE_LATEST) — оборачиваем этот текст в
# ответ с правильным типом содержимого, чтобы Prometheus (в следующей лекции) понял, что перед ним.