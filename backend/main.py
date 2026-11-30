import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

from game import Game  # NEW

# Can set USE_KAFKA=0 to skip Kafka and broadcast directly (useful for local development)
USE_KAFKA = os.getenv("USE_KAFKA", "1") == "1"

# Where the Kafka broker lives. "kafka:9092" inside Docker Compose
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

# The topic (named stream) every stroke is written to
TOPIC = os.getenv("KAFKA_TOPIC", "strokes")

# A unique name for this server. Docker and Kubernetes both set HOSTNAME to a unique container/pod name; the fallback is for local runs.
INSTANCE_ID = os.getenv("HOSTNAME") or uuid.uuid4().hex[:8]

# All currently connected clients (phones, projector, browser tabs)
clients: set[WebSocket] = set()

game = Game()  # NEW

producer: AIOKafkaProducer | None = None


async def broadcast(message: str) -> None:
    """Send a message to every connected client."""
    for ws in list(clients):
        try:
            await ws.send_text(message)
        except Exception:
            clients.discard(ws)


async def publish(message: str) -> None:
    """Where a stroke goes after it arrives from a client.
    With Kafka on, the stroke is written to the Kafka topic. It is NOT sent
    to clients here. Every server (including this one) reads it back from
    Kafka in consume_loop() and broadcasts it from there. That is what lets
    a phone on server 1 draw on a projector connected to server 2.
    """
    if not USE_KAFKA:
        await broadcast(message)
        return

    data = json.loads(message)
    if not isinstance(data, dict):
        return

    # The key decides which partition the message lands in. Same key ->
    # same partition -> guaranteed order. Keying by player keeps each
    # player's start/move/end events in order, which is all the canvas
    # needs, since each player draws on their own layer.
    key = str(data.get("player", "")).encode("utf-8")

    await producer.send_and_wait(TOPIC, value=message.encode("utf-8"), key=key)

async def start_with_retry(make_client, name: str, attempts: int = 30):
    """Start a Kafka client, retrying while the broker boots up.

    Kafka takes several seconds to start. Without this, the web server can
    crash on startup just because it won the race. A fresh client object is
    made for each attempt because a failed one is not safe to reuse.
    """
    for i in range(1, attempts + 1):
        client = make_client()
        try:
            await client.start()
            print(f"[kafka] {name} connected to {KAFKA_BOOTSTRAP}")
            return client
        except KafkaConnectionError:
            print(f"[kafka] {name} can't reach {KAFKA_BOOTSTRAP} "
                  f"(attempt {i}/{attempts}), retrying in 2s")
            try:
                await client.stop()  # clean up the failed attempt
            except Exception:
                pass
            await asyncio.sleep(2)
    raise RuntimeError(f"Kafka {name} could not connect to {KAFKA_BOOTSTRAP}")

async def consume_loop(consumer: AIOKafkaConsumer) -> None:
    """Read every stroke from the topic and push it to this server's clients."""
    async for msg in consumer:
        await broadcast(msg.value.decode("utf-8"))

@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer

    if not USE_KAFKA:
        print("[kafka] USE_KAFKA=0, broadcasting directly")
        yield
        return

    producer = await start_with_retry(
        lambda: AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP),
        "producer",
    )

    consumer = await start_with_retry(
        lambda: AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            # IMPORTANT: each server gets its OWN consumer group.
            # Servers in the SAME group split the partitions between them,
            # so each would only see some strokes. Separate groups mean
            # every server reads every stroke.
            group_id=f"web-{INSTANCE_ID}",
            # A brand-new group starts at the newest message instead of
            # replaying old strokes onto everyone's screen.
            auto_offset_reset="latest",
        ),
        "consumer",
    )

    task = asyncio.create_task(consume_loop(consumer))

    yield  # the app runs here

    task.cancel()
    await consumer.stop()
    await producer.stop()

app = FastAPI(lifespan=lifespan)

""" Not technically necessary, but it's good to have a health check endpoint for the load balancer. """
@app.get("/health")
async def health():
    return {"status": "ok", "server": INSTANCE_ID, "kafka": USE_KAFKA}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    # Tell this client which server (pod) it landed on. Sent directly,
    # not through Kafka, because it's only for this one client.
    await ws.send_text(json.dumps({"type": "hello", "server": INSTANCE_ID}))
    try:
        while True:
            text = await ws.receive_text()
            try:
                msg = json.loads(text)  # CHANGED: keep the parsed message
            except json.JSONDecodeError:
                continue
            if not isinstance(msg, dict):
                continue
            if msg.get("type") == "stroke":
                stroke = game.check_stroke(ws, msg)
                if stroke is None:
                    continue                          # not your turn / invalid: ignore
                await publish(json.dumps(stroke))     # server-stamped stroke goes via Kafka
                await game.after_stroke(stroke)
            else:
                await game.handle(ws, msg)
    except WebSocketDisconnect:
        pass
    finally:
        # Runs on ANY exit (including a Kafka error), so dead
        # connections never pile up in the clients set.
        clients.discard(ws)
        await game.disconnect(ws)  # CHANGED

FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"
app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")