import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import time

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

# One message per finished game (word, impostor, players). Kafka creates
# this topic automatically the first time a game is saved.
GAMES_TOPIC = os.getenv("KAFKA_GAMES_TOPIC", "games")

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

# ------------------------------------------------------------
# Game history: read straight back out of Kafka
# ------------------------------------------------------------
# WebSockets forget a message the moment it's delivered. Kafka keeps every
# message on disk (7 days by default), so finished games and every stroke
# in them can be read again later, by any pod. That's what these do.

async def save_game(summary: dict) -> None:
    """Called by game.py when a game ends: write its summary to Kafka."""
    if not USE_KAFKA:
        return
    await producer.send_and_wait(
        GAMES_TOPIC,
        value=json.dumps(summary).encode("utf-8"),
        key=str(summary["gameId"]).encode("utf-8"),
    )


async def read_whole_topic(topic: str, max_seconds: float = 8.0) -> list:
    """Read every message currently stored in a topic, oldest first.

    Set up the same way as the live consumer: give it
    the topic name and let Kafka hand it the partitions.
    """
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        deadline = time.monotonic() + max_seconds

        # Wait until Kafka has handed this consumer the topic's partitions
        while not consumer.assignment() and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
        tps = list(consumer.assignment())
        if not tps:
            print(f"[history] got no partitions for '{topic}'")
            return []

        end = await consumer.end_offsets(tps)       # where the topic ends right now
        stored = sum(end.values())

        out = []
        while time.monotonic() < deadline:
            positions = [await consumer.position(tp) for tp in tps]
            if all(pos >= end[tp] for pos, tp in zip(positions, tps)):
                break                               # read everything up to the end
            batches = await consumer.getmany(timeout_ms=500)
            for tp, msgs in batches.items():
                for m in msgs:
                    if m.offset < end.get(tp, 0):
                        try:
                            out.append((m.timestamp, json.loads(m.value)))
                        except (ValueError, TypeError):
                            pass
        out.sort(key=lambda pair: pair[0])
        print(f"[history] read {len(out)} messages from '{topic}' "
              f"({len(tps)} partitions, end offsets add up to {stored})")
        return out
    finally:
        await consumer.stop()


async def load_history(limit: int = 10) -> list[dict]:
    """The most recent finished games, newest first."""
    games = [value for _, value in await read_whole_topic(GAMES_TOPIC)
             if isinstance(value, dict) and value.get("gameId")]
    games.sort(key=lambda g: g.get("endedAt", 0), reverse=True)
    return games[:limit]


async def load_replay(game_id: str) -> list[dict]:
    """Every stroke from one game, in the order they were drawn."""
    strokes = []
    for ts, value in await read_whole_topic(TOPIC):
        if isinstance(value, dict) and value.get("gameId") == game_id:
            value["t"] = ts                   # Kafka's timestamp, for replay timing
            strokes.append(value)
    return strokes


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
game.on_game_over = save_game   # finished games get written to Kafka

""" Not technically necessary, but it's good to have a health check endpoint for the load balancer. """
@app.get("/health")
async def health():
    return {"status": "ok", "server": INSTANCE_ID, "kafka": USE_KAFKA}


async def send_history(ws: WebSocket, msg: dict) -> None:
    """Answer a history or replay request, only to the client who asked."""
    if not USE_KAFKA:
        await ws.send_text(json.dumps({"type": msg["type"], "kafka": False,
                                       "games": [], "strokes": []}))
        return
    try:
        if msg["type"] == "history":
            reply = {"type": "history", "games": await load_history()}
        else:
            game_id = str(msg.get("gameId", ""))
            reply = {"type": "replay", "gameId": game_id,
                     "strokes": await load_replay(game_id)}
    except Exception as e:
        print(f"[history] read failed: {e}")
        reply = {"type": msg["type"], "error": "Could not read from Kafka",
                 "games": [], "strokes": []}
    await ws.send_text(json.dumps(reply))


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
            kind = msg.get("type")

            if kind in ("doodle", "clear"):
                # draw-test.html free drawing: no game rules, straight to Kafka.
                # Used to demo multiple pods; game pages ignore these messages.
                await publish(text)
                continue

            if kind in ("history", "replay"):
                await send_history(ws, msg)
                continue

            if kind == "stroke":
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