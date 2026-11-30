import json
import math
import random
from dataclasses import dataclass

from fastapi import WebSocket

MAX_PLAYERS = 8
MIN_PLAYERS = 3        # temporarily set to 2 if you want to test with fewer tabs
MAX_NAME_LEN = 16
ROUNDS = 2             # each player draws one line per round

COLORS = ["#e74c3c", "#3498db", "#2ecc71", "#f1c40f",
          "#9b59b6", "#e67e22", "#1abc9c", "#fd79a8"]


@dataclass
class Player:
    id: str
    name: str
    color: str
    ws: WebSocket | None = None  # None means currently disconnected


class Game:
    def __init__(self) -> None:
        self.phase = "LOBBY"   # LOBBY -> DRAWING -> VOTING (voting is the next step)
        self.players: dict[str, Player] = {}
        self.projectors: set[WebSocket] = set()
        self.turn_order: list[str] = []   # one player id per turn
        self.turn = 0                      # index into turn_order
        self.stroking = False              # is the current drawer mid-line?

    # ---------- sending ----------
    async def _send(self, ws: WebSocket, msg: dict) -> None:
        try:
            await ws.send_text(json.dumps(msg))
        except Exception:
            pass  # dead socket; disconnect() will clean it up

    def current_drawer_id(self) -> str | None:
        if self.phase == "DRAWING" and self.turn < len(self.turn_order):
            return self.turn_order[self.turn]
        return None

    def snapshot(self) -> dict:
        """The public game state that everyone is allowed to see."""
        return {
            "type": "state",
            "phase": self.phase,
            "players": [
                {"id": p.id, "name": p.name, "color": p.color,
                 "connected": p.ws is not None}
                for p in self.players.values()
            ],
            "drawer": self.current_drawer_id(),
            "turn": min(self.turn + 1, len(self.turn_order)),  # 1-based for display
            "totalTurns": len(self.turn_order),
            "minPlayers": MIN_PLAYERS,
        }

    async def broadcast_state(self) -> None:
        state = self.snapshot()
        targets = [p.ws for p in self.players.values() if p.ws] + list(self.projectors)
        for ws in targets:
            await self._send(ws, state)

    # ---------- incoming messages ----------
    async def handle(self, ws: WebSocket, msg: dict) -> None:
        kind = msg.get("type")
        if kind == "watch":                       # a projector display
            self.projectors.add(ws)
            await self._send(ws, self.snapshot())
        elif kind == "join":                      # a phone
            await self._join(ws, msg)
        elif kind == "start" and ws in self.projectors:   # only the projector can start
            await self._start()

    async def _join(self, ws: WebSocket, msg: dict) -> None:
        player_id = str(msg.get("playerId", ""))[:32]
        name = str(msg.get("name", "")).strip()[:MAX_NAME_LEN]
        if not player_id:
            return

        existing = self.players.get(player_id)
        if existing:
            existing.ws = ws        # reconnect: reattach this phone to its slot
            player = existing
        else:
            if self.phase != "LOBBY":
                await self._send(ws, {"type": "error", "message": "Game already started."})
                return
            if len(self.players) >= MAX_PLAYERS:
                await self._send(ws, {"type": "error", "message": "Lobby is full."})
                return
            if not name:
                await self._send(ws, {"type": "error", "message": "Enter a name."})
                return
            color = COLORS[len(self.players) % len(COLORS)]
            player = Player(id=player_id, name=name, color=color, ws=ws)
            self.players[player_id] = player

        await self._send(ws, {"type": "joined", "playerId": player.id,
                              "name": player.name, "color": player.color})
        await self.broadcast_state()

    async def disconnect(self, ws: WebSocket) -> None:
        self.projectors.discard(ws)
        drawer_id = self.current_drawer_id()
        drawer_left = False
        for p in self.players.values():
            if p.ws is ws:          # ignore stale sockets that were already replaced
                p.ws = None
                if p.id == drawer_id:
                    drawer_left = True
        if drawer_left:
            self._advance()         # don't leave the game stuck on an absent player
        await self.broadcast_state()

    # ---------- game flow ----------
    async def _start(self) -> None:
        if self.phase != "LOBBY":
            return
        if sum(1 for p in self.players.values() if p.ws) < MIN_PLAYERS:
            return
        ids = list(self.players)
        random.shuffle(ids)
        self.turn_order = ids * ROUNDS     # e.g. [B, A, C, B, A, C]
        self.turn = 0
        self.stroking = False
        self.phase = "DRAWING"
        self._skip_absent()
        await self.broadcast_state()

    def _skip_absent(self) -> None:
        """Move past turns belonging to disconnected players; finish if we run out."""
        while (self.turn < len(self.turn_order)
               and self.players[self.turn_order[self.turn]].ws is None):
            self.turn += 1
        if self.turn >= len(self.turn_order):
            self.phase = "VOTING"

    def _advance(self) -> None:
        self.turn += 1
        self.stroking = False
        self._skip_absent()

    # ---------- strokes ----------
    def check_stroke(self, ws: WebSocket, msg: dict) -> dict | None:
        """Validate a stroke. Returns the clean stroke to publish, or None to reject."""
        if self.phase != "DRAWING":
            return None
        drawer = self.players.get(self.current_drawer_id())
        if drawer is None or drawer.ws is not ws:
            return None                       # not your turn

        phase = msg.get("phase")
        if phase not in ("start", "move", "end"):
            return None
        try:
            x, y = float(msg["x"]), float(msg["y"])
        except (KeyError, TypeError, ValueError):
            return None
        if not (math.isfinite(x) and math.isfinite(y)):
            return None
        x, y = min(max(x, 0.0), 1.0), min(max(y, 0.0), 1.0)

        # One continuous line per turn: start once, move only mid-line, end finishes it
        if phase == "start":
            if self.stroking:
                return None
            self.stroking = True
        elif not self.stroking:
            return None

        # Player and color come from the server, never from the client
        return {"type": "stroke", "player": drawer.id, "color": drawer.color,
                "phase": phase, "x": x, "y": y}

    async def after_stroke(self, stroke: dict) -> None:
        """Called after the stroke has been published. An 'end' finishes the turn."""
        if stroke["phase"] == "end":
            self._advance()
            await self.broadcast_state()