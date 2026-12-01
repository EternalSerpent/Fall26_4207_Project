import json
import math
import random
import time
import uuid
from collections import Counter
from dataclasses import dataclass

from fastapi import WebSocket

MAX_PLAYERS = 8
MIN_PLAYERS = 3        # temporarily set to 2 if you want to test with fewer tabs
MAX_NAME_LEN = 16
ROUNDS = 2             # each player draws one line per round

COLORS = ["#e74c3c", "#3498db", "#2ecc71", "#f1c40f",
          "#9b59b6", "#e67e22", "#1abc9c", "#fd79a8"]

# (category, word). Everyone sees the category; only Artists see the word.
WORDS = [
    ("WashU", "Brookings Hall"),
    ("WashU", "Bear"),
    ("St. Louis", "Gateway Arch"),
    ("St. Louis", "Toasted ravioli"),
    ("Animal", "Giraffe"),
    ("Animal", "Octopus"),
    ("Animal", "Penguin"),
    ("Food", "Pizza"),
    ("Food", "Ice cream cone"),
    ("Food", "Banana"),
    ("Object", "Umbrella"),
    ("Object", "Bicycle"),
    ("Object", "Scissors"),
    ("Place", "Beach"),
    ("Place", "Castle"),
]


@dataclass
class Player:
    id: str
    name: str
    color: str
    ws: WebSocket | None = None  # None means currently disconnected


class Game:
    def __init__(self) -> None:
        self.players: dict[str, Player] = {}
        self.projectors: set[WebSocket] = set()
        # main.py sets this to a function that saves finished games to Kafka
        self.on_game_over = None
        self._reset_round()

    def _reset_round(self) -> None:
        """Everything that belongs to one game (players stay)."""
        self.phase = "LOBBY"   # LOBBY -> DRAWING -> VOTING -> REVEAL -> LOBBY
        self.game_id: str | None = None    # new id each game; clients clear the board on change
        self.turn_order: list[str] = []    # one player id per turn
        self.turn = 0                      # index into turn_order
        self.stroking = False              # is the current drawer mid-line?
        self.impostor_id: str | None = None
        self.category: str | None = None
        self.word: str | None = None
        self.votes: dict[str, str] = {}    # voter id -> suspect id
        self.result: dict | None = None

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

    def _connected_ids(self) -> list[str]:
        return [p.id for p in self.players.values() if p.ws]

    def _player_for(self, ws: WebSocket) -> Player | None:
        for p in self.players.values():
            if p.ws is ws:
                return p
        return None

    def snapshot(self) -> dict:
        """The public game state that everyone is allowed to see."""
        return {
            "type": "state",
            "phase": self.phase,
            "gameId": self.game_id,
            "players": [
                {"id": p.id, "name": p.name, "color": p.color,
                 "connected": p.ws is not None}
                for p in self.players.values()
            ],
            "drawer": self.current_drawer_id(),
            "turn": min(self.turn + 1, len(self.turn_order)),  # 1-based for display
            "totalTurns": len(self.turn_order),
            "minPlayers": MIN_PLAYERS,
            "category": self.category,              # public: everyone knows it
            "voted": list(self.votes),              # who has voted, but not for whom
            "votersNeeded": len(self._connected_ids()),
            "result": self.result,                  # only set in REVEAL
        }

    async def broadcast_state(self) -> None:
        state = self.snapshot()
        targets = [p.ws for p in self.players.values() if p.ws] + list(self.projectors)
        for ws in targets:
            await self._send(ws, state)

    def _role_msg(self, player_id: str) -> dict:
        """The secret part, sent ONLY to that one player's phone."""
        if player_id == self.impostor_id:
            return {"type": "role", "role": "impostor", "category": self.category}
        return {"type": "role", "role": "artist",
                "category": self.category, "word": self.word}

    # ---------- incoming messages ----------
    async def handle(self, ws: WebSocket, msg: dict) -> None:
        kind = msg.get("type")
        if kind == "watch":                       # a projector display
            self.projectors.add(ws)
            await self._send(ws, self.snapshot())
        elif kind == "join":                      # a phone
            await self._join(ws, msg)
        elif kind == "vote":                      # a phone voting
            await self._vote(ws, msg)
        # Only the projector can control the game
        elif kind == "start" and ws in self.projectors:
            await self._start()
        elif kind == "reveal" and ws in self.projectors:
            await self._reveal()
        elif kind == "play_again" and ws in self.projectors:
            await self._play_again()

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
            used = {p.color for p in self.players.values()}
            color = next((c for c in COLORS if c not in used), COLORS[0])
            player = Player(id=player_id, name=name, color=color, ws=ws)
            self.players[player_id] = player

        await self._send(ws, {"type": "joined", "playerId": player.id,
                              "name": player.name, "color": player.color})
        if self.phase != "LOBBY":
            await self._send(ws, self._role_msg(player.id))   # reconnecting mid-game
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
        await self._maybe_finish_voting()   # the last missing voter may have left

    # ---------- game flow ----------
    async def _start(self) -> None:
        if self.phase != "LOBBY":
            return
        connected = self._connected_ids()
        if len(connected) < MIN_PLAYERS:
            return

        self.game_id = uuid.uuid4().hex[:8]
        self.category, self.word = random.choice(WORDS)
        self.impostor_id = random.choice(connected)

        ids = list(self.players)
        random.shuffle(ids)
        if ids[0] == self.impostor_id:     # the Impostor never has to go first
            ids.append(ids.pop(0))
        self.turn_order = ids * ROUNDS     # e.g. [B, A, C, B, A, C]
        self.turn = 0
        self.stroking = False
        self.votes = {}
        self.result = None
        self.phase = "DRAWING"

        # Each phone gets its own role privately, never through broadcast
        for p in self.players.values():
            if p.ws:
                await self._send(p.ws, self._role_msg(p.id))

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

    # ---------- voting ----------
    async def _vote(self, ws: WebSocket, msg: dict) -> None:
        if self.phase != "VOTING":
            return
        voter = self._player_for(ws)
        if voter is None:
            return
        target = str(msg.get("target", ""))
        if target not in self.players or target == voter.id:
            return                          # unknown player, or voting for yourself
        self.votes[voter.id] = target       # voting again changes your vote
        await self.broadcast_state()
        await self._maybe_finish_voting()

    async def _maybe_finish_voting(self) -> None:
        """Reveal automatically once every connected player has voted."""
        if self.phase != "VOTING":
            return
        connected = self._connected_ids()
        if connected and all(pid in self.votes for pid in connected):
            await self._reveal()

    async def _reveal(self) -> None:
        if self.phase != "VOTING":
            return
        tally = Counter(self.votes.values())
        top = max(tally.values(), default=0)
        leaders = [pid for pid, n in tally.items() if n == top]
        # Artists win only if the Impostor alone got the most votes (a tie lets them escape)
        caught = top > 0 and leaders == [self.impostor_id]
        self.result = {
            "impostor": self.impostor_id,
            "word": self.word,
            "category": self.category,
            "votes": dict(tally),           # suspect id -> number of votes
            "caught": caught,
        }
        self.phase = "REVEAL"
        await self.broadcast_state()

        # Save a summary of this game for the history list. Names are copied
        # in because players can leave before anyone looks at the history
        if self.on_game_over:
            summary = {
                "gameId": self.game_id,
                "category": self.category,
                "word": self.word,
                "impostor": self.players[self.impostor_id].name,
                "caught": caught,
                "players": [{"id": p.id, "name": p.name, "color": p.color}
                            for p in self.players.values()],
                "endedAt": int(time.time() * 1000),
            }
            try:
                await self.on_game_over(summary)
            except Exception as e:     # history failing must never break the game
                print(f"[history] could not save game {self.game_id}: {e}")

    async def _play_again(self) -> None:
        if self.phase != "REVEAL":
            return
        # Keep everyone who is still here; drop players who left
        self.players = {pid: p for pid, p in self.players.items() if p.ws}
        self._reset_round()
        await self.broadcast_state()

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

        # Player and color come from the server, never from the client.
        # gameId tags which game this stroke belongs to (needed for history).
        return {"type": "stroke", "gameId": self.game_id, "player": drawer.id,
                "color": drawer.color, "phase": phase, "x": x, "y": y}

    async def after_stroke(self, stroke: dict) -> None:
        """Called after the stroke has been published. An 'end' finishes the turn."""
        if stroke["phase"] == "end":
            self._advance()
            await self.broadcast_state()