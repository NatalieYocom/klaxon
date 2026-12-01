import asyncio
from contextlib import asynccontextmanager
from typing import Optional
import aiosqlite
import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel

from database import DB_PATH, init_db, get_all_tiles, get_tile
from monitor import monitor_loop

class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast_state(self):
        tiles = await get_all_tiles()
        payload = {"type": "STATE_SYNC", "tiles": tiles}
        for ws in list(self.active):
            try:
                await ws.send_json(payload)
            except Exception:
                self.disconnect(ws)

manager = ConnectionManager()

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    task = asyncio.create_task(monitor_loop(manager.broadcast_state))
    yield
    task.cancel()

app = FastAPI(title="Klaxon Annunciator Engine", lifespan=lifespan)

# --- Schemas ---
class TileCreate(BaseModel):
    id: str
    position: int = 0
    label: str
    sublabel: str = ""
    tile_type: str = "indicator"
    color: str = "amber"
    sound_profile: str = "klaxon"
    source_type: str = "webhook"
    source_target: str = ""
    poll_interval: int = 15
    fail_threshold: int = 2

class WebhookPayload(BaseModel):
    state: str  # "ALARM" | "NORMAL" | "TRIGGER"
    sublabel: Optional[str] = None

# --- WebSocket Stream ---
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    tiles = await get_all_tiles()
    await ws.send_json({"type": "STATE_SYNC", "tiles": tiles})
    try:
        while True:
            msg = await ws.receive_json()
            if msg.get("type") == "LAMP_TEST":
                for client in list(manager.active):
                    await client.send_json({"type": "LAMP_TEST", "active": msg.get("active", False)})
    except WebSocketDisconnect:
        manager.disconnect(ws)

# --- Panel Builder CRUD ---
@app.get("/api/tiles")
async def list_tiles():
    return await get_all_tiles()

@app.post("/api/tiles")
async def create_or_update_tile(tile: TileCreate):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO tiles (id, position, label, sublabel, tile_type, color, sound_profile, source_type, source_target, poll_interval, fail_threshold)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                position=excluded.position,
                label=excluded.label,
                sublabel=excluded.sublabel,
                tile_type=excluded.tile_type,
                color=excluded.color,
                sound_profile=excluded.sound_profile,
                source_type=excluded.source_type,
                source_target=excluded.source_target,
                poll_interval=excluded.poll_interval,
                fail_threshold=excluded.fail_threshold
        """, (
            tile.id, tile.position, tile.label.upper(), tile.sublabel.upper(),
            tile.tile_type, tile.color, tile.sound_profile,
            tile.source_type, tile.source_target, tile.poll_interval, tile.fail_threshold
        ))
        await db.commit()
    await manager.broadcast_state()
    return {"status": "ok", "id": tile.id}

@app.delete("/api/tiles/{tile_id}")
async def delete_tile(tile_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM tiles WHERE id = ?", (tile_id,))
        await db.commit()
    await manager.broadcast_state()
    return {"status": "deleted"}

# --- External Webhook Receiver (Home Assistant / Scripts) ---
@app.post("/api/hooks/{tile_id}")
async def receive_webhook(tile_id: str, payload: WebhookPayload):
    tile = await get_tile(tile_id)
    if not tile:
        raise HTTPException(status_code=404, detail="Tile not found")

    incoming = payload.state.upper()
    current = tile["state"]
    new_state = current

    if incoming in ("ALARM", "ON", "OPEN", "TRIGGER", "PROBLEM"):
        if current in ("NORMAL", "RINGBACK"):
            new_state = "ALARM_UNACK"
    elif incoming in ("NORMAL", "OFF", "CLOSED", "OK", "RESOLVED"):
        if current == "ALARM_UNACK":
            new_state = "RINGBACK"
        elif current == "ALARM_ACK":
            new_state = "NORMAL"

    sublabel = payload.sublabel.upper() if payload.sublabel is not None else tile["sublabel"]

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE tiles SET state = ?, sublabel = ?, last_updated = CURRENT_TIMESTAMP WHERE id = ?",
            (new_state, sublabel, tile_id)
        )
        await db.commit()

    await manager.broadcast_state()
    return {"tile_id": tile_id, "state": new_state}

# --- Annunciator Control Actions (Acknowledge / Button Press) ---
@app.post("/api/acknowledge")
async def acknowledge_all():
    async with aiosqlite.connect(DB_PATH) as db:
        # Unacknowledged active alarms become acknowledged (steady light, silence audio)
        await db.execute("UPDATE tiles SET state = 'ALARM_ACK' WHERE state = 'ALARM_UNACK'")
        # Ringback alarms clear back to normal
        await db.execute("UPDATE tiles SET state = 'NORMAL' WHERE state = 'RINGBACK'")
        await db.commit()
    await manager.broadcast_state()
    return {"status": "acknowledged"}

@app.post("/api/tiles/{tile_id}/press")
async def press_tile_button(tile_id: str):
    tile = await get_tile(tile_id)
    if not tile:
        raise HTTPException(status_code=404, detail="Tile not found")

    # If configured as an outgoing action button, POST to target URL (e.g. Home Assistant webhook)
    if tile["tile_type"] == "button" and tile["source_target"].startswith("http"):
        try:
            async with httpx.AsyncClient(timeout=5.0, verify=False) as client:
                await client.post(tile["source_target"], json={"tile_id": tile_id, "action": "PRESS"})
        except Exception as e:
            raise HTTPException(status_code=502, detail=f"Outbound webhook failed: {e}")
        return {"status": "triggered", "target": tile["source_target"]}

    # Otherwise, clicking an indicator tile acknowledges that specific tile
    new_state = tile["state"]
    if tile["state"] == "ALARM_UNACK":
        new_state = "ALARM_ACK"
    elif tile["state"] == "RINGBACK":
        new_state = "NORMAL"

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE tiles SET state = ? WHERE id = ?", (new_state, tile_id))
        await db.commit()
    await manager.broadcast_state()
    return {"status": "updated", "state": new_state}

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def serve_root():
    return FileResponse("static/index.html")
