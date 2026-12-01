import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any, Optional
import aiosqlite
import httpx
import yaml
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from database import (
    DB_PATH, init_db, get_kv, set_kv,
    get_all_widgets, get_widget, BUILTIN_TEMPLATES
)
from monitor import monitor_loop
from rules import evaluate_rule, extract_path, apply_state_transition

class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast_full_state(self):
        payload = {
            "type": "FULL_SYNC",
            "settings": await get_kv("panel_settings", {}),
            "sounds": await get_kv("sound_profiles", {}),
            "widgets": await get_all_widgets()
        }
        for ws in list(self.active):
            try:
                await ws.send_json(payload)
            except Exception:
                self.disconnect(ws)

manager = ConnectionManager()

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    task = asyncio.create_task(monitor_loop(manager.broadcast_full_state))
    yield
    task.cancel()

app = FastAPI(title="Klaxon Programmable Annunciator Engine", lifespan=lifespan)

# --- Pydantic Models ---
class WidgetSchema(BaseModel):
    id: str
    row: int = 0
    col: int = 0
    row_span: int = 1
    col_span: int = 1
    widget_type: str = "light"  # light | button | guarded_switch | readout | spacer
    label: str
    sublabel: str = ""
    color: str = "amber"
    sound_profile: str = "klaxon"
    source_type: str = "webhook"
    source_config: dict[str, Any] = Field(default_factory=dict)
    rules: dict[str, Any] = Field(default_factory=dict)
    actions: dict[str, Any] = Field(default_factory=dict)

class PanelSettingsSchema(BaseModel):
    title: str = "KLAXON ANNUNCIATOR"
    cols: int = 4
    rows: int = 4
    theme: str = "aerospace-dark"
    dimmer: int = 100

class RawConfigPayload(BaseModel):
    format: str = "yaml"  # yaml | json
    content: str

class TemplateInstantiateRequest(BaseModel):
    id: str
    row: int = 0
    col: int = 0
    overrides: dict[str, Any] = Field(default_factory=dict)

# --- WebSocket Stream ---
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    await ws.send_json({
        "type": "FULL_SYNC",
        "settings": await get_kv("panel_settings", {}),
        "sounds": await get_kv("sound_profiles", {}),
        "widgets": await get_all_widgets()
    })
    try:
        while True:
            msg = await ws.receive_json()
            if msg.get("type") == "LAMP_TEST":
                for client in list(manager.active):
                    await client.send_json({"type": "LAMP_TEST", "active": msg.get("active", False)})
    except WebSocketDisconnect:
        manager.disconnect(ws)

# --- Panel Settings & Custom Sound Profiles ---
@app.get("/api/panel")
async def get_panel():
    return {
        "settings": await get_kv("panel_settings", {}),
        "sounds": await get_kv("sound_profiles", {}),
        "widgets": await get_all_widgets()
    }

@app.put("/api/panel/settings")
async def update_panel_settings(settings: PanelSettingsSchema):
    await set_kv("panel_settings", settings.model_dump())
    await manager.broadcast_full_state()
    return {"status": "ok"}

@app.put("/api/panel/sounds")
async def update_sound_profiles(sounds: dict[str, Any]):
    await set_kv("sound_profiles", sounds)
    await manager.broadcast_full_state()
    return {"status": "ok"}

# --- Raw YAML / JSON Editor Endpoints (HASS-style Text vs Visual Sync) ---
@app.get("/api/config/raw")
async def export_raw_config(format: str = "yaml"):
    widgets = await get_all_widgets()
    # Strip runtime-only fields for clean declarative config
    clean_widgets = []
    for w in widgets:
        w_copy = {k: v for k, v in w.items() if k not in ("state", "current_value", "switch_on", "fail_count", "last_updated")}
        clean_widgets.append(w_copy)

    doc = {
        "settings": await get_kv("panel_settings", {}),
        "sounds": await get_kv("sound_profiles", {}),
        "widgets": clean_widgets
    }
    if format.lower() == "json":
        return Response(content=json.dumps(doc, indent=2), media_type="application/json")
    return Response(content=yaml.safe_dump(doc, sort_keys=False), media_type="text/yaml")

@app.put("/api/config/raw")
async def import_raw_config(payload: RawConfigPayload):
    try:
        if payload.format.lower() == "json":
            doc = json.loads(payload.content)
        else:
            doc = yaml.safe_load(payload.content)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Parse error: {e}")

    if not isinstance(doc, dict):
        raise HTTPException(status_code=400, detail="Root config must be an object/mapping")

    if "settings" in doc:
        await set_kv("panel_settings", doc["settings"])
    if "sounds" in doc:
        await set_kv("sound_profiles", doc["sounds"])

    if "widgets" in doc and isinstance(doc["widgets"], list):
        async with aiosqlite.connect(DB_PATH) as db:
            keep_ids = []
            for idx, item in enumerate(doc["widgets"]):
                w = WidgetSchema(**item)
                keep_ids.append(w.id)
                await db.execute("""
                    INSERT INTO widgets (id, row, col, row_span, col_span, widget_type, label, sublabel, color, sound_profile, source_type, source_config_json, rules_json, actions_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        row=excluded.row, col=excluded.col, row_span=excluded.row_span, col_span=excluded.col_span,
                        widget_type=excluded.widget_type, label=excluded.label, sublabel=excluded.sublabel,
                        color=excluded.color, sound_profile=excluded.sound_profile, source_type=excluded.source_type,
                        source_config_json=excluded.source_config_json, rules_json=excluded.rules_json, actions_json=excluded.actions_json
                """, (
                    w.id, w.row, w.col, w.row_span, w.col_span, w.widget_type,
                    w.label.upper(), w.sublabel.upper(), w.color, w.sound_profile,
                    w.source_type, json.dumps(w.source_config), json.dumps(w.rules), json.dumps(w.actions)
                ))
            # Remove widgets deleted in text editor
            if keep_ids:
                placeholders = ",".join("?" * len(keep_ids))
                await db.execute(f"DELETE FROM widgets WHERE id NOT IN ({placeholders})", keep_ids)
            else:
                await db.execute("DELETE FROM widgets")
            await db.commit()

    await manager.broadcast_full_state()
    return {"status": "imported"}

# --- Templates Library ---
@app.get("/api/templates")
async def list_templates():
    return BUILTIN_TEMPLATES

@app.post("/api/templates/{template_id}/instantiate")
async def instantiate_template(template_id: str, req: TemplateInstantiateRequest):
    tpl = next((t for t in BUILTIN_TEMPLATES if t["template_id"] == template_id), None)
    if not tpl:
        raise HTTPException(status_code=404, detail="Template not found")

    merged = {**tpl["widget"], **req.overrides, "id": req.id, "row": req.row, "col": req.col}
    w = WidgetSchema(**merged)
    return await upsert_widget(w)

# --- Widget CRUD ---
@app.post("/api/widgets")
async def upsert_widget(w: WidgetSchema):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO widgets (id, row, col, row_span, col_span, widget_type, label, sublabel, color, sound_profile, source_type, source_config_json, rules_json, actions_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                row=excluded.row, col=excluded.col, row_span=excluded.row_span, col_span=excluded.col_span,
                widget_type=excluded.widget_type, label=excluded.label, sublabel=excluded.sublabel,
                color=excluded.color, sound_profile=excluded.sound_profile, source_type=excluded.source_type,
                source_config_json=excluded.source_config_json, rules_json=excluded.rules_json, actions_json=excluded.actions_json
        """, (
            w.id, w.row, w.col, w.row_span, w.col_span, w.widget_type,
            w.label.upper(), w.sublabel.upper(), w.color, w.sound_profile,
            w.source_type, json.dumps(w.source_config), json.dumps(w.rules), json.dumps(w.actions)
        ))
        await db.commit()
    await manager.broadcast_full_state()
    return {"status": "ok", "id": w.id}

@app.delete("/api/widgets/{widget_id}")
async def delete_widget(widget_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM widgets WHERE id = ?", (widget_id,))
        await db.commit()
    await manager.broadcast_full_state()
    return {"status": "deleted"}

# --- Universal Webhook Receiver (Accepts ANY JSON Payload) ---
@app.post("/api/hooks/{widget_id}")
async def receive_universal_webhook(widget_id: str, request: Request, dry_run: bool = False):
    w = await get_widget(widget_id)
    if not w:
        raise HTTPException(status_code=404, detail="Widget not found")

    try:
        body = await request.json()
    except Exception:
        body = {}

    rules = w.get("rules", {})
    alarm_rule = rules.get("alarm_when", {"path": "state", "op": "truthy"})
    is_alarm = evaluate_rule(body, alarm_rule)
    new_state = apply_state_transition(w["state"], is_alarm)

    new_val = w["current_value"]
    if rules.get("value_path"):
        extracted = extract_path(body, rules["value_path"])
        if extracted is not None:
            new_val = str(extracted)

    if dry_run:
        return {
            "dry_run": True,
            "matched_alarm": is_alarm,
            "resulting_state": new_state,
            "extracted_value": new_val
        }

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE widgets SET state = ?, current_value = ?, last_updated = CURRENT_TIMESTAMP WHERE id = ?",
            (new_state, new_val, widget_id)
        )
        await db.commit()

    await manager.broadcast_full_state()
    return {"widget_id": widget_id, "state": new_state, "value": new_val}

# --- Operator Actions (Acknowledge / Button Press / Switch Toggle) ---
@app.post("/api/acknowledge")
async def acknowledge_all():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE widgets SET state = 'ALARM_ACK' WHERE state = 'ALARM_UNACK'")
        await db.execute("UPDATE widgets SET state = 'NORMAL' WHERE state = 'RINGBACK'")
        await db.commit()
    await manager.broadcast_full_state()
    return {"status": "acknowledged"}

@app.post("/api/widgets/{widget_id}/interact")
async def interact_widget(widget_id: str):
    w = await get_widget(widget_id)
    if not w:
        raise HTTPException(status_code=404, detail="Widget not found")

    wtype = w["widget_type"]
    actions = w.get("actions", {})

    # 1. Momentary Button -> fires outbound HTTP action
    if wtype == "button":
        url = actions.get("url")
        if url:
            method = actions.get("method", "POST").upper()
            payload = actions.get("payload", {"widget_id": widget_id, "event": "PRESS"})
            async with httpx.AsyncClient(timeout=5.0, verify=False) as client:
                await client.request(method, url, json=payload, headers=actions.get("headers"))
        return {"status": "pressed", "widget_id": widget_id}

    # 2. Guarded Switch -> toggles ON/OFF and fires respective outbound webhook
    if wtype == "guarded_switch":
        new_switch = not w["switch_on"]
        url = actions.get("on_url") if new_switch else actions.get("off_url")
        if url:
            method = actions.get("method", "POST").upper()
            async with httpx.AsyncClient(timeout=5.0, verify=False) as client:
                await client.request(method, url, json={"widget_id": widget_id, "state": "ON" if new_switch else "OFF"})
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("UPDATE widgets SET switch_on = ?, last_updated = CURRENT_TIMESTAMP WHERE id = ?", (int(new_switch), widget_id))
            await db.commit()
        await manager.broadcast_full_state()
        return {"status": "toggled", "switch_on": new_switch}

    # 3. Light / Readout -> single-tile acknowledge
    new_state = w["state"]
    if w["state"] == "ALARM_UNACK":
        new_state = "ALARM_ACK"
    elif w["state"] == "RINGBACK":
        new_state = "NORMAL"

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE widgets SET state = ? WHERE id = ?", (new_state, widget_id))
        await db.commit()
    await manager.broadcast_full_state()
    return {"status": "acknowledged", "state": new_state}

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def serve_root():
    return FileResponse("static/index.html")
