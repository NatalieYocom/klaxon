import json
import os
import aiosqlite

DB_PATH = os.getenv("KLAXON_DB", "/data/klaxon.db")

DEFAULT_PANEL_SETTINGS = {
    "title": "KLAXON ANNUNCIATOR",
    "cols": 4,
    "rows": 4,
    "theme": "aerospace-dark",
    "dimmer": 100
}

DEFAULT_SOUND_PROFILES = {
    "klaxon": {"name": "Classic Klaxon Horn", "type": "synth", "wave": "sawtooth", "freq": 148, "lfo_freq": 19, "interval_ms": 1100},
    "caution": {"name": "Master Caution Dual-Tone", "type": "synth", "wave": "sine", "freq": 440, "freq2": 880, "interval_ms": 1400},
    "pulse": {"name": "Industrial High-Urgency Pulse", "type": "synth", "wave": "square", "freq": 820, "pulses": 2, "interval_ms": 800},
    "chime": {"name": "Soft Advisory Chime", "type": "synth", "wave": "sine", "freq": 523.25, "interval_ms": 2200},
    "none": {"name": "Silent (Visual Only)", "type": "none"}
}

BUILTIN_TEMPLATES = [
    {
        "template_id": "server-ping",
        "name": "Server / Host ICMP Ping",
        "category": "Infrastructure",
        "description": "Pings an IP or hostname on an interval and trips an alarm after consecutive failures.",
        "widget": {
            "widget_type": "light",
            "label": "HOST OFFLINE",
            "sublabel": "192.168.1.1",
            "color": "red",
            "sound_profile": "klaxon",
            "source_type": "ping",
            "source_config": {"target": "192.168.1.1", "interval": 10, "fail_threshold": 2},
            "rules": {"alarm_when": {"path": "healthy", "op": "==", "value": False}},
            "actions": {}
        }
    },
    {
        "template_id": "tcp-port",
        "name": "TCP Service Port Check",
        "category": "Infrastructure",
        "description": "Verifies a TCP socket accepts connections (SSH, SMB, Postgres, Docker API).",
        "widget": {
            "widget_type": "light",
            "label": "SERVICE DOWN",
            "sublabel": "PORT 443",
            "color": "amber",
            "sound_profile": "caution",
            "source_type": "tcp",
            "source_config": {"target": "192.168.1.10:443", "interval": 15, "fail_threshold": 2},
            "rules": {"alarm_when": {"path": "healthy", "op": "==", "value": False}},
            "actions": {}
        }
    },
    {
        "template_id": "generic-webhook",
        "name": "Universal JSON Webhook",
        "category": "Integrations",
        "description": "Accepts any JSON POST payload and triggers when your custom JSON path matches.",
        "widget": {
            "widget_type": "light",
            "label": "WEBHOOK ALERT",
            "sublabel": "WAITING",
            "color": "amber",
            "sound_profile": "caution",
            "source_type": "webhook",
            "source_config": {},
            "rules": {
                "alarm_when": {"path": "status", "op": "==", "value": "alarm"},
                "value_path": "message"
            },
            "actions": {}
        }
    },
    {
        "template_id": "telemetry-readout",
        "name": "Numeric Telemetry & Threshold",
        "category": "Telemetry",
        "description": "Displays a live number (temp, CPU, latency) and alarms when crossing a threshold.",
        "widget": {
            "widget_type": "readout",
            "label": "RACK TEMP",
            "sublabel": "°C",
            "color": "red",
            "sound_profile": "pulse",
            "source_type": "webhook",
            "source_config": {},
            "rules": {
                "alarm_when": {"path": "value", "op": ">", "value": 45},
                "value_path": "value"
            },
            "actions": {}
        }
    },
    {
        "template_id": "ha-binary-sensor",
        "name": "Home Assistant Entity / Alert",
        "category": "Home Automation",
        "description": "Pre-configured for Home Assistant rest_command payloads.",
        "widget": {
            "widget_type": "light",
            "label": "HA SECURITY",
            "sublabel": "PERIMETER",
            "color": "red",
            "sound_profile": "klaxon",
            "source_type": "webhook",
            "source_config": {},
            "rules": {
                "alarm_when": {"path": "state", "op": "==", "value": "on"},
                "value_path": "friendly_name"
            },
            "actions": {}
        }
    },
    {
        "template_id": "guarded-switch",
        "name": "Guarded Action Switch",
        "category": "Controls",
        "description": "Two-state switch with safety cover that sends HTTP POST commands on ON/OFF.",
        "widget": {
            "widget_type": "guarded_switch",
            "label": "OVERRIDE",
            "sublabel": "SAFE",
            "color": "amber",
            "sound_profile": "chime",
            "source_type": "manual",
            "source_config": {},
            "rules": {},
            "actions": {
                "on_url": "http://example.local/api/on",
                "off_url": "http://example.local/api/off",
                "method": "POST"
            }
        }
    }
]

async def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS kv_store (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS widgets (
                id TEXT PRIMARY KEY,
                row INTEGER DEFAULT 0,
                col INTEGER DEFAULT 0,
                row_span INTEGER DEFAULT 1,
                col_span INTEGER DEFAULT 1,
                widget_type TEXT DEFAULT 'light',
                label TEXT NOT NULL,
                sublabel TEXT DEFAULT '',
                color TEXT DEFAULT 'amber',
                sound_profile TEXT DEFAULT 'klaxon',
                source_type TEXT DEFAULT 'webhook',
                source_config_json TEXT DEFAULT '{}',
                rules_json TEXT DEFAULT '{}',
                actions_json TEXT DEFAULT '{}',
                state TEXT DEFAULT 'NORMAL',
                current_value TEXT DEFAULT '',
                switch_on INTEGER DEFAULT 0,
                fail_count INTEGER DEFAULT 0,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()

        # Seed default panel settings & sound profiles if missing
        await db.execute(
            "INSERT OR IGNORE INTO kv_store (key, value_json) VALUES (?, ?)",
            ("panel_settings", json.dumps(DEFAULT_PANEL_SETTINGS))
        )
        await db.execute(
            "INSERT OR IGNORE INTO kv_store (key, value_json) VALUES (?, ?)",
            ("sound_profiles", json.dumps(DEFAULT_SOUND_PROFILES))
        )

        # Seed initial starter board if empty
        cursor = await db.execute("SELECT COUNT(*) FROM widgets")
        (count,) = await cursor.fetchone()
        if count == 0:
            starters = [
                ("master-warn", 0, 0, 1, 2, "light", "MASTER WARNING", "ALL SYSTEMS", "red", "klaxon",
                 "webhook", "{}", json.dumps({"alarm_when": {"path": "state", "op": "truthy"}}), "{}"),
                ("wan-ping", 0, 2, 1, 1, "light", "WAN GATEWAY", "1.1.1.1", "red", "pulse",
                 "ping", json.dumps({"target": "1.1.1.1", "interval": 10, "fail_threshold": 2}),
                 json.dumps({"alarm_when": {"path": "healthy", "op": "==", "value": False}}), "{}"),
                ("rack-temp", 0, 3, 1, 1, "readout", "CORE TEMP", "°C", "amber", "caution",
                 "webhook", "{}", json.dumps({"alarm_when": {"path": "value", "op": ">", "value": 75}, "value_path": "value"}), "{}")
            ]
            await db.executemany("""
                INSERT INTO widgets (id, row, col, row_span, col_span, widget_type, label, sublabel, color, sound_profile, source_type, source_config_json, rules_json, actions_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, starters)
        await db.commit()

def _deserialize_widget(row: aiosqlite.Row) -> dict:
    d = dict(row)
    d["source_config"] = json.loads(d.pop("source_config_json", "{}"))
    d["rules"] = json.loads(d.pop("rules_json", "{}"))
    d["actions"] = json.loads(d.pop("actions_json", "{}"))
    d["switch_on"] = bool(d["switch_on"])
    return d

async def get_kv(key: str, default=None):
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute("SELECT value_json FROM kv_store WHERE key = ?", (key,))
        row = await cursor.fetchone()
        return json.loads(row[0]) if row else default

async def set_kv(key: str, value):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO kv_store (key, value_json) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
            (key, json.dumps(value))
        )
        await db.commit()

async def get_all_widgets() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM widgets ORDER BY row ASC, col ASC")
        return [_deserialize_widget(r) for r in await cursor.fetchall()]

async def get_widget(widget_id: str) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM widgets WHERE id = ?", (widget_id,))
        row = await cursor.fetchone()
        return _deserialize_widget(row) if row else None
