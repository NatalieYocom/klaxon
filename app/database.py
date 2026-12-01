import aiosqlite
import os

DB_PATH = os.getenv("KLAXON_DB", "/data/klaxon.db")

async def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS tiles (
                id TEXT PRIMARY KEY,
                position INTEGER NOT NULL,
                label TEXT NOT NULL,
                sublabel TEXT DEFAULT '',
                tile_type TEXT DEFAULT 'indicator',   -- indicator | button
                color TEXT DEFAULT 'amber',           -- red | amber | green | white | blue
                sound_profile TEXT DEFAULT 'klaxon',  -- klaxon | caution | pulse | chime | none
                source_type TEXT DEFAULT 'webhook',   -- webhook | ping | tcp | http | action
                source_target TEXT DEFAULT '',        -- IP, host:port, URL, or outgoing webhook URL
                poll_interval INTEGER DEFAULT 15,     -- seconds (for active checks)
                fail_threshold INTEGER DEFAULT 2,     -- consecutive fails before alarm
                fail_count INTEGER DEFAULT 0,
                state TEXT DEFAULT 'NORMAL',          -- NORMAL | ALARM_UNACK | ALARM_ACK | RINGBACK
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()

        # Seed default tiles if database is empty
        cursor = await db.execute("SELECT COUNT(*) FROM tiles")
        (count,) = await cursor.fetchone()
        if count == 0:
            defaults = [
                ("master-warn", 0, "MASTER ALARM", "SYSTEM BUS", "indicator", "red", "klaxon", "webhook", "", 15, 1),
                ("ha-core", 1, "HOME ASSISTANT", "WEBHOOK", "indicator", "amber", "caution", "webhook", "", 15, 1),
                ("gateway-ping", 2, "WAN GATEWAY", "1.1.1.1", "indicator", "red", "pulse", "ping", "1.1.1.1", 10, 2),
                ("nas-status", 3, "NAS STORAGE", "PORT 445", "indicator", "amber", "caution", "tcp", "192.168.1.10:445", 30, 2),
            ]
            await db.executemany("""
                INSERT INTO tiles (id, position, label, sublabel, tile_type, color, sound_profile, source_type, source_target, poll_interval, fail_threshold)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, defaults)
            await db.commit()

async def get_all_tiles():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM tiles ORDER BY position ASC")
        rows = await cursor.fetchall()
        return [dict(row) for row in rows]

async def get_tile(tile_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute("SELECT * FROM tiles WHERE id = ?", (tile_id,))
        row = await cursor.fetchone()
        return dict(row) if row else None
