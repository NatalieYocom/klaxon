import asyncio
import time
import httpx
import aiosqlite
from database import DB_PATH, get_all_tiles

async def check_icmp(host: str) -> bool:
    proc = await asyncio.create_subprocess_exec(
        "ping", "-c", "1", "-W", "2", host,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL
    )
    return (await proc.wait()) == 0

async def check_tcp(target: str) -> bool:
    try:
        host, port = target.split(":")
        conn = asyncio.open_connection(host, int(port))
        reader, writer = await asyncio.wait_for(conn, timeout=3.0)
        writer.close()
        await writer.wait_closed()
        return True
    except Exception:
        return False

async def check_http(url: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=4.0, verify=False) as client:
            resp = await client.get(url)
            return resp.status_code < 400
    except Exception:
        return False

async def evaluate_tile_health(tile: dict, is_healthy: bool, broadcast_callback):
    tile_id = tile["id"]
    current_state = tile["state"]
    fail_count = tile["fail_count"]
    threshold = tile["fail_threshold"]

    new_state = current_state
    new_fail_count = fail_count

    if not is_healthy:
        new_fail_count += 1
        if new_fail_count >= threshold and current_state in ("NORMAL", "RINGBACK"):
            new_state = "ALARM_UNACK"
    else:
        new_fail_count = 0
        if current_state == "ALARM_UNACK":
            # Fault cleared before user acknowledged -> Ringback slow flash
            new_state = "RINGBACK"
        elif current_state == "ALARM_ACK":
            # Fault cleared after acknowledgment -> Return to normal
            new_state = "NORMAL"

    if new_state != current_state or new_fail_count != fail_count:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "UPDATE tiles SET state = ?, fail_count = ?, last_updated = CURRENT_TIMESTAMP WHERE id = ?",
                (new_state, new_fail_count, tile_id)
            )
            await db.commit()
        if new_state != current_state:
            await broadcast_callback()

async def monitor_loop(broadcast_callback):
    last_checked = {}
    while True:
        try:
            tiles = await get_all_tiles()
            now = time.monotonic()
            for tile in tiles:
                stype = tile["source_type"]
                target = tile["source_target"].strip()
                if stype not in ("ping", "tcp", "http") or not target:
                    continue

                interval = max(5, tile["poll_interval"])
                if now - last_checked.get(tile["id"], 0) < interval:
                    continue

                last_checked[tile["id"]] = now
                if stype == "ping":
                    healthy = await check_icmp(target)
                elif stype == "tcp":
                    healthy = await check_tcp(target)
                else:
                    healthy = await check_http(target)

                await evaluate_tile_health(tile, healthy, broadcast_callback)
        except Exception as e:
            print(f"[Monitor Error] {e}")

        await asyncio.sleep(1)
