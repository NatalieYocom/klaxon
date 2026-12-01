import asyncio
import time
import httpx
import aiosqlite
from database import DB_PATH, get_all_widgets
from rules import evaluate_rule, extract_path, apply_state_transition

async def check_icmp(host: str) -> dict:
    proc = await asyncio.create_subprocess_exec(
        "ping", "-c", "1", "-W", "2", host,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL
    )
    ok = (await proc.wait()) == 0
    return {"healthy": ok, "target": host}

async def check_tcp(target: str) -> dict:
    try:
        host, port = target.split(":")
        conn = asyncio.open_connection(host, int(port))
        _, writer = await asyncio.wait_for(conn, timeout=3.0)
        writer.close()
        await writer.wait_closed()
        return {"healthy": True, "target": target}
    except Exception:
        return {"healthy": False, "target": target}

async def check_http(url: str, parse_json: bool = False) -> dict:
    try:
        async with httpx.AsyncClient(timeout=4.0, verify=False) as client:
            resp = await client.get(url)
            healthy = resp.status_code < 400
            data = resp.json() if (parse_json and healthy) else {}
            if isinstance(data, dict):
                return {"healthy": healthy, "status_code": resp.status_code, **data}
            return {"healthy": healthy, "status_code": resp.status_code, "data": data}
    except Exception as e:
        return {"healthy": False, "error": str(e)}

async def process_widget_poll(widget: dict, payload: dict, broadcast_callback):
    cfg = widget.get("source_config", {})
    rules = widget.get("rules", {})
    threshold = int(cfg.get("fail_threshold", 1))
    fail_count = widget["fail_count"]
    current_state = widget["state"]

    # Determine if condition indicates an alarm
    alarm_rule = rules.get("alarm_when", {"path": "healthy", "op": "==", "value": False})
    condition_triggered = evaluate_rule(payload, alarm_rule)

    if condition_triggered:
        fail_count += 1
        is_alarm = fail_count >= threshold
    else:
        fail_count = 0
        is_alarm = False

    new_state = apply_state_transition(current_state, is_alarm)

    # Extract optional live readout value
    new_val = widget["current_value"]
    if rules.get("value_path"):
        extracted = extract_path(payload, rules["value_path"])
        if extracted is not None:
            new_val = str(extracted)

    if new_state != current_state or fail_count != widget["fail_count"] or new_val != widget["current_value"]:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "UPDATE widgets SET state = ?, fail_count = ?, current_value = ?, last_updated = CURRENT_TIMESTAMP WHERE id = ?",
                (new_state, fail_count, new_val, widget["id"])
            )
            await db.commit()
        if new_state != current_state or new_val != widget["current_value"]:
            await broadcast_callback()

async def monitor_loop(broadcast_callback):
    last_checked = {}
    while True:
        try:
            widgets = await get_all_widgets()
            now = time.monotonic()
            for w in widgets:
                stype = w["source_type"]
                cfg = w.get("source_config", {})
                target = str(cfg.get("target", "")).strip()
                if stype not in ("ping", "tcp", "http_status", "http_json") or not target:
                    continue

                interval = max(5, int(cfg.get("interval", 15)))
                if now - last_checked.get(w["id"], 0) < interval:
                    continue

                last_checked[w["id"]] = now
                if stype == "ping":
                    payload = await check_icmp(target)
                elif stype == "tcp":
                    payload = await check_tcp(target)
                elif stype == "http_status":
                    payload = await check_http(target, parse_json=False)
                else:
                    payload = await check_http(target, parse_json=True)

                await process_widget_poll(w, payload, broadcast_callback)
        except Exception as e:
            print(f"[Monitor Error] {e}")

        await asyncio.sleep(1)
