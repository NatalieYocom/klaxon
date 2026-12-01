import operator
from typing import Any

OPS = {
    "==": lambda a, b: str(a).lower() == str(b).lower(),
    "!=": lambda a, b: str(a).lower() != str(b).lower(),
    ">": lambda a, b: float(a) > float(b),
    "<": lambda a, b: float(a) < float(b),
    ">=": lambda a, b: float(a) >= float(b),
    "<=": lambda a, b: float(a) <= float(b),
    "contains": lambda a, b: str(b).lower() in str(a).lower(),
    "truthy": lambda a, _: bool(a) and str(a).lower() not in ("false", "0", "off", "no", "ok", "normal", "up"),
}

def extract_path(data: Any, path: str) -> Any:
    """Extracts value from nested dicts/lists using dot notation, e.g. '$.system.temp' or 'status'."""
    if not path or path == "$":
        return data
    clean = path.lstrip("$").lstrip(".")
    curr = data
    for part in clean.split("."):
        if isinstance(curr, dict) and part in curr:
            curr = curr[part]
        elif isinstance(curr, list) and part.isdigit() and int(part) < len(curr):
            curr = curr[int(part)]
        else:
            return None
    return curr

def evaluate_rule(payload: Any, rule: dict) -> bool:
    """
    Evaluates a single rule dict:
    {"path": "status", "op": "==", "value": "down"}
    """
    if not rule or not rule.get("op"):
        return False
    extracted = extract_path(payload, rule.get("path", ""))
    if extracted is None:
        return False
    op_fn = OPS.get(rule["op"])
    if not op_fn:
        return False
    try:
        return op_fn(extracted, rule.get("value"))
    except (ValueError, TypeError):
        return False

def apply_state_transition(current_state: str, is_alarm: bool) -> str:
    """Standard ISA-18.1 Annunciator State Machine."""
    if is_alarm:
        if current_state in ("NORMAL", "RINGBACK"):
            return "ALARM_UNACK"
        return current_state
    else:
        if current_state == "ALARM_UNACK":
            return "RINGBACK"
        if current_state == "ALARM_ACK":
            return "NORMAL"
        return current_state
