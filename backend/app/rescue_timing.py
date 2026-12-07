"""救援时点与阶段用时的唯一计算口径。

救援用时接口（``/api/business/rescue-time-calc``）与监察复盘核对
（``app.rescue_review``）都必须调用本模块，保证两个入口取同一份时点、
用同一套算法，不再出现“详情与复盘用时对不上”。

阶段划分
--------
* ``response`` 响应阶段：报困（困人时间）→ 到场（到达时间）
* ``rescue``   解救阶段：到场（到达时间）→ 解救（解救时间）
* ``total``    全程用时：报困（困人时间）→ 解救（解救时间）

规则
----
* 两端时刻都能解析，才构成一个可计算阶段；
* 差值为负（到场早于报困之类的顺序冲突）时，**不产出负的实测时长**，
  该阶段标记为 ``conflict``，单独待核；
* 顺序合法的阶段保留实测时长（``minutes``），供核对凭据与监察签发使用。
"""
from __future__ import annotations

from datetime import date, datetime
from hashlib import sha256
from typing import Any

ENGINE_VERSION = "rescue-timing/v1"

#: 阶段键 -> (展示名, 起点字段, 终点字段)
PHASE_SPECS: list[tuple[str, str, str, str]] = [
    ("response", "响应阶段", "困人时间", "到达时间"),
    ("rescue", "解救阶段", "到达时间", "解救时间"),
    ("total", "全程用时", "困人时间", "解救时间"),
]

#: 业务字段别名：不同入口可能使用中文原名或英文别名。
TIME_FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "困人时间": ("困人时间", "报困时间", "报告时间", "求救时间", "trapped_time",
                 "report_time", "report_at", "trapped_at", "distress_time",
                 "distress_at", "call_time"),
    "到达时间": ("到达时间", "到场时间", "抵达时间", "arrive_time", "arrival_time",
                 "arrive_at", "onsite_time", "arrived_at"),
    "解救时间": ("解救时间", "救援完成时间", "救出时间", "rescue_time", "rescued_time",
                 "rescue_at", "freed_time", "complete_time"),
}

#: 救援编号（用于定位同一次救援，不属于时点更正字段）。
RESCUE_NO_ALIASES: tuple[str, ...] = (
    "救援编号", "救援单号", "救援号", "rescue_no", "rescue_code",
    "rescue_ref", "case_no",
)

_TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y.%m.%d %H:%M:%S",
    "%Y.%m.%d %H:%M",
    "%H:%M:%S",
    "%H:%M",
)


def parse_clock_ex(value: Any, anchor_date: date | None = None) -> tuple[datetime | None, bool]:
    """解析时间文本，返回 ``(datetime, 是否自带日历日期)``。

    只给 ``HH:MM`` 时锚定到 ``anchor_date``（默认今天），使同一记录内的
    裸钟点可以做差；第二个返回值表示原始文本是否包含日期。
    """
    if value is None:
        return None, False
    if isinstance(value, datetime):
        return value, True
    text = str(value).strip()
    if not text:
        return None, False
    for fmt in _TIME_FORMATS:
        try:
            parsed = datetime.strptime(text, fmt)
        except ValueError:
            continue
        if "%Y" not in fmt:
            parsed = datetime.combine(anchor_date or date.today(), parsed.time())
            return parsed, False
        return parsed, True
    try:  # 兜底 ISO 8601（含 T、时区等）
        return datetime.fromisoformat(text.replace("Z", "+00:00")), True
    except ValueError:
        return None, False


def parse_clock(value: Any, anchor_date: date | None = None) -> datetime | None:
    """把常见时间文本解析为 datetime；无法解析返回 ``None``。"""
    parsed, _ = parse_clock_ex(value, anchor_date)
    return parsed


def record_anchor_date(record: dict[str, Any], fallback: date | None = None) -> date:
    """从记录中自带日期的时点推断本次救援的归属日期。

    同一救援的三个时点属于同一事件：当更正只给 ``HH:MM`` 而其他端点
    带完整日期时，裸钟点应锚定到记录自身日期，而不是服务器当天。
    """
    votes: dict[date, int] = {}
    for field in ("困人时间", "到达时间", "解救时间"):
        parsed, has_date = parse_clock_ex(record.get(field))
        if has_date and parsed is not None:
            votes[parsed.date()] = votes.get(parsed.date(), 0) + 1
    if votes:
        return max(votes.items(), key=lambda kv: (kv[1], kv[0]))[0]
    return fallback or date.today()


def normalize_minutes(value: float) -> int | float:
    """整分钟返回 int（便于 ``== 9`` 之类的精确断言），否则保留两位小数。"""
    rounded = round(value, 2)
    if float(rounded).is_integer():
        return int(rounded)
    return rounded


def readable_minutes(minutes: int | float | None) -> str:
    if minutes is None:
        return "待核"
    if isinstance(minutes, float) and not minutes.is_integer():
        return f"{minutes:g}分钟"
    return f"{int(minutes)}分钟"


def phase_time_hash(phase: str, start_field: str, end_field: str,
                    start_raw: str, end_raw: str, minutes: int | float | None) -> str:
    """凭据绑定的时点指纹：阶段 + 两端原始时刻 + 实测时长。"""
    basis = f"{phase}|{start_field}|{end_field}|{start_raw}|{end_raw}|{minutes!r}"
    return sha256(basis.encode("utf-8")).hexdigest()[:16]


def evaluate_phase(
    phase: str,
    label: str,
    start_field: str,
    end_field: str,
    record: dict[str, Any],
    *,
    anchor_date: date | None = None,
) -> dict[str, Any]:
    """计算单个阶段，返回带状态的阶段结果（冲突时 ``minutes=None``）。"""
    start_raw = record.get(start_field, "")
    end_raw = record.get(end_field, "")
    start_text = "" if start_raw is None else str(start_raw).strip()
    end_text = "" if end_raw is None else str(end_raw).strip()

    result: dict[str, Any] = {
        "phase": phase,
        "label": label,
        "start_field": start_field,
        "end_field": end_field,
        "start_time": start_text or None,
        "end_time": end_text or None,
        "start_parsed": None,
        "end_parsed": None,
        "signed_minutes": None,
        "minutes": None,
        "readable": "待核",
        "status": "missing",  # valid | conflict | invalid_time | missing
        "conflict": False,
        "reason": "",
        "time_hash": None,
    }

    if not start_text or not end_text:
        missing = [name for name, text in ((start_field, start_text), (end_field, end_text)) if not text]
        result["reason"] = f"缺少{'、'.join(missing)}，无法构成{label}"
        return result

    start_dt = parse_clock(start_text, anchor_date)
    end_dt = parse_clock(end_text, anchor_date)
    if start_dt is None or end_dt is None:
        result["status"] = "invalid_time"
        result["reason"] = f"{label}两端时刻格式无法解析（{start_text} / {end_text}）"
        return result

    result["start_parsed"] = start_dt.isoformat()
    result["end_parsed"] = end_dt.isoformat()
    signed = (end_dt - start_dt).total_seconds() / 60.0
    result["signed_minutes"] = normalize_minutes(signed)

    if signed < 0:
        result["status"] = "conflict"
        result["conflict"] = True
        result["reason"] = (
            f"{end_field}（{end_text}）早于{start_field}（{start_text}），"
            f"顺序倒挂 {abs(normalize_minutes(signed))} 分钟；该阶段时长不得显示为负数，单独待核"
        )
        result["readable"] = "时点冲突待核"
        result["time_hash"] = phase_time_hash(
            phase, start_field, end_field, start_text, end_text, result["signed_minutes"]
        )
        return result

    minutes = normalize_minutes(signed)
    result["minutes"] = minutes
    result["status"] = "valid"
    result["readable"] = readable_minutes(minutes)
    result["reason"] = f"{label}实测 {readable_minutes(minutes)}"
    result["time_hash"] = phase_time_hash(
        phase, start_field, end_field, start_text, end_text, minutes
    )
    return result


def evaluate_rescue_times(
    record: dict[str, Any], *, anchor_date: date | None = None
) -> dict[str, Any]:
    """对一条救援记录计算全部阶段；救援详情与复盘核对共用本结果。"""
    anchor = record_anchor_date(record, anchor_date)
    phases: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for phase, label, start_field, end_field in PHASE_SPECS:
        item = evaluate_phase(
            phase, label, start_field, end_field, record, anchor_date=anchor
        )
        phases[phase] = item
        order.append(phase)

    valid_phases = [key for key in order if phases[key]["status"] == "valid"]
    conflict_phases = [key for key in order if phases[key]["status"] == "conflict"]
    pending_phases = [
        key for key in order
        if phases[key]["status"] in ("conflict", "missing", "invalid_time")
        and key != "total"
    ]

    rescue_ref = record.get("救援编号") or record.get("rescue_no") or record.get("id")
    return {
        "engine": ENGINE_VERSION,
        "rescue_ref": rescue_ref,
        "rescue_id": record.get("id"),
        "rescue_no": record.get("救援编号") or None,
        "times": {
            "困人时间": record.get("困人时间"),
            "到达时间": record.get("到达时间"),
            "解救时间": record.get("解救时间"),
        },
        "phases": phases,
        "phase_list": [phases[key] for key in order],
        # 便于旧接口与断言直接读取的扁平字段
        "response_minutes": phases["response"]["minutes"],
        "response_status": phases["response"]["status"],
        "response_conflict": phases["response"]["conflict"],
        "rescue_minutes": phases["rescue"]["minutes"],
        "rescue_status": phases["rescue"]["status"],
        "rescue_conflict": phases["rescue"]["conflict"],
        "total_minutes": phases["total"]["minutes"],
        "total_status": phases["total"]["status"],
        "valid_phases": [key for key in ("response", "rescue") if phases[key]["status"] == "valid"],
        "pending_phases": pending_phases,
        "conflict_phases": conflict_phases,
        "has_conflict": bool(conflict_phases),
        "all_confirmed_candidate": all(
            phases[key]["status"] == "valid" for key in ("response", "rescue")
        ),
    }


def map_time_field(key: Any) -> str | None:
    """把请求里的时间字段名（中文/英文/别名）映射回救援记录的标准中文字段。"""
    if key is None:
        return None
    text = str(key).strip()
    for standard, aliases in TIME_FIELD_ALIASES.items():
        if text in aliases or text.casefold() in {a.casefold() for a in aliases}:
            return standard
    # 容忍下划线/空格变体
    folded = text.replace("_", "").replace(" ", "").casefold()
    for standard, aliases in TIME_FIELD_ALIASES.items():
        for alias in aliases:
            if alias.replace("_", "").replace(" ", "").casefold() == folded:
                return standard
    return None


def map_rescue_ref(payload: dict[str, Any]) -> Any:
    """从请求体中提取用于定位救援记录的编号/id。"""
    candidates = [
        payload.get("rescue_ref"), payload.get("rescue_id"), payload.get("rescue"),
        payload.get("rescue_no"), payload.get("rescue_code"), payload.get("case_no"),
        payload.get("救援编号"), payload.get("救援单号"), payload.get("救援号"),
        payload.get("编号"), payload.get("rescueId"), payload.get("rescueRef"),
    ]
    for value in candidates:
        if value is not None and str(value).strip() != "":
            return value
    return None


def extract_field_changes(payload: dict[str, Any]) -> dict[str, Any]:
    """从多种更正请求形态中提取 ``{标准中文字段: 新值}``。

    支持：
      * 扁平：``{"困人时间": "22:03"}`` 或 ``{"trapped_time": ...}``
      * 嵌套：``{"changes": {...}}`` / ``{"fields": {...}}`` / ``{"correction": {...}}``
      * 单字段：``{"field": "困人时间", "value": "..."}``
    """
    changes: dict[str, Any] = {}

    def consume(mapping: dict[str, Any]) -> None:
        for key, value in mapping.items():
            standard = map_time_field(key)
            if standard is not None and value is not None and str(value).strip() != "":
                changes[standard] = value

    nested_keys = ("changes", "fields", "correction", "corrections", "patch", "updates", "data")
    for key in nested_keys:
        block = payload.get(key)
        if isinstance(block, dict):
            consume(block)
        elif isinstance(block, list):
            for item in block:
                if isinstance(item, dict):
                    field = item.get("field") or item.get("field_name") or item.get("name") or item.get("key")
                    value = item.get("value") if "value" in item else item.get("new_value") or item.get("new")
                    if field is not None:
                        consume({field: value})

    # 单字段形态（放在扁平字段之前，避免 field/value 本身被误映射）
    single_field = payload.get("field") or payload.get("field_name") or payload.get("target_field")
    if single_field:
        standard = map_time_field(single_field)
        if standard:
            value = payload.get("value")
            if value is None:
                value = payload.get("new_value") or payload.get("new")
            if value is not None and str(value).strip() != "":
                changes[standard] = value

    consume(payload)
    # 编号类字段不参与时间更正，但允许携带救援编号定位
    return changes
