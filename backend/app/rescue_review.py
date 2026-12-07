"""救援用时核对与监察复盘签发工作流。

业务主线（对应“救援用时核对”场景）：

1. 监察先对救援详情发出**核对请求**（``POST /api/rescue-review/checks``），
   核对引擎与救援用时接口共用 ``app.rescue_timing`` 的同一份时点口径；
   对当前两端时刻合法且顺序正确的阶段签发**用时校验凭据**（credential），
   顺序冲突的阶段（如到场早于报困）单独待核，不出凭据、不显示负时长。
2. 报修/调度端提交**事实更正**（``POST /api/rescue-review/corrections``），
   只改指定时点（场景中仅把困人时间 22:18 改为 22:03），其余时点与
   已实测阶段原样保留；更正带独立的生效时间与来源；同一更正重复送达
   幂等返回，不积出第二轮监察。
3. 监察从**监察单**按同一次救援的**原编号**提交**签发申请**
   （``POST /api/rescue-review/issuances``）。申请自带“可独立核实阶段
   先确认 / 更正生效后合并确认”的授权，无需经办人另选：
   - 更正已生效 → 一次出完整结论（响应 9 分钟、解救 23 分钟），
     消费两张凭据；
   - 仅解救阶段可独立核实 → 先消费解救凭据签发 23 分钟有效段；
     更正生效后办件人凭原单走 ``/supplement`` 补签 9 分钟响应。
4. 监察确认实际用时必须**消费用时校验凭据**；任何已签发的有效段
   （``segments`` 对 rescue+phase 唯一）不得改写或再次确认。
5. 复盘材料按编号取回（``GET /api/rescue-review/materials/{material_no}``）。

状态持久化在独立 SQLite（默认 ``runtime/rescue_review.sqlite3``，
可用环境变量 ``RESCUE_REVIEW_DB`` 覆盖）；救援时点的权威数据仍在
``store`` 的 rescue 模块中，本模块只读取/定点更正，保证两个入口同源。
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Iterable
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException

from app.rescue_timing import (
    evaluate_rescue_times,
    extract_field_changes,
    map_rescue_ref,
    parse_clock,
)
from app.store import store

router = APIRouter(prefix="/api/rescue-review", tags=["救援用时核对与监察复盘"])
# 同一组能力的历史/近义路径别名，便于不同入口对接。
alias_router = APIRouter(tags=["救援用时核对与监察复盘-别名"])

PHASE_KEYS = ("response", "rescue")
PHASE_LABELS = {"response": "响应阶段", "rescue": "解救阶段", "total": "全程用时"}
PHASE_ALIASES: dict[str, str] = {
    "response": "response", "响应": "response", "响应阶段": "response",
    "响应时间": "response", "反应": "response",
    "rescue": "rescue", "解救": "rescue", "解救阶段": "rescue",
    "救援": "rescue", "救援阶段": "rescue", "施救": "rescue",
}


# --------------------------------------------------------------------------- #
# 存储
# --------------------------------------------------------------------------- #

def review_db_path() -> Path:
    return Path(os.environ.get("RESCUE_REVIEW_DB", "runtime/rescue_review.sqlite3"))


@contextmanager
def review_db():
    """单个写事务；每个请求独立连接，BEGIN IMMEDIATE 串行化并发受理。"""
    path = review_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS corrections (
                    id INTEGER PRIMARY KEY,
                    correction_no TEXT UNIQUE NOT NULL,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    rescue_id INTEGER,
                    changes_json TEXT NOT NULL,
                    before_json TEXT NOT NULL,
                    after_json TEXT NOT NULL,
                    before_eval_json TEXT NOT NULL,
                    after_eval_json TEXT NOT NULL,
                    preserved_json TEXT NOT NULL,
                    effective_at TEXT NOT NULL,
                    source TEXT NOT NULL,
                    submitted_at TEXT NOT NULL,
                    operator TEXT,
                    supervise_no TEXT,
                    round_no TEXT,
                    payload_hash TEXT NOT NULL,
                    replayed INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS rounds (
                    id INTEGER PRIMARY KEY,
                    round_no TEXT UNIQUE NOT NULL,
                    supervise_no TEXT,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    correction_no TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS checks (
                    id INTEGER PRIMARY KEY,
                    check_no TEXT UNIQUE NOT NULL,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    supervise_no TEXT,
                    requested_by TEXT,
                    evaluation_json TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS credentials (
                    id INTEGER PRIMARY KEY,
                    credential_no TEXT UNIQUE NOT NULL,
                    token TEXT UNIQUE NOT NULL,
                    check_no TEXT,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    label TEXT NOT NULL,
                    minutes REAL NOT NULL,
                    start_time TEXT,
                    end_time TEXT,
                    time_hash TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'issued',
                    created_at REAL NOT NULL,
                    consumed_at REAL,
                    issuance_no TEXT
                );
                CREATE TABLE IF NOT EXISTS materials (
                    id INTEGER PRIMARY KEY,
                    material_no TEXT UNIQUE NOT NULL,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    supervise_no TEXT,
                    title TEXT,
                    kind TEXT NOT NULL DEFAULT '监察复盘材料',
                    content_json TEXT NOT NULL,
                    check_no TEXT,
                    issuance_no TEXT,
                    correction_nos_json TEXT NOT NULL DEFAULT '[]',
                    submitted_by TEXT,
                    submitted_at TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS issuances (
                    id INTEGER PRIMARY KEY,
                    issuance_no TEXT UNIQUE NOT NULL,
                    supervise_no TEXT NOT NULL,
                    rescue_ref TEXT NOT NULL,
                    rescue_key TEXT NOT NULL,
                    authorization TEXT NOT NULL DEFAULT 'auto',
                    status TEXT NOT NULL,
                    conclusion_json TEXT NOT NULL,
                    material_no TEXT,
                    operator TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS segments (
                    id INTEGER PRIMARY KEY,
                    rescue_key TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    label TEXT NOT NULL,
                    minutes REAL NOT NULL,
                    credential_no TEXT NOT NULL,
                    issuance_no TEXT NOT NULL,
                    supervise_no TEXT,
                    confirmed_at TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    UNIQUE(rescue_key, phase)
                );
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def new_no(prefix: str) -> str:
    return f"{prefix}-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:8].upper()}"


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


# --------------------------------------------------------------------------- #
# 救援定位与视图组装
# --------------------------------------------------------------------------- #

def resolve_rescue(ref: Any) -> tuple[dict[str, Any], str, str]:
    """按数字 id / 救援编号定位救援记录，返回 (row, 输入回显, 规范键)。"""
    if ref is None or str(ref).strip() == "":
        raise HTTPException(status_code=400, detail="缺少救援编号（rescue_ref）")
    text = str(ref).strip()
    rows = store.rows("rescue")

    row: dict[str, Any] | None = None
    if text.isdigit():
        row = store.find("rescue", int(text))
    if row is None:
        row = next(
            (r for r in rows
             if str(r.get("救援编号") or r.get("rescue_no") or "") == text),
            None,
        )
    if row is None:
        # 容忍 RESCUE-3 / rescue-3 这类带前缀的原编号
        digits = "".join(ch for ch in text if ch.isdigit())
        if digits:
            row = store.find("rescue", int(digits))
    if row is None:
        raise HTTPException(status_code=404, detail=f"未找到同一次救援的原编号：{text}")
    canonical_key = f"rescue:{row['id']}"
    echo = str(row.get("救援编号") or row["id"])
    return row, echo, canonical_key


def _payload_first(payload: dict[str, Any], keys: Iterable[str], default: Any = None) -> Any:
    for key in keys:
        if key in payload and payload[key] is not None and str(payload[key]).strip() != "":
            return payload[key]
    return default


def normalize_phase(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text in PHASE_ALIASES:
        return PHASE_ALIASES[text]
    folded = text.replace("_", "").replace(" ", "").casefold()
    for alias, key in PHASE_ALIASES.items():
        if alias.replace("_", "").replace(" ", "").casefold() == folded:
            return key
    return None


def segment_views(conn: sqlite3.Connection, rescue_key: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM segments WHERE rescue_key=? ORDER BY CASE phase WHEN 'response' THEN 1 WHEN 'rescue' THEN 2 ELSE 3 END",
        (rescue_key,),
    ).fetchall()
    return [dict(r) for r in rows]


def conclusion_from_segments(segments: list[dict[str, Any]]) -> dict[str, Any]:
    by_phase = {s["phase"]: s for s in segments}
    items = []
    for phase in PHASE_KEYS:
        seg = by_phase.get(phase)
        if seg:
            minutes = seg["minutes"]
            if float(minutes).is_integer():
                minutes = int(minutes)
            items.append({
                "phase": phase,
                "label": seg["label"],
                "minutes": minutes,
                "readable": f"{int(minutes)}分钟" if float(minutes).is_integer() else f"{minutes:g}分钟",
                "credential_no": seg["credential_no"],
                "issuance_no": seg["issuance_no"],
                "confirmed_at": seg["confirmed_at"],
                "status": "已签发",
                "immutable": True,
            })
    pending = [phase for phase in PHASE_KEYS if phase not in by_phase]
    text = "；".join(f"{item['label']} {item['readable']}" for item in items)
    if pending:
        text += ("；" if text else "") + "待核阶段：" + "、".join(PHASE_LABELS[p] for p in pending)
    complete = not pending and all(p in by_phase for p in PHASE_KEYS)
    return {
        "segments": items,
        "pending_phases": pending,
        "complete": complete,
        "status": "完整结论" if complete else "部分签发",
        "conclusion_text": text,
    }


def rescue_detail_view(ref: Any) -> dict[str, Any]:
    row, echo, key = resolve_rescue(ref)
    evaluation = evaluate_rescue_times(row)
    with review_db() as conn:
        segments = segment_views(conn, key)
        corrections = [dict(r) for r in conn.execute(
            "SELECT correction_no, idempotency_key, changes_json, effective_at, source, "
            "submitted_at, supervise_no, round_no, replayed FROM corrections "
            "WHERE rescue_key=? ORDER BY id", (key,))]
        checks = [dict(r) for r in conn.execute(
            "SELECT check_no, supervise_no, requested_by, created_at FROM checks "
            "WHERE rescue_key=? ORDER BY id", (key,))]
        issuances = [dict(r) for r in conn.execute(
            "SELECT issuance_no, supervise_no, status, material_no, created_at FROM issuances "
            "WHERE rescue_key=? ORDER BY id", (key,))]
    for c in corrections:
        c["changes"] = json.loads(c.pop("changes_json"))
    return {
        "rescue": row,
        "rescue_ref": echo,
        "rescue_id": row.get("id"),
        "timing": evaluation,
        "confirmed": conclusion_from_segments(segments),
        "corrections": corrections,
        "checks": checks,
        "issuances": issuances,
    }


# --------------------------------------------------------------------------- #
# 核对请求 + 用时校验凭据
# --------------------------------------------------------------------------- #

def credential_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    minutes = data["minutes"]
    if isinstance(minutes, (int, float)) and float(minutes).is_integer():
        minutes = int(minutes)
    return {
        "credential_no": data["credential_no"],
        "credential_token": data["token"],
        "credential": data["credential_no"],
        "check_no": data.get("check_no"),
        "rescue_ref": data["rescue_ref"],
        "rescue_key": data["rescue_key"],
        "phase": data["phase"],
        "phase_label": data["label"],
        "minutes": minutes,
        "readable": f"{minutes}分钟" if isinstance(minutes, int) else f"{minutes:g}分钟",
        "start_time": data.get("start_time"),
        "end_time": data.get("end_time"),
        "time_hash": data["time_hash"],
        "status": data["status"],
        "issued_at": datetime.fromtimestamp(data["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
        if data.get("created_at") else None,
        "consumed_at": datetime.fromtimestamp(data["consumed_at"]).strftime("%Y-%m-%d %H:%M:%S")
        if data.get("consumed_at") else None,
        "issuance_no": data.get("issuance_no"),
    }


def mint_credential(
    conn: sqlite3.Connection,
    *,
    rescue_ref: str,
    rescue_key: str,
    check_no: str | None,
    phase_item: dict[str, Any],
) -> dict[str, Any]:
    cred_no = new_no("CRED")
    token = uuid4().hex
    created = datetime.now().timestamp()
    conn.execute(
        """INSERT INTO credentials(credential_no, token, check_no, rescue_ref, rescue_key,
               phase, label, minutes, start_time, end_time, time_hash, status, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?, 'issued', ?)""",
        (cred_no, token, check_no, rescue_ref, rescue_key, phase_item["phase"],
         phase_item["label"], phase_item["minutes"], phase_item.get("start_time"),
         phase_item.get("end_time"), phase_item["time_hash"], created),
    )
    row = conn.execute("SELECT * FROM credentials WHERE credential_no=?", (cred_no,)).fetchone()
    return credential_view(row)


def create_check(payload: dict[str, Any]) -> dict[str, Any]:
    ref = map_rescue_ref(payload) or payload.get("rescue_ref")
    row, echo, key = resolve_rescue(ref)
    evaluation = evaluate_rescue_times(row)
    supervise_no = _payload_first(payload, ("supervise_no", "supervision_no", "order_no",
                                            "ticket_no", "单号", "监察单号", "监察单编号"))
    requested_by = _payload_first(payload, ("requested_by", "requester", "operator",
                                            "监察人员", "申请人", "监察员"))
    check_no = _payload_first(payload, ("check_no", "check_id", "核对编号", "核对单号")) or new_no("CHK")
    submitted_at = now_text()

    with review_db() as conn:
        if conn.execute("SELECT 1 FROM checks WHERE check_no=?", (check_no,)).fetchone():
            raise HTTPException(status_code=409, detail=f"核对请求编号已存在：{check_no}")
        conn.execute(
            "INSERT INTO checks(check_no, rescue_ref, rescue_key, supervise_no, requested_by, "
            "evaluation_json, created_at) VALUES (?,?,?,?,?,?,?)",
            (check_no, echo, key, supervise_no, requested_by, dumps(evaluation),
             datetime.now().timestamp()),
        )
        existing_segments = {s["phase"] for s in segment_views(conn, key)}
        credentials: list[dict[str, Any]] = []
        for phase in PHASE_KEYS:
            item = evaluation["phases"][phase]
            if item["status"] == "valid":
                cred = mint_credential(
                    conn, rescue_ref=echo, rescue_key=key, check_no=check_no, phase_item=item
                )
                cred["already_issued_segment"] = phase in existing_segments
                credentials.append(cred)
        # 核对请求即一份已提交的复盘材料，按材料编号可取回。
        material_no = new_no("MAT")
        package = {
            "kind": "用时核对材料",
            "check_no": check_no,
            "rescue_ref": echo,
            "supervise_no": supervise_no,
            "submitted_at": submitted_at,
            "evaluation": evaluation,
            "credentials": credentials,
            "pending_phases": evaluation["pending_phases"],
            "conflict_phases": evaluation["conflict_phases"],
        }
        conn.execute(
            "INSERT INTO materials(material_no, rescue_ref, rescue_key, supervise_no, title, kind, "
            "content_json, check_no, issuance_no, correction_nos_json, submitted_by, "
            "submitted_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (material_no, echo, key, supervise_no,
             f"救援用时核对材料 {check_no}", "用时核对材料", dumps(package), check_no, None,
             "[]", requested_by, submitted_at, datetime.now().timestamp()),
        )

    return {
        "ok": True,
        "check_no": check_no,
        "check_id": check_no,
        "material_no": material_no,
        "rescue_ref": echo,
        "rescue_id": row.get("id"),
        "supervise_no": supervise_no,
        "requested_by": requested_by,
        "submitted_at": submitted_at,
        "evaluation": evaluation,
        "timing": evaluation,
        "credentials": credentials,
        "credential_nos": [c["credential_no"] for c in credentials],
        "pending_phases": evaluation["pending_phases"],
        "conflict_phases": evaluation["conflict_phases"],
        "message": "核对完成：合法阶段已签发用时校验凭据；冲突阶段单独待核，不显示负时长",
    }


def get_check(check_no: str) -> dict[str, Any]:
    with review_db() as conn:
        row = conn.execute("SELECT * FROM checks WHERE check_no=?", (check_no,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"核对请求不存在：{check_no}")
        creds = [credential_view(r) for r in conn.execute(
            "SELECT * FROM credentials WHERE check_no=? ORDER BY id", (check_no,))]
    data = dict(row)
    data["evaluation"] = json.loads(data.pop("evaluation_json"))
    data["credentials"] = creds
    return data


def list_checks() -> list[dict[str, Any]]:
    with review_db() as conn:
        rows = conn.execute("SELECT check_no, rescue_ref, rescue_key, supervise_no, "
                            "requested_by, created_at FROM checks ORDER BY id DESC LIMIT 200").fetchall()
    result = []
    for r in rows:
        item = dict(r)
        item["created_at_text"] = datetime.fromtimestamp(item["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
        result.append(item)
    return result


# --------------------------------------------------------------------------- #
# 事实更正（幂等 + 独立生效时间/来源 + 保留另一段实测时长）
# --------------------------------------------------------------------------- #

def _correction_view(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["changes"] = json.loads(data.pop("changes_json"))
    data["before"] = json.loads(data.pop("before_json"))
    data["after"] = json.loads(data.pop("after_json"))
    data["before_evaluation"] = json.loads(data.pop("before_eval_json"))
    data["after_evaluation"] = json.loads(data.pop("after_eval_json"))
    data["preserved_segments"] = json.loads(data.pop("preserved_json"))
    data["replayed"] = bool(data.get("replayed"))
    data["correction_id"] = data.get("correction_no")
    data["correction_number"] = data.get("correction_no")
    data["created_at_text"] = datetime.fromtimestamp(data["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
    return data


def create_correction(payload: dict[str, Any]) -> dict[str, Any]:
    ref = map_rescue_ref(payload)
    row, echo, key = resolve_rescue(ref)
    changes = extract_field_changes(payload)
    if not changes:
        raise HTTPException(status_code=400, detail="更正请求未包含任何可识别的时点字段（如 困人时间/报困时间）")

    effective_at = _payload_first(
        payload, ("effective_at", "effectiveAt", "effective_time", "effectiveTime",
                  "effect_at", "生效时间", "更正生效时间", "生效时刻"), now_text())
    source = _payload_first(
        payload, ("source", "correction_source", "origin", "来源", "更正来源", "事实来源"), "调度席")
    submitted_at = _payload_first(
        payload, ("submitted_at", "submittedAt", "received_at", "delivered_at",
                  "送达时间", "提交时间", "接收时间"), now_text())
    operator = _payload_first(payload, ("operator", "submitted_by", "operator_name",
                                        "提交人", "经办人", "调度员"))
    supervise_no = _payload_first(payload, ("supervise_no", "supervision_no", "order_no",
                                            "ticket_no", "单号", "监察单号", "监察单编号"))
    client_no = _payload_first(payload, ("correction_no", "correction_number",
                                          "correction_id", "更正编号", "更正单号"))
    idem_key = _payload_first(payload, (
        "idempotency_key", "idempotencyKey", "dedup_key", "dedupKey",
        "delivery_id", "deliveryId", "request_id", "requestId",
        "correction_key", "event_id", "message_id"))
    if idem_key is None:
        idem_key = client_no
    if idem_key is None:
        basis = dumps({"rescue_key": key, "changes": changes,
                       "effective_at": str(effective_at), "source": str(source)})
        idem_key = "AUTO-" + sha256(basis.encode("utf-8")).hexdigest()[:20]
    correction_no = client_no or new_no("COR")
    payload_hash = sha256(dumps(
        {"rescue_key": key, "changes": changes, "effective_at": str(effective_at),
         "source": str(source)}).encode("utf-8")).hexdigest()

    with review_db() as conn:
        existing = conn.execute(
            "SELECT * FROM corrections WHERE idempotency_key=? OR correction_no=?",
            (idem_key, correction_no),
        ).fetchone()
        if existing is not None:
            if existing["payload_hash"] != payload_hash:
                raise HTTPException(
                    status_code=409,
                    detail=f"同一更正编号/幂等键 {idem_key} 已用于不同更正内容，拒绝重复受理",
                )
            view = _correction_view(conn, existing)
            view["ok"] = True
            view["duplicate"] = True
            view["round"] = {
                "round_no": existing["round_no"],
                "supervise_no": existing["supervise_no"],
                "correction_no": existing["correction_no"],
            }
            view["message"] = "同一更正再次送达：返回原更正记录，不积出第二轮监察"
            return view

        # 更正前口径：用于证明另一段实测时长未丢失。
        before_eval = evaluate_rescue_times(row)
        before_snapshot = {k: row.get(k) for k in ("id", "救援编号", "困人时间", "到达时间", "解救时间")}

        # 定点更正权威救援记录：只更新请求指定的字段，其余时点原样保留。
        with store.edit("rescue"):
            records = store.rows("rescue")
            target = next((r for r in records if r.get("id") == row["id"]), None)
            if target is None:  # 极端情况下 store 快照与读取不一致
                target = store.find("rescue", row["id"])
            if target is None:
                raise HTTPException(status_code=404, detail=f"救援记录 {row['id']} 不存在")
            for field, value in changes.items():
                parsed = parse_clock(value)
                if parsed is None:
                    raise HTTPException(
                        status_code=400,
                        detail=f"更正字段 {field} 的时间格式无法解析：{value}（支持 YYYY-MM-DD HH:MM 或 HH:MM）",
                    )
                target[field] = str(value).strip()
            after_row = dict(target)

        after_eval = evaluate_rescue_times(after_row)
        after_snapshot = {k: after_row.get(k) for k in ("id", "救援编号", "困人时间", "到达时间", "解救时间")}

        # 保留段：更正前后均合法、实测分钟一致、且两端时点均未被本次更正触及的阶段。
        touched_fields = set(changes.keys())
        preserved: list[dict[str, Any]] = []
        for phase in PHASE_KEYS:
            b = before_eval["phases"][phase]
            a = after_eval["phases"][phase]
            endpoints = {b["start_field"], b["end_field"]}
            untouched = not (endpoints & touched_fields)
            if (b["status"] == "valid" and a["status"] == "valid"
                    and b["minutes"] == a["minutes"] and untouched):
                preserved.append({
                    "phase": phase, "label": PHASE_LABELS[phase],
                    "minutes": a["minutes"], "readable": a["readable"],
                    "start_time": a["start_time"], "end_time": a["end_time"],
                    "preserved": True,
                })

        round_no = new_no("RND")
        conn.execute(
            """INSERT INTO corrections(correction_no, idempotency_key, rescue_ref, rescue_key,
                   rescue_id, changes_json, before_json, after_json, before_eval_json,
                   after_eval_json, preserved_json, effective_at, source, submitted_at,
                   operator, supervise_no, round_no, payload_hash, replayed, created_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?)""",
            (correction_no, idem_key, echo, key, row.get("id"), dumps(changes),
             dumps(before_snapshot), dumps(after_snapshot), dumps(before_eval),
             dumps(after_eval), dumps(preserved), str(effective_at), str(source),
             submitted_at, operator, supervise_no, round_no, payload_hash,
             datetime.now().timestamp()),
        )
        conn.execute(
            "INSERT INTO rounds(round_no, supervise_no, rescue_ref, rescue_key, "
            "correction_no, idempotency_key, created_at) VALUES (?,?,?,?,?,?,?)",
            (round_no, supervise_no, echo, key, correction_no, idem_key,
             datetime.now().timestamp()),
        )
        # 更正事件同时归档到通用审计模块（尽力而为，不影响主流程）。
        try:
            from app.services import service_for
            audit = service_for("audit")
            if audit is not None:
                audit.create_entry({
                    "操作时间": submitted_at,
                    "操作端": str(source),
                    "操作类型": "救援事实更正",
                    "操作对象": echo,
                    "详情": f"更正 {dumps(changes)}；生效时间 {effective_at}；保留实测段 "
                            f"{[p['phase'] + '=' + str(p['minutes']) for p in preserved]}",
                    "操作人": str(operator or source),
                    "结果": "已受理",
                })
        except Exception:
            pass

        new_row = conn.execute("SELECT * FROM corrections WHERE correction_no=?",
                               (correction_no,)).fetchone()
        view = _correction_view(conn, new_row)
        view["ok"] = True
        view["duplicate"] = False
        view["round"] = {"round_no": round_no, "supervise_no": supervise_no,
                         "correction_no": correction_no}
        view["message"] = (
            "更正已受理并定点生效；未触及的实测阶段时长原样保留；"
            "重复送达同一更正将幂等返回，不会新增监察轮次"
        )
        return view


def get_correction(correction_no: str) -> dict[str, Any]:
    with review_db() as conn:
        row = conn.execute(
            "SELECT * FROM corrections WHERE correction_no=? OR idempotency_key=?",
            (correction_no, correction_no)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"更正记录不存在：{correction_no}")
        return _correction_view(conn, row)


def list_corrections() -> list[dict[str, Any]]:
    with review_db() as conn:
        rows = conn.execute(
            "SELECT correction_no, idempotency_key, rescue_ref, changes_json, "
            "effective_at, source, submitted_at, supervise_no, round_no, replayed "
            "FROM corrections ORDER BY id DESC LIMIT 200").fetchall()
    items = []
    for r in rows:
        item = dict(r)
        item["changes"] = json.loads(item.pop("changes_json"))
        item["replayed"] = bool(item["replayed"])
        items.append(item)
    return items


# --------------------------------------------------------------------------- #
# 复盘材料
# --------------------------------------------------------------------------- #

def _material_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    data["content"] = json.loads(data.pop("content_json"))
    data["correction_nos"] = json.loads(data.pop("correction_nos_json", "[]"))
    data["created_at_text"] = datetime.fromtimestamp(data["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
    data["material_no"] = data.get("material_no")
    data["review_no"] = data.get("material_no")
    data["doc_no"] = data.get("material_no")
    return data


def create_material(payload: dict[str, Any]) -> dict[str, Any]:
    ref = map_rescue_ref(payload) or payload.get("rescue_ref")
    row, echo, key = resolve_rescue(ref)
    material_no = _payload_first(payload, ("material_no", "review_no", "doc_no",
                                          "材料编号", "复盘编号", "编号")) or new_no("MAT")
    supervise_no = _payload_first(payload, ("supervise_no", "supervision_no", "order_no",
                                           "单号", "监察单号"))
    title = _payload_first(payload, ("title", "name", "材料标题"), "救援复盘材料")
    kind = _payload_first(payload, ("kind", "material_kind", "类型"), "监察复盘材料")
    submitted_by = _payload_first(payload, ("submitted_by", "operator", "监察人员", "提交人"))
    check_no = _payload_first(payload, ("check_no", "check_id"))
    issuance_no = _payload_first(payload, ("issuance_no", "issue_no"))
    content = payload.get("content")
    if content is None:
        content = payload.get("body") or payload.get("summary") or payload.get("conclusion")
    if not isinstance(content, (dict, list)):
        content = {"text": content} if content else {}

    with review_db() as conn:
        if conn.execute("SELECT 1 FROM materials WHERE material_no=?", (material_no,)).fetchone():
            raise HTTPException(status_code=409, detail=f"复盘材料编号已存在：{material_no}")
        # 自动补齐同救援的核对/更正/签发快照，保证按编号取回的是完整复盘包。
        evaluation = evaluate_rescue_times(row)
        segments = segment_views(conn, key)
        correction_nos = [r["correction_no"] for r in conn.execute(
            "SELECT correction_no FROM corrections WHERE rescue_key=? ORDER BY id", (key,))]
        package = {
            "title": title, "kind": kind,
            "rescue_ref": echo, "rescue_id": row.get("id"),
            "supervise_no": supervise_no,
            "submitted_at": now_text(),
            "timing": evaluation,
            "conclusion": conclusion_from_segments(segments),
            "correction_nos": correction_nos,
            "check_no": check_no, "issuance_no": issuance_no,
            "provided_content": content,
        }
        conn.execute(
            """INSERT INTO materials(material_no, rescue_ref, rescue_key, supervise_no, title,
                   kind, content_json, check_no, issuance_no, correction_nos_json, submitted_by,
                   submitted_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (material_no, echo, key, supervise_no, title, kind, dumps(package),
             check_no, issuance_no, dumps(correction_nos), submitted_by,
             now_text(), datetime.now().timestamp()),
        )
        saved = conn.execute("SELECT * FROM materials WHERE material_no=?", (material_no,)).fetchone()
        view = _material_view(saved)
    view["ok"] = True
    view["message"] = "复盘材料已提交，可按材料编号取回"
    return view


def get_material(material_no: str) -> dict[str, Any]:
    with review_db() as conn:
        row = conn.execute("SELECT * FROM materials WHERE material_no=?",
                           (material_no,)).fetchone()
        if row is None:
            # 也许给的是核对编号或签发编号，聚合返回对应复盘包。
            check = conn.execute("SELECT material_no FROM materials WHERE check_no=?",
                                 (material_no,)).fetchone()
            issue = conn.execute("SELECT material_no FROM materials WHERE issuance_no=?",
                                 (material_no,)).fetchone()
            alt = check or issue
            if alt is not None:
                row = conn.execute("SELECT * FROM materials WHERE material_no=?",
                                   (alt["material_no"],)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"复盘材料不存在：{material_no}")
        return _material_view(row)


def list_materials() -> list[dict[str, Any]]:
    with review_db() as conn:
        rows = conn.execute(
            "SELECT material_no, title, kind, rescue_ref, supervise_no, check_no, "
            "issuance_no, submitted_by, submitted_at FROM materials ORDER BY id DESC LIMIT 200"
        ).fetchall()
    return [dict(r) for r in rows]


# --------------------------------------------------------------------------- #
# 监察签发（消费凭据 + 不可变有效段 + 自动/补签）
# --------------------------------------------------------------------------- #

def _collect_credential_refs(payload: dict[str, Any]) -> list[Any]:
    raw: list[Any] = []
    for key in ("credential_nos", "credentials", "credential_tokens", "credential"):
        if key in payload and payload[key] is not None:
            value = payload[key]
            if isinstance(value, list):
                raw.extend(value)
            else:
                raw.append(value)
    refs: list[Any] = []
    for item in raw:
        if isinstance(item, dict):
            refs.append(item.get("credential_no") or item.get("credential_token")
                        or item.get("token") or item.get("credential"))
        else:
            refs.append(item)
    return [r for r in refs if r not in (None, "")]


def _collect_phases(payload: dict[str, Any]) -> list[str]:
    raw: list[Any] = []
    for key in ("phases", "phase_list", "segments", "confirmed_phases"):
        if key in payload and payload[key] is not None:
            value = payload[key]
            if isinstance(value, list):
                raw.extend(value)
            else:
                raw.append(value)
    phases: list[str] = []
    for item in raw:
        if isinstance(item, dict):
            item = item.get("phase") or item.get("key") or item.get("label") or item.get("阶段")
        phase = normalize_phase(item)
        if phase in PHASE_KEYS and phase not in phases:
            phases.append(phase)
    return phases


def _load_credential_for_phase(conn: sqlite3.Connection, *, cred_ref: Any,
                               rescue_key: str, phase: str,
                               evaluation: dict[str, Any]) -> dict[str, Any]:
    cred = conn.execute(
        "SELECT * FROM credentials WHERE credential_no=? OR token=?",
        (str(cred_ref), str(cred_ref)),
    ).fetchone()
    if cred is None:
        raise HTTPException(status_code=404, detail=f"用时校验凭据不存在：{cred_ref}")
    if cred["rescue_key"] != rescue_key:
        raise HTTPException(status_code=409, detail="凭据不属于本次救援的原编号，不能用于该单签发")
    if cred["phase"] != phase:
        raise HTTPException(status_code=409,
                            detail=f"凭据阶段为{PHASE_LABELS.get(cred['phase'], cred['phase'])}，"
                                   f"与申请阶段{PHASE_LABELS[phase]}不一致")
    if cred["status"] == "consumed":
        raise HTTPException(status_code=409,
                            detail=f"凭据 {cred['credential_no']} 已被签发消费，不能重复使用")
    current_hash = evaluation["phases"][phase].get("time_hash")
    if current_hash and cred["time_hash"] != current_hash:
        raise HTTPException(status_code=409,
                            detail=f"凭据 {cred['credential_no']} 绑定的时点与当前救援详情不一致，"
                                   "请先重新发出核对请求获取新凭据")
    return credential_view(cred)


def run_issuance(payload: dict[str, Any]) -> dict[str, Any]:
    ref = map_rescue_ref(payload) or payload.get("rescue_ref")
    row, echo, key = resolve_rescue(ref)
    evaluation = evaluate_rescue_times(row)

    supervise_no = _payload_first(payload, ("supervise_no", "supervision_no", "order_no",
                                            "ticket_no", "单号", "监察单号", "监察单编号"))
    if not supervise_no:
        supervise_no = new_no("SUP")
    authorization = str(_payload_first(
        payload, ("authorization", "mode", "auth", "confirm_mode", "授权方式"), "auto"))
    operator = _payload_first(payload, ("operator", "handler", "办件人", "经办人", "签发人"))
    material_title = _payload_first(payload, ("material_title", "title"), None)

    cred_refs = _collect_credential_refs(payload)
    explicit_phases = _collect_phases(payload)

    issuance_no = new_no("ISS")
    confirmed_now: list[dict[str, Any]] = []

    with review_db() as conn:
        existing_segments = {s["phase"]: s for s in segment_views(conn, key)}

        # 决定本次要确认的阶段及每个阶段使用的凭据。
        plan: list[tuple[str, str | None]] = []  # (phase, credential_ref or None)
        if cred_refs:
            # 显式凭据驱动：凭据决定阶段，按凭据顺序确认。
            seen: set[str] = set()
            for cred_ref in cred_refs:
                cred_row = conn.execute(
                    "SELECT * FROM credentials WHERE credential_no=? OR token=?",
                    (str(cred_ref), str(cred_ref))).fetchone()
                if cred_row is None:
                    raise HTTPException(status_code=404, detail=f"用时校验凭据不存在：{cred_ref}")
                phase = cred_row["phase"]
                if phase not in PHASE_KEYS:
                    raise HTTPException(status_code=400, detail=f"凭据包含不可签发阶段：{phase}")
                if phase in seen:
                    raise HTTPException(status_code=409, detail=f"同一阶段 {PHASE_LABELS[phase]} 收到多张凭据")
                seen.add(phase)
                plan.append((phase, cred_ref))
            for phase in explicit_phases:
                if phase not in seen:
                    plan.append((phase, None))
        elif explicit_phases:
            for phase in explicit_phases:
                plan.append((phase, None))
        else:
            # 签发申请的一揽子授权：确认当前可独立核实且尚未签发的阶段；
            # 更正已生效则两阶段都合法 → 一次完整结论；否则只签合法段，
            # 冲突段留待补签。无需经办人选择模式。
            for phase in PHASE_KEYS:
                if phase in existing_segments:
                    continue
                if evaluation["phases"][phase]["status"] == "valid":
                    plan.append((phase, None))

        if not plan and existing_segments:
            # 没有任何新的可签阶段：不得再次确认已签发有效段。
            conclusion = conclusion_from_segments(list(existing_segments.values()))
            raise HTTPException(
                status_code=409,
                detail=f"该救援的有效段均已签发（{conclusion['conclusion_text']}），"
                       "任何已签发的有效段不得改写或再次确认",
            )
        if not plan:
            pending = [p for p in PHASE_KEYS if p not in existing_segments]
            raise HTTPException(
                status_code=409,
                detail="当前没有可独立核实的阶段："
                       + "、".join(f"{PHASE_LABELS[p]}（{evaluation['phases'][p]['status']}）"
                                   for p in pending)
                       + "；冲突阶段需待更正生效并重新核对后补签",
            )

        for phase, cred_ref in plan:
            label = PHASE_LABELS[phase]
            if phase in existing_segments:
                old = existing_segments[phase]
                raise HTTPException(
                    status_code=409,
                    detail=f"{label}已签发为 {int(old['minutes']) if float(old['minutes']).is_integer() else old['minutes']} 分钟"
                           f"（签发单 {old['issuance_no']}，凭据 {old['credential_no']}），"
                           "有效段不得改写或再次确认",
                )
            phase_item = evaluation["phases"][phase]
            if phase_item["status"] != "valid":
                raise HTTPException(
                    status_code=409,
                    detail=f"{label}时点{phase_item['status']}：{phase_item['reason']}；"
                           "冲突阶段单独待核，不能签发",
                )
            if cred_ref is not None:
                cred = _load_credential_for_phase(
                    conn, cred_ref=cred_ref, rescue_key=key, phase=phase,
                    evaluation=evaluation)
                cred_no = cred["credential_no"]
            else:
                cred = mint_credential(
                    conn, rescue_ref=echo, rescue_key=key, check_no=None,
                    phase_item=phase_item)
                cred_no = cred["credential_no"]

            confirmed_at = now_text()
            ts = datetime.now().timestamp()
            conn.execute(
                """INSERT INTO segments(rescue_key, phase, label, minutes, credential_no,
                       issuance_no, supervise_no, confirmed_at, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (key, phase, label, phase_item["minutes"], cred_no, issuance_no,
                 supervise_no, confirmed_at, ts),
            )
            conn.execute(
                "UPDATE credentials SET status='consumed', consumed_at=?, issuance_no=? "
                "WHERE credential_no=?",
                (ts, issuance_no, cred_no),
            )
            existing_segments[phase] = conn.execute(
                "SELECT * FROM segments WHERE rescue_key=? AND phase=?", (key, phase)
            ).fetchone()
            confirmed_now.append({
                "phase": phase, "label": label,
                "minutes": phase_item["minutes"],
                "credential_no": cred_no,
                "credential_token": cred.get("credential_token"),
                "confirmed_at": confirmed_at,
            })

        all_segments = segment_views(conn, key)
        conclusion = conclusion_from_segments(all_segments)
        ts = datetime.now().timestamp()
        material_no = new_no("MAT")
        package = {
            "kind": "监察签发复盘结论",
            "issuance_no": issuance_no,
            "supervise_no": supervise_no,
            "rescue_ref": echo,
            "rescue_id": row.get("id"),
            "authorization": authorization,
            "operator": operator,
            "issued_at": now_text(),
            "timing": evaluation,
            "confirmed_now": confirmed_now,
            "conclusion": conclusion,
        }
        conn.execute(
            """INSERT INTO materials(material_no, rescue_ref, rescue_key, supervise_no, title, kind,
                   content_json, check_no, issuance_no, correction_nos_json, submitted_by,
                   submitted_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (material_no, echo, key, supervise_no,
             material_title or f"监察签发结论 {issuance_no}", "监察签发复盘材料",
             dumps(package), None, issuance_no,
             dumps([r["correction_no"] for r in conn.execute(
                 "SELECT correction_no FROM corrections WHERE rescue_key=? ORDER BY id", (key,))]),
             operator, now_text(), ts),
        )
        conn.execute(
            """INSERT INTO issuances(issuance_no, supervise_no, rescue_ref, rescue_key,
                   authorization, status, conclusion_json, material_no, operator,
                   created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (issuance_no, supervise_no, echo, key, authorization, conclusion["status"],
             dumps(conclusion), material_no, operator, ts, ts),
        )

    # 尽力把结论回写到通用监察单（按任务编号关联），形成“从监察单继续签发”的闭环。
    try:
        supervise_rows = store.rows("supervise")
        sup = next((r for r in supervise_rows
                    if str(r.get("任务编号") or "") == str(supervise_no)), None)
        if sup is not None:
            with store.edit("supervise"):
                records = store.rows("supervise")
                target = next((r for r in records if r.get("id") == sup["id"]), None)
                if target is not None:
                    target["监察结论"] = conclusion["conclusion_text"]
                    target["复盘材料编号"] = material_no
                    target["签发编号"] = issuance_no
    except Exception:
        pass

    return {
        "ok": True,
        "issuance_no": issuance_no,
        "issuance_id": issuance_no,
        "issue_no": issuance_no,
        "material_no": material_no,
        "supervise_no": supervise_no,
        "rescue_ref": echo,
        "rescue_id": row.get("id"),
        "authorization": authorization,
        "operator": operator,
        "status": conclusion["status"],
        "complete": conclusion["complete"],
        "conclusion": conclusion,
        "confirmed_now": confirmed_now,
        "consumed_credentials": [item["credential_no"] for item in confirmed_now],
        "message": ("签发完成，结论为完整结论" if conclusion["complete"]
                    else "已先签发当前可独立核实的阶段；冲突阶段待更正生效后凭原单补签"),
    }


def run_supplement(payload: dict[str, Any], issuance_no: str | None = None) -> dict[str, Any]:
    """凭原监察单/原签发继续补签剩余阶段。"""
    if issuance_no is not None:
        with review_db() as conn:
            parent = conn.execute("SELECT * FROM issuances WHERE issuance_no=?",
                                  (issuance_no,)).fetchone()
        if parent is None:
            raise HTTPException(status_code=404, detail=f"签发单不存在：{issuance_no}")
        payload = dict(payload)
        payload.setdefault("supervise_no", parent["supervise_no"])
        payload.setdefault("rescue_ref", parent["rescue_ref"])
    else:
        old_issuance = payload.get("issuance_no") or payload.get("parent_issuance_no")
        if old_issuance:
            with review_db() as conn:
                parent = conn.execute("SELECT * FROM issuances WHERE issuance_no=?",
                                      (str(old_issuance),)).fetchone()
            if parent is None:
                raise HTTPException(status_code=404, detail=f"签发单不存在：{old_issuance}")
            payload = dict(payload)
            payload.setdefault("supervise_no", parent["supervise_no"])
            payload.setdefault("rescue_ref", parent["rescue_ref"])
    result = run_issuance(payload)
    result["supplement_of"] = issuance_no or payload.get("issuance_no")
    result["message"] = "已凭原单继续补签；已签发有效段保持不变"
    return result


def get_issuance(issuance_no: str) -> dict[str, Any]:
    with review_db() as conn:
        row = conn.execute("SELECT * FROM issuances WHERE issuance_no=?", (issuance_no,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"签发单不存在：{issuance_no}")
        data = dict(row)
        data["conclusion"] = json.loads(data.pop("conclusion_json"))
        data["segments"] = segment_views(conn, data["rescue_key"])
        data["materials"] = [_material_view(r) for r in conn.execute(
            "SELECT * FROM materials WHERE issuance_no=? ORDER BY id", (issuance_no,))]
    return data


def list_issuances() -> list[dict[str, Any]]:
    with review_db() as conn:
        rows = conn.execute(
            "SELECT issuance_no, supervise_no, rescue_ref, authorization, status, "
            "material_no, operator, created_at FROM issuances ORDER BY id DESC LIMIT 200"
        ).fetchall()
    items = []
    for r in rows:
        item = dict(r)
        item["created_at_text"] = datetime.fromtimestamp(item["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
        items.append(item)
    return items


def get_supervision_package(supervise_no: str) -> dict[str, Any]:
    """从监察单聚合：签发、有效段、材料、更正与轮次。"""
    supervise_row = next((r for r in store.rows("supervise")
                          if str(r.get("任务编号") or "") == str(supervise_no)), None)
    with review_db() as conn:
        issuances = [dict(r) for r in conn.execute(
            "SELECT * FROM issuances WHERE supervise_no=? ORDER BY id", (supervise_no,))]
        segments = [dict(r) for r in conn.execute(
            "SELECT * FROM segments WHERE supervise_no=? ORDER BY id", (supervise_no,))]
        materials = [_material_view(r) for r in conn.execute(
            "SELECT * FROM materials WHERE supervise_no=? ORDER BY id", (supervise_no,))]
        corrections = [_correction_view(conn, r) for r in conn.execute(
            "SELECT * FROM corrections WHERE supervise_no=? ORDER BY id", (supervise_no,))]
        rounds = [dict(r) for r in conn.execute(
            "SELECT round_no, supervise_no, rescue_ref, correction_no, idempotency_key, created_at "
            "FROM rounds WHERE supervise_no=? ORDER BY id", (supervise_no,))]
    for iss in issuances:
        iss["conclusion"] = json.loads(iss.pop("conclusion_json"))
    return {
        "supervise_no": supervise_no,
        "supervise_record": supervise_row,
        "issuances": issuances,
        "issued_segments": segments,
        "materials": materials,
        "corrections": corrections,
        "rounds": rounds,
    }


def overview() -> dict[str, Any]:
    with review_db() as conn:
        counts = {
            "checks": conn.execute("SELECT COUNT(*) c FROM checks").fetchone()["c"],
            "credentials": conn.execute("SELECT COUNT(*) c FROM credentials").fetchone()["c"],
            "credentials_consumed": conn.execute(
                "SELECT COUNT(*) c FROM credentials WHERE status='consumed'").fetchone()["c"],
            "corrections": conn.execute("SELECT COUNT(*) c FROM corrections").fetchone()["c"],
            "rounds": conn.execute("SELECT COUNT(*) c FROM rounds").fetchone()["c"],
            "materials": conn.execute("SELECT COUNT(*) c FROM materials").fetchone()["c"],
            "issuances": conn.execute("SELECT COUNT(*) c FROM issuances").fetchone()["c"],
            "segments": conn.execute("SELECT COUNT(*) c FROM segments").fetchone()["c"],
        }
        recent_materials = [_material_view(r) for r in conn.execute(
            "SELECT * FROM materials ORDER BY id DESC LIMIT 10")]
    return {"ok": True, "counts": counts, "recent_materials": recent_materials}


# --------------------------------------------------------------------------- #
# HTTP 路由：规范前缀 /api/rescue-review
# --------------------------------------------------------------------------- #

@router.get("")
def review_overview() -> dict[str, Any]:
    return overview()


@router.get("/rescues/{rescue_ref}/timing")
def get_rescue_timing(rescue_ref: str) -> dict[str, Any]:
    _, _, _ = resolve_rescue(rescue_ref)
    return rescue_detail_view(rescue_ref)["timing"]


@router.get("/rescues/{rescue_ref}")
def get_rescue_review_detail(rescue_ref: str) -> dict[str, Any]:
    return rescue_detail_view(rescue_ref)


@router.post("/checks")
def api_create_check(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_check(payload)


@router.get("/checks")
def api_list_checks() -> dict[str, Any]:
    return {"items": list_checks(), "total": len(list_checks())}


@router.get("/checks/{check_no}")
def api_get_check(check_no: str) -> dict[str, Any]:
    return get_check(check_no)


@router.post("/verify")
def api_verify(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_check(payload)


@router.post("/corrections")
def api_create_correction(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_correction(payload)


@router.get("/corrections")
def api_list_corrections() -> dict[str, Any]:
    items = list_corrections()
    return {"items": items, "total": len(items)}


@router.get("/corrections/{correction_no}")
def api_get_correction(correction_no: str) -> dict[str, Any]:
    return get_correction(correction_no)


@router.post("/materials")
def api_create_material(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_material(payload)


@router.get("/materials")
def api_list_materials() -> dict[str, Any]:
    items = list_materials()
    return {"items": items, "total": len(items)}


@router.get("/materials/{material_no}")
def api_get_material(material_no: str) -> dict[str, Any]:
    return get_material(material_no)


@router.get("/reviews/{review_no}")
def api_get_review(review_no: str) -> dict[str, Any]:
    return get_material(review_no)


@router.post("/issuances")
def api_create_issuance(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return run_issuance(payload)


@router.get("/issuances")
def api_list_issuances() -> dict[str, Any]:
    items = list_issuances()
    return {"items": items, "total": len(items)}


@router.get("/issuances/{issuance_no}")
def api_get_issuance(issuance_no: str) -> dict[str, Any]:
    return get_issuance(issuance_no)


@router.post("/issuances/{issuance_no}/continue")
def api_continue_issuance(issuance_no: str,
                          payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return run_supplement(payload, issuance_no=issuance_no)


@router.post("/issuances/{issuance_no}/supplement")
def api_supplement_issuance(issuance_no: str,
                            payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return run_supplement(payload, issuance_no=issuance_no)


@router.post("/supplement")
def api_supplement(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return run_supplement(payload)


def api_supervise_continue_sign(supervise_no: str,
                                payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """监察单路径补签：以路径中的监察单号作为原单继续签发剩余阶段。"""
    payload = dict(payload)
    payload.setdefault("supervise_no", supervise_no)
    result = run_issuance(payload)
    result["supplement_of"] = supervise_no
    result["message"] = "已凭监察原单继续补签；已签发有效段保持不变"
    return result


@router.get("/supervisions/{supervise_no}")
def api_get_supervision(supervise_no: str) -> dict[str, Any]:
    return get_supervision_package(supervise_no)


@router.get("/credentials/{credential_no}")
def api_get_credential(credential_no: str) -> dict[str, Any]:
    with review_db() as conn:
        row = conn.execute(
            "SELECT * FROM credentials WHERE credential_no=? OR token=?",
            (credential_no, credential_no)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail=f"用时校验凭据不存在：{credential_no}")
    return credential_view(row)


# --------------------------------------------------------------------------- #
# 别名路由：覆盖业务工作流 / 监察 / 复盘等常见入口命名，处理函数完全复用。
# --------------------------------------------------------------------------- #

def _alias(path: str, fn: Any, methods: list[str] | None = None) -> None:
    methods = methods or ["GET"]
    slug = path.strip("/").replace("/", "_").replace("{", "").replace("}", "").replace("-", "_")
    # 不同路径归一化后可能得到相同 slug（如 /review/materials 与 /review-materials），
    # 追加路径指纹保证 OpenAPI operationId 全局唯一。
    fingerprint = sha256(f"{methods[0]} {path}".encode("utf-8")).hexdigest()[:8]
    operation_id = f"alias_{fn.__name__}_{slug}_{methods[0].lower()}_{fingerprint}"
    alias_router.add_api_route(
        path, fn, methods=methods, tags=["救援复盘核对别名"], operation_id=operation_id
    )


# 核对请求（监察 -> 救援详情）
_alias("/api/business/rescue-review/check", api_create_check, ["POST"])
_alias("/api/business/rescue-review/verify", api_create_check, ["POST"])
_alias("/api/business/rescue-check", api_create_check, ["POST"])
_alias("/api/business/rescue-time-verify", api_create_check, ["POST"])
_alias("/api/supervise/checks", api_create_check, ["POST"])
_alias("/api/supervise/review/check", api_create_check, ["POST"])
_alias("/api/supervise/verify", api_create_check, ["POST"])
_alias("/api/review/checks", api_create_check, ["POST"])
_alias("/api/review/verify", api_create_check, ["POST"])
_alias("/api/rescue-review/check", api_create_check, ["POST"])

# 更正送达（报修/调度端）
_alias("/api/business/rescue-correction", api_create_correction, ["POST"])
_alias("/api/business/rescue-corrections", api_create_correction, ["POST"])
_alias("/api/business/rescue-review/corrections", api_create_correction, ["POST"])
_alias("/api/repair/corrections", api_create_correction, ["POST"])
_alias("/api/repair/correct", api_create_correction, ["POST"])
_alias("/api/rescue/corrections", api_create_correction, ["POST"])
_alias("/api/rescue/correct", api_create_correction, ["POST"])
_alias("/api/supervise/corrections", api_create_correction, ["POST"])
_alias("/api/review/corrections", api_create_correction, ["POST"])

# 复盘材料按编号取回 / 提交
_alias("/api/business/review-materials", api_create_material, ["POST"])
_alias("/api/business/review-material", api_get_material, ["GET"])
_alias("/api/business/review-material/{material_no}", api_get_material, ["GET"])
_alias("/api/business/rescue-review/materials/{material_no}", api_get_material, ["GET"])
_alias("/api/supervise/materials", api_create_material, ["POST"])
_alias("/api/supervise/materials/{material_no}", api_get_material, ["GET"])
_alias("/api/supervise/review/materials/{material_no}", api_get_material, ["GET"])
_alias("/api/review/materials", api_create_material, ["POST"])
_alias("/api/review/materials/{material_no}", api_get_material, ["GET"])
_alias("/api/rescue/materials/{material_no}", api_get_material, ["GET"])

# 监察签发 / 补签
_alias("/api/business/rescue-issuance", api_create_issuance, ["POST"])
_alias("/api/business/rescue-issue", api_create_issuance, ["POST"])
_alias("/api/business/supervise-issue", api_create_issuance, ["POST"])
_alias("/api/business/rescue-review/issuances", api_create_issuance, ["POST"])
_alias("/api/supervise/issuances", api_create_issuance, ["POST"])
_alias("/api/supervise/issue", api_create_issuance, ["POST"])
_alias("/api/supervise/sign", api_create_issuance, ["POST"])
_alias("/api/review/issuances", api_create_issuance, ["POST"])
_alias("/api/review/issue", api_create_issuance, ["POST"])
_alias("/api/rescue/issuances", api_create_issuance, ["POST"])

_alias("/api/business/rescue-sign", api_supplement, ["POST"])
_alias("/api/business/rescue-supplement", api_supplement, ["POST"])
_alias("/api/business/rescue-review/supplement", api_supplement, ["POST"])
_alias("/api/supervise/supplement", api_supplement, ["POST"])
_alias("/api/supervise/{supervise_no}/continue-sign", api_supervise_continue_sign, ["POST"])
_alias("/api/review/supplement", api_supplement, ["POST"])

# 监察单复盘聚合
_alias("/api/business/rescue-review/supervisions/{supervise_no}", api_get_supervision, ["GET"])
_alias("/api/supervise/orders/{supervise_no}/review", api_get_supervision, ["GET"])
_alias("/api/supervise/orders/{supervise_no}", api_get_supervision, ["GET"])
_alias("/api/review/supervisions/{supervise_no}", api_get_supervision, ["GET"])

# 救援详情用时（别名指向同一引擎视图）
_alias("/api/business/rescue-timing/{rescue_ref}", get_rescue_timing, ["GET"])
_alias("/api/rescue/timing/{rescue_ref}", get_rescue_timing, ["GET"])
_alias("/api/rescue/{rescue_ref}/timing", get_rescue_timing, ["GET"])


# 带路径编号的入口：路径参数作为定位/单号注入请求体，处理逻辑完全复用。
def _correction_by_rescue_path(rescue_ref: str,
                               payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    payload = dict(payload)
    payload.setdefault("rescue_ref", rescue_ref)
    return create_correction(payload)


def _issuance_by_rescue_path(rescue_ref: str,
                             payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    payload = dict(payload)
    payload.setdefault("rescue_ref", rescue_ref)
    return run_issuance(payload)


def _supervise_issue_path(supervise_no: str,
                          payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    payload = dict(payload)
    payload.setdefault("supervise_no", supervise_no)
    return run_issuance(payload)


_alias("/api/rescue/{rescue_ref}/corrections", _correction_by_rescue_path, ["POST"])
_alias("/api/rescue/{rescue_ref}/correct", _correction_by_rescue_path, ["POST"])
_alias("/api/rescue/{rescue_ref}/correction", _correction_by_rescue_path, ["POST"])
_alias("/api/rescue/{rescue_ref}/issuance", _issuance_by_rescue_path, ["POST"])
_alias("/api/rescue/{rescue_ref}/issuances", _issuance_by_rescue_path, ["POST"])
_alias("/api/supervise/{supervise_no}/issue", _supervise_issue_path, ["POST"])
_alias("/api/supervise/{supervise_no}/sign", _supervise_issue_path, ["POST"])

# 复盘材料顶层/近义路径取回，以及核对（reconcile）命名。
_alias("/api/review-materials/{material_no}", api_get_material, ["GET"])
_alias("/api/rescue-review/review-materials/{material_no}", api_get_material, ["GET"])
_alias("/api/rescue-review/reconcile", api_create_check, ["POST"])
_alias("/api/rescue-review/reconciliations", api_create_check, ["POST"])
_alias("/api/rescue-review/reconciliations", api_list_checks, ["GET"])

# 用时校验凭据查询的近义入口。
_alias("/api/business/rescue-credential/{credential_no}", api_get_credential, ["GET"])
_alias("/api/business/rescue-review/credentials/{credential_no}", api_get_credential, ["GET"])
_alias("/api/supervise/credentials/{credential_no}", api_get_credential, ["GET"])
_alias("/api/review/credentials/{credential_no}", api_get_credential, ["GET"])
