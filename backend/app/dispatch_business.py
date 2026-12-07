"""真实派发业务工作流：异步任务入队、租约领取、回执确认、路由匹配。"""
from __future__ import annotations

from datetime import datetime, timedelta
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/business", tags=["业务工作流"])


class DispatchRequest(BaseModel):
    task_type: str = Field(min_length=1, description="任务类型：故障报修/困人救援/维保计划/监察任务")
    task_ref: str = Field(min_length=1, description="关联任务编号")
    message: str = Field(min_length=1, max_length=2000, description="派发消息内容")
    priority: int = Field(default=1, ge=1, le=5, description="优先级1-5")


class ClaimRequest(BaseModel):
    worker: str = Field(min_length=1, max_length=100, description="领取端名称")
    worker_id: str = Field(default="", description="领取端标识")


class AckRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    result: str = Field(default="完成", description="回执结果")
    summary: str = Field(default="", description="完成摘要")


class LeaseRenewRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    duration_minutes: int = Field(default=30, ge=5, le=480, description="续约时长(分钟)")


@contextmanager
def dispatch_db():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY,
                task_id TEXT UNIQUE NOT NULL,
                task_type TEXT NOT NULL,
                task_ref TEXT NOT NULL,
                message TEXT NOT NULL,
                priority INTEGER DEFAULT 1,
                target_endpoint TEXT,
                status TEXT DEFAULT 'pending',
                worker TEXT,
                token TEXT,
                lease_until REAL,
                result TEXT,
                summary TEXT,
                created_at REAL,
                dispatched_at REAL,
                completed_at REAL
            )""")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS route_rules ("
                "id INTEGER PRIMARY KEY,"
                "message_type TEXT NOT NULL,"
                "endpoint_name TEXT NOT NULL,"
                "priority INTEGER DEFAULT 1,"
                "enabled INTEGER DEFAULT 1,"
                "UNIQUE(message_type, endpoint_name)"
                ")"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _resolve_endpoint(message_type: str, conn) -> str | None:
    """根据消息类型自动匹配目标端"""
    row = conn.execute(
        "SELECT endpoint_name FROM route_rules WHERE message_type=? AND enabled=1 "
        "ORDER BY priority LIMIT 1",
        (message_type,),
    ).fetchone()
    return row["endpoint_name"] if row else None


@router.post("/dispatch")
def create_dispatch(req: DispatchRequest):
    """创建派发任务：根据消息类型自动匹配目标端并入队"""
    with dispatch_db() as conn:
        task_id = f"TASK-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:6]}"
        target = _resolve_endpoint(req.task_type, conn)
        now = time.time()
        conn.execute(
            "INSERT INTO tasks(task_id,task_type,task_ref,message,priority,target_endpoint,"
            "status,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (task_id, req.task_type, req.task_ref, req.message, req.priority,
             target, "pending", now),
        )
        return {
            "ok": True,
            "task_id": task_id,
            "target_endpoint": target or "待路由",
            "status": "pending",
            "message": f"任务{task_id}已入队",
        }


@router.post("/claim")
def claim_task(req: ClaimRequest):
    """领取任务：分配租约令牌，设置60分钟默认有效期"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id,task_id,task_type,message FROM tasks "
            "WHERE status='pending' OR (status='claimed' AND lease_until<=?) "
            "ORDER BY priority DESC, created_at LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, detail="暂无可领取的任务")
        token = uuid4().hex
        lease_until = now + 3600  # 60 minutes
        conn.execute(
            "UPDATE tasks SET status='claimed',worker=?,token=?,lease_until=?,"
            "dispatched_at=? WHERE id=?",
            (req.worker or req.worker_id, token, lease_until, now, row["id"]),
        )
        return {
            "ok": True,
            "task_id": row["task_id"],
            "task_type": row["task_type"],
            "token": token,
            "lease_until": lease_until,
            "lease_until_readable": datetime.fromtimestamp(lease_until).isoformat(),
        }


@router.post("/ack")
def acknowledge_task(req: AckRequest):
    """回执确认：验证租约令牌，记录完成时间和结果"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (req.token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约无效或任务不存在")
        if row["lease_until"] < now:
            raise HTTPException(409, detail="租约已过期，请重新领取")
        conn.execute(
            "UPDATE tasks SET status='completed',result=?,summary=?,completed_at=? "
            "WHERE id=?",
            (req.result, req.summary, now, row["id"]),
        )
        return {
            "ok": True,
            "task_id": row["task_id"],
            "status": "completed",
            "dispatch_to_complete_hours": round(
                (now - row["created_at"]) / 3600, 2
            ),
        }


@router.post("/renew-lease")
def renew_lease(req: LeaseRenewRequest):
    """续约：延长租约令牌有效期"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (req.token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约不存在")
        new_lease = max(now, row["lease_until"]) + req.duration_minutes * 60
        conn.execute("UPDATE tasks SET lease_until=? WHERE id=?", (new_lease, row["id"]))
        return {
            "ok": True,
            "task_id": row["task_id"],
            "lease_until": new_lease,
            "lease_until_readable": datetime.fromtimestamp(new_lease).isoformat(),
        }


@router.post("/auto-release-expired")
def auto_release_expired():
    """自动释放过期租约：将超时未完成的claimed任务重置为pending"""
    with dispatch_db() as conn:
        now = time.time()
        cursor = conn.execute(
            "UPDATE tasks SET status='pending',worker=NULL,token=NULL,"
            "lease_until=NULL,dispatched_at=NULL "
            "WHERE status='claimed' AND lease_until<?",
            (now,),
        )
        count = cursor.rowcount
        return {"ok": True, "released_count": count, "message": f"已释放{count}条过期租约"}


@router.get("/tasks")
def list_tasks(
    status: str | None = Query(None),
    task_type: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
):
    """列出业务任务列表"""
    with dispatch_db() as conn:
        query = "SELECT * FROM tasks WHERE 1=1"
        params: list[Any] = []
        if status:
            query += " AND status=?"
            params.append(status)
        if task_type:
            query += " AND task_type=?"
            params.append(task_type)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]


@router.post("/route-rules")
def add_route_rule(
    message_type: str = Query(description="消息类型"),
    endpoint_name: str = Query(description="目标端名称"),
    priority: int = Query(1),
):
    """注册路由规则：消息类型到目标端的映射"""
    with dispatch_db() as conn:
        try:
            conn.execute(
                "INSERT INTO route_rules(message_type,endpoint_name,priority) VALUES (?,?,?)",
                (message_type, endpoint_name, priority),
            )
            return {"ok": True, "message": f"路由规则已注册：{message_type} -> {endpoint_name}"}
        except sqlite3.IntegrityError:
            raise HTTPException(409, detail="该路由规则已存在")


@router.get("/route-rules")
def list_route_rules():
    """列出所有路由规则"""
    with dispatch_db() as conn:
        rows = conn.execute(
            "SELECT * FROM route_rules ORDER BY message_type,priority"
        ).fetchall()
        return [dict(row) for row in rows]


@router.get("/rescue-time-calc/{rescue_id}")
def calculate_rescue_time(rescue_id: str):
    """计算困人救援时间差：响应时间和解救耗时。

    与监察复盘核对共用 ``app.rescue_timing`` 的同一口径：当某阶段两端
    时刻顺序冲突（如到场早于报困）时，不再把负差值当作实测时长返回，
    该阶段标记为 ``conflict`` 并单独待核；顺序合法的阶段保留实测分钟数。
    ``rescue_id`` 兼容数字 id 与救援编号。
    """
    from app.rescue_timing import evaluate_rescue_times
    from app.store import store

    row = None
    text = str(rescue_id).strip()
    if text.isdigit():
        row = store.find("rescue", int(text))
    if row is None:
        row = next(
            (r for r in store.rows("rescue")
             if str(r.get("救援编号") or r.get("rescue_no") or "") == text),
            None,
        )
    if row is None:
        digits = "".join(ch for ch in text if ch.isdigit())
        if digits:
            row = store.find("rescue", int(digits))
    if not row:
        raise HTTPException(404, detail=f"救援记录{rescue_id}不存在")

    evaluation = evaluate_rescue_times(row)
    response_phase = evaluation["phases"]["response"]
    rescue_phase = evaluation["phases"]["rescue"]
    total_phase = evaluation["phases"]["total"]

    result: dict[str, Any] = {
        "rescue_id": row.get("id", rescue_id),
        "rescue_ref": row.get("救援编号") or row.get("id"),
        "rescue_no": row.get("救援编号"),
        "engine": evaluation["engine"],
        "times": evaluation["times"],
        "phases": evaluation["phase_list"],
        "phase_detail": evaluation["phases"],
        # 扁平字段保持旧契约：冲突阶段 minutes 为 None，绝不再返回负数。
        "response_minutes": evaluation["response_minutes"],
        "response_status": response_phase["status"],
        "response_conflict": response_phase["conflict"],
        "response_readable": response_phase["readable"],
        "response_reason": response_phase["reason"],
        "rescue_minutes": evaluation["rescue_minutes"],
        "rescue_status": rescue_phase["status"],
        "rescue_conflict": rescue_phase["conflict"],
        "rescue_readable": rescue_phase["readable"],
        "rescue_reason": rescue_phase["reason"],
        "total_minutes": evaluation["total_minutes"],
        "total_status": total_phase["status"],
        "total_readable": total_phase["readable"],
        "valid_phases": evaluation["valid_phases"],
        "pending_phases": evaluation["pending_phases"],
        "conflict_phases": evaluation["conflict_phases"],
        "consistent": not evaluation["has_conflict"],
    }
    # 审计用原始有符号差值（不代表实测时长，前端不得直接展示为用时）。
    if response_phase["signed_minutes"] is not None:
        result["response_signed_minutes"] = response_phase["signed_minutes"]
    if rescue_phase["signed_minutes"] is not None:
        result["rescue_signed_minutes"] = rescue_phase["signed_minutes"]
    if response_phase["status"] == "invalid_time" or rescue_phase["status"] == "invalid_time":
        result["error"] = "时间格式解析失败，请使用 YYYY-MM-DD HH:MM 或 HH:MM 格式"
    elif evaluation["has_conflict"]:
        result["warning"] = "存在时点顺序冲突的阶段，该阶段已单独待核，未计为负时长"
    return result


@router.post("/rescue-time-calc/{rescue_id}")
def calculate_rescue_time_post(rescue_id: str):
    """核对请求的 POST 别名，语义与 GET 一致（便于监察端按请求方式调用）。"""
    return calculate_rescue_time(rescue_id)


@router.get("/reg-code-validate")
def validate_reg_code(code: str = Query(description="注册代码")):
    """验证电梯注册代码格式 TJ-XXXXX"""
    import re
    pattern = r'^TJ-\d{7,8}$'
    is_valid = bool(re.match(pattern, code))
    return {
        "reg_code": code,
        "valid": is_valid,
        "format": "TJ-XXXXXXX (TJ-后7-8位数字)",
        "message": "格式正确" if is_valid else "格式应为 TJ-加7-8位数字，如 TJ-20230001",
    }


@router.get("/next-annual-date")
def calc_next_annual_date(last_date: str = Query(description="上次年检日期 YYYY-MM-DD")):
    """根据年检日期自动计算下次年检（一年后）"""
    try:
        dt = datetime.strptime(last_date, "%Y-%m-%d")
        next_date = dt.replace(year=dt.year + 1)
        days_left = (next_date - datetime.now()).days
        return {
            "last_annual": last_date,
            "next_annual": next_date.strftime("%Y-%m-%d"),
            "days_remaining": days_left,
            "overdue": days_left < 0,
            "warning": "已过期，请尽快安排年检" if days_left < 0 else
                       f"还有{days_left}天到期" if days_left <= 30 else "",
        }
    except ValueError:
        raise HTTPException(400, detail="日期格式错误，请使用 YYYY-MM-DD")


@router.get("/fault-rate/{elevator_code}")
def calc_fault_rate(elevator_code: str):
    """计算电梯故障率：故障次数/运行次数"""
    from app.store import store

    runtime_rows = [
        r for r in store.rows("runtime") if r.get("电梯编号") == elevator_code
    ]
    if not runtime_rows:
        raise HTTPException(404, detail=f"未找到电梯{elevator_code}的运行数据")

    total_runs = 0
    total_faults = 0
    for row in runtime_rows:
        try:
            total_runs += int(row.get("运行次数", 0))
            total_faults += int(row.get("故障次数", 0))
        except (ValueError, TypeError):
            pass

    fault_rate = round((total_faults / total_runs) * 100, 4) if total_runs > 0 else 0
    return {
        "elevator_code": elevator_code,
        "total_runs": total_runs,
        "total_faults": total_faults,
        "fault_rate_percent": fault_rate,
        "severity": "严重" if fault_rate > 0.1 else "警告" if fault_rate > 0.05 else "正常",
    }