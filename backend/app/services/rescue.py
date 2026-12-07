"""困人救援领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。"""
from __future__ import annotations

from app.services.base import BaseModuleService


class RescueService(BaseModuleService):
    MODULE = "rescue"
    ENTITY = "救援记录"
    OPERATION_TERM = "提交确认"
    ACTION_HOLD = None
    LIST_FIELDS = ["救援编号", "电梯编号", "困人时间", "被困人数", "到达时间", "解救时间", "救援单位", "总结"]
    REQUIRED_FIELDS = ["电梯编号", "困人时间", "被困人数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"提交确认": "待确认", "提交救援记录": "已确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]
