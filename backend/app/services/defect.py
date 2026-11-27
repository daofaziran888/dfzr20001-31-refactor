"""不合格处置领域服务：记录缺陷、触发冻结、关联发现节点与处置方式。"""
from __future__ import annotations
from typing import Any
from app.services.base import BaseModuleService
from app.store import store


def _audit_ids(audit_ref: Any) -> list[int]:
    from app.services.audit_commit import audit_ref_ids
    return audit_ref_ids(audit_ref)


class DefectService(BaseModuleService):
    MODULE = "defect"
    ENTITY = "缺陷记录"
    OPERATION_TERM = "关闭缺陷"
    LIST_FIELDS = ["缺陷类型", "发现节点", "处置方式", "责任人", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["缺陷类型", "发现节点", "处置方式", "责任人"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"关闭缺陷": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = []

    VALID_DEFECT_TYPES = ["农残超标", "含水率不合格", "外形缺陷", "异味污染", "包装破损",
                          "标签错误", "重量不足", "霉菌污染", "异物混入", "仓储条件不达标"]

    def validate_entry(self, values: dict[str, Any]) -> list[str]:
        errors = []
        dtype = values.get("缺陷类型", "")
        if dtype not in self.VALID_DEFECT_TYPES:
            pass  # 允许自定义缺陷类型
        # 校验发现节点对应的工序记录存在
        process_module = values.get("process_module")
        process_entry_id = values.get("process_entry_id")
        if process_module and process_entry_id is not None:
            process_entry = store.find(process_module, int(process_entry_id))
            if process_entry is None:
                errors.append(f"发现节点工序记录 {process_module}/{process_entry_id} 不存在")
        return errors

    def on_confirm(self, entry: dict[str, Any], action: str) -> tuple[bool, str | None]:
        """不合格处置确认时，自动冻结同批次发现节点之后的下游记录。"""
        if action == "关闭缺陷":
            batch_no = entry.get("批次号", "")
            reason = entry.get("缺陷类型", "不合格")
            discovered = entry.get("发现节点", "")
            if batch_no and discovered:
                from app.services.pipeline import pipeline as pl
                count, keys = pl.freeze_batch_downstream(batch_no, int(entry["id"]), reason)
                entry["冻结记录数"] = count
        return True, None

    def _visible(self, row: dict[str, Any]) -> dict[str, Any]:
        """读取缺陷记录时只承认已经真正办成的巡查，并明确指出待复查事项。

        返回的是快照，不改动仓库里的真实记录：另一项缺陷的正常办理
        不会因为这里的一次查询而被改变状态。
        """
        from app.services.audit_commit import (
            incomplete_review_item, masked_disposition, pending_review_items,
            usable_audit_ref)
        snapshot = dict(row)
        raw_ref = snapshot.get("audit_ref")
        audit_ids = _audit_ids(raw_ref)
        snapshot["audit_ref"] = usable_audit_ref(raw_ref)
        snapshot["audit_successful"] = bool(audit_ids) and snapshot["audit_ref"] is not None
        snapshot["处置方式"] = masked_disposition(row, snapshot.get("处置方式"))
        review_item = incomplete_review_item(row)
        snapshot["review_pending"] = review_item is not None
        scope_ids = list(audit_ids)
        if review_item and review_item.get("audit_entry_id") not in scope_ids:
            scope_ids.append(review_item["audit_entry_id"])
        snapshot["pending_review"] = [
            item for item in pending_review_items()
            if (scope_ids and item["audit_entry_id"] in scope_ids)
            or item.get("context", {}).get("defect_id") == int(row.get("id", 0))
        ]
        return snapshot

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        """缺陷详情读取同样只承认真正办成的巡查。"""
        row = store.find(self.MODULE, entry_id)
        return self._visible(row) if row is not None else None

    def get_defect_by_registration(self, registration_no: str) -> dict[str, Any] | None:
        """按登记编号查询缺陷记录；尚未办成的巡查不会出现在查询结果里。"""
        for row in store.rows(self.MODULE):
            if str(row.get("登记编号", "")) == str(registration_no):
                return self._visible(row)
        return None

    def get_defects_by_batch(self, batch_no: str) -> list[dict[str, Any]]:
        """获取指定批次的不合格处置记录。"""
        rows = store.rows(self.MODULE)
        return [self._visible(r) for r in rows if r.get("批次号") == batch_no]

    def get_open_defects(self) -> list[dict[str, Any]]:
        """获取所有未关闭的缺陷记录。"""
        return [self._visible(r) for r in store.rows(self.MODULE)
                if r.get("status") != "已确认"]

    def get_defects_by_node(self, process_module: str, process_entry_id: int) -> list[dict[str, Any]]:
        """获取关联到指定工序的不合格处置记录。"""
        rows = store.rows(self.MODULE)
        node_str = str(process_entry_id)
        return [self._visible(r) for r in rows
                if process_module in str(r.get("发现节点", ""))
                and node_str in str(r.get("发现节点", ""))]

    def get_frozen_records(self, batch_no: str) -> list[dict[str, Any]]:
        """获取批次中被冻结的记录。"""
        lineage = store.get_batch_lineage_nodes(batch_no)
        frozen = []
        for node in lineage:
            if store.is_frozen(node["module"], node["entry_id"]):
                row = store.find(node["module"], node["entry_id"])
                if row:
                    frozen.append(row)
        return frozen