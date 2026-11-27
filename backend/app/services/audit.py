"""内审巡查领域服务：记录巡查要点、整改期限，关联缺陷记录并回写复查结论。"""
from __future__ import annotations
from typing import Any
from datetime import datetime
from app.services.base import BaseModuleService
from app.services.audit_commit import (
    AuditEventCommit,
    CommitItem,
    CommitWriteError,
    ISSUE_ACTION,
    audit_actually_committed,
)
from app.store import store

class AuditService(BaseModuleService):
    MODULE = "audit"
    ENTITY = "巡查记录"
    OPERATION_TERM = "签发巡查"
    LIST_FIELDS = ["巡查日期", "巡查要点", "整改期限", "复查结论", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["巡查日期", "巡查要点", "整改期限"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"签发巡查": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = []

    def validate_entry(self, values: dict[str, Any]) -> list[str]:
        errors = []
        try:
            audit_date = str(values.get("巡查日期", ""))[:10]
            dt = datetime.strptime(audit_date, "%Y-%m-%d")
            if dt > datetime.now():
                errors.append("巡查日期不能晚于当前日期")
        except ValueError:
            errors.append("巡查日期格式无效")

        try:
            deadline = str(values.get("整改期限", ""))[:10]
            dt2 = datetime.strptime(deadline, "%Y-%m-%d")
            if dt2 < datetime.now():
                errors.append("整改期限不能早于当前日期")
        except ValueError:
            errors.append("整改期限格式无效")

        # 校验关联的缺陷记录
        defect_ids = values.get("defect_ids")
        if defect_ids:
            try:
                ids = [int(x.strip()) for x in str(defect_ids).split(",") if x.strip()]
                for did in ids:
                    d = store.find("defect", did)
                    if d is None:
                        errors.append(f"缺陷记录 {did} 不存在")
            except (ValueError, TypeError):
                errors.append("defect_ids 格式应为逗号分隔的数字列表")
        return errors

    def run_action(self, entry_id: int, action: str) -> tuple[dict[str, Any] | None, str]:
        """签发巡查走共用的事件提交；复查口径与其它动作保持原样。"""
        if action != ISSUE_ACTION:
            return super().run_action(entry_id, action)

        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"

        if entry.get("frozen"):
            reason = entry.get("freeze_reason", "未知")
            return None, f"{self.ENTITY} {entry_id} 已被冻结（原因：{reason}），不允许操作"

        current = entry.get("status", "")
        if current == "已确认":
            return None, f"{self.ENTITY}已确认，不允许{action}"

        ok, message, state = self._issue(entry)
        if not ok:
            return None, message
        return entry, message

    # ── 签发：共用事件提交 ──

    def _issue(self, entry: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
        """签发巡查：先记录关联缺陷，再逐项写入缺陷的巡查引用。

        两处写入都走同一个提交：任一项失败时，重交只补办未完成项，
        不会重复已经办成的关联，也不会签发重复的成功事件。
        """
        audit_id = int(entry["id"])
        defects = self._linked_defects(entry)
        items: list[CommitItem] = [
            CommitItem(
                key="linked_defects",
                description="记录巡查关联的缺陷",
                apply=lambda: self._apply_linked_defects(entry, defects),
                protected=[entry],
                fields=["linked_defects"],
                context={
                    "defect_ids": [int(d["id"]) for d in defects],
                    "audit_ref": f"巡查#{audit_id}",
                },
            )
        ]
        for defect in defects:
            items.append(CommitItem(
                key=f"defect_ref:{int(defect['id'])}",
                description=f"缺陷记录 {int(defect['id'])} 写入巡查引用",
                apply=lambda d=defect: self._apply_defect_ref(entry, d),
                protected=[defect],
                fields=["audit_ref"],
                context={"defect_id": int(defect["id"])},
            ))

        # 只有联动写入全部成功，巡查才算已确认。成功事件由共用提交只签发一条，
        # 重交不会再多写一条同名的成功巡查事件。
        previous = entry.get("status", "")
        commit = AuditEventCommit(audit_id, ISSUE_ACTION)
        ok, message, state = commit.run(
            items,
            success_detail={"linked_defects": [int(d["id"]) for d in defects]},
            from_status=previous,
            to_status="已确认",
        )
        if not ok:
            return False, message, state

        # 与原动作口径一致：已确认、不再待处理、非异常动作；回执沿用原名。
        entry["status"] = "已确认"
        entry["pending"] = False
        entry["abnormal"] = ISSUE_ACTION in self.NEGATIVE_ACTIONS
        return True, f"{self.ENTITY}已{ISSUE_ACTION}", state

    def _linked_defects(self, entry: dict[str, Any]) -> list[dict[str, Any]]:
        ids = self._parse_defect_ids(entry.get("defect_ids"))
        result = []
        for did in ids:
            defect = store.find("defect", did)
            if defect is not None:
                result.append(defect)
        return result

    def _apply_linked_defects(self, entry: dict[str, Any],
                              defects: list[dict[str, Any]]) -> dict[str, Any]:
        entry["linked_defects"] = [int(d["id"]) for d in defects]
        return {"linked_defects": [int(d["id"]) for d in defects],
                "changed": True}

    def _apply_defect_ref(self, entry: dict[str, Any],
                          defect: dict[str, Any]) -> dict[str, Any]:
        """把巡查引用写到缺陷记录；已指向本巡查视为已办，不重复改。

        与原有行为一致：没有发现节点的缺陷只留在关联清单里，不写巡查引用。
        """
        if defect.get("frozen"):
            reason = defect.get("freeze_reason")
            raise CommitWriteError(
                f"缺陷记录 {int(defect['id'])} 已被冻结（原因：{reason}），不可写入巡查引用")

        if not defect.get("发现节点", ""):
            return {"defect_id": int(defect["id"]), "audit_ref": None,
                    "skipped": "缺少发现节点", "changed": False}

        audit_ref = f"巡查#{int(entry['id'])}"
        previous = defect.get("audit_ref")
        defect["audit_ref"] = audit_ref
        return {
            "defect_id": int(defect["id"]),
            "audit_ref": audit_ref,
            "previous_audit_ref": previous,
            "changed": previous != audit_ref,
        }

    @staticmethod
    def _parse_defect_ids(raw: Any) -> list[int]:
        try:
            return [int(x.strip()) for x in str(raw).split(",") if x.strip()]
        except (ValueError, TypeError):
            return []

    def is_overdue(self, entry: dict[str, Any]) -> bool:
        """判断是否超过整改期限。"""
        try:
            deadline = str(entry.get("整改期限", ""))[:10]
            return datetime.strptime(deadline, "%Y-%m-%d") < datetime.now()
        except ValueError:
            return False

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        """巡查详情同时给出真实的联动办理进度与仍需复查事项。"""
        from app.services.audit_commit import (
            commit_states_for, pending_review_items, state_receipt)
        row = store.find(self.MODULE, entry_id)
        if row is None:
            return None
        snapshot = dict(row)
        snapshot["commit"] = {
            "issuance": state_receipt(
                store.get_commit_state("audit", entry_id, ISSUE_ACTION)),
            "review": state_receipt(
                store.get_commit_state("audit", entry_id, "review")),
        }
        snapshot["issuance_committed"] = audit_actually_committed(entry_id, ISSUE_ACTION)
        snapshot["pending_review"] = pending_review_items(entry_id)
        return snapshot

    def get_pending_reviews(self) -> list[dict[str, Any]]:
        """获取待复查的巡查记录（只包含已经真正办成的签发）。

        复查只写了一半的巡查仍算待复查：不能因为复查结论字段已落笔
        就假装关联整改都办完了。
        """
        from app.services.audit_commit import pending_review_items
        rows = store.rows(self.MODULE)
        result = []
        for r in rows:
            if r.get("status") != "已确认":
                continue
            if not audit_actually_committed(int(r["id"]), ISSUE_ACTION):
                continue
            has_conclusion = bool(str(r.get("复查结论", "")).strip())
            incomplete_review = any(
                item["audit_entry_id"] == int(r["id"])
                and item["commit_action"] == "review"
                for item in pending_review_items(int(r["id"]))
            )
            if not has_conclusion or incomplete_review:
                result.append(r)
        return result

    def get_audits_with_defects(self, entry_id: int) -> list[dict[str, Any]]:
        """获取巡查记录关联的缺陷记录列表（只承认已办成的关联）。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return []
        if not audit_actually_committed(entry_id, ISSUE_ACTION):
            return []
        defect_ids = entry.get("linked_defects", [])
        if not defect_ids and entry.get("defect_ids"):
            try:
                defect_ids = [int(x.strip()) for x in str(entry.get("defect_ids", "")).split(",")
                              if x.strip()]
            except (ValueError, TypeError):
                defect_ids = []
        result = []
        for did in defect_ids:
            d = store.find("defect", did)
            if d:
                result.append(d)
        return result

    def find_defects_by_audit(self, audit_entry_id: int) -> list[dict[str, Any]]:
        """查找被该巡查记录引用的缺陷记录（引用必须来自真正办成的巡查）。"""
        if not audit_actually_committed(audit_entry_id, ISSUE_ACTION):
            return []
        rows = store.rows("defect")
        audit_ref = f"巡查#{audit_entry_id}"
        return [r for r in rows if r.get("audit_ref") == audit_ref]