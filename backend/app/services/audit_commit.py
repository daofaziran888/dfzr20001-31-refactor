"""内审巡查联动事件提交：签发与复查共用的一套分项办理、失败恢复与回执。

签发巡查和复查都会先写巡查记录字段，再逐项联动写入不合格处置记录。
如果联动写到一半失败，已经落地的业务写入不能假装整件事已经办成：

* 每办理完一项就把进度记入 store，重交时只办理尚未完成的项；
* 失败项按办理前的快照回滚，只回滚本项实际触碰的记录，
  不会波及同时办理的另一项缺陷；
* 失败尝试不会被当成成功事件；成功事件每次提交只签发一条，
  回执带回事件编号与真实影响范围；
* 读取巡查办理结果时只承认已经真正办成的巡查，未办成的巡查
  不会被不合格处置的回查结果拿去使用。
"""
from __future__ import annotations

import copy
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

from app.store import store

# 与既有领域服务保持同名，避免改变外部回执里的动作口径。
ISSUE_ACTION = "签发巡查"
REVIEW_ACTION = "review"
FAILURE_ACTION = "commit_failed"

STATUS_PENDING = "pending"
STATUS_PARTIAL = "partial"
STATUS_FAILED = "failed"
STATUS_WRITTEN = "written"
STATUS_SUCCEEDED = "succeeded"


class CommitWriteError(Exception):
    """某项联动业务写入无法办理（被冻结、目标不存在等）。"""


def _tracked_fields(row: dict[str, Any]) -> list[str]:
    """提交只改动业务状态与关联字段；身份/审计字段不加进回滚范围。"""
    return [name for name in row if name not in ("id", "created_at", "updated_at")]


def _item_fields(item: CommitItem, row: dict[str, Any]) -> list[str]:
    """本项允许回滚的字段：优先用声明的 fields，否则按整行业务字段。"""
    if item.fields is not None:
        return [name for name in item.fields]
    return _tracked_fields(row)


@dataclass
class CommitItem:
    """一次联动提交中的单项业务写入。

    apply 返回本次实际影响，例如把哪个缺陷关联到巡查、把哪条处置写成了
    已整改。返回值会计入成功事件的真实影响范围；抛异常则视为该项办理失败。
    protected 是本项可能改动的业务记录，失败时按办理前快照逐条回滚。
    """

    key: str
    description: str
    apply: Callable[[], dict[str, Any] | None]
    protected: list[dict[str, Any]] = field(default_factory=list)
    fields: list[str] | None = None
    context: dict[str, Any] = field(default_factory=dict)


class AuditEventCommit:
    """巡查记录的联动事件提交器（签发/复查共用）。"""

    def __init__(self, audit_entry_id: int, action: str,
                 event_action: str | None = None) -> None:
        self.audit_entry_id = audit_entry_id
        self.action = action
        self.event_action = event_action or action

    # ── 状态 ──

    def state(self) -> dict[str, Any] | None:
        return store.get_commit_state("audit", self.audit_entry_id, self.action)

    def succeeded(self) -> bool:
        state = self.state()
        return bool(state and state.get("status") == STATUS_SUCCEEDED)

    def reset(self) -> None:
        store.clear_commit_state("audit", self.audit_entry_id, self.action)

    def already_succeeded(self, entry: dict[str, Any] | None = None) -> bool:
        """同一提交是否整体办成：业务状态与事件回执都已落地，重交无需再写。"""
        state = self.state()
        return bool(
            state
            and state.get("status") == STATUS_SUCCEEDED
            and state.get("event_id") is not None
            and (entry is None or entry.get("status") == "已确认")
        )

    # ── 办理 ──

    def run(
        self,
        items: list[CommitItem],
        *,
        success_detail: dict[str, Any] | None = None,
        from_status: str | None = None,
        to_status: str | None = None,
    ) -> tuple[bool, str, dict[str, Any]]:
        """按项办理，失败返回可重交的进度；全部完成时只签发一条成功事件。

        - 已成功的同一提交直接返回原回执，不重复写、不重复发事件；
        - 上次业务写入已完成但事件未发出的，重交只补发事件；
        - 其余情况从上次完成处继续，已办理的项直接跳过。
        """
        existing = self.state()
        if existing and existing.get("status") == STATUS_SUCCEEDED:
            return True, self._success_message(existing), existing

        if existing and existing.get("status") == STATUS_WRITTEN:
            return self._emit_success(existing, success_detail)

        state = existing or self._new_state(items, self.audit_entry_id, self.action)
        if existing:
            state.setdefault("module", "audit")
            state["entry_id"] = self.audit_entry_id
            state["action"] = self.action
            # 重交时刷新未办项（含上次失败项）的说明与上下文：
            # 缺陷可能在两次提交之间才变得可写。
            for item in items:
                record = state.setdefault("items", {}).get(item.key)
                if record and record.get("status") == "done":
                    continue
                state.setdefault("items", {})[item.key] = (
                    {"status": "pending", "at": time.time()}
                    if not record else record)
                state.setdefault("item_meta", {})[item.key] = {
                    "description": item.description,
                    **item.context,
                }
        if from_status is not None:
            state.setdefault("from_status", from_status)
        if to_status is not None:
            state.setdefault("to_status", to_status)

        for index, item in enumerate(items):
            record = state.get("items", {}).get(item.key)
            if record and record.get("status") == "done":
                continue

            self._snapshot(item)
            try:
                impact = item.apply() or {}
            except Exception as exc:  # 业务写入失败：保住已完成项，回滚本项，记录待办项
                self._restore(item)
                state.setdefault("items", {})[item.key] = {
                    "status": "failed",
                    "error": str(exc),
                    "at": time.time(),
                }
                state.setdefault("item_meta", {})[item.key] = {
                    "description": item.description,
                    **item.context,
                }
                state["status"] = (
                    STATUS_PARTIAL if self._done_keys(state) else STATUS_FAILED
                )
                state["pending"] = self._pending_keys(state, items[index:])
                state["last_error"] = f"{item.description}办理失败：{exc}"
                state["updated_at"] = time.time()
                store.save_commit_state("audit", self.audit_entry_id, self.action, state)
                self._log_failure(state, item, exc)
                return False, self._failure_message(
                    state, item, exc, items[index:]), state

            state.setdefault("items", {})[item.key] = {
                "status": "done",
                "impact": impact,
                "at": time.time(),
            }
            state.setdefault("item_meta", {})[item.key] = {
                "description": item.description,
                **item.context,
            }
            state["status"] = (
                STATUS_PARTIAL
                if self._pending_keys(state, items[index + 1:])
                else STATUS_PENDING
            )
            state["pending"] = self._pending_keys(state, items[index + 1:])
            state["updated_at"] = time.time()
            # 每写成功一项就持久化，下一次重交才知道这项已经办过。
            store.save_commit_state("audit", self.audit_entry_id, self.action, state)

        state["status"] = STATUS_WRITTEN
        state["pending"] = []
        state["updated_at"] = time.time()
        store.save_commit_state("audit", self.audit_entry_id, self.action, state)
        return self._emit_success(state, success_detail)

    def pending_keys(self, items: list[CommitItem]) -> list[str]:
        """当前仍未办成的项（含上次失败的项），供重交时正确报告剩余量。"""
        state = self.state()
        if not state:
            return [item.key for item in items]
        if state.get("status") == STATUS_SUCCEEDED:
            return []
        done = set(self._done_keys(state))
        return [item.key for item in items if item.key not in done]

    def _restore(self, item: CommitItem) -> None:
        """把本项触碰过的字段恢复到办理前。

        只撤回本项写过的字段，不整行覆盖；同一时刻其他品控对同一行
        的其它字段（例如另一项缺陷的正常办理）不会被误伤。
        """
        for row, changes in getattr(item, "_undo", []):
            for field_name, existed, original in changes:
                if existed:
                    row[field_name] = original
                else:
                    row.pop(field_name, None)
        item._undo = []  # type: ignore[attr-defined]

    def _snapshot(self, item: CommitItem) -> None:
        item._undo = [  # type: ignore[attr-defined]
            (row, [(name, name in row, copy.deepcopy(row.get(name)))
                   for name in _item_fields(item, row)])
            for row in item.protected
        ]

    # ── 成功事件 ──

    def _emit_success(
        self,
        state: dict[str, Any],
        success_detail: dict[str, Any] | None,
    ) -> tuple[bool, str, dict[str, Any]]:
        if state.get("event_id") is not None and state.get("status") == STATUS_SUCCEEDED:
            return True, self._success_message(state), state

        impact_items = self._impact_items(state)
        detail: dict[str, Any] = {
            "commit_id": state.get("commit_id"),
            "commit_action": self.action,
            "event_type": "success",
            "impact": {
                "count": sum(1 for item in impact_items if item.get("changed", True)),
                "items": impact_items,
            },
        }
        # 保留原有成功字段：签发回执带关联缺陷，复查回执带复查结论与整改范围。
        if success_detail:
            detail.update(success_detail)
        elif state.get("success_detail"):
            detail.update(state["success_detail"])
        if state.get("from_status") is not None or state.get("to_status") is not None:
            detail.setdefault("from", state.get("from_status"))
            detail.setdefault("to", state.get("to_status"))
        if success_detail:
            state["success_detail"] = dict(success_detail)

        try:
            event = store.log_event("audit", self.audit_entry_id,
                                    self.event_action, detail)
            # 事件编号与真实影响范围同时落在回执里，外部可据此追溯。
            event["detail"]["event_id"] = event["id"]
            event["detail"]["receipt_id"] = f"AUDIT-EVENT-{event['id']}"
        except Exception as exc:
            state["last_error"] = f"成功事件签发失败：{exc}"
            state["updated_at"] = time.time()
            store.save_commit_state("audit", self.audit_entry_id, self.action, state)
            return False, state["last_error"], state

        state.update({
            "status": STATUS_SUCCEEDED,
            "event_id": event["id"],
            "receipt_id": event["detail"]["receipt_id"],
            "pending": [],
            "last_error": None,
            "updated_at": time.time(),
        })
        store.save_commit_state("audit", self.audit_entry_id, self.action, state)
        return True, self._success_message(state), state

    def _impact_items(self, state: dict[str, Any]) -> list[dict[str, Any]]:
        """只汇总实际办理成功的项，不把失败/跳过项算进影响范围。"""
        items = state.get("items", {})
        meta = state.get("item_meta", {})
        result = []
        for key, record in items.items():
            if record.get("status") != "done":
                continue
            item_meta = meta.get(key, {})
            result.append({
                "key": key,
                "description": item_meta.get("description", key),
                **{k: v for k, v in item_meta.items() if k != "description"},
                "impact": record.get("impact", {}),
                "changed": record.get("impact", {}).get("changed", True),
            })
        return result

    # ── 失败事件与读取 ──

    def _log_failure(self, state: dict[str, Any], item: CommitItem, exc: Exception) -> None:
        """失败尝试单独记事件，不会占用成功事件的口径。"""
        try:
            event = store.log_event("audit", self.audit_entry_id, FAILURE_ACTION, {
                "commit_id": state.get("commit_id"),
                "commit_action": self.action,
                "event_type": "failure",
                "failed_item": {
                    "key": item.key,
                    "description": item.description,
                    **item.context,
                },
                "error": str(exc),
                "done_items": [
                    meta.get("description", key)
                    for key, meta in state.get("item_meta", {}).items()
                    if state.get("items", {}).get(key, {}).get("status") == "done"
                ],
                "pending": state.get("pending", []),
            })
            event["detail"]["event_id"] = event["id"]
            event["detail"]["receipt_id"] = f"AUDIT-EVENT-{event['id']}"
        except Exception:
            # 失败事件只是辅助排查；真正影响业务的是状态里保留的进度。
            pass

    @staticmethod
    def _pending_keys(state: dict[str, Any], remaining: list[CommitItem]) -> list[str]:
        pending = []
        for item in remaining:
            record = state.get("items", {}).get(item.key)
            if record and record.get("status") == "done":
                continue
            if item.key not in pending:
                pending.append(item.key)
        return pending

    @staticmethod
    def _done_keys(state: dict[str, Any]) -> list[str]:
        return [key for key, record in state.get("items", {}).items()
                if record.get("status") == "done"]

    @staticmethod
    def _new_state(items: list[CommitItem],
                   audit_entry_id: int = 0, action: str = "") -> dict[str, Any]:
        return {
            "module": "audit",
            "entry_id": audit_entry_id,
            "action": action,
            "commit_id": f"AUDIT-COMMIT-{uuid.uuid4().hex[:12]}",
            "status": STATUS_PENDING,
            "items": {},
            "item_meta": {
                item.key: {"description": item.description, **item.context}
                for item in items
            },
            "pending": [item.key for item in items],
            "event_id": None,
            "receipt_id": None,
            "last_error": None,
            "created_at": time.time(),
            "updated_at": time.time(),
        }

    @staticmethod
    def _failure_message(state: dict[str, Any], item: CommitItem, exc: Exception,
                         remaining: list[CommitItem]) -> str:
        done = len(AuditEventCommit._done_keys(state))
        pending = AuditEventCommit._pending_keys(state, remaining)
        return (
            f"{item.description}办理失败：{exc}；"
            f"已完成 {done} 项，仍需办理 {len(pending)} 项，可重交继续"
        )

    def _success_message(self, state: dict[str, Any]) -> str:
        return (
            f"巡查办理已提交（事件 {state.get('receipt_id')}），"
            f"实际影响 {len([i for i in self._impact_items(state) if i.get('changed', True)])} 项"
        )


# ── 读取辅助：只承认已经真正办成的巡查 ──


def commit_states_for(audit_entry_id: int) -> list[dict[str, Any]]:
    """该巡查的全部联动提交进度（签发、复查分别一条）。"""
    return store.get_commit_states("audit", audit_entry_id)


def commit_succeeded(audit_entry_id: int, action: str | None = None) -> bool:
    states = commit_states_for(audit_entry_id)
    if action is not None:
        states = [state for state in states if state.get("action") == action]
    return any(state.get("status") == STATUS_SUCCEEDED for state in states)


def usable_audit_ref(audit_ref: Any) -> str | None:
    """缺陷记录上指向的巡查，只有签发真正办成才允许后续读取使用。

    签发未办成/只写了一半的巡查返回 None，调用方应把该缺陷当作尚未关联巡查。
    """
    ids = audit_ref_ids(audit_ref)
    if not ids:
        return None
    audit_id = ids[0]
    return str(audit_ref) if audit_actually_committed(audit_id, ISSUE_ACTION) else None


def masked_disposition(defect: dict[str, Any], raw_value: Any) -> Any:
    """复查只写了一半时，不把尚未整体办成的整改结论当成处置结果暴露。

    某条缺陷的整改写入已在半截提交里落地、但复查尚未办成时，读取方
    看到的是办理前的「处置方式」；复查整体办成后自然恢复为写入值。
    """
    item = incomplete_review_item(defect)
    if item and item.get("status") == "done":
        return item.get("impact", {}).get("previous", raw_value)
    return raw_value


def incomplete_review_item(defect: dict[str, Any]) -> dict[str, Any] | None:
    """这条缺陷所属的、尚未整体办成的复查里，本缺陷对应的进度记录。"""
    state_info = incomplete_review_state(defect)
    if not state_info:
        return None
    state, entry_id = state_info
    record = state.get("items", {}).get(f"rectify:{int(defect.get('id', 0))}")
    if not record:
        return None
    return {**record, "audit_entry_id": entry_id, "commit_id": state.get("commit_id")}


def incomplete_review_state(defect: dict[str, Any]) -> tuple[dict[str, Any], int] | None:
    """这条缺陷涉及的、尚未整体办成的复查提交（含进行中与失败）。"""
    defect_id = int(defect.get("id", 0))
    item_key = f"rectify:{defect_id}"
    for key in store.commit_identities("audit"):
        module, entry_id, action = key
        if action != REVIEW_ACTION:
            continue
        state = store.get_commit_state(module, entry_id, action)
        if not state or state.get("status") == STATUS_SUCCEEDED:
            continue
        if item_key in state.get("item_meta", {}):
            return state, entry_id
    return None


def audit_actually_committed(audit_entry_id: int, action: str = ISSUE_ACTION) -> bool:
    """巡查的某个动作是否已经真正办成（默认看签发）。

    该动作有提交进度时以进度为准：失败/写到一半的提交不能拿来当办理依据。
    该动作没有提交进度（重构前的历史巡查）时，沿用原来的状态口径，
    已确认视为已办成，不会因为别的动作失败而误判。
    """
    state = store.get_commit_state("audit", audit_entry_id, action)
    if state is not None:
        return state.get("status") == STATUS_SUCCEEDED
    entry = store.find("audit", audit_entry_id)
    return bool(entry and entry.get("status") == "已确认")


def issuance_failed(audit_entry_id: int) -> bool:
    """签发是否有过一次未办成的联动提交（失败或只写了一半）。"""
    state = store.get_commit_state("audit", audit_entry_id, ISSUE_ACTION)
    return bool(state and state.get("status") != STATUS_SUCCEEDED)


def pending_review_items(audit_entry_id: int | None = None) -> list[dict[str, Any]]:
    """尚未办成的联动事项，按巡查/动作/缺陷列清楚，供事件读取明确指出。"""
    result: list[dict[str, Any]] = []
    for key in store.commit_identities("audit", audit_entry_id):
        module, entry_id, action = key
        state = store.get_commit_state(module, entry_id, action)
        if not state or state.get("status") == STATUS_SUCCEEDED:
            continue
        meta = state.get("item_meta", {})
        items = state.get("items", {})
        for item_key in state.get("pending", []):
            info = meta.get(item_key, {})
            record = items.get(item_key, {})
            result.append({
                "audit_entry_id": entry_id,
                "commit_action": action,
                "commit_id": state.get("commit_id"),
                "status": state.get("status"),
                "item_key": item_key,
                "description": info.get("description", item_key),
                "context": {k: v for k, v in info.items() if k != "description"},
                "error": record.get("error") if record.get("status") == "failed" else None,
            })
    return result


def state_receipt(state: dict[str, Any] | None) -> dict[str, Any] | None:
    """把内部进度整理成可对外读取的回执。"""
    if not state:
        return None
    receipt = copy.deepcopy(state)
    receipt["done_items"] = [
        {
            "key": key,
            "description": state.get("item_meta", {}).get(key, {}).get("description", key),
            "impact": record.get("impact", {}),
        }
        for key, record in state.get("items", {}).items()
        if record.get("status") == "done"
    ]
    return receipt


def audit_ref_ids(audit_ref: Any) -> list[int]:
    """从「巡查#N」这样的引用里解析出巡查编号。"""
    text = str(audit_ref or "").strip()
    if not text.startswith("巡查#"):
        return []
    try:
        return [int(text.split("#", 1)[1])]
    except (ValueError, IndexError):
        return []

