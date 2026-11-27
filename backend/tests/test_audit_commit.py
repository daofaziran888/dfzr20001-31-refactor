"""内审巡查签发/复查联动事件提交与失败恢复测试。

覆盖失败场景：第一项联动写入成功、第二项部分写入失败后，
重交只补办未完成项；成功的巡查事件不重复；未办成的巡查
不会被不合格处置查询拿去使用；另一个缺陷的正常办理不受影响。
"""
from __future__ import annotations

import unittest

from app.services import service_for
from app.services.audit_commit import (
    AuditEventCommit,
    REVIEW_ACTION,
    pending_review_items,
    state_receipt,
)
from app.services.pipeline import pipeline
from app.store import store

_ORIGINAL_STORE = store


def _reset_store() -> None:
    """每个用例从干净仓库开始，避免冻结/事件在用例间互相污染。"""
    _ORIGINAL_STORE.reset()


class _StoreIsolated(unittest.TestCase):
    def setUp(self):
        _reset_store()
        self.store = store


class TestIssueCommitRecovery(_StoreIsolated):
    """签发：第一项成、第二项部分失败，重交只补未完成项。"""

    def _prepare_audit(self, defect_ids: str):
        audit = service_for("audit")
        entry, errors = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "巡查办理",
            "整改期限": "2026-12-31",
            "defect_ids": defect_ids,
        })
        self.assertIsNotNone(entry, errors)
        entry["status"] = "待确认"
        return audit, entry

    def test_issue_partial_failure_then_retry(self):
        d1 = self.store.find("defect", 1)
        d2 = self.store.find("defect", 2)
        self.store.freeze_entry("defect", 2, "第二项暂不可写")

        audit, entry = self._prepare_audit("1,2")
        audit_id = int(entry["id"])

        ok_entry, message = audit.run_action(audit_id, "签发巡查")
        # 失败不返回成功记录，巡查不进入已确认。
        self.assertIsNone(ok_entry)
        self.assertIn("办理失败", message)
        self.assertEqual(entry["status"], "待确认")

        # 第一项联动已办：关联缺陷写入、缺陷1已带巡查引用。
        self.assertEqual(entry.get("linked_defects"), [1, 2])
        self.assertEqual(d1.get("audit_ref"), f"巡查#{audit_id}")
        # 第二项没有半截写入。
        self.assertIsNone(d2.get("audit_ref"))

        # 未办成的巡查不能被处置查询拿去使用。
        defect_svc = service_for("defect")
        visible = defect_svc.get_defect_by_registration(d2["登记编号"])
        self.assertIsNone(visible["audit_ref"])
        self.assertFalse(visible["audit_successful"])
        self.assertTrue(visible["pending_review"])

        # 让第二项可写后重交。
        self.store._frozen.clear()
        d2["frozen"] = False
        d2.pop("freeze_reason", None)

        ok_entry, message = audit.run_action(audit_id, "签发巡查")
        self.assertIsNotNone(ok_entry, message)
        self.assertEqual(entry["status"], "已确认")
        self.assertEqual(d1.get("audit_ref"), f"巡查#{audit_id}")
        self.assertEqual(d2.get("audit_ref"), f"巡查#{audit_id}")

        # 重交只办理未完成项：成功事件只一条。
        events = self.store.get_events(module="audit", entry_id=audit_id)
        success = [e for e in events if e["detail"].get("event_type") == "success"]
        self.assertEqual(len(success), 1)
        # 失败尝试单独留痕，不占用成功口径。
        failures = [e for e in events if e["detail"].get("event_type") == "failure"]
        self.assertEqual(len(failures), 1)

        state = AuditEventCommit(audit_id, "签发巡查").state()
        self.assertEqual(state["status"], "succeeded")
        self.assertEqual(state["receipt_id"], f"AUDIT-EVENT-{success[0]['id']}")
        self.assertEqual(state["event_id"], success[0]["id"])
        # 成功事件编号可追溯，真实影响范围与已办项一致。
        self.assertEqual(success[0]["detail"]["event_id"], success[0]["id"])
        self.assertEqual(success[0]["detail"]["impact"]["count"], 3)
        self.assertEqual(
            [item["key"] for item in success[0]["detail"]["impact"]["items"]],
            ["linked_defects", "defect_ref:1", "defect_ref:2"],
        )

        # 再次重交不会再留下重复的成功巡查事件。
        repeat_entry, repeat_msg = audit.run_action(audit_id, "签发巡查")
        self.assertIsNone(repeat_entry)
        self.assertIn("已确认", repeat_msg)
        events_after = self.store.get_events(module="audit", entry_id=audit_id)
        self.assertEqual(len(events_after), len(events))

    def test_second_item_partial_failure_rolls_back_own_fields_only(self):
        """第二项写到一半失败，只回滚本项触碰的字段。"""
        d1 = self.store.find("defect", 1)
        d2 = self.store.find("defect", 2)
        self.store.freeze_entry("defect", 2, "第二项暂不可写")
        # 模拟另一位品控正在正常办理第 2 条缺陷的另一字段。
        d2["处置方式"] = "另一位品控的正常处置"

        audit, entry = self._prepare_audit("1,2")
        audit_id = int(entry["id"])
        audit.run_action(audit_id, "签发巡查")

        self.assertEqual(d2.get("处置方式"), "另一位品控的正常处置")
        self.assertIsNone(d2.get("audit_ref"))
        self.assertEqual(d1.get("audit_ref"), f"巡查#{audit_id}")

    def test_retry_while_other_defect_processed_normally(self):
        """恢复期间另一个缺陷的正常办理不受影响。"""
        audit, entry = self._prepare_audit("1")
        audit_id = int(entry["id"])
        # 第一项办理成功，同时另一位品控关闭无关的缺陷 2。
        self.assertIsNotNone(audit.run_action(audit_id, "签发巡查")[0])
        defect_svc = service_for("defect")
        d_unrelated = self.store.find("defect", 2)
        closed, msg = defect_svc.run_action(int(d_unrelated["id"]), "关闭缺陷")
        self.assertIsNotNone(closed, msg)
        self.assertEqual(d_unrelated["status"], "已确认")
        # 无关缺陷的办理不应被巡查提交的恢复波及。
        self.assertNotIn("audit_ref", d_unrelated)


class TestReviewCommitRecovery(_StoreIsolated):
    """复查：写入中途失败后重交只办理剩余整改事项。"""

    def _issued_audit(self, defect_ids: str = "3") -> tuple[int, dict]:
        audit = service_for("audit")
        entry, errors = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "复查办理",
            "整改期限": "2026-12-31",
            "defect_ids": defect_ids,
        })
        self.assertIsNotNone(entry, errors)
        entry["status"] = "待确认"
        issued, message = audit.run_action(int(entry["id"]), "签发巡查")
        self.assertIsNotNone(issued, message)
        return int(entry["id"]), entry

    def test_review_requires_committed_issue(self):
        """未真正办成的签发不能被复查拿来当依据。"""
        audit = service_for("audit")
        entry, errors = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "未办成",
            "整改期限": "2026-12-31",
            "defect_ids": "1",
        })
        self.assertIsNotNone(entry, errors)
        entry["status"] = "待确认"
        self.store.freeze_entry("defect", 1, "暂不可写")
        audit.run_action(int(entry["id"]), "签发巡查")
        review, message = pipeline.update_audit_review(int(entry["id"]), "整改通过")
        self.assertIsNone(review)
        self.assertIn("尚未真正办成", message)

    def test_review_partial_failure_then_retry(self):
        audit_id, audit_entry = self._issued_audit("3")
        d3 = self.store.find("defect", 3)
        d_other = self.store.find("defect", 1)
        # 复查范围沿用原有口径：发现节点指向巡查的缺陷。
        d3["发现节点"] = f"巡查记录#{audit_id}"
        d_other["发现节点"] = f"巡查记录#{audit_id}"

        self.store.freeze_entry("defect", 1, "暂不可写")
        review, message = pipeline.update_audit_review(audit_id, "整改通过")
        self.assertIsNone(review)
        self.assertIn("办理失败", message)
        self.assertEqual(audit_entry.get("复查结论"), "整改通过")
        self.assertEqual(d3.get("处置方式"), "不合格处置样例3")

        # 未完成项在读取中仍列出。
        pending = pending_review_items(audit_id)
        self.assertTrue(any(item["commit_action"] == REVIEW_ACTION for item in pending))
        self.assertTrue(any(item["item_key"] == "rectify:1" for item in pending))

        self.store._frozen.clear()
        d_other["frozen"] = False
        d_other.pop("freeze_reason", None)
        review, message = pipeline.update_audit_review(audit_id, "整改通过")
        self.assertIsNotNone(review, message)
        self.assertEqual(d3.get("处置方式"),
                         f"已整改（巡查#{audit_id}复查：整改通过）")
        self.assertEqual(d_other.get("处置方式"),
                         f"已整改（巡查#{audit_id}复查：整改通过）")

        events = self.store.get_events(module="audit", entry_id=audit_id)
        success = [e for e in events if e["action"] == "review"
                   and e["detail"].get("event_type") == "success"]
        self.assertEqual(len(success), 1)
        # 影响范围来自实际写入的整改事项，按办理顺序。
        self.assertEqual(success[0]["detail"]["rectified_defects"], [1, 3])
        state = AuditEventCommit(audit_id, REVIEW_ACTION).state()
        self.assertEqual(state["status"], "succeeded")
        self.assertIsNotNone(state["event_id"])

    def test_success_event_scope_is_actual_write(self):
        """成功事件的影响范围只算真正写入的项。"""
        audit_id, _entry = self._issued_audit("3")
        d3 = self.store.find("defect", 3)
        d3["发现节点"] = f"巡查记录#{audit_id}"
        review, message = pipeline.update_audit_review(audit_id, "整改通过")
        self.assertIsNotNone(review, message)
        state = AuditEventCommit(audit_id, REVIEW_ACTION).state()
        receipt = state_receipt(state)
        self.assertEqual(len(receipt["done_items"]), 2)
        impact = [item["key"] for item in receipt["done_items"]]
        self.assertEqual(impact, ["review_conclusion", "rectify:3"])

    def test_half_written_review_not_exposed_in_defect_query(self):
        """复查写了一半时，缺陷详情不暴露尚未整体办成的处置结果。"""
        audit_id, _entry = self._issued_audit("3")
        d3 = self.store.find("defect", 3)
        d1 = self.store.find("defect", 1)
        d3["发现节点"] = f"巡查记录#{audit_id}"
        d1["发现节点"] = f"巡查记录#{audit_id}"
        # 按发现顺序，1 先写成功、3 后写失败。
        self.store.freeze_entry("defect", 3, "暂不可写")
        review, message = pipeline.update_audit_review(audit_id, "整改通过")
        self.assertIsNone(review)

        # 仓库里 1 已被写入，但读取到的处置仍是办理前值。
        self.assertEqual(d1.get("处置方式"),
                         f"已整改（巡查#{audit_id}复查：整改通过）")
        defect_svc = service_for("defect")
        visible = defect_svc.get_defect_by_registration(d1["登记编号"])
        self.assertEqual(visible["处置方式"], "不合格处置样例1")
        self.assertTrue(visible["review_pending"])
        self.assertTrue(visible["pending_review"])


class TestAuditEventRead(_StoreIsolated):
    """同一巡查的事件读取：历史办理 + 仍需复查事项。"""

    def test_events_read_show_history_and_pending_review(self):
        audit = service_for("audit")
        entry, errors = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "事件读取",
            "整改期限": "2026-12-31",
            "defect_ids": "1,2",
        })
        self.assertIsNotNone(entry, errors)
        entry["status"] = "待确认"
        audit_id = int(entry["id"])
        self.store.freeze_entry("defect", 2, "暂不可写")

        audit.run_action(audit_id, "签发巡查")
        events = self.store.get_events(module="audit", entry_id=audit_id)
        # 真实的历史办理都在（创建、失败、成功）。
        self.assertTrue(any(e["action"] == "create" for e in events))
        self.assertTrue(any(e["detail"].get("event_type") == "failure" for e in events))

        pending = pending_review_items(audit_id)
        self.assertTrue(any(item["context"].get("defect_id") == 2 for item in pending))
        self.assertTrue(all(item["audit_entry_id"] == audit_id for item in pending))

        # 成功后读取仍有历史，但不再有待复查事项。
        self.store._frozen.clear()
        self.store.find("defect", 2)["frozen"] = False
        self.store.find("defect", 2).pop("freeze_reason", None)
        audit.run_action(audit_id, "签发巡查")
        self.assertEqual(pending_review_items(audit_id), [])
        success = [e for e in self.store.get_events(module="audit", entry_id=audit_id)
                   if e["detail"].get("event_type") == "success"]
        self.assertEqual(len(success), 1)

    def test_already_issued_defect_keeps_status(self):
        """另一个巡查已经办成的缺陷保持原状态。"""
        audit = service_for("audit")
        first, errors = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "先办巡查",
            "整改期限": "2026-12-31",
            "defect_ids": "3",
        })
        self.assertIsNotNone(first, errors)
        first["status"] = "待确认"
        audit.run_action(int(first["id"]), "签发巡查")
        d3 = self.store.find("defect", 3)
        self.assertEqual(d3.get("audit_ref"), f"巡查#{int(first['id'])}")
        before = dict(d3)

        # 第二个巡查办理别的缺陷并失败，不应改动缺陷 3。
        second, errors2 = audit.create_entry({
            "巡查日期": "2026-11-20",
            "巡查要点": "后办巡查",
            "整改期限": "2026-12-31",
            "defect_ids": "1",
        })
        self.assertIsNotNone(second, errors2)
        second["status"] = "待确认"
        self.store.freeze_entry("defect", 1, "暂不可写")
        audit.run_action(int(second["id"]), "签发巡查")

        self.assertEqual(d3.get("audit_ref"), before.get("audit_ref"))
        self.assertEqual(d3.get("status"), before.get("status"))


if __name__ == "__main__":
    unittest.main()
