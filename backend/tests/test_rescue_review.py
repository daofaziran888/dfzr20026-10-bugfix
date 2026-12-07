"""救援用时核对 + 监察复盘签发场景回归测试。

覆盖任务叙述中的全部关键契约：
- 倒挂阶段（到场早于报困）不再显示负数，标记 conflict 单独待核；
- 救援详情与复盘核对共用同一时点口径；
- 更正只改报困时间（22:18 -> 22:03），解救阶段 23 分钟实测时长保留；
- 更正带生效时间与来源，同一更正重复送达幂等、不积第二轮监察；
- 核对产生用时校验凭据，签发必须消费凭据；
- 支持一次完整签发（响应 9 / 解救 23）与先签解救 23 再凭原单补签响应 9；
- 已签发有效段不可改写或再次确认；复盘材料按编号取回。
"""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.rescue_timing import evaluate_rescue_times


def narrative_record(report: str = "2025-12-07 22:18") -> dict:
    return {
        "id": 9001,
        "救援编号": "RESCUE-NARRATIVE",
        "电梯编号": "TJ-20230003",
        "困人时间": report,
        "被困人数": "2",
        "到达时间": "2025-12-07 22:12",
        "解救时间": "2025-12-07 22:35",
    }


class TimingEngineTests(unittest.TestCase):
    def test_inverted_response_is_conflict_not_negative(self):
        result = evaluate_rescue_times(narrative_record())
        response = result["phases"]["response"]
        self.assertEqual(response["status"], "conflict")
        self.assertTrue(response["conflict"])
        self.assertIsNone(response["minutes"])
        self.assertEqual(response["signed_minutes"], -6)
        self.assertIn("单独待核", response["reason"])
        # 解救阶段两端合法且顺序正确，实测 23 分钟必须保留。
        rescue = result["phases"]["rescue"]
        self.assertEqual(rescue["status"], "valid")
        self.assertEqual(rescue["minutes"], 23)
        self.assertEqual(result["rescue_minutes"], 23)
        self.assertEqual(result["pending_phases"], ["response"])

    def test_correction_yields_9_and_23(self):
        result = evaluate_rescue_times(narrative_record("2025-12-07 22:03"))
        self.assertEqual(result["response_minutes"], 9)
        self.assertEqual(result["rescue_minutes"], 23)
        self.assertEqual(result["total_minutes"], 32)
        self.assertEqual(result["valid_phases"], ["response", "rescue"])
        self.assertEqual(result["pending_phases"], [])
        self.assertFalse(result["has_conflict"])

    def test_bare_clock_supported(self):
        record = narrative_record()
        record["困人时间"] = "22:18"
        record["到达时间"] = "22:12"
        record["解救时间"] = "22:35"
        result = evaluate_rescue_times(record)
        self.assertEqual(result["phases"]["response"]["status"], "conflict")
        self.assertEqual(result["rescue_minutes"], 23)

    def test_bare_correction_anchors_to_record_date(self):
        # 更正只给裸钟点 22:03，其余端点带 2025-12-07 日期：
        # 裸钟点必须锚定记录自身日期，而不是服务器当天，否则会算出跨年负差。
        record = narrative_record("22:03")
        result = evaluate_rescue_times(record)
        self.assertEqual(result["response_minutes"], 9)
        self.assertEqual(result["rescue_minutes"], 23)
        self.assertEqual(result["total_minutes"], 32)
        self.assertFalse(result["has_conflict"])


class RescueReviewWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="rescue-review-test-")
        os.environ["WORKBENCH_DB"] = str(Path(cls.tmp) / "workbench.sqlite3")
        os.environ["RESCUE_REVIEW_DB"] = str(Path(cls.tmp) / "review.sqlite3")
        os.environ["DISPATCH_DB"] = str(Path(cls.tmp) / "dispatch.sqlite3")
        from app.main import app
        cls.client = TestClient(app)

    def _create_rescue(self, tag: str, report: str = "2025-12-07 22:18") -> dict:
        resp = self.client.post("/api/rescue", json={
            "values": {
                "救援编号": f"RESCUE-TEST-{tag}",
                "电梯编号": "TJ-20230003",
                "困人时间": report,
                "被困人数": "2",
                "到达时间": "2025-12-07 22:12",
                "解救时间": "2025-12-07 22:35",
                "救援单位": "恒隆物业维保部",
            }
        })
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertTrue(resp.json()["ok"])
        return resp.json()["entry"]

    def _correct(self, ref: str, key: str, report: str = "2025-12-07 22:03",
                  extra: dict | None = None) -> dict:
        body = {
            "rescue_ref": ref,
            "idempotency_key": key,
            "changes": {"困人时间": report},
            "effective_at": "2025-12-07 22:03:00",
            "source": "调度席",
            "submitted_at": "2025-12-07 22:40:00",
            "supervise_no": f"SUP-TEST-{key}",
            "operator": "调度席赵磊",
        }
        if extra:
            body.update(extra)
        resp = self.client.post("/api/rescue-review/corrections", json=body)
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()

    def test_01_fixed_time_interface_never_shows_negative(self):
        entry = self._create_rescue("CALC")
        resp = self.client.get(f"/api/business/rescue-time-calc/{entry['id']}")
        self.assertEqual(resp.status_code, 200, resp.text)
        data = resp.json()
        self.assertIsNone(data["response_minutes"])
        self.assertEqual(data["response_status"], "conflict")
        self.assertTrue(data["response_conflict"])
        self.assertEqual(data["response_signed_minutes"], -6)
        self.assertEqual(data["rescue_minutes"], 23)
        self.assertEqual(data["rescue_status"], "valid")
        # 救援详情入口附带同一口径 timing
        detail = self.client.get(f"/api/rescue/{entry['id']}").json()
        self.assertEqual(detail["timing"]["phases"]["response"]["status"], "conflict")
        self.assertEqual(detail["timing"]["phases"]["rescue"]["minutes"], 23)

    def test_02_partial_first_then_supplement_flow(self):
        entry = self._create_rescue("PARTIAL")
        ref = entry["救援编号"]
        sup = "SUP-TEST-PARTIAL"
        # 监察单先在通用监察模块登记，签发时按任务编号回写结论。
        sup_resp = self.client.post("/api/supervise", json={"values": {
            "任务编号": sup, "监察对象": "恒隆商务中心",
            "监察内容": "救援用时复盘核对", "监察人员": "监察员陈刚",
        }})
        self.assertEqual(sup_resp.status_code, 200, sup_resp.text)

        # 监察先对救援详情发出核对请求：此时仅解救阶段可独立核实。
        check = self.client.post("/api/rescue-review/checks", json={
            "rescue_ref": ref, "supervise_no": sup, "requested_by": "监察员陈刚",
        }).json()
        self.assertEqual(check["evaluation"]["response_status"], "conflict")
        self.assertEqual(check["evaluation"]["rescue_minutes"], 23)
        self.assertEqual(len(check["credentials"]), 1)
        rescue_cred = check["credentials"][0]
        self.assertEqual(rescue_cred["phase"], "rescue")
        self.assertEqual(rescue_cred["minutes"], 23)
        material_no = check["material_no"]
        # 复盘材料可按编号取回，且内容含同一时点口径。
        mat = self.client.get(f"/api/rescue-review/materials/{material_no}")
        self.assertEqual(mat.status_code, 200)
        self.assertEqual(mat.json()["material_no"], material_no)

        # 更正与（随后的）监察签发同单号受理；更正仅改报困时间。
        corr = self._correct(ref, "CORR-PARTIAL-1", extra={"supervise_no": sup})
        self.assertFalse(corr["duplicate"])
        self.assertEqual(corr["changes"], {"困人时间": "2025-12-07 22:03"})
        self.assertEqual(corr["effective_at"], "2025-12-07 22:03:00")
        self.assertEqual(corr["source"], "调度席")
        preserved = {p["phase"]: p["minutes"] for p in corr["preserved_segments"]}
        self.assertEqual(preserved.get("rescue"), 23)
        self.assertEqual(corr["after_evaluation"]["response_minutes"], 9)
        self.assertEqual(corr["after_evaluation"]["rescue_minutes"], 23)
        round_no = corr["round"]["round_no"]

        # 同一更正再次送达：幂等返回原记录，不积第二轮监察。
        replay = self._correct(ref, "CORR-PARTIAL-1", extra={"supervise_no": sup})
        self.assertTrue(replay["duplicate"])
        self.assertEqual(replay["correction_no"], corr["correction_no"])
        self.assertEqual(replay["round"]["round_no"], round_no)
        pkg = self.client.get(f"/api/rescue-review/supervisions/{sup}").json()
        self.assertEqual(len(pkg["rounds"]), 1)
        self.assertEqual(len(pkg["corrections"]), 1)

        # 先签发解救阶段 23 分钟，消费解救凭据。
        issue1 = self.client.post("/api/rescue-review/issuances", json={
            "supervise_no": sup, "rescue_ref": ref,
            "credential_nos": [rescue_cred["credential_no"]],
            "operator": "监察员陈刚",
        })
        self.assertEqual(issue1.status_code, 200, issue1.text)
        iss1 = issue1.json()
        self.assertFalse(iss1["complete"])
        self.assertEqual(iss1["status"], "部分签发")
        seg = iss1["conclusion"]["segments"]
        self.assertEqual([s["phase"] for s in seg], ["rescue"])
        self.assertEqual(seg[0]["minutes"], 23)
        self.assertEqual(iss1["consumed_credentials"], [rescue_cred["credential_no"]])

        # 凭据已消费，重复使用必须被拒绝。
        reuse = self.client.post("/api/rescue-review/issuances", json={
            "supervise_no": sup, "rescue_ref": ref,
            "credential_nos": [rescue_cred["credential_no"]],
        })
        self.assertEqual(reuse.status_code, 409)

        # 已签发的解救段不得再次确认（显式阶段）。
        reconfirm = self.client.post("/api/rescue-review/issuances", json={
            "supervise_no": sup, "rescue_ref": ref, "phases": ["rescue"],
        })
        self.assertEqual(reconfirm.status_code, 409)

        # 更正生效后重新核对，取得响应阶段 9 分钟凭据。
        check2 = self.client.post("/api/rescue-review/checks", json={
            "rescue_ref": ref, "supervise_no": sup,
        }).json()
        creds = {c["phase"]: c for c in check2["credentials"]}
        self.assertEqual(creds["response"]["minutes"], 9)
        self.assertEqual(creds["rescue"]["minutes"], 23)

        # 办件人凭原单继续补签 9 分钟响应（走 supplement 别名入口）。
        supp = self.client.post("/api/rescue-review/supplement", json={
            "supervise_no": sup, "rescue_ref": ref,
            "credential_nos": [creds["response"]["credential_no"]],
            "operator": "办件人小钱",
        })
        self.assertEqual(supp.status_code, 200, supp.text)
        supp_data = supp.json()
        self.assertTrue(supp_data["complete"])
        self.assertEqual(supp_data["status"], "完整结论")
        minutes = {s["phase"]: s["minutes"] for s in supp_data["conclusion"]["segments"]}
        self.assertEqual(minutes, {"response": 9, "rescue": 23})

        # 补签后再确认响应段同样被拒。
        again = self.client.post("/api/rescue-review/issuances", json={
            "supervise_no": sup, "rescue_ref": ref, "phases": ["response"],
        })
        self.assertEqual(again.status_code, 409)

        # 监察单聚合视图与材料取回一致。
        pkg2 = self.client.get(f"/api/supervise/orders/{sup}/review").json()
        self.assertEqual(len(pkg2["issued_segments"]), 2)
        final_mat = self.client.get(f"/api/rescue-review/materials/{supp_data['material_no']}")
        self.assertEqual(final_mat.status_code, 200)
        self.assertEqual(final_mat.json()["content"]["conclusion"]["complete"], True)
        # 通用监察单按任务编号回写了最终结论（同一单号闭环）。
        sup_list = self.client.get("/api/supervise?size=200").json()["items"]
        sup_row = next(r for r in sup_list if r.get("任务编号") == sup)
        self.assertIn("9分钟", sup_row["监察结论"])
        self.assertIn("23分钟", sup_row["监察结论"])
        self.assertEqual(sup_row.get("签发编号"), supp_data["issuance_no"])

    def test_03_one_shot_full_issuance_after_correction(self):
        entry = self._create_rescue("FULL")
        ref = entry["救援编号"]
        sup = "SUP-TEST-FULL"
        corr = self._correct(ref, "CORR-FULL-1", extra={"supervise_no": sup})
        self.assertEqual(corr["after_evaluation"]["response_minutes"], 9)

        check = self.client.post("/api/business/rescue-review/verify", json={
            "rescue_ref": ref, "supervise_no": sup,
        })
        self.assertEqual(check.status_code, 200, check.text)
        check_data = check.json()
        creds = {c["phase"]: c["credential_no"] for c in check_data["credentials"]}
        self.assertEqual(set(creds), {"response", "rescue"})

        # 一次签发完整结论，消费两张凭据；使用业务别名路径。
        issue = self.client.post("/api/business/rescue-issuance", json={
            "supervise_no": sup, "rescue_ref": ref,
            "credential_nos": [creds["response"], creds["rescue"]],
            "authorization": "auto",
        })
        self.assertEqual(issue.status_code, 200, issue.text)
        data = issue.json()
        self.assertTrue(data["complete"])
        self.assertEqual(data["status"], "完整结论")
        minutes = {s["phase"]: s["minutes"] for s in data["conclusion"]["segments"]}
        self.assertEqual(minutes, {"response": 9, "rescue": 23})
        self.assertEqual(set(data["consumed_credentials"]), {creds["response"], creds["rescue"]})

        # 材料按编号经别名取回。
        mat = self.client.get(f"/api/supervise/materials/{data['material_no']}")
        self.assertEqual(mat.status_code, 200)
        self.assertEqual(mat.json()["material_no"], data["material_no"])

        # 自动授权模式：不传凭据也能基于当前合法时点一次出结论（新救援）。
        entry2 = self._create_rescue("AUTO")
        ref2 = entry2["救援编号"]
        self._correct(ref2, "CORR-AUTO-1", extra={"supervise_no": "SUP-TEST-AUTO"})
        auto = self.client.post("/api/rescue-review/issuances", json={
            "supervise_no": "SUP-TEST-AUTO", "rescue_ref": ref2,
            "authorization": "merge",
        })
        self.assertEqual(auto.status_code, 200, auto.text)
        self.assertTrue(auto.json()["complete"])
        minutes2 = {s["phase"]: s["minutes"] for s in auto.json()["conclusion"]["segments"]}
        self.assertEqual(minutes2, {"response": 9, "rescue": 23})

    def test_04_correction_requires_recognizable_field(self):
        entry = self._create_rescue("BAD")
        resp = self.client.post("/api/rescue-review/corrections", json={
            "rescue_ref": entry["救援编号"], "nothing": 1,
        })
        self.assertEqual(resp.status_code, 400)

    def test_05_unknown_refs_are_404(self):
        self.assertEqual(self.client.get("/api/rescue-review/materials/NO-SUCH-MAT").status_code, 404)
        self.assertEqual(self.client.post("/api/rescue-review/checks",
                                         json={"rescue_ref": "RESCUE-NOPE"}).status_code, 404)


if __name__ == "__main__":
    unittest.main()
