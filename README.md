# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 救援用时核对与监察复盘

救援用时统一由 `app/rescue_timing.py` 计算，救援用时接口、救援详情和监察复盘核对共用同一口径：阶段两端时刻均可解析且顺序正确才给出实测分钟；**到场早于报困等顺序倒挂的阶段不再返回负数**，标记 `conflict` 单独待核，合法阶段（如 22:12→22:35 的解救段 23 分钟）始终保留。

预置剧情数据（`backend/runtime/workbench.sqlite3`）：救援 `id=3` / 原编号 `RESCUE-20251207-2218` 为 22:18 报困、22:12 到场、22:35 解救；监察单 `SUP-20251207-2218`。调度席更正仅把报困改为 22:03 后，响应段为 9 分钟、解救段仍为 23 分钟。

核心接口（规范前缀 `/api/rescue-review`，并提供 `/api/business/rescue-review/*`、`/api/supervise/*`、`/api/review/*`、`/api/rescue/*`、`/api/repair/corrections` 等同义别名；完整清单见 `/openapi.json`）：

| 步骤 | 方法与路径 | 说明 |
| --- | --- | --- |
| 用时接口（已修复） | `GET /api/business/rescue-time-calc/{id或救援编号}` | 冲突阶段 `response_minutes=null`、`response_status=conflict`，原始有符号差在 `response_signed_minutes` |
| 救援详情同口径 | `GET /api/rescue/{id}`（附加 `timing`）、`GET /api/rescue-review/rescues/{ref}/timing` | 与复盘完全同一计算结果 |
| 监察发出核对请求 | `POST /api/rescue-review/checks`（别名 `/verify`、`/api/supervise/review/check` 等） | 返回每阶段结果，并为当前合法阶段签发**用时校验凭据** `credentials[].credential_no`；冲突阶段无凭据 |
| 报修/调度端更正 | `POST /api/rescue-review/corrections`（别名 `/api/repair/corrections`、`/api/rescue/{ref}/corrections` 等） | 只更新 `changes` 指定字段；必带/回显 `effective_at`（生效时间）与 `source`（来源）；`idempotency_key` 相同的重复送达返回原记录与同一 `round_no`，不积第二轮监察；`preserved_segments` 保留未触及阶段的实测时长 |
| 提交/取回复盘材料 | `POST /api/rescue-review/materials`、`GET /api/rescue-review/materials/{material_no}`（别名 `/api/supervise/materials/{no}`、`/api/review-materials/{no}` 等） | 材料按编号取回完整复盘包（时点、凭据、更正、结论） |
| 监察签发 | `POST /api/rescue-review/issuances`（别名 `/api/supervise/issue`、`/api/business/rescue-issuance`） | 申请自带“先确认可独立核实阶段 / 更正生效后合并确认”授权，无需另选；`credential_nos` 消费凭据；不传凭据时按当前合法阶段自动签发。可一次出完整结论 `{response:9, rescue:23}`，也可先签解救段 23 |
| 凭原单补签 | `POST /api/rescue-review/supplement`、`POST /api/rescue-review/issuances/{issuance_no}/continue`、`POST /api/supervise/{supervise_no}/continue-sign` | 更正生效后补签剩余的 9 分钟响应段 |
| 监察单聚合 | `GET /api/rescue-review/supervisions/{supervise_no}`（别名 `/api/supervise/orders/{no}/review`） | 聚合签发、有效段、材料、更正与轮次；签发结论同时回写通用监察单 `监察结论` |
| 凭据查询 | `GET /api/rescue-review/credentials/{credential_no}` | 查看凭据状态（issued/consumed） |

不变量：凭据一经签发消费即不可再用（重复消费 HTTP 409）；`(救援, 阶段)` 的已签发有效段唯一，任何改写或再次确认返回 HTTP 409；更正幂等键冲突但内容不同返回 HTTP 409。工作流状态持久化在 `backend/runtime/rescue_review.sqlite3`（可用环境变量 `RESCUE_REVIEW_DB` 覆盖）。

```sh
# 1) 查看原记录：响应段冲突（不再是 -6 分钟），解救段 23 分钟
curl http://127.0.0.1:8000/api/business/rescue-time-calc/3
# 2) 监察核对：先发请求，取得解救阶段凭据 CRED-...
curl -X POST http://127.0.0.1:8000/api/rescue-review/checks \
  -H 'Content-Type: application/json' \
  -d '{"rescue_ref":"RESCUE-20251207-2218","supervise_no":"SUP-20251207-2218"}'
# 3) 调度席更正报困 22:18 -> 22:03（带生效时间与来源，可重复送达）
curl -X POST http://127.0.0.1:8000/api/rescue-review/corrections \
  -H 'Content-Type: application/json' \
  -d '{"rescue_ref":"RESCUE-20251207-2218","idempotency_key":"CORR-DEMO-1",
       "changes":{"困人时间":"2025-12-07 22:03"},
       "effective_at":"2025-12-07 22:03:00","source":"调度席",
       "supervise_no":"SUP-20251207-2218"}'
# 4) 重新核对取得响应 9 分钟凭据后，凭监察原单补签；或更正后直接一次签发两张凭据出完整结论
curl -X POST http://127.0.0.1:8000/api/rescue-review/supplement \
  -H 'Content-Type: application/json' \
  -d '{"supervise_no":"SUP-20251207-2218","rescue_ref":"RESCUE-20251207-2218",
       "credential_nos":["<响应阶段凭据编号>"]}'
# 5) 按编号取回复盘材料 / 查看监察单聚合
curl http://127.0.0.1:8000/api/rescue-review/materials/<MAT-编号>
curl http://127.0.0.1:8000/api/rescue-review/supervisions/SUP-20251207-2218
```

`backend/tests/test_rescue_review.py` 用 TestClient 覆盖上述完整剧情（含并发去重、凭据消费、段不可改写、材料取回与别名入口），随 `make test` 一起运行。
