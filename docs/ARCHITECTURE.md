# 架构与核心设计 · ride_eta_features · 网约车派单推荐实时特征防穿越与超时兜底

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：基于 SQLite WAL 持久化水位线与算子世代版本，串联半开时间窗防未来穿越、迟到埋点隔离与空正样本安全评估、Welford 单趟稳定归一化、三级历史先验与温度校准 OOD 拒识、批不变动态 Padding 装配及事件守恒血缘台账。
- **业务场景**：搜推特征平台与派单算法工程师验证线上实时特征在乱序迟到、未来完单泄密、版本切换、超时缺流与极端异常路况下的数值一致性与可回溯性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 推进区域单调水位线，按半开时间窗 `[start, end)` 拦截未来完单泄密与迟到轨迹 | `POST /api/watermark/gate` | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py` `src/ride_eta_features/trip_watermark_gate/contracts.py` `src/ride_eta_features/trip_watermark_gate/service.py` | `tests/test_trip_watermark_gate.py` |
| `迟到埋点隔离与安全统计` | 幂等登记迟到/穿越埋点原因码到 SQLite WAL，并执行空正样本安全指标评估 | `src/ride_eta_features/delayed_ping_isolator/isolator_engine.py` `src/ride_eta_features/delayed_ping_isolator/contracts.py` `src/ride_eta_features/delayed_ping_isolator/service.py` | `tests/test_delayed_ping_isolator.py` |
| `特征算子世代路由与失效` | 发布/路由算子版本，拦截生效时间窗重叠并校验 DAG 无环与配置指纹失效 | `src/ride_eta_features/transform_ver_router/version_engine.py` `src/ride_eta_features/transform_ver_router/contracts.py` `src/ride_eta_features/transform_ver_router/service.py` | `tests/test_transform_ver_router.py` |
| `滚动供需 Welford 编码器` | 对有效历史轨迹做 Welford 单趟均值方差归一化，按版本指纹失效陈旧缓存 | `src/ride_eta_features/rolling_supply_encoder/welford_encoder.py` `src/ride_eta_features/rolling_supply_encoder/contracts.py` `src/ride_eta_features/rolling_supply_encoder/service.py` | `tests/test_rolling_supply_encoder.py` |
| `区域先验兜底与 OOD 校准` | 对超时/稀疏区域执行三级历史先验回退，温度缩放校准置信度并拒识极端路况 OOD | `src/ride_eta_features/zone_prior_backfill/prior_calibrator.py` `src/ride_eta_features/zone_prior_backfill/contracts.py` `src/ride_eta_features/zone_prior_backfill/service.py` | `tests/test_zone_prior_backfill.py` |
| `派单准入裁定与回执` | 按请求截断时间窗裁定区域「实时 / 先验 / 退出」资格，密封窗口并签发实时/先验/退出三类幂等回执 | `POST /api/dispatch/admit` | `src/ride_eta_features/dispatch_admission/admission_engine.py` `src/ride_eta_features/dispatch_admission/contracts.py` `src/ride_eta_features/dispatch_admission/service.py` | `tests/test_dispatch_admission.py` |
| 将变长轨迹动态 Padding 拼批并保证 `batch=1` 与混长短拼批输出严格一致 | `POST /api/dispatch/pack` | `src/ride_eta_features/dispatch_batch_packer/batch_packer.py` `src/ride_eta_features/dispatch_batch_packer/contracts.py` `src/ride_eta_features/dispatch_batch_packer/service.py` | `tests/test_dispatch_batch_packer.py` |
| `跨模块特征血缘台账` | 校验全链路事件守恒，落盘 SQLite WAL 运行清单并原子导出 JSON 证据 | `src/ride_eta_features/ride_feature_lineage/lineage_ledger.py` `src/ride_eta_features/ride_feature_lineage/contracts.py` `src/ride_eta_features/ride_feature_lineage/service.py` | `tests/test_ride_feature_lineage.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 行程时间戳恰好落在相邻时间窗边界 `t_end`：全链路采用半开区间 `[window_start, window_end)` 校验与切分 | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py:176` | `tests/test_trip_watermark_gate.py::TestTripWatermarkGate::test_half_open_window_boundary` |
| INV-02 | 新旧特征算子世代生效时间窗存在重叠：半开区间重叠检测 `a.from < b.to and b.from < a.to`，冲突返回 `CONFLICT_BLOCKED` | `src/ride_eta_features/transform_ver_router/version_engine.py:119` | `tests/test_transform_ver_router.py::TestTransformVersionRouter::test_overlapping_effective_windows_blocked` |
| INV-03 | 动态加价特征存在 `1e5+eps` 大常数偏移或全常量零方差列：Welford 单趟在线归约 `M2`，`eps` 置于 `sqrt(var + eps)` 内部并保有限敏感度 | `src/ride_eta_features/rolling_supply_encoder/welford_encoder.py:38` | `tests/test_rolling_supply_encoder.py::TestRollingSupplyEncoder::test_welford_huge_offset_prevents_catastrophic_cancellation` |
| INV-04 | 历史埋点混入未来 `event_ts` 或未来完单时间 `completion_ts`：在进入聚合前严格校验 `event_ts <= cutoff` 且 `completion_ts <= cutoff`，拦截入隔离区 | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py:156` | `tests/test_trip_watermark_gate.py::TestTripWatermarkGate::test_future_event_and_completion_leak_blocked` |
| INV-05 | 某区域评估桶全负样本或零预测命中：显式输出 `EMPTY_POSITIVE_BUCKET` / `NO_RELEVANT_HITS` 状态码与空桶计数 | `src/ride_eta_features/delayed_ping_isolator/isolator_engine.py:164` | `tests/test_delayed_ping_isolator.py::TestDelayedPingIsolator::test_empty_positive_bucket_safe_metrics` |
| INV-06 | 未校准过自信分数叠加隧道 GPS 飘移等极端 OOD 路况：网格+三分搜索拟合温度缩放降低 ECE，结合 Mahalanobis 与物理边界触发 `ood_rejected` 回退 | `src/ride_eta_features/zone_prior_backfill/prior_calibrator.py:96` | `tests/test_zone_prior_backfill.py::TestZonePriorBackfill::test_ood_extreme_road_condition_triggers_explicit_rejection` |
| INV-07 | 短轨迹与长轨迹混批动态 Padding 装配：仅用锁定区域先验归一化并对 `valid_mask==1` 做掩码注意力池化，误差 `<1e-6` | `src/ride_eta_features/dispatch_batch_packer/batch_packer.py:54` | `tests/test_dispatch_batch_packer.py::TestDispatchBatchPacker::test_batch1_vs_mixed_length_padded_batch6_invariance` |
| INV-09 | 高峰超时区域仍可先验补位、但异常区继续派单会把司机送进失真区：区域裁定区分 `LIVE_REALTIME` / `PRIOR_BACKFILL` / `EXIT_DISPATCH`，OOD 与城市兜底置信度不足、未结算窗口一律退出 | `src/ride_eta_features/dispatch_admission/admission_engine.py:72` | `tests/test_dispatch_admission.py::TestZoneAdmissionRuling::test_ood_mahalanobis_and_physical_bounds_must_exit` |
| INV-10 | 同一请求号重试重复生成派单记录或占两次运力：`(request_id, 窗口基址)` 唯一，重试返回原回执且 `capacity_units=0`，同 payload 重复号折叠 | `src/ride_eta_features/dispatch_admission/admission_engine.py:422` | `tests/test_dispatch_admission.py::TestDispatchReceiptIdempotency::test_retry_same_request_id_does_not_duplicate_receipts_or_capacity` |
| INV-11 | 同一时间窗晚到数据回写已发出的派单结果：窗口裁定与回执密封后，晚到埋点只登记 `late_arrivals`，回执 `receipt_id` / 特征 / 分数保持原值 | `src/ride_eta_features/dispatch_admission/admission_engine.py:497` | `tests/test_dispatch_admission.py::TestLateArrivalIsolation::test_late_batch_does_not_rewrite_issued_receipt` |
| INV-12 | 城市兜底先验与区域先验不等价：城市全局兜底使用更严格置信度门槛，未达标即 `PRIOR_CONFIDENCE_FLOOR_SHORTFALL` 退出 | `src/ride_eta_features/dispatch_admission/admission_engine.py:88` | `tests/test_dispatch_admission.py::TestZoneAdmissionRuling::test_city_fallback_is_not_equivalent_to_regional_prior` |
| INV-08 | 修改算子参数或上游 DAG 拓扑后静默复用旧聚合缓存或出现依赖环：3 色 DFS 检环并计算 `code_version + params + upstream` 指纹，变更自动驱逐旧缓存 | `src/ride_eta_features/transform_ver_router/version_engine.py:30` | `tests/test_transform_ver_router.py::TestTransformVersionRouter::test_param_update_changes_fingerprint_and_evicts_stale_cache` |
