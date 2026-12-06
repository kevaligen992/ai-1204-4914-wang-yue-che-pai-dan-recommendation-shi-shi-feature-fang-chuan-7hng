> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# ride_eta_features · 网约车派单推荐实时特征防穿越与超时兜底

基于 Python 3.11 纯标准库实现的网约车派单推荐实时特征流水线，覆盖事件时间水位线推进、半开时间窗防穿越过滤、迟到埋点隔离与空正样本安全评估、实时算子世代版本路由与指纹缓存失效、Welford 数值稳定滚动供需编码、三级区域历史先验兜底与温度校准 OOD 拒识、区域派单准入裁定与回执幂等、批不变动态 Padding 派单特征批装配以及 SQLite WAL 血缘台账原子导出。

## 架构概览

项目采用 8 个物理隔离的领域子包（严格无环 DAG，跨模块仅经 `contracts.py` / `service.py` 公开契约通信）与独立 SQLite WAL 持久层：

1. `trip_watermark_gate`：单调区域水位线推进、半开时间窗 `[t_start, t_end)` 归属校验与未来时间戳/未来完单穿越拦截。
2. `delayed_ping_isolator`：迟到 GPS/订单埋点 SQLite WAL 幂等隔离登记、原因码归因与空正样本安全统计（F1 / PR-AUC）。
3. `transform_ver_router`：特征算子世代 `[effective_from, effective_to)` 生效窗重叠拦截、DAG 环检测与 SHA-256 配置指纹缓存失效。
4. `rolling_supply_encoder`：区域滚动供需 Welford 单趟在线均值/方差归一化（防 `1e5+eps` 抵消与零方差除零）与指纹绑定缓存。
5. `zone_prior_backfill`：超时/稀疏区域三级历史先验兜底（区域时段 → 行政区 → 城市全局）、温度缩放置信校准与 Mahalanobis + 物理边界 OOD 拒识。
6. `dispatch_admission`：对超时/异常区域裁定「实时 / 先验 / 退出」三类派单资格，按请求截断时间窗冻结区域裁定并密封回执；同一请求号重试复用已发回执、不重复占运力，同窗晚到数据只登记不回写。
7. `dispatch_batch_packer`：变长司机行程轨迹动态 Padding 拼批与严格 `batch=1` 批不变掩码注意力池化。
8. `ride_feature_lineage`：跨模块事件守恒对账（`ingested = valid_encoded + quarantined_late + future_blocked + out_of_window`）、SQLite WAL 台账落盘与原子 JSON 清单导出。

## 快速运行（零第三方依赖）

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI

```bash
# 正常派单特征流演示
PYTHONPATH=src python3 -m ride_eta_features.cli demo

# 退化压力流演示（迟到埋点、未来完单穿越、版本冲突、1e5 大偏移常量方差、OOD 路况拒识、超时兜底与批不变校验）
PYTHONPATH=src python3 -m ride_eta_features.cli degraded

# 单独运行水位线闸门 / 拼批 / 派单回执 / 血缘查询
PYTHONPATH=src python3 -m ride_eta_features.cli --db /tmp/ride_eta.sqlite3 watermark
PYTHONPATH=src python3 -m ride_eta_features.cli --db /tmp/ride_eta.sqlite3 pack
PYTHONPATH=src python3 -m ride_eta_features.cli --db /tmp/ride_eta.sqlite3 receipts
PYTHONPATH=src python3 -m ride_eta_features.cli --db /tmp/ride_eta.sqlite3 lineage
```

### 派单准入与回执语义

- **实时（`LIVE_REALTIME`）**：区域窗口已结算（持久化水位线逼近 cutoff）且实时聚合通过 OOD 筛查，特征直接来自实时滚动窗口。
- **先验（`PRIOR_BACKFILL`）**：超时/稀疏区域仍可派单，但必须同时满足：OOD 未触发、先验层级不弱于被要求的覆盖率，且温度校准置信度不低于分层门槛（区域级 `0.55`，城市兜底 `0.58`——城市兜底与区域先验不等价）。
- **退出（`EXIT_DISPATCH`）**：Mahalanobis 或物理边界 OOD、城市兜底置信度不足、缺少区域覆盖、未结算实时窗口、缺少区域特征——一律不进入派单批，并出具 `EXITED` 回执与显式原因码。
- **回执幂等**：`(request_id, 窗口基址)` 唯一。同窗重试复用既有 `receipt_id` / 特征 / 分数，`capacity_units=0`；同一 payload 内重复请求号折叠为一次。
- **晚到隔离**：窗口密封后到达的埋点只登记到 `late_arrivals`，绝不回写已发出的回执、分数或区域裁定。


### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src RIDE_FEATURES_PORT=8000 python3 -m ride_eta_features.api
```

或使用 Docker Compose（宿主端口 `18214` 映射到容器端口 `8000`）：

```bash
docker compose up --build
curl http://127.0.0.1:18214/healthz
curl http://127.0.0.1:18214/routes
curl -X POST http://127.0.0.1:18214/api/pipeline/run \
  -H 'Content-Type: application/json' \
  -d '{"mode": "degraded"}'
```

## 文档

- [系统规格与数学契约](docs/SPEC.md)
- `docs/ARCHITECTURE.md`：子系统边界、关键工程约束与回归测试索引。
