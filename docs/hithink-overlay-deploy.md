# HiThink 扩展与 Overlay 部署维护说明

> 本文档面向本分支的维护者与后续协作 AI，记录分支拓扑、覆盖镜像（overlay）构建方式、配置优先级、本地虚拟模拟盘以及跟进上游发版的标准流程。
> 个人主机名、路径、端口、自选股、备份目录与鉴权状态等私有信息请仅保存在本地 `docs-local/`（已加入 `.git/info/exclude`），勿提交至公开仓库。

## 1. 分支拓扑

| 分支 / 远端 | 用途 |
| --- | --- |
| `upstream` | 官方仓库 `https://github.com/ZhuLinsen/daily_stock_analysis.git` |
| `origin` | Fork 仓库 `kitions/daily_stock_analysis` |
| `main` | 保持纯净，仅通过 `--ff-only` 同步 `upstream/main` |
| `feat/hithink-extended-p0` | 当前定制分支（HiThink P0–P3 扩展 + 本地模拟盘 + Code Review 修复） |

### 提交脉络（`origin/main..HEAD`）
- `3447179` P0：HiThink 优先级可配、ETF 前复权日 K、A 股/ETF 实时快照、估值增强、名称检索、批量预取、日限额与子能力冷却。
- `ce92af9` P1：指数快照、所属板块、热股、涨停池、龙虎榜、财务指标；GHCR 工作流可选 `platforms`。
- `b88cca8` Review 修复：非法日期校验、拆分子能力冷却、指数空价拒绝、行业优先排序、涨停时间规范化。
- `628567f` P2：A 股公告 / 个股时间线资讯 / ETF 资讯 / 快讯接入 `SearchService`（`HiThinkNotice` / `HiThinkNews`）。
- `31bb0f2` P3：财务指标补齐 `get_fundamental_context`、龙虎榜 300s 缓存接 `get_dragon_tiger_context`、快讯（`tag_id=21103`）接 `MarketAnalyzer`、`analyzer.py` 增加财务质量与龙虎榜提示词区块。
- `20bb364` 本地虚拟模拟盘 `PaperTradingService` 与 `scheduler.py` 定时任务后自动触发钩子。
- `4e9a6aa` Code Review 修复：只读 `dry_run`、拦截 `nan`/`inf`、对齐财报报告期、接入 A 股休市日历、快讯自去重、单账户统计输出、持仓缺价补算与批量预取、龙虎榜 `thscode` 严格匹配。
- `29be811` 添加本脱敏部署维护说明。
- `d622377` 移植 `simonlin1212/a-stock-data`（Apache-2.0）：新增 `data_provider/a_stock_extras.py`，扩展 `TencentFetcher` 提供资金流/板块/所属板块备胎与本地 CYQ 筹码分布（默认 `LOCAL_CYQ_PREFERRED=true`），接入限售解禁/股东户数/融资融券/同花顺一致预期 EPS 至 `get_fundamental_context` 与 `analyzer.py`。

## 2. 为什么采用 Overlay 镜像而非合入 `main`

- Fork 尚未启用 GitHub Actions 时，合入 `main` 不会触发云端镜像构建；保持 `main` 纯净可保证后续与 `upstream/main` 无冲突快进同步。
- 从官方正式版 tag（例如 `v3.37.0`）仅提取本分支的补丁文件覆盖镜像，可避免把上游 `main` 尚未发版的其他变动混入线上环境。
- 若后续启用 GitHub Actions，建议直接从本分支（或专用发布分支）构建镜像推送 GHCR，仍无需修改 `main`。

### 覆盖文件清单（共 16 个，Dockerfile 均使用 `COPY --chown=dsa:dsa`）
1. `data_provider/__init__.py`
2. `data_provider/a_stock_extras.py`
3. `data_provider/base.py`
4. `data_provider/hithink_fetcher.py`
5. `data_provider/realtime_types.py`
6. `data_provider/tencent_fetcher.py`
7. `src/config.py`
8. `src/scheduler.py`
9. `src/core/config_registry.py`
10. `src/core/market_review_runtime.py`
11. `src/core/pipeline.py`
12. `src/search_service.py`
13. `src/market_analyzer.py`
14. `src/analyzer.py`
15. `src/services/data_capability_service.py`
16. `src/services/paper_trading_service.py`

## 3. 配置优先级与关键开关

- Docker `env_file: .env` 会覆盖 Web UI 写入的 `data/runtime.env`。若某项需以 Web UI 为准，请在 `.env` 中注释掉对应键。
- `data/runtime.env` 权限应保持 `1000:1000`、`chmod 600`（Web UI 保存后偶发重置为 `644`）。
- 常用推荐开关：
  - `REALTIME_SOURCE_PRIORITY=hithink,tencent,tickflow,akshare_sina,efinance,akshare_em`
  - `HITHINK_PRIORITY=0`
  - `PREFETCH_REALTIME_QUOTES=true`
  - `ENABLE_CHIP_DISTRIBUTION=true`
  - `FUNDAMENTAL_STAGE_TIMEOUT_SECONDS=30`
  - `PAPER_TRADING_ENABLED=true`、`PAPER_TRADING_INITIAL_CASH=100000`、`PAPER_TRADING_MAX_POS_PCT=0.20`、`PAPER_TRADING_PROBE_POS_PCT=0.10`（从 `.env` 读取，未注册至 Web UI 配置表）

## 4. 本地虚拟模拟盘（`PaperTradingService`）

- 全部通过 `PortfolioService` 与 `DecisionSignalService` 写入本地 SQLite，**不连接任何外部券商、不下单**。
- 定时分析完成后由 `src/scheduler.py` 末尾的异常隔离钩子调用（失败仅记录警告，不影响主分析）。
- 交易约束：100 股/份整数倍、T+1 可卖校验、滑点万 5、佣金万 2.5（最低 5 元）、股票卖出万 5 印花税（ETF 免）、跳过周末及 A 股休市日（`src.core.trading_calendar.is_market_open`），入金与成交 `uid` 幂等防重。
- 进出场规则：卖出优先（硬止损 / 止盈 / `sell` / `avoid` / `reduce` 减半）；买入单票上限 20%（`buy`/`add` 补至 20%；空仓遇 `hold` 或 `score >= 60` 的 `watch` 且满足 `stop_loss < 现价 < target_price`、未超 `entry_high` 时 10% 试探建仓）。
- 常用命令（容器内以 `dsa` 用户执行）：
  - 只读预演：`python -m src.services.paper_trading_service --dry-run`
  - 幂等初始化：`python -m src.services.paper_trading_service --init-only`

## 5. Overlay 构建与上游升级流程

### 基于当前正式版重建 Overlay
```bash
BASE_TAG=<当前正式版 tag，如 v3.37.0>
OUT=/tmp/hithink-overlay-build
FILES=(
  data_provider/__init__.py
  data_provider/a_stock_extras.py
  data_provider/base.py
  data_provider/hithink_fetcher.py
  data_provider/realtime_types.py
  data_provider/tencent_fetcher.py
  src/config.py
  src/scheduler.py
  src/core/config_registry.py
  src/core/market_review_runtime.py
  src/core/pipeline.py
  src/search_service.py
  src/market_analyzer.py
  src/analyzer.py
  src/services/data_capability_service.py
  src/services/paper_trading_service.py
)
rm -rf "$OUT" && mkdir -p "$OUT"
for f in "${FILES[@]}"; do
  mkdir -p "$OUT/$(dirname "$f")"
  git cat-file -e "$BASE_TAG:$f" 2>/dev/null && git show "$BASE_TAG:$f" > "$OUT/$f" || true
done
git diff origin/main..HEAD -- "${FILES[@]}" > "$OUT/hithink.patch"
(cd "$OUT" && patch -p1 --no-backup-if-mismatch < hithink.patch)
rm -f "$OUT/hithink.patch"
```
在 `$OUT/Dockerfile` 写入 `FROM zhulinsen/daily_stock_analysis:${BASE_TAG}` 与 14 条 `COPY --chown=dsa:dsa` 后上传构建；macOS 打包请加 `COPYFILE_DISABLE=1` 并在目标端清理 `._*`；Compose v1 环境下建议加 `COMPOSE_HTTP_TIMEOUT=300`。

### 跟进上游新版本（例如 `v3.38.0`）
> 切勿只修改 `Dockerfile` 中的 `FROM` 而复用旧的覆盖文件，否则会把新版核心文件覆写回旧版本。

```bash
git fetch upstream --tags
git checkout main && git merge --ff-only upstream/main && git push origin main
git checkout feat/hithink-extended-p0 && git rebase <NEW_TAG>
# 重点检查 data_provider/base.py、src/search_service.py、src/core/config_registry.py
# 本地跑通相关 pytest 后，用 BASE_TAG=<NEW_TAG> 重新生成 overlay 并构建部署
```

## 6. 校验与已知本地依赖说明
- 部署后检查：`docker ps`（容器均 `(healthy)`）、`python main.py --doctor`（`errors=0, warnings=0`）、Web UI 返回 `200`、`data/runtime.env` 权限 `1000:1000 600`、定时任务日志 `Next run time`。
- 若轻量测试环境缺少可选依赖：`tests/test_data_capability_service.py` 依赖 `newspaper3k`，`tests/test_market_review_structured_fields.py` 部分用例依赖 `akshare`，前端测试 `apps/dsa-web/tests/system_config_i18n.test.ts` 依赖 `node_modules`。
