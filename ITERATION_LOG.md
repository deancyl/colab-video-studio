# Colab Video Studio — 迭代日志 (ITERATION_LOG)

## 2026-12-24 · v1.2.2 全仓只读自查全量加固与空间治理
- P0：为远端 `VIDEO_MODE=start` 启动脚本补齐 `subprocess.run(..., timeout=90)` 与超时显式报错；消除 `runtime_pool.py` Pro CCU 预检与 `main.py` 托盘释放 GPU 路径的静默 `except Exception: pass`。
- P1：`scripts/sync-colab-core.ps1` 与 `templates/colab-studio-core/` 正式纳管 `colab_mcp_client.py`（7/7 `MATCH`）；`desktop_shell.py` 启动 Edge/Chrome 追加 `--disable-component-update` 防缓存膨胀；新增白名单缓存清理脚本 `scripts/clean_browser_cache.ps1`（默认 `-DryRun`，硬保护登录态，实测可安全释放 ~589 MB）并纳入便携包。
- P2：完成 `desktop_shell.py`、`router.py`、`job_manager.py` 超长函数零契约变更拆解；新增 4 项红灯先行 TDD 单测，全量 **25/25 OK**。

## 2026-12-18 · v1.2.1 `/ponytail-audit` 全量 16 项缺陷与体验闭环修复
- TDD 红灯先行补齐 4 项关键回归测试，修复托盘释卡后 `_shutting_down` 永久锁死、Free T4 探针 `suppress` 吞异常、官方 MCP 下载异常缺 `contextlib`、`min_ccu_guard=0` 被覆写、托盘退出未关常驻 worker、断点横幅「暂不处理」2.5s 复活、`/api/health` 高频扫盘、按钮静默失败、`pro_wait_queue` 未持久化、`logs/stdio.log` 失效、`data/staging/` 清理及 `install.ps1`/`run.ps1` CLI 升级至 `>=0.8.1`。
- 全量单元测试 **21/21 OK**，`compileall` 与 `node --check` 全部通过，并同步刷新 `templates/colab-studio-core/`（6/6 `MATCH`）。

## 2026-12-18 · v1.2.0 全家族统一底座母版升级（跨 6 会话优胜劣汰整合）
- 吸收 `colab-image-gui`、`colab-qwen4-gui`、`colab-a2t-gui`、`colab-minimax-h3-gui` 实证优点：托盘一键释放 GPU、`ensure_valid_stdio()`、`SO_EXCLUSIVEADDRUSE`、有界日志、`excepthook`、零子进程 CLI `>=0.8.1` 检测、GUI 解绑账号 + 顶栏一键释放全部运行时、Pro `pro_session_epochs` + 0-CCU 低频排卡、`401` 二次复检、`403` 180s 冷却、4 张傻瓜场景预设卡与脏表单守卫。
- 修复 Free 多账号并行完片时 `update_chunk_status()` 未加锁导致的 `manifest.json` 竞态丢失。
- 同步沉淀 `templates/colab-studio-core/` 只读标准底座与 `scripts/sync-colab-core.ps1` 漂移检测脚本，并完成 `colab-image-gui` 的 `SO_EXCLUSIVEADDRUSE` + `excepthook` 反哺。

## 2026-12-18 · v1.1.1 Pro 预登记防暗烧与常驻 Worker 传输异常自愈
- `src/core/runtime_pool.py`：新增 `_record_pending_pro_session` / `_clear_pending_pro_session`，在 `create_runtime()` 前预落盘 `pending` Pro 会话，堵住分配/探活窗口内超时或崩溃导致的 Pro 暗烧 CCU 漏洞。
- `src/core/bridge_adapter.py`：新增 `_is_transport_pool_error()`，遇到休眠/代理切换导致的 SSL/Socket 连接池损坏时立即淘汰重建常驻 worker（幂等读自动重试一次），业务报错保持复用。
- `tests/test_core_bridge_and_pool.py`：新增 2 项回归单测，全量 16/16 通过。

## 2026-12-11 · v1.1.0 常驻 Bridge Worker 池提速与 G4/H100 High-RAM 防失败
- `src/core/bridge_worker_cli.py` + `src/core/bridge_adapter.py` + `src/core/desktop_shell.py`：引入 `--serve` 常驻 NDJSON worker 池（`max_workers=4`、独立协议 fd、崩溃自愈与退出对称清理），实测 `list_accounts(False)` 热复用耗时从 ~1250ms 降至 4.4ms（~285× 提速）。
- `src/static/core/studio_shell.js` + `vendor/colab-bridge/src/router.py`：前后端闭环拦截 `L4/G4/H100` 误发 `Shape.HIGH_RAM`，防止 `google-colab-cli 0.8.0` 启动 G4/H100 报错。

## 2026-12-08 · v1.0.0 初版落地（同构 `colab-minimax-h3-gui` + 可合并模块分层）

### 架构设计
- `src/core/`：去业务化共享底座（`storage_utils`、`colab_mcp_client`、`bridge_worker_cli`、`bridge_adapter`、`runtime_pool`、`desktop_shell`），无硬编码业务前缀，支持直接抽离并与 `colab-minimax-h3-gui` / `colab-waifu2x-gui` 合并为统一工作台。
- `src/modules/video_enhance/`：可插拔 `/api/video-enhance` 业务路由与 `VideoEnhanceJobManager`（SSOT 直接加载 `tools/colab-bridge/examples/{video_local_helper.py,colab_video_enhance.py}`）。
- `src/static/`：`studio_shell.js` 公共壳 + `modules/video_enhance.js` (`#veRoot` / `.ve-*`) 模块隔离与双视频卷帘/并排对比播放器。

### 端到端稳定性加固（v1.0.0 正式发布前）
- **Free T4 算力自动释放**：新增 `_stop_all_free_sessions_for_job`，在 worker `finally` 及任务完成/停止/异常时自动释放 Free T4 运行时，杜绝下次任务撞 HTTP 412。
- **Free 工作窃取同步加固**：引入 `threading.Condition` + `in_flight` 计数，修复最后分片异常退回时其他空闲账号提前退出无法接力的竞态；单账号 401 授权失效仅摘除该账号并由健康账号接力。
- **云端轮询瞬态抖动容错**：`VE_STATUS_JSON` 状态轮询允许连续最多 3 次瞬态网络波动（`SSLEOFError` / `502` / `timeout`）后恢复，不因单次网络抖动中断长任务。
- **前端与三态一致闭环**：修复跨模式「从断点继续」误传账号并补齐 `try/catch` 显性提示；去重 2.5s 轮询；持久化 `preferred_mode`；点击热机续拍自动对齐 Pro 模式、账号与 GPU；双视频对比播完 `ended` 自动复位播放按钮；重启恢复兼容 `items/*/manifest.json`。
