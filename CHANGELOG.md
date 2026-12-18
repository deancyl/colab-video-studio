# Changelog

本项目的所有重要变更都将记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [1.2.0] - 2026-12-18

### Added
- **桌面外壳与托盘止费升级**：
  - `src/core/desktop_shell.py` 托盘右键新增「释放云端 GPU（停止全部算力）」菜单项，引入 `ensure_valid_stdio()` 防 `pythonw.exe` 无流崩溃、Windows `SO_EXCLUSIVEADDRUSE` 独占端口探测、`sys/threading.excepthook` 崩溃落盘，以及 `storage_utils.append_bounded_log()` 有界日志；
  - 新增零子进程 `detect_colab_cli_info()`（直接读取 `.venv` `dist-info`，0ms 开销），在 `/api/health` 暴露统一字段 `build_stale`（兼容 `needs_restart`）与 `colab_cli_outdated`，前端自动展示旧版 `google-colab-cli < 0.8.1` 升级提醒条；
  - 新增 `POST /api/accounts/remove` 与 `POST /api/runtimes/stop-all`，前端顶栏增加「🛑 释放全部运行时」紧急止费按钮，账号行新增单账号「释放」与「解绑」按钮。
- **Pro 抢卡容错与傻瓜最优场景预设**：
  - `src/core/runtime_pool.py` 补齐 Pro 路径 `pro_session_epochs` 会话名轮换、`403` 180s 专用冷却、可选 60s 低频 0-CCU Pro 排卡（含前端「立即重抢」毫秒唤醒）；
  - `src/modules/video_enhance/job_manager.py` 将 Free 多账号 `401` 授权异常升级为连续 2 次复检确认防误踢，并对并行 `manifest.json` 写入加锁修复了极少数多号同时完片时的状态覆盖竞态；
  - 极简首页升级为 4 张带能力/速度胶囊徽章的「傻瓜场景最优预设卡」，并引入 `formDirty` 脏表单守卫防止后台轮询冲掉用户正在编辑的参数。

## [1.1.1] - 2026-12-18

### Fixed
- **Pro 创建前预登记 `pending` 防暗烧闭环**：
  - `src/core/runtime_pool.py` 在发起 `create_runtime()` 之前即原子预写入 `touched_pro_sessions`（`pending: True`），分配并探活成功后转正并清除 `pending`；
  - 若在分配或 GPU 探活窗口遇到超时、断连、取消或软件崩溃，预登记记录仍保留在磁盘并由释放流程自动停机止损；明确被拒（`401/412/invalid_hardware/quota/ineligible`）时自动清理预登记。
- **常驻 Bridge Worker 池遇传输层异常自动淘汰重建**：
  - `src/core/bridge_adapter.py` 新增 `_is_transport_pool_error()` 识别休眠/代理切换引起的 `SSLEOFError`、`ConnectionResetError`、`RemoteDisconnected`、`ProxyError`、`ReadTimeout` 等底层连接池损坏，立即将对应常驻 worker 标为不健康并销毁重建（幂等读操作自动无感重试一次），业务错误（如 `412`）保持正常复用。

## [1.1.0] - 2026-12-11

### Added
- **常驻 `bridge_worker_cli.py --serve` 轻量连接池（Free & Pro 通用提速）**：
  - `src/core/bridge_worker_cli.py` 新增 `--serve` 常驻 NDJSON 模式，使用独立 `os.dup(1)` 协议句柄并将 `sys.stdout` 重定向至 `sys.stderr`，防止第三方库输出污染协议流，内置 `__ping__` / `__shutdown__`；
  - `src/core/bridge_adapter.py` 新增线程安全的 `_PersistentBridgeWorkerPool`（默认 `max_workers=4`、空闲超时回收、超时强杀/崩溃自愈与 `atexit` 兜底清理），实测连续 `list_accounts(False)` 热复用延迟从 ~1250ms 降至 **4.4ms（~285× 提速）**；
  - `src/core/desktop_shell.py` 在 `/api/system/shutdown` 与退出 `finally` 中对称调用 `adapter.close()`，确保常驻子进程随主服务零残留退场。

### Fixed
- **Pro `G4 / H100` 开启「高内存 (High-RAM)」防失败闭环**：
  - 同步内置 `vendor/colab-bridge/src/router.py` 单机型白名单（`L4 / G4 / H100 / V5E1 / V6E1` 自动省略 `Shape.HIGH_RAM`）；
  - `src/static/core/studio_shell.js` 新增 `syncHighMemOption()`，选中 `L4 / G4 / H100` 时自动置灰「高内存」复选框并提示“自带固定高内存，无需额外勾选”。

## [1.0.0] - 2026-12-08

### Added
- **解耦模块化桌面架构（便于后续合并统一 Colab Studio）**：
  - `src/core/` 共享底座：`storage_utils`（原子写入、损坏备份、Windows 保留设备名防护）、`colab_mcp_client`、`bridge_worker_cli`、`bridge_adapter`（支持工作区共享 / 便携内置 / 官方 MCP）、`runtime_pool`（参数化多账号池、409 全局冲突拦截、Pro 热机宽限）、`desktop_shell`（Win32 Mutex 单实例、Edge/Chrome `--app` 独立隔离 Profile、`pystray` 静默托盘）。
  - `src/modules/video_enhance/` 可插拔业务模块：`/api/video-enhance` 命名空间路由、`EngineBridge`（SSOT 直接加载 `video_local_helper.py` 与 `colab_video_enhance.py`，便携包回退 `vendor/colab-video-engine/`）、`VideoEnhanceJobManager`。
- **可组合云端视频增强管线 (`denoise -> sr -> vfi`)**：
  - 支持任意 1~3 项自由组合：降噪（SCUNet / FFmpeg）、超分 2×/4×（RealESRGAN via `spandrel`）、补帧（Practical-RIFE v4.25 转场感知补帧至 60/120fps）。
  - 自动视觉场景识别（`real` / `anime` / `lowlight_old` / `screen` / `general`）并推荐对应模型。
- **Free / Pro 算力严格隔离**：
  - **纯 Free 模式**：锁死 Free 账号与 T4，支持多账号动态工作窃取分片并行、503/404 故障转移与断点续跑。
  - **纯 Pro 模式**：支持 L4（失败自动降级 T4）/ A100 / G4 / H100、CCU 止损底线预检、180s 热机宽限保活复用（可勾选「完片立即停机」）、`VIDEO_MAX_RUNTIME_SEC` 远端看门狗防暗烧。
- **零拷贝选片与双视频同步对比播放器**：
  - 支持 Windows 原生文件选择器免拷贝直读 GB 级视频、拖拽上传及 `.zip` 批量包（内置 Zip-Slip 与保留名防护）。
  - 内置 HTTP `206 Partial Content` Range 流式播放，支持卷帘分屏、并排同步、0.25×/0.5×/1× 倍速与空格按住对比原片。
- **极简 / 专业双模式前端 & 一键便携打包**：
  - 增量 DOM 实时日志（不打断文本选区与翻看，支持大白话解读与一键复制）。
  - 提供 `install.ps1`、`run-gui.vbs`（纯 ASCII 无 BOM）、`stop.ps1` 与 `export-portable.ps1` 零隐私便携包导出脚本。

### Fixed
- **Free T4 算力自动释放防 412**：新增 `_stop_all_free_sessions_for_job`，在 worker `finally` 及任务完成/取消/异常时统一回收 Free T4 运行时。
- **Free 多账号工作窃取竞态修复**：引入 `threading.Condition` + `in_flight` 计数，修复最后分片异常退回时其他空闲账号提前退出无法接力的问题；单账号 401 授权失效仅摘除该账号并由池内健康账号接力。
- **云端状态轮询瞬态容错**：`VE_STATUS_JSON` 轮询允许连续最多 3 次瞬态网络波动（如 `SSLEOFError` / `502` / `timeout`）而不直接中断长任务。
- **生命周期退场与前端三态一致**：`RuntimePoolMixin.shutdown()` 增加 `join()` 等待后台线程安全退出，根治 Windows `[WinError 32]`；修复跨模式断点续跑传参冲突、去重 2.5s 轮询、持久化 `preferred_mode`、热机续拍自动对齐 Pro 账号与 GPU、对比播放 `ended` 自动复位按钮，以及重启断点探测兼容 `items/*/manifest.json`。
