# Changelog

本项目的所有重要变更都将记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [1.2.2] - 2026-12-24

> 本版本源自全仓只读安全与工程健康自查，重点堵住了远端启动器可能无上限卡死、部分容错路径吞异常无日志、独立浏览器 profile 后台偷下数百 MB 模型/插件缓存等暗坑，并完成了核心超长函数的无痛拆解与跨工具模板统一收口。

### Fixed（可靠性与可观测性加固）
- **云端启动脚本补齐 90 秒硬超时，彻底杜绝“表面在跑、实则死等”**：
  - *白话*：以前云端机器刚启动视频增强引擎时，如果启动脚本本身卡住，会一直傻等到整条云端通信超时才知道出事；现在超过 90 秒就会果断报错并进入自动重试或切换账号。
  - *技术细节*：`src/modules/video_enhance/job_manager.py` 的 `_build_start_bootstrap_code()` 为远端 `subprocess.run([sys.executable, script], ...)` 补齐 `timeout=90`，显式捕获 `subprocess.TimeoutExpired` 并抛出 `RuntimeError('colab_video_enhance start timed out (>90s)')`。
- **Pro 余额止损预检与托盘一键释放 GPU 告别静默吞报错**：
  - *白话*：以前检查 Pro 剩余算力或点右下角托盘“释放云端 GPU”如果碰上网络波动失败，界面和日志里什么都不写，排障像猜谜；现在会把具体原因记入日志，同时不打断正常流程。
  - *技术细节*：`src/core/runtime_pool.py` 的 `acquire_pro_session()` 在 `probe_fn` 异常时通过 `self._log()` 记录警告；`src/main.py` 的 `_release_all_gpu_from_tray()` 将 3 处 `except Exception: pass` 改为输出带 `[tray]` 前缀的诊断日志至 `logs/stdio.log`。

### Added（磁盘空间治理与防膨胀）
- **遏制独立桌面窗口后台偷下数百 MB 浏览器组件与模型缓存**：
  - *白话*：之前每用独立 Edge/Chrome 窗口打开软件，浏览器会在 `data/edge-profile/` 下自动拉取 350+ MB 的 `component_crx_cache` 和 `ProvenanceData/*.ort` 本地模型，占满硬盘；现在启动时默认禁用后台组件更新，不影响任何本地页面和视频播放体验。
  - *技术细节*：`src/core/desktop_shell.py` 的 `launch_edge_app()` 为 Edge/Chrome 启动参数追加 `--disable-component-update`。
- **新增「只清缓存、绝不动登录态」的一键清理脚本**：
  - *白话*：老用户想回收历史积累的几百 MB 浏览器缓存，现在可以直接跑 `scripts\clean_browser_cache.ps1`（默认 `-DryRun` 先预览大小，加 `-Apply` 执行清理），100% 保留 Google 登录态和偏好设置。
  - *技术细节*：新增 `scripts/clean_browser_cache.ps1`（同时随便携包分发），严格采用白名单清理 `component_crx_cache`、`ProvenanceData`、`Default\Cache` 等 23 类可再生缓存目录，硬性保护 `Default\Network\Cookies`、`Preferences`、`Login Data`、`Local Storage`，遇文件锁优雅跳过并提示。

### Changed（代码可维护性与统一底座）
- **超长核心函数零契约变更拆解**：
  - *白话*：把几个动辄两三百行的核心大函数按职责拆成小模块，功能、接口和界面行为 100% 不变，但以后修 Bug 和加功能更稳、更不容易牵一发动全身。
  - *技术细节*：`src/core/desktop_shell.py` 将 `create_shell_app()` 拆为 `_register_health_and_account_routes()` 与 `_register_runtime_and_system_routes()`；`src/modules/video_enhance/router.py` 下沉 `_expand_and_probe_paths()` 与 `_cleanup_stale_staging_dirs()`；`src/modules/video_enhance/job_manager.py` 将 `_run_free_work_stealing()` 内嵌的 `_acct_worker` 提取为类方法 `_run_free_account_worker()`。
- **共享底座纳入 `colab_mcp_client.py` 统一监管 & 回归测试扩容**：
  - *技术细节*：新增 4 项红灯先行 TDD 单测（覆盖远端 `timeout=90`、Pro CCU 预检告警、`--disable-component-update` 与缓存清理脚本登录态保护），全量单元测试扩至 **25/25 PASS**，脱离本机工作区独立测试与全仓/便携包零 PII 门禁全部通过。

## [1.2.1] - 2026-12-18

> 本版本基于全仓代码深度质量审计，重点修掉了 6 个会直接卡死或暗坑体验的真实 Bug，顺手补齐了 8 项流畅度/容错优化，让“抢卡 → 增强 → 紧急释卡 → 退出”整条链路真正丝滑闭环。

### Fixed（核心故障修复）
- **点托盘「释放云端 GPU」后不再把软件锁死，随时可以继续开新任务**：
  - *白话*：以前在右下角托盘点“释放云端 GPU”想紧急停卡，软件虽然没关，但点开始新任务会秒失败，只能重启软件；现在停卡后可以无缝继续干活。
  - *技术细节*：`src/core/runtime_pool.py` 拆分出 `cancel_all_and_release()`（取消所有活跃任务、终止热机看门狗并释放 Pro/Free 会话，**不设置** `self._shutting_down = True`），`shutdown()` 仅在真正退出时设标；`src/main.py` 的 `_release_all_gpu_from_tray()` 改为调用 `cancel_all_and_release()`。
- **顶部「🛑 释放全部运行时」现在会先停本地任务再停云端机器，防止后台又把卡拉起来**：
  - *白话*：以前点顶栏紧急止费，正在跑的免费抢片任务发现机器断了会立刻自动重抢新卡；现在先刹停本地任务与 Pro 热机倒计时，再全账号停机。
  - *技术细节*：`src/core/desktop_shell.py` 的 `POST /api/runtimes/stop-all` 在并发调用 `adapter.stop_runtime(..., stop_all_for_account=True)` 前，先执行 `job_mgr.cancel_all_and_release()`。
- **Free 免费 T4 抢卡前探针真正生效，不再硬撞冷却/412 墙**：
  - *白话*：免费号在配额冷却或网页端已开着实例时，现在会真正提前绕开并把分片交给其他健康账号接力，不再反复撞报错。
  - *技术细节*：`src/core/runtime_pool.py` 的 `acquire_account_free_t4()` 修复了 `QUOTA_COOLDOWN` / `TOO_MANY_ASSIGNMENTS` 异常被写进 `with contextlib.suppress(Exception):` 导致 100% 被吞的缺陷，现在仅对 `probe_fn(...)` 网络调用做容错吞异常。
- **Pro「CCU 止损底线」填 `0` 现在真正生效**：
  - *白话*：当 Pro 账号余额低于 15 CCU、用户特意把止损底线改成 `0` 想继续跑时，不再被后台悄悄改回 `15`。
  - *技术细节*：`src/modules/video_enhance/router.py` 的 `api_create_job()` 修复 `payload.get("min_ccu_guard") or 15.0` 对 `0` 的假值误判，改为显式 `is not None` 与非空校验。
- **官方 Colab MCP 通道下载视频出错时不再二次崩溃**：
  - *白话*：启用官方 MCP 模式遇到网络抖动时，现在会干净清理残余 `.part` 文件并报告真实原因，不再报莫名其妙的 `NameError`。
  - *技术细节*：`src/core/colab_mcp_client.py` 顶部补齐 `import contextlib`，修复 `download_file()` 异常处理分支调用 `contextlib.suppress(OSError)` 崩溃的问题。
- **从托盘「退出程序」彻底清理常驻后台进程**：
  - *白话*：托盘退出后不会在后台留下孤儿 Python 进程占内存或锁文件。
  - *技术细节*：`src/core/desktop_shell.py` 的 `run_tray_main_loop()` 接收 `adapter` 引用，在 `on_exit` 执行 `os._exit(0)` 前显式调用 `adapter.close()` 回收 `--serve` 常驻 bridge worker 池。
- **重跑 `install.ps1` 现在能真正升级旧版 `google-colab-cli`**：
  - *白话*：看到顶部“google-colab-cli < 0.8.1”黄条提醒后，按提示重跑 `install.ps1` 会真正升到 `0.8.1+`，不再原地踏步。
  - *技术细节*：`install.ps1` 与 `run.ps1` 便携模式升级为 `pip install --upgrade "google-colab-cli>=0.8.1"`；工作区共享模式新增只读版本探测，发现同级 `colab-bridge` 版本过低时打印明确升级命令（严守跨工具隔离不越权修改）。

### Improved（体验流畅度与健壮性）
- **断点续跑提示条点「暂不处理」后不再 2.5 秒就弹回来**：`studio_shell.js` 新增 `state.dismissedResumeJobId` 按任务 ID 记忆忽略状态，仅当出现新的不同暂停任务时再提示。
- **消除高频健康检查导致的潜在扫盘卡顿**：`desktop_shell.py` 为 `/api/health` 的 `find_ffmpeg_binaries()` 与 `detect_colab_cli_info()` 增加 30 秒进程内 TTL 缓存（避免未装 FFmpeg 时每 2.5 秒递归扫描 `C:\Program Files`）；前端轮询由 `setInterval` 改为防叠加的串行 `setTimeout`（`/api/health` 15 秒一次，任务活跃 2.5 秒 / 空闲 5 秒）。
- **按钮报错不再静默黑盒**：为「1. 生成授权链接」、停止任务、立即重抢、释放运行时与清理历史记录全部补齐 `try/catch` 显性错误提示。
- **偏好持久化与日志/磁盘卫生**：将 Pro「无卡时低频排队」开关（`pro_wait_queue`）接入 `/api/config` 本地持久化；删除 `main.py` 抢先绑定 `os.devnull` 的重复逻辑使 `ensure_valid_stdio(LOGS_DIR)` 正常写入 `logs/stdio.log`；上传超限 `413` 自动删除半截文件，点击「清理失败/取消」时顺带清理超过 24 小时且未被任务引用的 `data/staging/` 暂存目录。
- **代码精简与测试加固**：移除未使用的 `FreePoolCooldownPauseError` 与只写不读的 `formDirty`，补齐 `router.py` 的 `Sequence` 类型导入；新增 4 项 TDD 回归测试，全量 **21/21** 单元测试通过。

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
