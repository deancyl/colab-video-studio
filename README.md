# Colab Video Studio (`colab-video-gui`)

本地零 PyTorch 负担的 **Google Colab 可组合视频降噪 / 超分辨率 / 60fps 补帧桌面客户端**（与 `colab-minimax-h3-gui` 采用同构可合并底座，并与 `tools/colab-bridge` 强隔离共存）：

- **组合流水线 (`denoise -> sr -> vfi`)**：支持单独开启降噪（SCUNet / FFmpeg `hqdn3d`）、超分（RealESRGAN x2/x4/Anime/General）或 Practical-RIFE v4.25 补帧，或三者一键串联直出 4K 60fps。
- **零拷贝本地选片 + 自动场景识别**：本机大视频免复制直读，调用本地轻量视觉分类自动判断 `anime / real / lowlight_old / screen / general` 并推荐最佳模型。
- **Free / Pro 算力硬隔离**：
  - `🆓 免费模式`：锁定 `T4 GPU`（绝不误扣 Pro），长片自动切分 10s 分片并支持**多账号动态工作窃取并发抢片**、超时领养与断点续跑。
  - `⚡ Pro 付费模式`：支持 `L4 / A100 / T4`（含 `L4 -> T4` 自动降级回退）、云端超时看门狗、CCU 止损红线，以及**完片即停 / 3 分钟热机宽限**双模式。
- **双视频同步对比播放器**：支持卷帘滑块分屏、并排同步对比、按住空格瞬间看原片，以及 `0.25x / 0.5x / 1x` 慢放细看细节。

## 启动与打包

- **安装 / 初始化**：`.\install.ps1`（首次运行创建 `.venv`、检查 FFmpeg、生成快捷方式）
- **无黑框桌面启动**：双击 `run-gui.vbs` 或 `启动 Colab Video Studio.lnk`
- **调试启动 / 停止**：`.\run.ps1` / `.\stop.ps1`
- **干净外发打包**：`.\export-portable.ps1` 生成 `dist/Colab-Video-Studio-Portable.zip`
