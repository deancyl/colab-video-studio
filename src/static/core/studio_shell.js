/* Shared Desktop Studio Shell: Accounts, Free/Pro Isolation, Conflict Guard, Incremental Logs */
(function (global) {
  "use strict";

  const $ = (id) => document.getElementById(id);

  const state = {
    accounts: [],
    runtimes: [],
    mode: "free",
    selectedAccounts: new Set(),
    jobs: [],
    activeJobId: null,
    activeJob: null,
    config: {},
    health: null,
    loginFlowId: "",
    simpleMode: true,
    configOpenInSimple: false,
    dismissedResumeJobId: "",
    lastHealthPollAt: 0,
    logPlainMode: true,
    logAutoScrollPaused: false,
    renderedLogJobId: "",
    renderedLogMode: true,
    renderedLogCount: 0,
    renderedLastLine: "",
    pendingResumeJobId: "",
    reuseWarmJobId: "",
    pollTimer: null,
    listeners: [],
    conflictAction: null,
  };

  async function api(url, opts = {}) {
    const res = await fetch(url, opts);
    let data = null;
    try {
      data = await res.json();
    } catch (_) {
      data = null;
    }
    if (!res.ok) {
      const err = new Error((data && (data.detail || data.error)) || `请求失败 (${res.status})`);
      err.status = res.status;
      err.payload = data;
      throw err;
    }
    return data || {};
  }

  function escapeHtml(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function notifyListeners() {
    for (const fn of state.listeners) {
      try { fn(state); } catch (e) { console.error(e); }
    }
  }

  function translateLogPlain(rawLine) {
    let text = String(rawLine || "");
    if (/RealESRGAN_x4plus_anime_6B/i.test(text)) text += "（解读：动漫线条专属超分模型）";
    else if (/RealESRGAN_x2plus|RealESRGAN_x4plus/i.test(text)) text += "（解读：高精度超分重建模型）";
    else if (/scunet_color_real_psnr/i.test(text)) text += "（解读：AI 智能降噪去颗粒）";
    else if (/rife_v4_25/i.test(text)) text += "（解读：RIFE 光流丝滑补帧）";
    else if (/503|service unavailable/i.test(text)) text += "（解读：Google 免费机房暂满，正在自动退避重抢或接力）";
    else if (/412|too many/i.test(text)) text += "（解读：该账号已有活跃实例，已避让保护防止冲突）";
    else if (/404|not longer active/i.test(text)) text += "（解读：远端实例超时回收，正在换新会话接续断点）";
    return text;
  }

  function renderLogsIncremental(job) {
    const pre = $("jobLogsPre");
    if (!pre) return;
    const logs = (job && Array.isArray(job.logs)) ? job.logs : [];
    const jid = job ? String(job.job_id || "") : "";

    if (!logs.length) {
      if (state.renderedLogCount !== 0 || state.renderedLogJobId !== jid) {
        pre.replaceChildren();
        const empty = document.createElement("div");
        empty.className = "hint";
        empty.textContent = "等待任务日志输出...";
        pre.appendChild(empty);
        state.renderedLogJobId = jid;
        state.renderedLogCount = 0;
        state.renderedLastLine = "";
      }
      return;
    }

    const sel = window.getSelection ? window.getSelection() : null;
    const hasSelInside = Boolean(
      sel && !sel.isCollapsed && sel.anchorNode && pre.contains(sel.anchorNode)
    );
    const wasNearBottom = (pre.scrollHeight - pre.scrollTop - pre.clientHeight) <= 32;

    const resetNeeded =
      state.renderedLogJobId !== jid ||
      state.renderedLogMode !== state.logPlainMode ||
      logs.length < state.renderedLogCount ||
      (state.renderedLogCount > 0 && logs[state.renderedLogCount - 1] !== state.renderedLastLine);

    if (resetNeeded) {
      if (hasSelInside) return;
      pre.replaceChildren();
      state.renderedLogJobId = jid;
      state.renderedLogMode = state.logPlainMode;
      state.renderedLogCount = 0;
    }

    for (let i = state.renderedLogCount; i < logs.length; i += 1) {
      const div = document.createElement("div");
      div.className = "log-line";
      div.textContent = state.logPlainMode ? translateLogPlain(logs[i]) : logs[i];
      pre.appendChild(div);
    }
    state.renderedLogCount = logs.length;
    state.renderedLastLine = logs[logs.length - 1];

    if (!state.logAutoScrollPaused && !hasSelInside && (wasNearBottom || resetNeeded)) {
      pre.scrollTop = pre.scrollHeight;
    }
  }

  function applySimpleModeUI() {
    document.body.classList.toggle("ui-simple", state.simpleMode && !state.configOpenInSimple);
    const toggleBtn = $("btnUiModeToggle");
    if (toggleBtn) {
      toggleBtn.textContent = state.simpleMode ? "极简模式 · 切专业" : "专业模式 · 切极简";
    }
    const bar = $("simpleConfigBar");
    if (bar) bar.hidden = !state.simpleMode;
    const cfgBtn = $("btnToggleSimpleConfig");
    if (cfgBtn) {
      cfgBtn.setAttribute("aria-expanded", String(state.configOpenInSimple));
      cfgBtn.textContent = state.configOpenInSimple ? "收起配置" : "调整配置";
    }
    updateSimpleSummary();
  }

  function updateSimpleSummary() {
    const el = $("simpleConfigSummary");
    if (!el) return;
    const tasks = [];
    if ($("veTaskDenoise")?.checked) tasks.push("降噪");
    if ($("veTaskSr")?.checked) tasks.push(`${$("veScaleSelect")?.value || "2"}x超分`);
    if ($("veTaskVfi")?.checked) {
      const tfps = Number($("veFpsSelect")?.value || 60);
      tasks.push(tfps > 0 ? `${tfps}fps补帧` : "2x补帧");
    }
    const modeTag = state.mode === "free" ? "Free T4 免费模式" : `Pro ${$("gpuSelect")?.value || "L4"} 付费模式`;
    const sceneTxt = $("veSceneSelect")?.selectedOptions?.[0]?.textContent || "自动场景";
    el.textContent = `${modeTag} · ${tasks.join(" + ") || "未选环节"} · ${sceneTxt}`;
  }

  function renderReadiness(health) {
    state.health = health || {};
    const h = state.health;
    const restartB = $("restartBanner");
    if (restartB) restartB.hidden = !Boolean(h.needs_restart);

    const bOk = Boolean(h.bridge && h.bridge.ok);
    const ffOk = Boolean(h.ffmpeg && h.ffmpeg.ok);
    const accOk = state.accounts.some((a) => a.has_token);

    const setPill = (id, text, cls) => {
      const el = $(id);
      if (!el) return;
      el.textContent = text;
      el.className = `pill pro-only-control ${cls || ""}`;
    };
    setPill("bridgePill", bOk ? `Bridge 就绪 (${h.bridge.mode})` : "Bridge 未就绪", bOk ? "free" : "err");
    setPill("ffmpegPill", ffOk ? "FFmpeg 就绪" : "缺少 FFmpeg", ffOk ? "free" : "err");

    if ($("readyAccountDot")) $("readyAccountDot").className = `ready-dot ${accOk ? "ok" : "warn"}`;
    if ($("readyAccountText")) $("readyAccountText").textContent = accOk ? `① Google 账号已绑 (${state.accounts.length}个)` : "① 请先绑定 Google 账号";
    if ($("readyBridgeDot")) $("readyBridgeDot").className = `ready-dot ${bOk ? "ok" : "err"}`;
    if ($("readyBridgeText")) $("readyBridgeText").textContent = bOk ? "② Colab 通道就绪" : "② 请先运行 install.ps1";
    if ($("readyMediaDot")) $("readyMediaDot").className = `ready-dot ${ffOk ? "ok" : "err"}`;
    if ($("readyMediaText")) $("readyMediaText").textContent = ffOk ? "③ FFmpeg & 增强引擎就绪" : "③ 本地缺少 FFmpeg";
    const cliBanner = $("cliVersionBanner");
    if (cliBanner) {
      const outdated = Boolean(h.colab_cli_outdated);
      cliBanner.hidden = !outdated;
      if (outdated && $("cliVersionBannerText")) {
        $("cliVersionBannerText").textContent = `⚠️ 当前 google-colab-cli 为 ${h.colab_cli_version || "旧版"}（要求 >= ${h.colab_cli_min_version || "0.8.1"}），请重新运行 install.ps1 升级以避免连接被拒。`;
      }
    }
    if ($("restartBanner")) {
      $("restartBanner").hidden = !Boolean(h.build_stale ?? h.needs_restart);
    }
  }

  function renderAccounts() {
    const wrap = $("accountList");
    if (!wrap) return;
    wrap.replaceChildren();
    const isFree = state.mode === "free";

    const matching = state.accounts.filter((a) => (isFree ? a.tier !== "pro" : a.tier === "pro"));
    if (state.selectedAccounts.size === 0 && matching.length > 0) {
      if (isFree) matching.forEach((a) => state.selectedAccounts.add(a.account));
      else state.selectedAccounts.add(matching[0].account);
    }

    if (!state.accounts.length) {
      const empty = document.createElement("div");
      empty.className = "hint";
      empty.textContent = "暂无已绑定账号，请点击顶部「+ 绑定账号」。";
      wrap.appendChild(empty);
      return;
    }

    for (const acc of state.accounts) {
      const tier = String(acc.tier || "free").toLowerCase();
      const allowed = isFree ? (tier !== "pro") : (tier === "pro");
      if (!allowed) state.selectedAccounts.delete(acc.account);

      const row = document.createElement("label");
      row.className = `account-item${allowed ? "" : " disabled"}`;
      const left = document.createElement("div");
      left.className = "account-item-left";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.disabled = !allowed;
      cb.checked = allowed && state.selectedAccounts.has(acc.account);
      cb.addEventListener("change", () => {
        if (cb.checked) state.selectedAccounts.add(acc.account);
        else state.selectedAccounts.delete(acc.account);
        notifyListeners();
      });

      const nameSpan = document.createElement("span");
      nameSpan.className = "account-name";
      nameSpan.textContent = acc.account;
      nameSpan.title = acc.email || acc.account;
      left.append(cb, nameSpan);

      const right = document.createElement("div");
      right.className = "account-item-right";
      const badge = document.createElement("span");
      badge.className = `pill ${tier === "pro" ? "pro" : "free"}`;
      const hasActiveRt = Boolean(acc.active_runtimes && acc.active_runtimes.length);
      if (tier === "pro") {
        const ccu = acc.ccu_balance != null ? ` · ${Number(acc.ccu_balance).toFixed(1)} CCU` : "";
        badge.textContent = `PRO${ccu}`;
      } else {
        badge.textContent = hasActiveRt ? "FREE · 运行中" : "FREE";
      }
      right.appendChild(badge);

      if (hasActiveRt) {
        const stopBtn = document.createElement("button");
        stopBtn.type = "button";
        stopBtn.className = "btn xs";
        stopBtn.textContent = "释放";
        stopBtn.title = `立即释放账号 ${acc.account} 的在线云端运行时`;
        stopBtn.addEventListener("click", async (ev) => {
          ev.preventDefault();
          ev.stopPropagation();
          stopBtn.disabled = true;
          try {
            await api("/api/runtimes/stop", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ account: acc.account, stop_all_for_account: true }),
            });
            await refreshAccounts(true);
          } catch (err) {
            alert(`释放失败：${err.message || err}`);
          } finally {
            stopBtn.disabled = false;
          }
        });
        right.appendChild(stopBtn);
      }

      const rmBtn = document.createElement("button");
      rmBtn.type = "button";
      rmBtn.className = "btn xs pro-only-control";
      rmBtn.textContent = "解绑";
      rmBtn.title = `从本地解绑账号 ${acc.account}`;
      rmBtn.addEventListener("click", async (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        if (!window.confirm(`确认解绑 Colab 账号「${acc.account}」吗？`)) return;
        rmBtn.disabled = true;
        try {
          await api("/api/accounts/remove", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ account: acc.account }),
          });
          state.selectedAccounts.delete(acc.account);
          await refreshAccounts(true);
        } catch (err) {
          alert(`解绑失败：${err.message || err}`);
        } finally {
          rmBtn.disabled = false;
        }
      });
      right.appendChild(rmBtn);

      row.append(left, right);
      wrap.appendChild(row);
    }
    renderReadiness(state.health);
  }

  function syncHighMemOption() {
    const gpu = String($("gpuSelect")?.value || "L4").toUpperCase();
    const cb = $("highMemCheck");
    if (!cb) return;
    const singleShape = ["L4", "G4", "H100"].includes(gpu);
    const label = cb.closest("label");
    if (singleShape) {
      cb.checked = false;
      cb.disabled = true;
      if (label) label.title = `${gpu} 自带固定高内存，无需额外勾选（Colab 对 G4/H100 发送 High-RAM 会报错）`;
    } else {
      cb.disabled = false;
      if (label) label.title = "为 T4 / A100 请求高内存机型 (High-RAM)";
    }
  }

  function applyModeUI(newMode) {
    state.mode = newMode === "pro" ? "pro" : "free";
    if ($("modeFree")) $("modeFree").checked = state.mode === "free";
    if ($("modePro")) $("modePro").checked = state.mode === "pro";
    if ($("freePolicyBox")) $("freePolicyBox").hidden = state.mode !== "free";
    if ($("proGpuBox")) $("proGpuBox").hidden = state.mode !== "pro";
    const cap = $("modeNotice");
    if (cap) {
      cap.className = `info-capsule ${state.mode}`;
      cap.textContent = state.mode === "free"
        ? "免费模式隔离：仅勾选 Free 账号并锁死 T4，多号可并行抢片接力，绝不误扣 Pro CCU。"
        : "Pro 模式隔离：支持 L4（失败自动回退 T4）/ A100 高速直出，带 CCU 止损底线与热机监管。";
    }
    state.selectedAccounts.clear();
    renderAccounts();
    updateSimpleSummary();
    notifyListeners();
  }

  async function refreshAccounts(refreshUsage = false) {
    if ($("accountSyncStatus")) $("accountSyncStatus").textContent = "同步中...";
    try {
      const data = await api(`/api/accounts?refresh=${refreshUsage ? "true" : "false"}`);
      state.accounts = Array.isArray(data.accounts) ? data.accounts : [];
      state.runtimes = Array.isArray(data.runtimes) ? data.runtimes : [];
      renderAccounts();
      if ($("accountSyncStatus")) $("accountSyncStatus").textContent = `已同步 ${data.refreshed_at || ""}`;
    } catch (err) {
      if ($("accountSyncStatus")) $("accountSyncStatus").textContent = `失败: ${err.message}`;
    }
  }

  function renderJobCommon(job) {
    state.activeJob = job || null;
    if (!job) return;
    const stMap = {
      running: ["执行中", "free"],
      waiting_gpu: ["排队等卡", "pro"],
      completed: ["已完成", "free"],
      paused: ["已暂停（有断点）", "pro"],
      failed: ["失败（可续跑）", "err"],
      cancelled: ["已停止", ""],
    };
    const [label, cls] = stMap[job.state] || [job.state || "-", ""];
    if ($("jobTitleText")) $("jobTitleText").textContent = job.title || job.job_id;
    if ($("jobMetaText")) {
      const rt = job.active_runtime ? ` · ${job.active_runtime.account}/${job.active_runtime.gpu || job.gpu}` : "";
      $("jobMetaText").textContent = `${String(job.mode || "free").toUpperCase()} · GPU=${job.gpu}${rt} · ${(job.tasks || []).join("+")}`;
    }
    if ($("jobStatePill")) {
      $("jobStatePill").textContent = label;
      $("jobStatePill").className = `pill ${cls}`;
    }
    const pct = Math.max(0, Math.min(100, Number(job.progress || 0)));
    if ($("jobProgressBar")) $("jobProgressBar").value = pct;
    if ($("jobProgressPct")) $("jobProgressPct").textContent = `${pct.toFixed(0)}%`;
    if ($("jobStatusText")) $("jobStatusText").textContent = job.status_text || "-";

    const curStage = Number(job.stage_step || 0);
    document.querySelectorAll("#jobStageStepper .stage-step").forEach((el) => {
      const idx = Number(el.getAttribute("data-stage"));
      el.classList.toggle("done", job.state === "completed" || idx < curStage);
      el.classList.toggle("active", job.state !== "completed" && idx === curStage);
    });

    const isAct = ["running", "waiting_gpu"].includes(job.state);
    if ($("btnCancelJob")) $("btnCancelJob").hidden = !isAct;
    if ($("btnRetryGpuNow")) $("btnRetryGpuNow").hidden = job.state !== "waiting_gpu";
    const hasRt = Boolean(job.active_runtime || (job.warm_lease && job.warm_lease.active));
    if ($("btnReleaseRuntime")) $("btnReleaseRuntime").hidden = !hasRt;

    const wl = job.warm_lease || {};
    const wlBanner = $("warmLeaseBanner");
    if (wlBanner) {
      wlBanner.hidden = !Boolean(wl.active);
      if (wl.active && $("warmLeaseText")) {
        $("warmLeaseText").textContent = `🔥 Pro 热机宽限保活中（${wl.account} · ${wl.gpu || job.gpu} · 剩余 ${wl.remaining_sec || 0}s，可直接增强下一条免冷启）`;
      }
    }
    renderLogsIncremental(job);
  }

  function renderHistory(jobs) {
    const list = $("historyList");
    if (!list) return;
    list.replaceChildren();
    if (!jobs.length) {
      const tip = document.createElement("div");
      tip.className = "hint";
      tip.textContent = "暂无历史增强任务。";
      list.appendChild(tip);
      return;
    }

    let resumableId = "";
    for (const j of jobs) {
      if (!resumableId && j.state === "paused") resumableId = j.job_id;
      const item = document.createElement("div");
      item.className = `history-item${j.job_id === state.activeJobId ? " active" : ""}`;
      const left = document.createElement("div");
      left.style.minWidth = "0";
      const t = document.createElement("div");
      t.style.fontWeight = "600";
      t.style.fontSize = "0.82rem";
      t.textContent = j.title || j.job_id;
      const sub = document.createElement("div");
      sub.className = "hint";
      sub.textContent = `${j.created_at || ""} · ${(j.tasks || []).join("+")} · ${Number(j.progress || 0).toFixed(0)}%`;
      left.append(t, sub);

      const pill = document.createElement("span");
      pill.className = `pill ${j.state === "completed" ? "free" : (j.state === "failed" ? "err" : "")}`;
      pill.textContent = j.state;
      item.append(left, pill);
      item.addEventListener("click", () => {
        state.activeJobId = j.job_id;
        refreshActiveJob();
      });
      list.appendChild(item);
    }

    state.pendingResumeJobId = resumableId;
    const showResume = Boolean(resumableId && resumableId !== state.dismissedResumeJobId);
    if ($("autoResumeBanner")) {
      $("autoResumeBanner").hidden = !showResume;
      if (showResume && $("autoResumeText")) {
        $("autoResumeText").textContent = `🔄 检测到可从断点继续的历史任务（${resumableId}），可直接续跑未完成分片。`;
      }
    }
  }

  async function refreshJobs() {
    try {
      const data = await api("/api/jobs?limit=30");
      state.jobs = Array.isArray(data.jobs) ? data.jobs : [];
      if (!state.activeJobId && state.jobs.length > 0) {
        state.activeJobId = state.jobs[0].job_id;
      }
      renderHistory(state.jobs);
      if (state.activeJobId) {
        await refreshActiveJob();
      }
    } catch (_) {}
  }

  async function refreshActiveJob() {
    if (!state.activeJobId) return;
    try {
      const data = await api(`/api/jobs/${encodeURIComponent(state.activeJobId)}`);
      if (data.job) {
        renderJobCommon(data.job);
        notifyListeners();
      }
    } catch (_) {}
  }

  async function submitWithConflictGuard(submitFn) {
    try {
      return await submitFn({});
    } catch (err) {
      if (err.status !== 409 || !err.payload) throw err;
      const p = err.payload;
      const dlg = $("conflictDialog");
      if (!dlg) throw err;
      $("conflictDialogSummary").textContent = p.detail || "检测到冲突任务。";
      const listEl = $("conflictDialogList");
      listEl.replaceChildren();
      for (const c of (p.conflicts || [])) {
        const line = document.createElement("div");
        line.textContent = `• ${c.account || "任务"}：${c.title || c.job_id} (${c.hardware || "GPU"})`;
        listEl.appendChild(line);
      }
      if ($("btnConflictParallel")) {
        $("btnConflictParallel").hidden = Boolean(p.has_account_overlap);
      }
      return await new Promise((resolve, reject) => {
        state.conflictAction = async (choice) => {
          try {
            if (choice === "cancel") { resolve(null); return; }
            const res = await submitFn(
              choice === "parallel" ? { allow_parallel: true } : { force_interrupt: true }
            );
            resolve(res);
          } catch (e2) { reject(e2); }
        };
        dlg.showModal();
      });
    }
  }

  function wireDialogsAndControls() {
    $("btnUiModeToggle")?.addEventListener("click", () => {
      state.simpleMode = !state.simpleMode;
      state.configOpenInSimple = false;
      applySimpleModeUI();
      api("/api/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ui_simple_mode: state.simpleMode }),
      }).catch(() => {});
    });

    $("btnToggleSimpleConfig")?.addEventListener("click", () => {
      state.configOpenInSimple = !state.configOpenInSimple;
      applySimpleModeUI();
    });

    $("modeFree")?.addEventListener("change", () => {
      applyModeUI("free");
      api("/api/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ preferred_mode: "free" }),
      }).catch(() => {});
    });
    $("modePro")?.addEventListener("change", () => {
      applyModeUI("pro");
      api("/api/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ preferred_mode: "pro" }),
      }).catch(() => {});
    });
    $("gpuSelect")?.addEventListener("change", () => {
      syncHighMemOption();
      updateSimpleSummary();
    });
    syncHighMemOption();
    $("proAutoStopCheck")?.addEventListener("change", (e) => {
      api("/api/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pro_auto_stop: Boolean(e.target.checked) }),
      }).catch(() => {});
    });
    $("proWaitQueueCheck")?.addEventListener("change", (e) => {
      api("/api/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pro_wait_queue: Boolean(e.target.checked) }),
      }).catch(() => {});
    });

    $("btnRefreshAccounts")?.addEventListener("click", () => refreshAccounts(true));
    $("btnPoolRefresh")?.addEventListener("click", () => refreshAccounts(true));
    $("btnStopAllRuntimes")?.addEventListener("click", async () => {
      if (!window.confirm("确认立即释放全部已绑定账号的在线云端运行时以停止计费吗？")) return;
      const btn = $("btnStopAllRuntimes");
      if (btn) btn.disabled = true;
      try {
        const res = await api("/api/runtimes/stop-all", { method: "POST" });
        const cnt = Array.isArray(res.stopped_accounts) ? res.stopped_accounts.length : 0;
        await refreshAccounts(true);
        if (cnt > 0) alert(`已向 ${cnt} 个账号发送释放运行时指令。`);
      } catch (err) {
        alert(`释放全部运行时失败：${err.message || err}`);
      } finally {
        if (btn) btn.disabled = false;
      }
    });
    $("btnRefreshJobs")?.addEventListener("click", refreshJobs);

    $("btnCleanupJobs")?.addEventListener("click", async () => {
      try {
        await api("/api/jobs/cleanup", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ scope: "failed" }),
        });
        await refreshJobs();
      } catch (err) {
        alert(`清理历史记录失败：${err.message || err}`);
      }
    });

    $("btnOpenOutputs")?.addEventListener("click", () => api("/api/system/open-folder", {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({}),
    }).catch(() => {}));

    const doShutdown = () => api("/api/system/shutdown", { method: "POST" }).catch(() => {});
    $("btnShutdown")?.addEventListener("click", doShutdown);
    $("btnBannerShutdown")?.addEventListener("click", doShutdown);

    $("btnCancelJob")?.addEventListener("click", async () => {
      if (!state.activeJobId) return;
      try {
        await api(`/api/jobs/${encodeURIComponent(state.activeJobId)}/cancel`, { method: "POST" });
        await refreshActiveJob();
      } catch (err) {
        alert(`停止任务失败：${err.message || err}`);
      }
    });

    $("btnRetryGpuNow")?.addEventListener("click", async () => {
      if (!state.activeJobId) return;
      try {
        await api(`/api/jobs/${encodeURIComponent(state.activeJobId)}/retry-now`, { method: "POST" });
      } catch (err) {
        alert(`立即重抢失败：${err.message || err}`);
      }
    });

    const releaseRt = async () => {
      if (!state.activeJobId) return;
      try {
        await api(`/api/jobs/${encodeURIComponent(state.activeJobId)}/release`, { method: "POST" });
        await refreshActiveJob();
      } catch (err) {
        alert(`释放运行时失败：${err.message || err}`);
      }
    };
    $("btnReleaseRuntime")?.addEventListener("click", releaseRt);
    $("btnReleaseWarmLease")?.addEventListener("click", releaseRt);

    $("btnReuseWarmLease")?.addEventListener("click", () => {
      const job = state.activeJob;
      if (!state.activeJobId || !job) return;
      const wl = job.warm_lease || {};
      if (state.mode !== "pro") {
        applyModeUI("pro");
      }
      if (wl.account) {
        state.selectedAccounts.clear();
        state.selectedAccounts.add(wl.account);
        renderAccounts();
      }
      if (wl.gpu && $("gpuSelect")) {
        $("gpuSelect").value = wl.gpu;
        updateSimpleSummary();
      }
      state.reuseWarmJobId = state.activeJobId;
      notifyListeners();
      $("veRoot")?.scrollIntoView({ behavior: "smooth" });
    });

    $("btnAutoResumeNow")?.addEventListener("click", async () => {
      if (!state.pendingResumeJobId) return;
      try {
        await submitWithConflictGuard((extra) =>
          api(`/api/jobs/${encodeURIComponent(state.pendingResumeJobId)}/resume`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(extra),
          })
        );
        state.activeJobId = state.pendingResumeJobId;
        await refreshJobs();
      } catch (err) {
        alert(`断点续跑失败：${err.message || err}`);
      }
    });
    $("btnAutoResumeDismiss")?.addEventListener("click", () => {
      state.dismissedResumeJobId = state.pendingResumeJobId;
      if ($("autoResumeBanner")) $("autoResumeBanner").hidden = true;
    });

    $("btnToggleLogMode")?.addEventListener("click", () => {
      state.logPlainMode = !state.logPlainMode;
      $("btnToggleLogMode").textContent = state.logPlainMode ? "当前：大白话（切原始）" : "当前：原始日志（切大白话）";
      renderLogsIncremental(state.activeJob);
    });
    $("btnToggleLogScroll")?.addEventListener("click", () => {
      state.logAutoScrollPaused = !state.logAutoScrollPaused;
      $("btnToggleLogScroll").textContent = state.logAutoScrollPaused ? "恢复自动滚底" : "暂停自动滚底";
      if ($("logScrollHint")) $("logScrollHint").textContent = state.logAutoScrollPaused ? "已锁定滚屏位置" : "";
    });
    $("btnCopyLogs")?.addEventListener("click", async () => {
      const logs = (state.activeJob && state.activeJob.logs) ? state.activeJob.logs.join("\n") : "";
      if (logs && navigator.clipboard) {
        await navigator.clipboard.writeText(logs);
        $("btnCopyLogs").textContent = "已复制!";
        setTimeout(() => { $("btnCopyLogs").textContent = "一键复制全部日志"; }, 1200);
      }
    });

    // Login dialog (native <dialog> best practices: returnValue reset on close)
    const loginDlg = $("loginDialog");
    loginDlg?.addEventListener("close", () => { loginDlg.returnValue = ""; });
    $("btnAddAccount")?.addEventListener("click", () => loginDlg?.showModal());
    $("btnLoginClose")?.addEventListener("click", () => loginDlg?.close("cancel"));
    $("btnLoginStart")?.addEventListener("click", async () => {
      const statusEl = $("loginStatus");
      if (statusEl) {
        statusEl.hidden = false;
        statusEl.textContent = "正在生成 Google 授权链接...";
      }
      try {
        const res = await api("/api/accounts/login/start", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ account_hint: $("loginHintInput").value.trim() || null }),
        });
        state.loginFlowId = res.data?.flow_id || "";
        $("loginUrlBox").hidden = false;
        $("loginAuthUrl").href = res.data?.auth_url || "#";
        if (statusEl) statusEl.textContent = "已生成授权链接，请点击上方链接登录并粘贴回调地址或授权码。";
      } catch (err) {
        if (statusEl) statusEl.textContent = `生成授权链接失败：${err.message || err}`;
        else alert(`生成授权链接失败：${err.message || err}`);
      }
    });
    $("btnLoginFinish")?.addEventListener("click", async () => {
      const statusEl = $("loginStatus");
      statusEl.hidden = false;
      statusEl.textContent = "正在校验授权...";
      try {
        await api("/api/accounts/login/finish", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            flow_id: state.loginFlowId,
            code: $("loginCodeInput").value.trim(),
            account: $("loginHintInput").value.trim() || null,
          }),
        });
        statusEl.textContent = "绑定成功!";
        await refreshAccounts(true);
        loginDlg?.close("done");
      } catch (err) {
        statusEl.textContent = `绑定失败: ${err.message}`;
      }
    });

    const confDlg = $("conflictDialog");
    confDlg?.addEventListener("close", () => {
      const rv = confDlg.returnValue;
      confDlg.returnValue = "";
      if (!rv && state.conflictAction) {
        const fn = state.conflictAction;
        state.conflictAction = null;
        fn("cancel");
      }
    });
    const runConf = (choice) => {
      const fn = state.conflictAction;
      state.conflictAction = null;
      confDlg?.close(choice);
      if (fn) fn(choice);
    };
    $("btnConflictCancel")?.addEventListener("click", () => runConf("cancel"));
    $("btnConflictParallel")?.addEventListener("click", () => runConf("parallel"));
    $("btnConflictConfirm")?.addEventListener("click", () => runConf("interrupt"));
  }

  async function init() {
    wireDialogsAndControls();
    try {
      const [healthRes, cfgRes] = await Promise.all([api("/api/health"), api("/api/config")]);
      state.config = cfgRes.config || {};
      if (typeof state.config.ui_simple_mode === "boolean") state.simpleMode = state.config.ui_simple_mode;
      if ($("proAutoStopCheck")) $("proAutoStopCheck").checked = Boolean(state.config.pro_auto_stop);
      if ($("proWaitQueueCheck")) $("proWaitQueueCheck").checked = Boolean(state.config.pro_wait_queue);
      applySimpleModeUI();
      renderReadiness(healthRes);
      state.lastHealthPollAt = Date.now();
    } catch (_) {}
    await refreshAccounts(false);
    if (state.config.preferred_mode === "pro" || state.config.preferred_mode === "free") {
      applyModeUI(state.config.preferred_mode);
    }
    await refreshJobs();

    const pollOnce = async () => {
      try {
        const now = Date.now();
        if (now - state.lastHealthPollAt >= 15000) {
          state.lastHealthPollAt = now;
          const h = await api("/api/health");
          renderReadiness(h);
        }
        await refreshJobs();
      } catch (_) {}
      const hasActive = state.jobs.some((j) => ["running", "waiting_gpu", "awaiting_action"].includes(j.state))
        || Boolean(state.activeJob && state.activeJob.warm_lease && state.activeJob.warm_lease.active);
      state.pollTimer = setTimeout(pollOnce, hasActive ? 2500 : 5000);
    };
    state.pollTimer = setTimeout(pollOnce, 2500);
  }

  global.ColabStudioShell = {
    state,
    api,
    escapeHtml,
    updateSimpleSummary,
    getComputeSelection() {
      const tiers = {};
      for (const a of state.accounts) tiers[a.account] = a.tier || "free";
      return {
        mode: state.mode,
        accounts: Array.from(state.selectedAccounts),
        account_tiers: tiers,
        gpu: $("gpuSelect")?.value || "L4",
        high_mem: Boolean($("highMemCheck")?.checked),
        wait_policy: $("waitPolicySelect")?.value || "balanced_15m",
        min_ccu_guard: Number($("minCcuGuardInput")?.value || 15),
        pro_auto_stop: Boolean($("proAutoStopCheck")?.checked),
        pro_wait_timeout_sec: Boolean($("proWaitQueueCheck")?.checked) ? 1800 : 0,
        reuse_warm_job_id: state.reuseWarmJobId || "",
      };
    },
    setActiveJobId(jid) {
      state.activeJobId = jid;
      state.reuseWarmJobId = "";
      refreshJobs();
    },
    onStateChange(fn) { state.listeners.push(fn); },
    submitWithConflictGuard,
    init,
  };

  document.addEventListener("DOMContentLoaded", init);
})(window);
