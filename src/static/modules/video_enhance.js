/* Pluggable Video Enhance Module: Probe, Composable Tasks, Chunk Progress, Dual-Video Compare */
(function (global) {
  "use strict";

  const $ = (id) => document.getElementById(id);

  const veState = {
    queuedItems: [],
    compareMode: "split",
    compareItemIdx: 0,
    compareJobId: "",
    playbackRate: 1.0,
    isPlaying: false,
    syncingSeek: false,
    peekingBefore: false,
    savedSplitPct: 50,
  };

  function getShell() {
    return global.ColabStudioShell;
  }

  function syncRangeCss(el) {
    if (!el) return;
    el.style.setProperty("--attr-min", el.min || "0");
    el.style.setProperty("--attr-max", el.max || "100");
    el.style.setProperty("--control-value", el.value || "0");
  }

  function collectParams() {
    const tasks = [];
    if ($("veTaskDenoise")?.checked) tasks.push("denoise");
    if ($("veTaskSr")?.checked) tasks.push("sr");
    if ($("veTaskVfi")?.checked) tasks.push("vfi");
    const fpsRaw = Number($("veFpsSelect")?.value || 60);
    return {
      tasks,
      scene: $("veSceneSelect")?.value || "auto",
      quality: $("veQualitySelect")?.value || "balanced",
      scale: Number($("veScaleSelect")?.value || 2),
      sr_model: $("veSrModelSelect")?.value || "",
      denoise_backend: $("veDenoiseSelect")?.value || "auto",
      vfi_mult: 2,
      target_fps: fpsRaw > 0 ? fpsRaw : null,
      codec: $("veCodecSelect")?.value || "h264",
      crf: Number($("veCrfInput")?.value || 18),
      keep_audio: Boolean($("veKeepAudioCheck")?.checked),
      chunk_sec: Number($("veChunkSecInput")?.value || 10),
      force_chunk: Boolean($("veForceChunkCheck")?.checked),
    };
  }

  function renderQueue() {
    const list = $("veQueueList");
    const shell = getShell();
    if (!list) return;
    list.replaceChildren();

    const params = collectParams();
    for (let i = 0; i < veState.queuedItems.length; i += 1) {
      const it = veState.queuedItems[i];
      const m = it.media || {};
      const sc = it.scene || {};
      const md = it.models || {};
      const row = document.createElement("div");
      row.className = "ve-queue-item";

      const main = document.createElement("div");
      main.className = "ve-queue-main";
      const name = document.createElement("div");
      name.className = "ve-queue-name";
      name.textContent = it.filename;

      const modelParts = [];
      if (md.denoise_model) modelParts.push(`降噪:${md.denoise_model}`);
      if (md.sr_model) modelParts.push(`超分:${md.sr_model}`);
      if (md.vfi_model) modelParts.push(`补帧:${md.vfi_model}`);

      const meta = document.createElement("div");
      meta.className = "ve-queue-meta";
      meta.textContent = `${m.width || "?"}×${m.height || "?"} · ${m.fps || "?"}fps · ${Number(m.duration_sec || 0).toFixed(1)}s · 场景=${sc.effective_scene || "general"} (${modelParts.join(" / ") || "-"})`;

      main.append(name, meta);
      const rm = document.createElement("button");
      rm.type = "button";
      rm.className = "btn xs danger";
      rm.textContent = "移除";
      rm.addEventListener("click", () => {
        veState.queuedItems.splice(i, 1);
        renderQueue();
      });
      row.append(main, rm);
      list.appendChild(row);
    }

    const sel = shell ? shell.getComputeSelection() : { accounts: [], reuse_warm_job_id: "" };
    const startBtn = $("veBtnStart");
    const summaryEl = $("vePreflightSummary");
    const canStart = veState.queuedItems.length > 0 && params.tasks.length > 0 && sel.accounts.length > 0;
    if (startBtn) startBtn.disabled = !canStart;

    if (summaryEl) {
      if (!veState.queuedItems.length) {
        summaryEl.textContent = "尚未添加视频，请先从电脑选取或拖拽导入。";
      } else if (!params.tasks.length) {
        summaryEl.textContent = "请至少勾选 1 个增强环节（降噪 / 超分 / 补帧）。";
      } else if (!sel.accounts.length) {
        summaryEl.textContent = "请在左侧至少勾选 1 个可用的 Colab 账号。";
      } else {
        const warmTag = sel.reuse_warm_job_id ? "（🔥 将复用现有 Pro 热机免冷启）" : "";
        summaryEl.textContent = `已就绪 ${veState.queuedItems.length} 个视频 · ${sel.mode.toUpperCase()} 池 ${sel.accounts.length} 号并发/执行${warmTag}`;
      }
    }
  }

  async function probePaths(paths) {
    const shell = getShell();
    const p = collectParams();
    const res = await shell.api("/api/video-enhance/probe-local", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        paths,
        tasks: p.tasks.join(",") || "denoise,sr,vfi",
        scene: p.scene,
        scale: p.scale,
        quality: p.quality,
        vfi_mult: p.vfi_mult,
        target_fps: p.target_fps,
      }),
    });
    if (Array.isArray(res.items)) {
      const byPath = new Set(veState.queuedItems.map((x) => x.path));
      for (const it of res.items) {
        if (!byPath.has(it.path)) veState.queuedItems.push(it);
      }
      renderQueue();
    }
  }

  async function uploadFiles(fileList) {
    const shell = getShell();
    const form = new FormData();
    for (const f of fileList) form.append("files", f);
    try {
      const res = await shell.api("/api/video-enhance/upload", { method: "POST", body: form });
      if (Array.isArray(res.items)) {
        veState.queuedItems.push(...res.items);
        renderQueue();
      }
    } catch (err) {
      alert(`导入视频失败：${err.message || err}`);
    }
  }

  async function refreshQueueRecommendations() {
    if (!veState.queuedItems.length) {
      renderQueue();
      return;
    }
    const shell = getShell();
    const p = collectParams();
    try {
      const res = await shell.api("/api/video-enhance/probe-local", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          paths: veState.queuedItems.map((x) => x.path),
          tasks: p.tasks.join(",") || "denoise,sr,vfi",
          scene: p.scene,
          scale: p.scale,
          quality: p.quality,
          vfi_mult: p.vfi_mult,
          target_fps: p.target_fps,
        }),
      });
      if (Array.isArray(res.items)) veState.queuedItems = res.items;
    } catch (_) {}
    renderQueue();
  }

  function renderJobDetails(job) {
    const accGrid = $("veAccountGrid");
    const chunkGrid = $("veChunkGrid");
    const outActions = $("veOutputActions");
    const resumeBtn = $("veBtnResumeJob");

    if (!job) {
      if (accGrid) accGrid.hidden = true;
      if (chunkGrid) chunkGrid.hidden = true;
      if (outActions) outActions.hidden = true;
      return;
    }

    const accStates = Object.values(job.account_states || {});
    if (accGrid) {
      accGrid.hidden = accStates.length === 0;
      accGrid.replaceChildren();
      for (const a of accStates) {
        const card = document.createElement("div");
        card.className = "ve-acc-card";
        card.textContent = `${a.account} · ${a.status || a.state} (完成 ${a.chunks_done || 0} 片)`;
        accGrid.appendChild(card);
      }
    }

    const chunks = Array.isArray(job.chunks_overview) ? job.chunks_overview : [];
    if (chunkGrid) {
      chunkGrid.hidden = chunks.length === 0;
      chunkGrid.replaceChildren();
      for (const c of chunks) {
        const cell = document.createElement("div");
        cell.className = `ve-chunk-cell ${c.status === "done" ? "done" : (c.status === "running" ? "running" : "")}`;
        cell.textContent = `${c.chunk_id} · ${c.status === "done" ? "100%" : `${Number(c.progress_pct || 0).toFixed(0)}%`} ${c.account ? `(${c.account})` : ""}`;
        chunkGrid.appendChild(cell);
      }
    }

    if (outActions) {
      outActions.hidden = false;
      if (resumeBtn) resumeBtn.hidden = !["paused", "failed", "cancelled"].includes(job.state);
    }

    const completedItems = (job.items || []).filter((it) => it.state === "completed" && it.output_stream_url);
    const cmpCard = $("veCompareCard");
    if (cmpCard) {
      if (completedItems.length > 0) {
        cmpCard.hidden = false;
        const jobTag = `${job.job_id}:${completedItems.length}`;
        if (veState.compareJobId !== jobTag) {
          veState.compareJobId = jobTag;
          veState.compareItemIdx = 0;
          loadCompareItem(job, 0);
        }
      } else {
        cmpCard.hidden = true;
        veState.compareJobId = "";
      }
    }
  }

  function applySplitPosition(pct) {
    const clamped = Math.max(0, Math.min(100, Number(pct)));
    const layer = $("veBeforeClipLayer");
    const div = $("veDividerLine");
    const slider = $("veCompareSlider");
    if (layer) layer.style.clipPath = `inset(0 ${100 - clamped}% 0 0)`;
    if (div) div.style.left = `${clamped}%`;
    if (slider) {
      slider.value = String(clamped);
      syncRangeCss(slider);
    }
  }

  function getCompareVideos() {
    if (veState.compareMode === "side") {
      return [$("veVideoBeforeSide"), $("veVideoAfterSide")];
    }
    return [$("veVideoBefore"), $("veVideoAfter")];
  }

  function loadCompareItem(job, itemIdx) {
    const items = (job.items || []).filter((it) => it.output_stream_url);
    if (!items.length) return;
    const it = items[Math.min(itemIdx, items.length - 1)];
    const realIdx = (job.items || []).indexOf(it);
    veState.compareItemIdx = realIdx >= 0 ? realIdx : 0;

    const batchBar = $("veBatchSwitchBar");
    if (batchBar) {
      batchBar.hidden = items.length <= 1;
      batchBar.replaceChildren();
      items.forEach((bIt, idx) => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `btn xs${idx === itemIdx ? " active" : ""}`;
        btn.textContent = bIt.filename;
        btn.addEventListener("click", () => loadCompareItem(job, idx));
        batchBar.appendChild(btn);
      });
    }

    const srcUrl = it.source_stream_url;
    const outUrl = it.output_stream_url;
    [$("veVideoBefore"), $("veVideoBeforeSide")].forEach((v) => { if (v) v.src = srcUrl; });
    [$("veVideoAfter"), $("veVideoAfterSide")].forEach((v) => { if (v) v.src = outUrl; });

    const sm = it.media || {};
    const om = it.output_media || {};
    if ($("veCompareMeta")) {
      $("veCompareMeta").textContent = `${it.filename}：${sm.width || "?"}×${sm.height || "?"} @ ${sm.fps || "?"}fps → ${om.width || "?"}×${om.height || "?"} @ ${om.fps || "?"}fps`;
    }
    if ($("veBtnDownloadOut")) {
      $("veBtnDownloadOut").href = `${it.output_url}?download=true`;
    }
    veState.isPlaying = false;
    if ($("veBtnPlayToggle")) $("veBtnPlayToggle").textContent = "▶ 同步播放";
    applySplitPosition(veState.savedSplitPct);
  }

  function wireComparePlayer() {
    const slider = $("veCompareSlider");
    const seek = $("veSeekSlider");
    syncRangeCss(slider);
    syncRangeCss(seek);

    slider?.addEventListener("input", () => {
      veState.savedSplitPct = Number(slider.value);
      applySplitPosition(veState.savedSplitPct);
    });

    document.querySelectorAll(".ve-cmp-mode").forEach((btn) => {
      btn.addEventListener("click", () => {
        veState.compareMode = btn.getAttribute("data-cmp-mode") || "split";
        document.querySelectorAll(".ve-cmp-mode").forEach((b) => b.classList.toggle("active", b === btn));
        $("veStageSplit").hidden = veState.compareMode !== "split";
        $("veStageSide").hidden = veState.compareMode !== "side";
        $("veSplitSliderRow").hidden = veState.compareMode !== "split";
        const [b0, a0] = [$("veVideoBefore"), $("veVideoAfter")];
        const [b1, a1] = [$("veVideoBeforeSide"), $("veVideoAfterSide")];
        const t = (b0 && b0.currentTime) || (b1 && b1.currentTime) || 0;
        [b0, a0, b1, a1].forEach((v) => { if (v) { v.pause(); v.currentTime = t; } });
        veState.isPlaying = false;
        $("veBtnPlayToggle").textContent = "▶ 同步播放";
      });
    });

    document.querySelectorAll(".ve-speed-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const rate = Number(btn.getAttribute("data-rate") || 1);
        veState.playbackRate = rate;
        document.querySelectorAll(".ve-speed-btn").forEach((b) => b.classList.toggle("active", b === btn));
        [$("veVideoBefore"), $("veVideoAfter"), $("veVideoBeforeSide"), $("veVideoAfterSide")].forEach((v) => {
          if (v) v.playbackRate = rate;
        });
      });
    });

    $("veBtnPlayToggle")?.addEventListener("click", () => {
      const [vb, va] = getCompareVideos();
      if (!vb || !va) return;
      if (veState.isPlaying) {
        vb.pause(); va.pause();
        veState.isPlaying = false;
        $("veBtnPlayToggle").textContent = "▶ 同步播放";
      } else {
        va.currentTime = vb.currentTime;
        vb.playbackRate = veState.playbackRate;
        va.playbackRate = veState.playbackRate;
        vb.play().catch(() => {});
        va.play().catch(() => {});
        veState.isPlaying = true;
        $("veBtnPlayToggle").textContent = "⏸ 暂停";
      }
    });

    const masterVideo = $("veVideoAfter");
    masterVideo?.addEventListener("timeupdate", () => {
      if (veState.syncingSeek || !masterVideo.duration) return;
      const pct = (masterVideo.currentTime / masterVideo.duration) * 100;
      if (seek) {
        seek.value = String(pct);
        syncRangeCss(seek);
      }
      const fmt = (s) => `${String(Math.floor(s / 60)).padStart(2, "0")}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
      if ($("veTimeLabel")) $("veTimeLabel").textContent = `${fmt(masterVideo.currentTime)} / ${fmt(masterVideo.duration)}`;
      const vb = $("veVideoBefore");
      if (vb && Math.abs(vb.currentTime - masterVideo.currentTime) > 0.12) {
        vb.currentTime = masterVideo.currentTime;
      }
    });

    $("veVideoAfterSide")?.addEventListener("timeupdate", () => {
      if (veState.compareMode !== "side") return;
      const va = $("veVideoAfterSide");
      const vb = $("veVideoBeforeSide");
      if (!va || !va.duration) return;
      if (seek) {
        seek.value = String((va.currentTime / va.duration) * 100);
        syncRangeCss(seek);
      }
      if (vb && Math.abs(vb.currentTime - va.currentTime) > 0.12) vb.currentTime = va.currentTime;
    });

    const onEnded = () => {
      const [vb, va] = getCompareVideos();
      if (vb) vb.pause();
      if (va) va.pause();
      veState.isPlaying = false;
      if ($("veBtnPlayToggle")) $("veBtnPlayToggle").textContent = "▶ 同步播放";
    };
    $("veVideoAfter")?.addEventListener("ended", onEnded);
    $("veVideoAfterSide")?.addEventListener("ended", onEnded);

    seek?.addEventListener("input", () => {
      syncRangeCss(seek);
      const [vb, va] = getCompareVideos();
      if (!vb || !va || !va.duration) return;
      veState.syncingSeek = true;
      const targetT = (Number(seek.value) / 100) * va.duration;
      vb.currentTime = targetT;
      va.currentTime = targetT;
      setTimeout(() => { veState.syncingSeek = false; }, 60);
    });

    const startPeek = () => {
      if (veState.peekingBefore || veState.compareMode !== "split") return;
      veState.peekingBefore = true;
      applySplitPosition(100);
    };
    const endPeek = () => {
      if (!veState.peekingBefore) return;
      veState.peekingBefore = false;
      applySplitPosition(veState.savedSplitPct);
    };
    $("veBtnHoldBefore")?.addEventListener("pointerdown", startPeek);
    $("veBtnHoldBefore")?.addEventListener("pointerup", endPeek);
    $("veBtnHoldBefore")?.addEventListener("pointerleave", endPeek);
    document.addEventListener("keydown", (e) => {
      if (
        e.code === "Space" &&
        !$("veCompareCard")?.hidden &&
        !document.querySelector("dialog[open]") &&
        !["INPUT", "SELECT", "TEXTAREA"].includes(document.activeElement?.tagName)
      ) {
        e.preventDefault();
        startPeek();
      }
    });
    document.addEventListener("keyup", (e) => {
      if (e.code === "Space" && veState.peekingBefore) endPeek();
    });
  }

  function wireControls() {
    const shell = getShell();
    shell.onStateChange((shState) => {
      renderQueue();
      renderJobDetails(shState.activeJob);
    });

    $("veBtnPickLocal")?.addEventListener("click", async () => {
      try {
        const res = await shell.api("/api/video-enhance/pick-local", { method: "POST" });
        if (res.ok && Array.isArray(res.paths) && res.paths.length > 0) {
          await probePaths(res.paths);
        }
      } catch (err) {
        alert(err.message);
      }
    });

    $("veFileInput")?.addEventListener("change", async (e) => {
      const files = Array.from(e.target.files || []);
      if (files.length) await uploadFiles(files);
      e.target.value = "";
    });

    const dz = $("veDropzone");
    dz?.addEventListener("click", () => $("veBtnPickLocal")?.click());
    dz?.addEventListener("dragover", (e) => { e.preventDefault(); dz.classList.add("dragover"); });
    dz?.addEventListener("dragleave", () => dz.classList.remove("dragover"));
    dz?.addEventListener("drop", async (e) => {
      e.preventDefault();
      dz.classList.remove("dragover");
      const files = Array.from(e.dataTransfer?.files || []);
      if (files.length) await uploadFiles(files);
    });

    document.querySelectorAll(".ve-preset-chip").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".ve-scenario-card").forEach((c) => c.classList.remove("active"));
        btn.classList.add("active");
        const set = new Set((btn.getAttribute("data-tasks") || "").split(",").filter(Boolean));
        if ($("veTaskDenoise")) $("veTaskDenoise").checked = set.has("denoise");
        if ($("veTaskSr")) $("veTaskSr").checked = set.has("sr");
        if ($("veTaskVfi")) $("veTaskVfi").checked = set.has("vfi");
        const sc = btn.getAttribute("data-scene");
        if (sc && $("veSceneSelect")) $("veSceneSelect").value = sc;
        const scl = btn.getAttribute("data-scale");
        if (scl && $("veScaleSelect")) $("veScaleSelect").value = scl;
        const fps = btn.getAttribute("data-fps");
        if (fps && $("veFpsSelect")) $("veFpsSelect").value = fps;
        const qual = btn.getAttribute("data-quality");
        if (qual && $("veQualitySelect")) $("veQualitySelect").value = qual;
        shell.state.formDirty = false;
        shell.updateSimpleSummary();
        refreshQueueRecommendations();
      });
    });

    ["veTaskDenoise", "veTaskSr", "veTaskVfi", "veSceneSelect", "veQualitySelect", "veScaleSelect", "veFpsSelect"].forEach((id) => {
      $(id)?.addEventListener("change", () => {
        shell.updateSimpleSummary();
        refreshQueueRecommendations();
      });
    });

    $("veBtnStart")?.addEventListener("click", async () => {
      const sel = shell.getComputeSelection();
      const params = collectParams();
      if (!veState.queuedItems.length || !params.tasks.length || !sel.accounts.length) return;
      $("veBtnStart").disabled = true;
      try {
        const res = await shell.submitWithConflictGuard((extra) =>
          shell.api("/api/jobs", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              sources: veState.queuedItems.map((it) => ({ path: it.path, source_job_id: it.source_job_id || null })),
              ...sel,
              ...params,
              ...extra,
            }),
          })
        );
        if (res && res.job) {
          shell.setActiveJobId(res.job.job_id);
        }
      } catch (err) {
        alert(err.message);
      } finally {
        renderQueue();
      }
    });

    $("veBtnOpenJobFolder")?.addEventListener("click", async () => {
      const job = shell.state.activeJob;
      if (!job) return;
      const firstOut = (job.outputs && job.outputs[0] && job.outputs[0].path) || "";
      await shell.api("/api/system/open-folder", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: firstOut }),
      }).catch(() => {});
    });

    $("veBtnResumeJob")?.addEventListener("click", async () => {
      const job = shell.state.activeJob;
      if (!job) return;
      const sel = shell.getComputeSelection();
      const sameMode = String(job.mode || "free").toLowerCase() === String(sel.mode || "free").toLowerCase();
      const bodyBase = sameMode
        ? { accounts: sel.accounts, account_tiers: sel.account_tiers, wait_policy: sel.wait_policy }
        : { wait_policy: sel.wait_policy };
      try {
        await shell.submitWithConflictGuard((extra) =>
          shell.api(`/api/jobs/${encodeURIComponent(job.job_id)}/resume`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ ...bodyBase, ...extra }),
          })
        );
        shell.setActiveJobId(job.job_id);
      } catch (err) {
        alert(`断点续跑失败：${err.message || err}`);
      }
    });

    wireComparePlayer();
    shell.api("/api/video-enhance/catalog").then((cat) => {
      const pill = $("enginePill");
      if (pill && cat && cat.engine) {
        pill.textContent = cat.engine.ok ? `增强引擎就绪 (${cat.engine.mode})` : "增强引擎未就绪";
        pill.className = `pill pro-only-control ${cat.engine.ok ? "free" : "err"}`;
      }
    }).catch(() => {});
  }

  global.ColabStudioModules = global.ColabStudioModules || {};
  global.ColabStudioModules.videoEnhance = { veState, init: wireControls };
  document.addEventListener("DOMContentLoaded", wireControls);
})(window);
