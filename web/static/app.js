/* mt-pipeline v0.2 前端控制逻辑：marked+DOMPurify 渲染、SSE 局部推流、多轮续聊与双闸门交互 */

const STATUS_LABEL = {
  QUEUED: '排队中',
  INTAKE: '接单中',
  ANALYZING: '方案分析中',
  WAIT_PLAN_APPROVAL: '待审方案 (闸门A)',
  IMPLEMENTING: '编码实现中',
  BUILDING_TESTING: '构建单测门禁中',
  SELFTESTING: '本地自测中',
  WAIT_MANUAL_SELFTEST: '待人工本地自测',
  REVIEWING: '独立审查中',
  WAIT_REVIEW_DECISION: '审查阻断待决策',
  DRAFTING_MR: '起草MR中',
  WAIT_MR_APPROVAL: '待审交付 (闸门B)',
  DELIVERING: '执行交付中',
  DELIVERED: '已交付',
  FAILED: '已中断阻塞',
  CANCELLED: '已取消',
};

const WAIT_STATUSES = [
  'WAIT_PLAN_APPROVAL',
  'WAIT_MANUAL_SELFTEST',
  'WAIT_REVIEW_DECISION',
  'WAIT_MR_APPROVAL',
];

const RUN_STATUSES = [
  'INTAKE',
  'ANALYZING',
  'IMPLEMENTING',
  'BUILDING_TESTING',
  'SELFTESTING',
  'REVIEWING',
  'DRAFTING_MR',
  'DELIVERING',
];

const STEPS = [
  {
    key: 'intake',
    label: '1.接单',
    short: '拉禅道 · 锁独立仓库 · 建任务目录',
    mode: '只读 · 不改代码',
    desc: '拉取禅道 Task/Bug 详情与附件，自动分配并锁定空闲干净的独立仓库槽位，初始化 ~/agent-workspace 任务目录与 zentao.md。',
    canRetry: true,
  },
  {
    key: 'analyze',
    label: '2.方案',
    short: '只读扫库 · 写 plan.md · 拆分问题（停闸门A）',
    mode: '只读 · 停在闸门 A',
    desc: '只读扫描仓库代码，输出大白话摘要、改动范围与「技术待你定 / 业务问产品」清单到 docs/plan.md，自动匹配钉钉项目表产品/测试同事，停在闸门 A 等你确认。',
    canRetry: true,
  },
  {
    key: 'implement',
    label: '3.编码',
    short: '切开发分支 · 按方案编码写单测',
    mode: '修改代码 · 自动衔接构建单测',
    desc: '从最新 origin/master 切出规范开发分支（或沿用已有分支），严格按已批准的 docs/plan.md 修改代码、补充单元测试，并输出编码报告。',
    canRetry: true,
  },
  {
    key: 'build_test',
    label: '4.构建单测',
    short: '串行 BUILD 锁编译与单测硬门禁',
    mode: '硬门禁 · 失败自动修最多2轮',
    desc: '通过全局 build-queue.sh 串行锁执行真实编译与单测，校验 Surefire 测试数 > 0；若失败会自动把报错喂回原编码会话修复（最多 2 轮）。',
    canRetry: true,
  },
  {
    key: 'selftest',
    label: '5.自测',
    short: '按自测模式联调或人工核验',
    mode: '按自测模式执行',
    desc: '按设定模式执行验证：unit_only 仅靠编译单测放行；auto_local 受管启本地服务联调；manual_local 暂停等你人工本地验证并填证据后放行。',
    canRetry: true,
  },
  {
    key: 'review',
    label: '6.审查',
    short: '独立引擎审 diff · 查 P0 风险',
    mode: '只读 · 独立引擎（默认 agy）',
    desc: '切换独立审查引擎基于真实 git diff 审查代码正确性、事务、SQL、并发与回归风险；若检出 P0 / NEEDS_FIX 阻断项则暂停等你决策。',
    canRetry: true,
  },
  {
    key: 'draft_mr',
    label: '7.MR草稿',
    short: '起草 Commit/MR/禅道备注 + dry-run（停闸门B）',
    mode: '只读预检 · 停在闸门 B',
    desc: '汇总编码、自测与审查结论，自动生成 Commit 信息、MR 标题/描述、禅道纯文本备注，并执行 mr-create.sh --dry-run 预检，停在闸门 B 等你批准。',
    canRetry: true,
  },
  {
    key: 'deliver',
    label: '8.交付',
    short: '执行 mr-create.sh 提交建 MR 写禅道',
    mode: '外部写操作 · 仅闸门 B 确认触发',
    desc: '仅在你于闸门 B 勾选要提交的文件并二次确认后，调用 mr-create.sh 完成 git add、commit、push、建 dev/master MR 与回写禅道备注。',
    canRetry: false,
  },
];

const STEP_MAP = Object.fromEntries(STEPS.map(s => [s.key, s]));

const TRACE_KIND_LABEL = {
  system: '系统',
  tool_use: '工具',
  tool_result: '返回',
  ai_text: 'AI',
  result: '完成',
  denial: '拦截',
  error: '错误',
  stderr: 'stderr',
};

const state = {
  health: null,
  tasks: [],
  repos: [],
  filter: 'all',
  selectedTaskId: null,
  selectedDetail: null,
  activeTab: 'plan',
  planEditMode: false,
  planDraftText: null,
  mrDescEditMode: false,
  repoOverviewExpanded: true,
  quotas: null,
  quotasLoading: false,
  quotaOverviewExpanded: true,
  quotaTimer: null,
  quotaLastLoadedMs: 0,
  sse: null,
  timerInterval: null,
  syncInterval: null,
  liveStartedMs: null,
  liveCollapsed: false,
  planChatDraft: '',
  pendingUserMessage: null,
  inbox: null,
  inboxTypeFilter: 'all',
  inboxLoading: false,
  pqaDraft: null,
  pqaSearchHits: [],
  pqaSearchRole: 'product',
  pqaSearchQuery: '',
  pqaShowComposer: false,
  pqaDraftEditMode: false,
  pqaLoading: false,
  retryTaskId: null,
  budgetTaskId: null,
};

function toast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.style.display = 'block';
  clearTimeout(el._t);
  el._t = setTimeout(() => { el.style.display = 'none'; }, 3200);
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, m => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[m]));
}

function renderMarkdown(md) {
  const text = String(md || '');
  if (!text.trim()) return '<div class="hint">（暂无内容）</div>';
  if (window.marked && window.DOMPurify) {
    const html = window.marked.parse(text, { gfm: true, breaks: true });
    return window.DOMPurify.sanitize(html);
  }
  return `<pre class="doc-view">${esc(text)}</pre>`;
}

function fmtElapsed(sec) {
  const s = Math.max(0, Math.floor(sec || 0));
  const m = String(Math.floor(s / 60)).padStart(2, '0');
  const r = String(s % 60).padStart(2, '0');
  return `${m}:${r}`;
}

async function api(url, opts = {}) {
  const res = await fetch(url, {
    headers: { 'Content-Type': 'application/json', ...(opts.headers || {}) },
    ...opts,
  });
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const j = await res.json();
      msg = j.detail || JSON.stringify(j);
    } catch {}
    throw new Error(msg);
  }
  const ct = res.headers.get('content-type') || '';
  return ct.includes('application/json') ? res.json() : res.text();
}

function copyText(text, label = '已复制到剪贴板') {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(() => toast(label)).catch(() => fallbackCopy(text, label));
  } else {
    fallbackCopy(text, label);
  }
}

function fallbackCopy(text, label) {
  const ta = document.createElement('textarea');
  ta.value = text;
  document.body.appendChild(ta);
  ta.select();
  document.execCommand('copy');
  ta.remove();
  toast(label);
}

// ==================== SSE 局部实时推流 ====================

function closeSSE() {
  if (state.sse) {
    state.sse.close();
    state.sse = null;
  }
  if (state.timerInterval) {
    clearInterval(state.timerInterval);
    state.timerInterval = null;
  }
  if (state.syncInterval) {
    clearInterval(state.syncInterval);
    state.syncInterval = null;
  }
}

function openSSE(taskId) {
  closeSSE();
  const es = new EventSource(`/api/tasks/${taskId}/stream`);
  state.sse = es;

  es.addEventListener('trace', (ev) => {
    try {
      const entry = JSON.parse(ev.data);
      const box = document.getElementById('liveTraceList');
      if (!box) {
        // 竞态兜底：前端还没渲染出实时面板就收到轨迹，立刻拉一次详情补齐
        if (state.selectedTaskId === taskId) {
          reloadSelectedDetail(true).catch(() => {});
        }
        return;
      }
      appendTraceRow(entry);
      const chatThink = document.getElementById('chatThinkingText');
      if (chatThink && entry.title) {
        chatThink.textContent = `[${entry.ts || ''}] ${entry.title}`;
      }
    } catch {}
  });

  es.addEventListener('progress', (ev) => {
    try {
      const p = JSON.parse(ev.data);
      const el = document.getElementById('liveSummaryText');
      if (el && p.summary) {
        el.textContent = p.summary;
      } else if (state.selectedTaskId === taskId && !document.getElementById('liveTraceList')) {
        reloadSelectedDetail(true).catch(() => {});
      }
      const chatThink = document.getElementById('chatThinkingText');
      if (chatThink && p.summary) {
        chatThink.textContent = p.summary;
      }
    } catch {}
  });

  es.addEventListener('state', async (ev) => {
    try {
      const st = JSON.parse(ev.data);
      const prev = state.selectedDetail?.task;
      const missingLiveWhileRunning = st.is_running && !state.selectedDetail?.live_progress;
      if (
        !prev ||
        prev.status !== st.status ||
        prev.current_stage !== st.current_stage ||
        prev.is_running !== st.is_running ||
        missingLiveWhileRunning
      ) {
        await loadTasks();
        if (state.selectedTaskId === taskId) {
          await reloadSelectedDetail(true);
        }
      }
    } catch {}
  });

  state.timerInterval = setInterval(() => {
    const el = document.getElementById('liveTimerText');
    if (el && state.liveStartedMs) {
      const sec = Math.floor((Date.now() - state.liveStartedMs) / 1000);
      el.textContent = fmtElapsed(sec);
    }
  }, 1000);

  // 温和兜底同步：运行中若页面缺少 live_progress 或 SSE 偶发断流，每 3 秒静默补齐一次
  state.syncInterval = setInterval(async () => {
    if (state.selectedTaskId !== taskId) return;
    const t = state.selectedDetail?.task;
    if (!t || !t.is_running) return;
    const activeTag = document.activeElement?.tagName;
    if (activeTag === 'TEXTAREA' || activeTag === 'INPUT') return;
    if (!state.selectedDetail?.live_progress) {
      await reloadSelectedDetail(true).catch(() => {});
    }
  }, 3000);
}

function renderTraceEntryHtml(entry) {
  const kind = entry.kind || 'system';
  const lbl = TRACE_KIND_LABEL[kind] || kind;
  return `<div class="trace-row"><span class="trace-ts">[${esc(entry.ts || '')}]</span><span class="trace-tag tk-${esc(kind)}">${esc(lbl)}</span><span>${esc(entry.title || '')}</span></div>`;
}

function appendTraceRow(entry) {
  const box = document.getElementById('liveTraceList');
  if (!box) return;
  const placeholder = box.querySelector('.trace-placeholder');
  if (placeholder) placeholder.remove();
  box.insertAdjacentHTML('beforeend', renderTraceEntryHtml(entry));
  box.scrollTop = box.scrollHeight;
}

// ==================== 数据加载 ====================

async function loadHealth() {
  state.health = await api('/api/health');
  renderProjectOptions();
  renderEngineOverrideInputs();
  syncQuotaTtlControlFromHealth();
}

function renderProjectOptions() {
  const sel = document.getElementById('inProject');
  if (!sel) return;
  const projects = (state.health?.projects && state.health.projects.length)
    ? state.health.projects
    : Object.keys(state.health?.projects_config || {});
  if (!projects.length) return;
  const cur = sel.value;
  sel.innerHTML = projects.map(p => `<option value="${esc(p)}">${esc(p)}</option>`).join('');
  if (projects.includes(cur)) sel.value = cur;
}

// ==================== AI 套餐额度总览 ====================

function syncQuotaTtlControlFromHealth() {
  const sel = document.getElementById('quotaTtlSelect');
  if (!sel) return;
  const serverTtl = state.health?.quotas?.cache_ttl_sec;
  if (serverTtl !== undefined && serverTtl !== null) {
    ensureSelectOption(sel, String(serverTtl), serverTtl === 0 ? '仅手动刷新' : `每 ${Math.round(serverTtl / 60)} 分钟缓存`);
    sel.value = String(serverTtl);
  }
}

function ensureSelectOption(sel, value, label) {
  const exists = Array.from(sel.options).some(o => o.value === value);
  if (!exists) {
    const opt = document.createElement('option');
    opt.value = value;
    opt.textContent = label;
    sel.appendChild(opt);
  }
}

function toggleQuotaOverview(forceOpen) {
  state.quotaOverviewExpanded = (typeof forceOpen === 'boolean') ? forceOpen : !state.quotaOverviewExpanded;
  const body = document.getElementById('quotaOverviewBody');
  const btn = document.getElementById('btnToggleQuotaOverview');
  if (body) body.style.display = state.quotaOverviewExpanded ? '' : 'none';
  if (btn) btn.textContent = state.quotaOverviewExpanded ? '收起' : '展开';
}

function scheduleQuotaTimer() {
  if (state.quotaTimer) {
    clearTimeout(state.quotaTimer);
    state.quotaTimer = null;
  }
  const ttl = Number(state.quotas?.cache_ttl_sec ?? state.health?.quotas?.cache_ttl_sec ?? 600);
  if (!ttl || ttl <= 0) return;
  const nextSec = state.quotas?.next_refresh_in_sec;
  const delaySec = Math.max(30, (nextSec !== null && nextSec !== undefined && nextSec > 0) ? nextSec + 2 : ttl);
  state.quotaTimer = setTimeout(() => {
    if (document.hidden) return;
    loadQuotas(false).catch(() => {});
  }, delaySec * 1000);
}

async function onQuotaTtlChange(val) {
  const sec = Number(val);
  try {
    const res = await api('/api/quotas/config', {
      method: 'POST',
      body: JSON.stringify({ cache_ttl_sec: sec }),
    });
    try { localStorage.setItem('mt_quota_ttl_sec', String(res.cache_ttl_sec)); } catch (_) {}
    if (state.quotas) {
      state.quotas.cache_ttl_sec = res.cache_ttl_sec;
      state.quotas.next_refresh_in_sec = res.cache_ttl_sec > 0 ? res.cache_ttl_sec : null;
    }
    if (state.health?.quotas) {
      state.health.quotas.cache_ttl_sec = res.cache_ttl_sec;
    }
    renderQuotaOverview();
    scheduleQuotaTimer();
    toast(res.cache_ttl_sec === 0 ? '额度刷新已切换为仅手动刷新' : `额度缓存周期已设为 ${Math.round(res.cache_ttl_sec / 60)} 分钟`);
  } catch (e) {
    toast('更新缓存周期失败：' + e.message);
    syncQuotaTtlControlFromHealth();
  }
}

async function loadQuotas(force = false) {
  if (state.quotasLoading) return;
  state.quotasLoading = true;
  const btn = document.getElementById('btnRefreshQuotas');
  if (btn) {
    btn.disabled = true;
    btn.textContent = '刷新中...';
  }
  try {
    const data = await api(`/api/quotas?refresh=${force ? 'true' : 'false'}`);
    state.quotas = data;
    state.quotaLastLoadedMs = Date.now();
    const sel = document.getElementById('quotaTtlSelect');
    if (sel && data.cache_ttl_sec !== undefined && data.cache_ttl_sec !== null) {
      const ttlVal = String(data.cache_ttl_sec);
      ensureSelectOption(sel, ttlVal, data.cache_ttl_sec === 0 ? '仅手动刷新' : `每 ${Math.round(data.cache_ttl_sec / 60)} 分钟缓存`);
      sel.value = ttlVal;
    }
    renderQuotaOverview();
    scheduleQuotaTimer();
    if (force) {
      if (data.throttled) {
        toast(`刚刚已刷新过，请 ${data.throttle_wait_sec || 10} 秒后再试（避免上游限流）`);
      } else {
        toast('AI 套餐额度已刷新');
      }
    }
  } catch (e) {
    const meta = document.getElementById('quotaMetaText');
    if (meta) meta.textContent = `加载失败：${e.message}`;
    if (!state.quotas) {
      const body = document.getElementById('quotaOverviewBody');
      if (body) body.innerHTML = `<div class="quota-grid"><div class="quota-err-note">获取额度失败：${esc(e.message)}</div></div>`;
    } else if (force) {
      toast('刷新额度失败：' + e.message);
    }
  } finally {
    state.quotasLoading = false;
    if (btn) {
      btn.disabled = false;
      btn.textContent = '刷新额度';
    }
  }
}

function renderQuotaOverview() {
  const sec = document.getElementById('quotaOverviewSection');
  const body = document.getElementById('quotaOverviewBody');
  const meta = document.getElementById('quotaMetaText');
  if (!sec || !body || !meta) return;

  const data = state.quotas;
  if (!data) return;
  if (data.enabled === false) {
    sec.style.display = 'none';
    return;
  }
  sec.style.display = '';

  const ttl = Number(data.cache_ttl_sec || 0);
  const ttlText = ttl === 0 ? '仅手动' : `${Math.round(ttl / 60)} 分钟缓存`;
  const sourceText = data.from_cache ? '命中缓存' : '实时刷新';
  meta.textContent = data.fetched_at
    ? `上次刷新 ${data.fetched_at.slice(11)} · ${sourceText} · ${ttlText}`
    : `0 AI 额度 · ${ttlText}`;

  const providers = data.providers || [];
  if (!providers.length) {
    body.innerHTML = '<div class="hint" style="padding:12px 15px;">暂未配置额度提供商</div>';
    return;
  }

  const cardsHtml = providers.map(p => {
    const cls = !p.ok ? (p.stale ? 'stale' : 'error') : '';
    const statusBadge = p.ok
      ? '<span class="quota-status-badge">正常</span>'
      : (p.stale
        ? '<span class="quota-status-badge warn">缓存旧值</span>'
        : '<span class="quota-status-badge err">异常</span>');
    const planBadge = p.plan ? `<span class="quota-plan-badge">${esc(p.plan)}</span>` : '';

    const groups = p.groups || [];
    const showGroupName = groups.length > 1;
    const groupsHtml = groups.map(g => {
      const bucketsHtml = (g.buckets || []).map(b => {
        const rem = Number(b.remaining_pct ?? 0);
        const used = Number(b.used_pct ?? (100 - rem));
        const st = b.status || (rem < 15 ? 'critical' : (rem < 30 ? 'warn' : 'ok'));
        const resetParts = [];
        if (b.reset_at_local) resetParts.push(`重置 ${b.reset_at_local}`);
        if (b.reset_in_text) {
          resetParts.push(b.reset_in_text === '满额' || b.reset_in_text === '即将重置' ? b.reset_in_text : `${b.reset_in_text}后`);
        }
        const resetText = resetParts.length ? resetParts.join(' · ') : '—';
        return `
          <div class="quota-bucket">
            <div class="quota-bucket-top">
              <span class="quota-bucket-label">${esc(b.label)}</span>
              <span class="quota-bucket-pct ${st}">剩余 ${rem.toFixed(1)}%</span>
            </div>
            <div class="quota-bar-track">
              <div class="quota-bar-fill ${st}" style="width:${Math.max(0, Math.min(100, rem))}%"></div>
            </div>
            <div class="quota-bucket-sub">
              <span>已用 ${used.toFixed(1)}%</span>
              <span>${esc(resetText)}</span>
            </div>
          </div>`;
      }).join('');

      return `
        <div class="quota-group">
          ${showGroupName ? `<div class="quota-group-name" title="${esc(g.description || '')}">${esc(g.name)}</div>` : ''}
          ${bucketsHtml || '<div class="muted-sm">暂无窗口数据</div>'}
        </div>`;
    }).join('');

    const errHtml = !p.ok && p.error
      ? `<div class="${p.stale ? 'quota-stale-note' : 'quota-err-note'}">${p.stale ? '本次刷新失败（已保留旧值）：' : ''}${esc(p.error)}</div>`
      : '';

    return `
      <div class="quota-card ${cls}">
        <div class="quota-card-head">
          <div class="quota-card-title">${esc(p.title || p.provider)}${planBadge}</div>
          ${statusBadge}
        </div>
        ${groupsHtml}
        ${errHtml}
      </div>`;
  }).join('');

  body.innerHTML = `<div class="quota-grid">${cardsHtml}</div>`;
}

async function loadRepos() {
  const data = await api('/api/repos');
  state.repos = data.repos || [];
  const total = state.repos.length;
  const freeClean = state.repos.filter(r => r.exists && !r.lock_task_id && r.is_clean).length;
  document.getElementById('kpiRepos').textContent = `${freeClean} / ${total}`;

  const byProj = {};
  state.repos.forEach(r => {
    if (!byProj[r.project]) byProj[r.project] = { total: 0, clean: 0 };
    byProj[r.project].total += 1;
    if (r.exists && !r.lock_task_id && r.is_clean) byProj[r.project].clean += 1;
  });
  const projCfg = state.health?.projects_config || {};
  const cfgOrder = Object.keys(projCfg);
  const keys = [...cfgOrder.filter(k => byProj[k]), ...Object.keys(byProj).filter(k => !cfgOrder.includes(k))];
  document.getElementById('kpiReposSub').textContent = keys
    .map(k => `${projCfg[k]?.short_name || k} ${byProj[k].clean}/${byProj[k].total}`)
    .join(' · ');

  renderRepoOverview();
  renderRepoModalBody();
  renderRepoSlotOptions();
}

async function loadTasks() {
  const data = await api('/api/tasks');
  state.tasks = data.tasks || [];
  const runCnt = state.tasks.filter(t => t.is_running).length;
  const waitCnt = state.tasks.filter(t => WAIT_STATUSES.includes(t.status)).length;
  const doneCnt = state.tasks.filter(t => t.status === 'DELIVERED').length;
  document.getElementById('kpiRun').textContent = runCnt;
  document.getElementById('kpiWait').textContent = waitCnt;
  document.getElementById('kpiDone').textContent = doneCnt;
  renderTaskList();
}

function toggleRepoOverview(forceOpen = false) {
  state.repoOverviewExpanded = forceOpen ? true : !state.repoOverviewExpanded;
  document.getElementById('repoOverviewBody').style.display = state.repoOverviewExpanded ? 'flex' : 'none';
  document.getElementById('btnToggleRepoOverview').textContent = state.repoOverviewExpanded ? '收起' : '展开';
}

function openCreateWithRepo(project, slotName) {
  document.getElementById('inProject').value = project;
  renderRepoSlotOptions();
  document.getElementById('inRepoSlot').value = slotName;
  openModal('createModal');
}

function renderRepoOverview() {
  const body = document.getElementById('repoOverviewBody');
  if (!body) return;
  const projCfg = state.health?.projects_config || {};
  const projMeta = {};
  Object.keys(projCfg).forEach(k => {
    projMeta[k] = projCfg[k]?.display_name || k;
  });
  const grouped = {};
  state.repos.forEach(r => {
    if (!grouped[r.project]) grouped[r.project] = [];
    grouped[r.project].push(r);
  });
  const cfgOrder = Object.keys(projCfg);
  const keys = [...cfgOrder.filter(k => grouped[k]), ...Object.keys(grouped).filter(k => !cfgOrder.includes(k))];

  const total = state.repos.length;
  const freeClean = state.repos.filter(r => r.exists && !r.lock_task_id && r.is_clean).length;
  document.getElementById('repoOverviewTitle').textContent =
    `独立仓库池总览（共 ${total} 个仓库，${freeClean} 个空闲且干净）`;

  body.innerHTML = keys.map(proj => {
    const list = grouped[proj];
    const cleanCnt = list.filter(r => r.exists && !r.lock_task_id && r.is_clean).length;
    return `
      <div>
        <div class="repo-group-title">
          <span>${esc(projMeta[proj] || proj)}</span>
          <span class="muted-sm">可用 ${cleanCnt} / ${list.length}</span>
        </div>
        <div class="repo-cards">
          ${list.map(r => {
            const cls = !r.exists ? 'missing' : r.lock_task_id ? 'locked' : r.is_clean ? 'clean' : 'dirty';
            const badge = !r.exists
              ? '<span class="status-badge st-FAILED">目录缺失</span>'
              : r.lock_task_id
                ? `<span class="status-badge st-ANALYZING">锁定 #${esc(r.lock_zentao_id || r.lock_task_id)}</span>`
                : r.is_clean
                  ? '<span class="status-badge st-DELIVERED">空闲·干净</span>'
                  : `<span class="status-badge st-WAIT_PLAN_APPROVAL">未提交 (${r.dirty_files.length})</span>`;
            const dirtyPreview = (!r.is_clean && r.dirty_files && r.dirty_files.length)
              ? `<div class="repo-dirty-preview" onclick="showRepoDirtyFiles('${esc(r.name)}')" title="${esc('点击查看全部未提交文件:\n' + r.dirty_files.join('\n'))}">${esc(r.dirty_files.slice(0, 3).join(', '))}${r.dirty_files.length > 3 ? ' ...' : ''}</div>`
              : '';
            const cardTooltip = [
              `仓库: ${r.name}`,
              `绝对路径: ${r.path}`,
              `分支: ${r.branch || '-'}`,
              r.dirty_files && r.dirty_files.length ? `未提交(${r.dirty_files.length}):\n${r.dirty_files.join('\n')}` : '工作区干净',
            ].join('\n');
            const ignoredHint = (r.ignored_dirty_files && r.ignored_dirty_files.length)
              ? `<span class="muted-sm" title="${esc('已忽略本机工具目录/文件:\n' + r.ignored_dirty_files.join('\n'))}">忽略 ${r.ignored_dirty_files.length} 项工具文件</span>`
              : `<span class="muted-sm">HEAD ${esc(r.head_sha || '-')}</span>`;
            const actionBtn = r.lock_task_id
              ? `<button class="mini-btn" onclick="releaseSlot('${esc(r.name)}')">释放锁</button>`
              : (r.exists ? `<button class="mini-btn" onclick="openCreateWithRepo('${esc(r.project)}', '${esc(r.name)}')">用此仓录单</button>` : '');
            return `
              <div class="repo-card ${cls}" title="${esc(cardTooltip)}">
                <div class="repo-card-top">
                  <span class="repo-name">${esc(r.name)}</span>
                  ${badge}
                </div>
                <div class="repo-path" onclick="copyText(${JSON.stringify(r.path)}, '已复制路径: ${esc(r.path)}')" title="点击复制绝对路径：${esc(r.path)}">${esc(r.path)}</div>
                <div class="repo-branch" title="${esc(r.branch || '-')}">分支: ${esc(r.branch || '-')}</div>
                ${dirtyPreview}
                <div class="repo-card-foot">${ignoredHint}${actionBtn}</div>
              </div>
            `;
          }).join('')}
        </div>
      </div>
    `;
  }).join('');
}

function setFilter(f) {
  state.filter = f;
  document.querySelectorAll('#filterBar .chip').forEach(c => {
    c.classList.toggle('active', c.dataset.filter === f);
  });
  renderTaskList();
}

function renderTaskList() {
  const list = state.tasks.filter(t => {
    if (state.filter === 'wait') return WAIT_STATUSES.includes(t.status);
    if (state.filter === 'running') return t.is_running || RUN_STATUSES.includes(t.status);
    if (state.filter === 'failed') return t.status === 'FAILED';
    if (state.filter === 'delivered') return t.status === 'DELIVERED';
    return true;
  });
  document.getElementById('taskCountText').textContent = `${list.length} 条`;
  const container = document.getElementById('taskList');
  if (!list.length) {
    container.innerHTML = `<div class="empty-state" style="padding:36px 12px;">暂无符合条件的任务</div>`;
    return;
  }
  container.innerHTML = list.map(t => `
    <div class="task-item ${t.id === state.selectedTaskId ? 'active' : ''}" onclick="selectTask(${t.id})">
      <div class="task-item-top">
        <span style="font-family:var(--mono);font-size:12px;color:var(--muted);">#${esc(t.zentao_id)} · ${esc(t.item_type)}</span>
        <span class="status-badge st-${esc(t.status)}">${t.is_running ? '● ' : ''}${esc(STATUS_LABEL[t.status] || t.status)}</span>
      </div>
      <div class="task-title">${esc(t.title)}</div>
      <div class="task-meta">
        <span>${esc(t.project)}</span>
        ${t.repo_slot ? `<span>${esc(t.repo_slot)}</span>` : ''}
        ${t.total_cost_usd > 0 ? `<span>$${Number(t.total_cost_usd).toFixed(3)}</span>` : ''}
      </div>
    </div>
  `).join('');
}

async function reloadSelectedDetail(preserveTab = true) {
  if (!state.selectedTaskId) return;
  const detail = await api(`/api/tasks/${state.selectedTaskId}`);
  state.selectedDetail = detail;
  if (detail.live_progress) {
    state.liveStartedMs = Date.now() - (detail.live_progress.elapsed_sec || 0) * 1000;
  } else if (detail.task?.is_running) {
    if (!state.liveStartedMs) state.liveStartedMs = Date.now();
  } else {
    state.liveStartedMs = null;
  }
  // 服务端 messages 已落库后清除本地乐观占位
  if (state.pendingUserMessage) {
    const hasSaved = (detail.messages || []).some(
      m => m.role === 'user' && m.content === state.pendingUserMessage.content
    );
    if (hasSaved || !detail.task?.is_running) {
      state.pendingUserMessage = null;
    }
  }
  if (!preserveTab) {
    const st = detail.task.status;
    if (st === 'WAIT_MR_APPROVAL' || st === 'DELIVERED') state.activeTab = 'mr';
    else if (['BUILDING_TESTING', 'SELFTESTING', 'WAIT_MANUAL_SELFTEST', 'REVIEWING', 'WAIT_REVIEW_DECISION'].includes(st)) state.activeTab = 'verify';
    else state.activeTab = 'plan';
  }
  renderDetail();
}

async function selectTask(taskId, preserveTab = false) {
  const switching = state.selectedTaskId !== taskId;
  state.selectedTaskId = taskId;
  if (switching) {
    state.planEditMode = false;
    state.planDraftText = null;
    state.mrDescEditMode = false;
    state.planChatDraft = '';
    state.pendingUserMessage = null;
    state.pqaDraft = null;
    state.pqaSearchHits = [];
    state.pqaSearchQuery = '';
    state.pqaShowComposer = false;
    state.pqaDraftEditMode = false;
  }
  location.hash = `task-${taskId}`;
  renderTaskList();
  await reloadSelectedDetail(preserveTab);
  if (switching) {
    openSSE(taskId);
  }
}

function stepClass(task, stepKey) {
  const order = STEPS.map(s => s.key);
  const curIdx = order.indexOf(task.current_stage);
  const idx = order.indexOf(stepKey);
  if (task.status === 'DELIVERED') return 'done';
  if (task.status === 'FAILED' && idx === curIdx) return 'fail';
  if (task.status === 'WAIT_PLAN_APPROVAL' && stepKey === 'analyze') return 'wait';
  if (task.status === 'WAIT_MANUAL_SELFTEST' && stepKey === 'selftest') return 'wait';
  if (task.status === 'WAIT_REVIEW_DECISION' && stepKey === 'review') return 'wait';
  if (task.status === 'WAIT_MR_APPROVAL' && stepKey === 'draft_mr') return 'wait';
  if (idx < curIdx) return 'done';
  if (idx === curIdx) return 'curr';
  return '';
}

function renderDetail() {
  const d = state.selectedDetail;
  if (!d) return;
  const t = d.task;
  const art = d.artifacts || {};
  const draft = art.mr_draft || {};
  const files = d.changed_files || [];
  const takeover = d.takeover_commands || {};
  const messages = d.messages || [];

  const budget = d.budget || { spent_usd: t.total_cost_usd || 0, limit_usd: 0, stage_budgets: {} };
  const budgetWarn = budget.limit_usd > 0 && budget.spent_usd >= budget.limit_usd;
  const curStageBudget = (budget.stage_budgets || {})[t.current_stage];
  const curStageCapText = curStageBudget
    ? ` · 当前阶段上限 ${curStageBudget.limit_usd > 0 ? '$' + Number(curStageBudget.limit_usd).toFixed(2) : '不限'}`
    : '';
  document.getElementById('detailHeaderTitle').innerHTML =
    `<span>#${esc(t.zentao_id)} ${esc(t.title)}</span>` +
    `<span class="status-badge st-${esc(t.status)}">${esc(STATUS_LABEL[t.status] || t.status)}</span>` +
    `<span class="muted-sm" style="${budgetWarn ? 'color:var(--danger);font-weight:600;' : ''}">` +
      `费用 $${Number(budget.spent_usd || 0).toFixed(3)}` +
      (budget.limit_usd > 0 ? ` / $${Number(budget.limit_usd).toFixed(2)}` : ' / 总预算不限') +
      esc(curStageCapText) +
    `</span>` +
    `<button class="mini-btn" onclick="openBudgetModal(${t.id})">调预算</button>`;

  document.getElementById('detailHeaderActions').innerHTML = `
    <button onclick="reloadSelectedDetail(true)">刷新</button>
    ${!t.is_running && t.status !== 'DELIVERED' ? `<button onclick="retryPrompt(${t.id})">指定阶段重跑</button>` : ''}
    ${!t.is_running && t.repo_slot ? `<button onclick="releaseSlot('${esc(t.repo_slot)}')">释放仓库锁</button>` : ''}
    ${!t.is_running && !['DELIVERED', 'CANCELLED'].includes(t.status) ? `<button class="danger" onclick="cancelTask(${t.id})">取消任务</button>` : ''}
  `;

  const stepperHtml = `<div class="stepper">${STEPS.map(s =>
    `<div class="step-box ${stepClass(t, s.key)}" title="${esc(s.label + '（' + s.key + '）：' + s.desc)}">
       <span class="step-label">${esc(s.label)}</span>
       <div class="step-tip">
         <div class="step-tip-title">${esc(s.label)}（<code>${esc(s.key)}</code>）</div>
         <div>${esc(s.desc)}</div>
         <div class="step-tip-tag">${esc(s.mode)}</div>
       </div>
     </div>`
  ).join('')}</div>`;

  const metaHtml = `
    <div class="meta-grid">
      <div>禅道：<a href="${esc(t.zentao_url)}" target="_blank">${esc(t.item_type)}-${esc(t.zentao_id)}</a> | 自测模式：<code>${esc(t.selftest_mode || 'auto_local')}</code></div>
      <div>项目 / 仓库：<code>${esc(t.project)}</code> / <code>${esc(t.repo_slot || '未分配')}</code></div>
      <div>目标分支：<code>${esc(t.branch_name || '-')}</code></div>
      <div>产物目录：<code>${esc(t.workspace_dir || '-')}</code></div>
    </div>
  `;

  // 一键终端接管命令（取当前阶段或最近阶段的 session）
  const activeTakeoverCmd = takeover[t.current_stage] || takeover.implement || takeover.analyze || '';
  const takeoverHtml = activeTakeoverCmd ? `
    <div class="takeover-bar">
      <div><strong>终端无缝接管：</strong><code>${esc(activeTakeoverCmd)}</code></div>
      <button class="mini-btn" onclick="copyText(${JSON.stringify(activeTakeoverCmd)}, '已复制终端接管命令')">复制命令</button>
    </div>
  ` : '';

  // 实时轨迹卡片：只要任务在运行中或存在 live_progress 就必定渲染（彻底避免竞态漏显）
  const lp = d.live_progress;
  const showLive = Boolean(lp || t.is_running);
  const liveStage = lp?.stage || t.current_stage || 'running';
  const liveEngine = lp?.engine || '启动中';
  const liveModel = lp?.model ? ` / ${lp.model}` : '';
  const liveElapsed = lp ? lp.elapsed_sec : (state.liveStartedMs ? Math.floor((Date.now() - state.liveStartedMs) / 1000) : 0);
  const liveSummary = lp?.summary || '正在初始化引擎与上下文，等待首条工具调用输出...';
  const liveEntries = lp?.trace_entries || [];
  const liveAlive = lp ? lp.is_alive : true;

  const liveHtml = showLive ? `
    <div class="live-banner">
      <div class="live-banner-head">
        <div>
          <span class="pulse-dot"></span>
          正在执行 [<code>${esc(liveStage)}</code>] · 引擎 <code>${esc(liveEngine + liveModel)}</code>
          · 已耗时 <strong id="liveTimerText" style="font-family:var(--mono);">${fmtElapsed(liveElapsed)}</strong>
          ${!liveAlive ? ' <span style="color:var(--danger);font-size:12px;">(进程已失联，点右侧复位)</span>' : ''}
        </div>
        <div class="row" style="gap:6px;">
          <button class="mini-btn" onclick="toggleLiveCollapse()">${state.liveCollapsed ? '展开输出' : '折叠输出'}</button>
          <button class="danger mini-btn" onclick="stopTask(${t.id})">${liveAlive ? '中止当前步骤' : '复位僵死状态'}</button>
        </div>
      </div>
      <div class="live-summary">当前动态：<span id="liveSummaryText">${esc(liveSummary)}</span></div>
      <div class="trace-list" id="liveTraceList" style="display:${state.liveCollapsed ? 'none' : 'block'};">
        ${liveEntries.length
          ? liveEntries.map(renderTraceEntryHtml).join('')
          : `<div class="trace-row trace-placeholder"><span class="trace-ts">[实时]</span><span>已建立 SSE 通道，正在等待引擎输出工具调用和思考轨迹...</span></div>`
        }
      </div>
    </div>
  ` : '';

  // 中断告警横幅
  const isBudgetErr = /熔断|预算/.test(t.error_message || '');
  const errHtml = t.error_message ? `
    <div class="err-banner">
      <div class="row" style="justify-content:space-between;margin-bottom:6px;">
        <strong>⚠️ 流水线已中断阻塞（阶段：${esc(t.current_stage)}）</strong>
        <div class="row" style="gap:6px;">
          ${isBudgetErr ? `<button class="mini-btn" onclick="openBudgetModal(${t.id})">调本阶段/总预算</button>` : ''}
          ${!t.is_running ? `<button class="warn mini-btn" onclick="quickRetryStage(${t.id}, '${esc(t.current_stage)}')">重跑 [${esc(t.current_stage)}] 阶段</button>` : ''}
        </div>
      </div>
      <div>${esc(t.error_message)}</div>
    </div>
  ` : '';

  // 跨单并发改同文件冲突预警横幅（仅高亮预警，不阻断开工）
  const conflicts = d.file_conflicts || [];
  const conflictHtml = conflicts.length ? `
    <div class="gate-banner" style="border-color:#d97706;background:#fffbeb;margin-bottom:10px;">
      <strong style="color:#92400e;">⚠️ 跨单改同文件冲突预警（仅提醒不阻断，建议留意合并顺序）</strong>
      <div style="margin-top:6px;font-size:13px;">
        ${conflicts.map(c =>
          `<div>• 与任务 <strong>#${esc(c.zentao_id)}</strong>（${esc(STATUS_LABEL[c.status] || c.status)}，${esc(c.title)}）重叠文件：<code>${(c.overlap_files || []).map(esc).join(', ')}</code></div>`
        ).join('')}
      </div>
    </div>
  ` : '';

  // 人工本地自测确认横幅（manual_local 模式）
  const manualSelfHtml = t.status === 'WAIT_MANUAL_SELFTEST' ? `
    <div class="gate-banner">
      <h3>🧪 等待你完成本地人工自测（manual_local）</h3>
      <div class="hint" style="margin-bottom:8px;">
        构建与单测硬门禁已通过。请在本地验证（LMS 入口：<a href="http://localhost:18051/lms/login.html" target="_blank">http://localhost:18051/lms/login.html</a>），填写验证证据后放行或打回修复。
      </div>
      <div class="form-field">
        <textarea id="manualSelftestInput" rows="3" placeholder="填写实际验证场景、单号/traceUUID/查库核对结果，或填写发现的问题..."></textarea>
      </div>
      <label class="check-row" style="margin-bottom:8px;">
        <input type="checkbox" id="chkManualFresh" checked /> 打回修复时开新会话（Fresh Context，防历史长会话腐化）
      </label>
      <div class="row">
        <button class="success" onclick="submitManualSelftest(${t.id}, true)">✓ 确认自测通过，进入独立审查</button>
        <button class="warn" onclick="submitManualSelftest(${t.id}, false)">发现问题，打回编码修复</button>
      </div>
    </div>
  ` : '';

  // 独立审查 P0 / 需求缺失 / 越界阻断决策横幅
  const reviewDecisionHtml = t.status === 'WAIT_REVIEW_DECISION' ? `
    <div class="gate-banner" style="border-color:#dc2626;background:#fef2f2;">
      <h3 style="color:#991b1b;">🔍 独立代码审查 / 需求覆盖发现阻断问题（NEEDS_FIX），请决策</h3>
      <div class="form-field">
        <input type="text" id="reviewDecisionNote" placeholder="可选：补充要求修复的重点或忽略理由..." />
      </div>
      <label class="check-row" style="margin-bottom:8px;">
        <input type="checkbox" id="chkReviewFresh" checked /> 回炉修复时开新会话（Fresh Context：喂入方案 + 真实 diff + 审查清单，防上下文腐化）
      </label>
      <div class="row">
        <button class="primary" onclick="submitReviewDecision(${t.id}, 'fix')">按审查意见自动修复</button>
        <button class="warn" onclick="submitReviewDecision(${t.id}, 'ignore')">已知晓，忽略阻断继续起草 MR</button>
      </div>
    </div>
  ` : '';

  const tabsHtml = `
    <div class="tabs">
      <button class="tab-btn ${state.activeTab==='plan'?'active':''}" onclick="switchTab('plan')">方案与续聊 (闸门A)</button>
      <button class="tab-btn ${state.activeTab==='verify'?'active':''}" onclick="switchTab('verify')">构建 / 自测 / 审查</button>
      <button class="tab-btn ${state.activeTab==='mr'?'active':''}" onclick="switchTab('mr')">MR草稿与交付 (闸门B)</button>
      <button class="tab-btn ${state.activeTab==='zentao'?'active':''}" onclick="switchTab('zentao')">禅道原文</button>
      <button class="tab-btn ${state.activeTab==='logs'?'active':''}" onclick="switchTab('logs')">执行轨迹 (${(d.step_runs||[]).length})</button>
    </div>
  `;

  // 工具函数：生成每个模块的最近运行状态与内嵌日志/轨迹条
  const runs = d.step_runs || [];
  const latestRunOf = (stKey) => runs.find(r => r.stage === stKey);
  const renderModuleRunBar = (stKey, label, allowRerun = true) => {
    const r = latestRunOf(stKey);
    const runStatusHtml = r
      ? `<span class="status-badge ${r.status==='SUCCESS'?'st-DELIVERED':r.status==='FAILED'?'st-FAILED':'st-ANALYZING'}">${esc(r.status)}</span>
         <span>${esc(r.engine)}${r.model ? ' / ' + esc(r.model) : ''}</span>
         <span>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + 's' : (r.status==='RUNNING' ? '运行中...' : '-')}</span>
         ${r.cost_usd > 0 ? `<span>$${Number(r.cost_usd).toFixed(3)}</span>` : ''}
         <span class="muted-sm" style="max-width:340px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(r.summary || '')}">${esc(r.summary || '')}</span>`
      : `<span class="muted-sm">尚未执行 ${esc(label)}</span>`;
    return `
      <div class="module-run-bar">
        <div class="row" style="gap:8px;min-width:0;">${runStatusHtml}</div>
        <div class="row" style="gap:5px;">
          ${r?.trace_path ? `<button class="mini-btn" onclick="openRunTrace(${t.id}, ${r.id}, '${esc(stKey)}')">查看轨迹</button>` : ''}
          ${r?.log_path ? `<button class="mini-btn" onclick="openRunLog(${t.id}, ${r.id}, '${esc(stKey)}')">原始日志</button>` : ''}
          ${allowRerun && !t.is_running ? `<button class="mini-btn" onclick="quickRetryStage(${t.id}, '${esc(stKey)}')">重跑</button>` : ''}
        </div>
      </div>
    `;
  };

  let tabBody = '';
  if (state.activeTab === 'plan') {
    const showGateA = t.status === 'WAIT_PLAN_APPROVAL' || (t.status === 'FAILED' && t.current_stage === 'implement');
    const isAnalyzing = t.status === 'ANALYZING' || (t.is_running && t.current_stage === 'analyze');
    const currentPlan = state.planDraftText !== null ? state.planDraftText : (art.plan_md || '');
    const planMsgs = messages.filter(m => m.stage === 'analyze').slice();
    if (state.pendingUserMessage && !planMsgs.some(m => m.role === 'user' && m.content === state.pendingUserMessage.content)) {
      planMsgs.push(state.pendingUserMessage);
    }
    const productQaHtml = renderProductQASection(t, d.product_inquiry, currentPlan);

    tabBody = `
      ${productQaHtml}

      <div class="chat-panel">
        <div class="chat-panel-head">
          <span>💬 方案讨论与原会话续聊（输入与历史全程保留）</span>
          <span class="muted-sm">${planMsgs.length} 条记录 · 支持 Ctrl+Enter 发送</span>
        </div>
        ${renderModuleRunBar('analyze', '方案分析', false)}
        <div class="chat-list" id="planChatList">
          ${planMsgs.length ? planMsgs.map(m => `
            <div class="chat-msg ${m.role === 'user' ? 'user' : 'assistant'}">
              <div class="chat-meta">${m.role === 'user' ? '你' : 'AI 方案代理'} · ${esc(m.created_at || '刚刚')}</div>
              <div class="md-body md-compact">${renderMarkdown(m.content)}</div>
            </div>
          `).join('') : '<div class="hint">尚无讨论记录。方案生成后可直接在这里回复待确认项或提出修改意见。</div>'}
          ${isAnalyzing ? `
            <div class="chat-msg thinking">
              <div class="chat-meta"><span class="pulse-dot"></span>AI 方案代理正在思考并更新方案...</div>
              <div id="chatThinkingText">${esc(liveSummary)}</div>
            </div>` : ''}
        </div>
        <div class="chat-composer">
          <textarea id="planChatInput" placeholder="直接回复方案中的待确认取舍点、补充子任务或提出纠偏意见（可换行输入，Ctrl+Enter 续聊原会话）..."
            oninput="state.planChatDraft=this.value"
            onkeydown="if((event.ctrlKey||event.metaKey)&&event.key==='Enter'){event.preventDefault();chatPlan(${t.id}, false);}">${esc(state.planChatDraft || '')}</textarea>
          <div class="row" style="justify-content:space-between;">
            <span class="muted-sm" style="${d.plan_chat_fresh_hint ? 'color:#b45309;font-weight:600;' : ''}">${
              isAnalyzing
                ? '正在执行分析，完成后自动刷新下方方案并可继续回复'
                : d.plan_chat_fresh_hint
                  ? `已续聊 ${d.plan_chat_rounds || 0} 轮，建议改点右侧「新会话重分析」防止上下文腐化`
                  : '默认续聊原会话（--resume），保留上下文且省额度'
            }</span>
            <div class="row">
              <button ${t.is_running?'disabled':''} onclick="chatPlan(${t.id}, true)" title="放弃原会话重新扫描仓库分析">新会话重分析</button>
              <button class="warn" ${t.is_running?'disabled':''} onclick="chatPlan(${t.id}, false)">${isAnalyzing ? 'AI 分析中...' : '发送并续聊修订方案'}</button>
            </div>
          </div>
        </div>
      </div>

      ${showGateA ? `
      <div class="gate-banner">
        <h3>🛑 闸门 A：确认方案无误后放行编码</h3>
        <div class="row" style="margin-bottom:8px;">
          <div class="flex-1">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">本次自测模式</label>
            <select id="gateASelftestMode">
              <option value="unit_only" ${t.selftest_mode==='unit_only'?'selected':''}>unit_only — 仅跑编译与单测硬门禁</option>
              <option value="auto_local" ${(!t.selftest_mode || t.selftest_mode==='auto_local')?'selected':''}>auto_local — 自动受管起服务联调</option>
              <option value="manual_local" ${t.selftest_mode==='manual_local'?'selected':''}>manual_local — 单测通过后等你人工自测</option>
            </select>
          </div>
          <div class="flex-1">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">自定义单测命令（留空自动推断）</label>
            <input type="text" id="gateATestCmd" value="${esc(t.test_command || '')}" placeholder="例：mvn -pl trade-module/trade-logistics -am test -Dtest=LogisticMappingTest" />
          </div>
        </div>
        <div class="row">
          <input type="text" id="planExtraInput" class="flex-1" placeholder="可选：批准时附带给编码阶段的补充要求..." />
          <button class="success" ${t.is_running?'disabled':''} onclick="approvePlan(${t.id})">✓ 批准方案并开始编码 → 构建单测 → 自测 → 审查</button>
        </div>
      </div>` : ''}

      <div class="section-card">
        <h4>
          <span>实施方案（docs/plan.md）</span>
          <span class="mode-switch">
            <button class="${!state.planEditMode ? 'active' : ''}" onclick="setPlanMode(false)">Markdown 预览</button>
            <button class="${state.planEditMode ? 'active' : ''}" onclick="setPlanMode(true)">编辑源码</button>
          </span>
        </h4>
        ${state.planEditMode
          ? `<textarea id="planEditor" class="code-area" style="min-height:380px;" oninput="state.planDraftText=this.value">${esc(currentPlan)}</textarea>`
          : `<div class="md-body">${renderMarkdown(currentPlan)}</div>`
        }
      </div>
    `;
  } else if (state.activeTab === 'verify') {
    tabBody = `
      <div class="section-card">
        <h4><span>1. 编译与单测硬门禁（docs/build-test-report.md）</span></h4>
        ${renderModuleRunBar('build_test', '编译与单测', true)}
        <div class="md-body">${renderMarkdown(art.build_test_report_md)}</div>
      </div>
      <div class="section-card">
        <h4><span>2. 独立代码审查（docs/code-review.md）</span></h4>
        ${renderModuleRunBar('review', '独立代码审查', true)}
        <div class="md-body">${renderMarkdown(art.review_report_md)}</div>
      </div>
      <div class="section-card">
        <h4>
          <span>3. 本地自测（docs/selftest-report.md）</span>
          <a href="http://localhost:18051/lms/login.html" target="_blank" style="font-size:12px;font-weight:500;">打开本地 LMS (localhost:18051)</a>
        </h4>
        ${renderModuleRunBar('selftest', '本地自测', true)}
        <div class="md-body">${renderMarkdown(art.selftest_report_md)}</div>
        ${(art.evidence_files || []).length ? `<div class="hint" style="margin-top:8px;">证据文件：${art.evidence_files.map(esc).join(', ')}</div>` : ''}
      </div>
      <div class="section-card">
        <h4><span>4. 编码实现（docs/implement-report.md）</span></h4>
        ${renderModuleRunBar('implement', '编码实现', false)}
        <div class="md-body">${renderMarkdown(art.implement_report_md)}</div>
        ${!t.is_running ? `
        <div class="inline-rerun-box">
          <input type="text" id="implRerunNote" class="flex-1" placeholder="输入补充要求或修复指令，直接续聊原编码会话并重跑构建单测..." />
          <button class="warn mini-btn" onclick="rerunStageWithInput(${t.id}, 'implement', 'implRerunNote')">续聊编码并重跑</button>
        </div>` : ''}
      </div>
    `;
  } else if (state.activeTab === 'mr') {
    const showGateB = t.status === 'WAIT_MR_APPROVAL' || (t.status === 'FAILED' && t.current_stage === 'deliver');
    const suggested = new Set(draft.suggested_files || []);
    const fileChecks = files.length ? files.map(f => `
      <label class="file-row">
        <input type="checkbox" class="mr-file-cb" value="${esc(f.path)}" ${suggested.size === 0 || suggested.has(f.path) ? 'checked' : ''} />
        <span style="color:var(--primary);min-width:24px;">${esc(f.status)}</span>
        <span>${esc(f.path)}</span>
      </label>
    `).join('') : '<div class="hint">当前仓库没有未提交变更文件</div>';

    // 交付证明（Proof of Work）核验卡（软门禁默认：红/黄灯置顶展示，允许勾选强制放行）
    const pow = d.proof_of_work;
    const powIcon = (st) => st === 'pass' ? '✅' : (st === 'fail' ? '❌' : '⚠️');
    const powBorder = pow ? (pow.overall === 'fail' ? '#dc2626' : (pow.overall === 'warn' ? '#d97706' : '#16a34a')) : '#cbd5e1';
    const powBg = pow ? (pow.overall === 'fail' ? '#fef2f2' : (pow.overall === 'warn' ? '#fffbeb' : '#f0fdf4')) : '#f8fafc';
    const powHtml = pow ? `
      <div class="section-card" style="border-color:${powBorder};background:${powBg};">
        <h4>
          <span>📋 交付证明核验（Proof of Work · ${pow.passed_count}/${pow.total_count} 通过）</span>
          <span class="muted-sm">${pow.has_blocking_issues ? '存在红灯项，请核对或勾选强行放行' : (pow.warn_count ? '存在黄灯提示项' : '全部达标')}</span>
        </h4>
        <div style="display:flex;flex-direction:column;gap:5px;font-size:13px;">
          ${(pow.items || []).map(it =>
            `<div>${powIcon(it.status)} <strong>${esc(it.label)}</strong>：<span class="muted-sm" style="color:inherit;">${esc(it.detail)}</span></div>`
          ).join('')}
        </div>
      </div>
    ` : '';

    // GitLab MR 评审意见闭环（changes-requested）卡片
    const mw = d.mr_watch;
    const showMrWatch = t.status === 'DELIVERED' || Boolean(mw);
    const mwPending = mw?.pending_comments || [];
    const mwMrs = mw?.mrs || [];
    const mwMaxRetries = state.health?.mr_watch?.max_retries ?? 2;
    const mrWatchHtml = showMrWatch ? `
      <div class="section-card" style="border-color:${mw?.escalated ? '#dc2626' : (mwPending.length ? '#d97706' : '#cbd5e1')};">
        <h4>
          <span>🔁 GitLab MR 评审意见闭环（0 额度轮询 · 半自动合并修复）</span>
          <div class="row" style="gap:6px;">
            <button class="mini-btn" ${t.is_running ? 'disabled' : ''} onclick="pollMrWatch(${t.id})">立即拉取评审评论</button>
            <button class="mini-btn" onclick="toggleMrWatch(${t.id}, ${mw?.enabled ? 'false' : 'true'})">${mw?.enabled ? '暂停监听' : '开启监听'}</button>
          </div>
        </h4>
        <div class="hint" style="margin-bottom:8px;">
          监听状态：<strong>${mw?.enabled ? '运行中' : '已暂停/未登记'}</strong>
          · 已修复轮次：<code>${mw?.fix_rounds || 0} / ${mwMaxRetries}</code>
          · 上次拉取：<code>${esc(mw?.last_polled_at || '尚未拉取')}</code>
          ${mw?.waiting_quiet_sec ? ` · <span style="color:#b45309;">防抖等待中（约 ${mw.waiting_quiet_sec}s）</span>` : ''}
        </div>
        ${mwMrs.length ? `
          <div style="margin-bottom:8px;font-size:13px;">
            追踪 MR：${mwMrs.map(m =>
              `<a href="${esc(m.web_url)}" target="_blank" style="margin-right:10px;">!${esc(m.iid)} (${esc(m.target)} · ${esc(m.state)})</a>`
            ).join('')}
          </div>
        ` : '<div class="hint" style="margin-bottom:8px;">尚未登记 open MR，可点右上角「立即拉取评审评论」自动按当前分支发现。</div>'}
        ${mw?.escalated ? `
          <div class="err-banner" style="margin-bottom:8px;">
            <strong>🛑 已触发熔断升级叫人：</strong>${esc(mw.escalate_reason || '超过重试次数或超时上限')}
          </div>
        ` : ''}
        ${mw?.error_message ? `<div class="hint" style="color:var(--danger);margin-bottom:8px;">拉取告警：${esc(mw.error_message)}</div>` : ''}
        ${mwPending.length ? `
          <div class="form-field">
            <label>待处理评审评论（共 ${mwPending.length} 条，勾选后一次性打包修复、只编译一次）：</label>
            <div class="file-list" style="max-height:220px;">
              ${mwPending.map(c => `
                <label class="file-row" style="align-items:flex-start;">
                  <input type="checkbox" class="mr-comment-cb" value="${c.note_id}" checked />
                  <div>
                    <div><strong>${esc(c.author)}</strong> <span class="muted-sm">[!${esc(c.mr_iid)} ${esc(c.mr_target)}]${c.file_path ? ' ' + esc(c.file_path) + (c.line ? ':' + c.line : '') : ''}</span></div>
                    <div style="white-space:pre-wrap;font-size:12px;margin-top:2px;">${esc(c.body)}</div>
                  </div>
                </label>
              `).join('')}
            </div>
          </div>
          <div class="form-field">
            <input type="text" id="mrWatchExtraNote" placeholder="可选：给修复代理补充说明（如某条只需解释无需改动）..." />
          </div>
          <div class="row" style="flex-wrap:wrap;gap:10px;margin-bottom:8px;">
            <label class="check-row"><input type="checkbox" id="chkMrWatchFresh" checked /> 开新会话修复（Fresh Context）</label>
            ${mw?.escalated ? `<label class="check-row" style="color:var(--danger);"><input type="checkbox" id="chkMrWatchOverride" /> 人工确认解除熔断再修一轮</label>` : ''}
          </div>
          <button class="primary" ${t.is_running ? 'disabled' : ''} onclick="triggerMrWatchFix(${t.id})">🔧 合并修复选中评论（修完停在闸门 B，绝不自动 push）</button>
        ` : '<div class="hint">当前暂无待处理的新评审意见。</div>'}
      </div>
    ` : '';

    tabBody = `
      ${powHtml}
      ${mrWatchHtml}
      ${renderModuleRunBar('draft_mr', '起草 MR 草稿', true)}
      ${showGateB ? `
      <div class="gate-banner">
        <h3>🛑 闸门 B：复核验证报告与草稿后，勾选文件批准执行 mr-create.sh</h3>
        <div class="form-field">
          <label>选择本次 git add 要提交的文件（逐个文件添加，绝不 git add -A）</label>
          <div class="file-list">${fileChecks}</div>
        </div>
        <label class="check-row">
          <input type="checkbox" id="chkWriteZentao" checked /> 同步写入禅道备注（禅道备注删不掉，请核对下方纯文本内容）
        </label>
        ${pow?.has_blocking_issues ? `
        <div style="margin:8px 0;padding:8px;border:1px dashed #dc2626;border-radius:6px;background:#fff;">
          <label class="check-row" style="color:#991b1b;">
            <input type="checkbox" id="chkForcePow" /> 交付证明存在红灯项，我已人工复核确认强制放行
          </label>
          <input type="text" id="powForceReason" placeholder="可选：填写放行说明（会记录到审计事件流）..." style="margin-top:4px;" />
        </div>` : ''}
        <div class="row">
          <button onclick="saveDraft(${t.id})">仅保存草稿修改</button>
          <button onclick="approveMr(${t.id}, true)" ${t.is_running?'disabled':''}>再跑一次 Dry-Run 预检</button>
          <button class="success" onclick="approveMr(${t.id}, false)" ${t.is_running?'disabled':''}>✓ 确认批准并执行 mr-create.sh 交付</button>
        </div>
      </div>` : ''}
      <div class="section-card">
        <h4>mr-create.sh --dry-run 预检输出</h4>
        <pre class="doc-view" style="max-height:170px;">${esc(draft.dry_run_output || '（尚未运行 dry-run）')}</pre>
      </div>
      <div class="section-card">
        <h4>MR 标题与 Commit 信息</h4>
        <div class="form-field">
          <label>MR 标题（不带 Draft:）</label>
          <input type="text" id="draftMrTitle" value="${esc(draft.mr_title || '')}" />
        </div>
        <div class="form-field">
          <label>Commit 信息（mr-commit.txt）</label>
          <textarea id="draftCommitMsg" class="code-area" style="min-height:95px;">${esc(draft.commit_message || '')}</textarea>
        </div>
      </div>
      <div class="section-card">
        <h4>
          <span>MR 描述（mr-desc.md）</span>
          <span class="mode-switch">
            <button class="${!state.mrDescEditMode ? 'active' : ''}" onclick="setMrDescMode(false)">Markdown 预览</button>
            <button class="${state.mrDescEditMode ? 'active' : ''}" onclick="setMrDescMode(true)">编辑源码</button>
          </span>
        </h4>
        <textarea id="draftMrDesc" class="code-area" style="min-height:190px;display:${state.mrDescEditMode ? 'block' : 'none'};">${esc(draft.mr_description || '')}</textarea>
        <div class="md-body" id="draftMrDescPreview" style="display:${state.mrDescEditMode ? 'none' : 'block'};">${renderMarkdown(draft.mr_description)}</div>
      </div>
      <div class="section-card">
        <h4>禅道备注（纯文本，绝不写测试库自测 SQL）</h4>
        <textarea id="draftZentaoNote" class="code-area" style="min-height:220px;">${esc(draft.zentao_note || '')}</textarea>
      </div>
      ${art.deliver_result ? `
      <div class="section-card">
        <h4>mr-create.sh 交付回读结果</h4>
        ${renderModuleRunBar('deliver', '执行交付', false)}
        <pre class="doc-view">${esc(art.deliver_result)}</pre>
      </div>` : ''}
    `;
  } else if (state.activeTab === 'zentao') {
    tabBody = `
      <div class="section-card">
        <h4>禅道原始信息与用户补充（docs/zentao.md）</h4>
        <div class="md-body">${renderMarkdown(art.zentao_md)}</div>
      </div>
    `;
  } else if (state.activeTab === 'logs') {
    const runs = d.step_runs || [];
    const events = d.events || [];
    tabBody = `
      <div class="section-card">
        <h4>阶段执行记录与结构化轨迹</h4>
        <table>
          <thead><tr><th>ID</th><th>阶段</th><th>引擎</th><th>状态</th><th>耗时 / 费用</th><th>摘要</th><th>轨迹 / 日志</th></tr></thead>
          <tbody>
            ${runs.map(r => `
              <tr>
                <td>#${r.id}</td>
                <td><code>${esc(r.stage)}</code> #${r.attempt}</td>
                <td>${esc(r.engine)}${r.model ? '<br/><span class="muted-sm">' + esc(r.model) + '</span>' : ''}</td>
                <td><span class="status-badge ${r.status==='SUCCESS'?'st-DELIVERED':r.status==='FAILED'?'st-FAILED':'st-ANALYZING'}">${esc(r.status)}</span></td>
                <td>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + 's' : '-'}${r.cost_usd > 0 ? '<br/><span class="muted-sm">$' + Number(r.cost_usd).toFixed(3) + '</span>' : ''}</td>
                <td style="max-width:250px;word-break:break-word;">${esc(r.summary || '-')}</td>
                <td>
                  <div class="row" style="gap:4px;">
                    ${r.trace_path ? `<button class="mini-btn" onclick="openRunTrace(${t.id}, ${r.id}, '${esc(r.stage)}')">轨迹</button>` : ''}
                    ${r.log_path ? `<button class="mini-btn" onclick="openRunLog(${t.id}, ${r.id}, '${esc(r.stage)}')">日志</button>` : ''}
                  </div>
                </td>
              </tr>
            `).join('') || '<tr><td colspan="7" class="muted-sm">暂无执行记录</td></tr>'}
          </tbody>
        </table>
      </div>
      <div class="section-card">
        <h4>审计事件流</h4>
        <table>
          <thead><tr><th>时间</th><th>事件</th><th>说明</th></tr></thead>
          <tbody>
            ${events.map(e => `
              <tr>
                <td style="white-space:nowrap;">${esc(e.created_at)}</td>
                <td><code>${esc(e.event_type)}</code></td>
                <td style="word-break:break-word;">${esc(e.message)}</td>
              </tr>
            `).join('') || '<tr><td colspan="3" class="muted-sm">暂无事件</td></tr>'}
          </tbody>
        </table>
      </div>
    `;
  }

  document.getElementById('detailBody').innerHTML =
    stepperHtml + metaHtml + takeoverHtml + conflictHtml + liveHtml + errHtml + manualSelfHtml + reviewDecisionHtml + tabsHtml + tabBody;

  const traceBox = document.getElementById('liveTraceList');
  if (traceBox) traceBox.scrollTop = traceBox.scrollHeight;
  const chatList = document.getElementById('planChatList');
  if (chatList) chatList.scrollTop = chatList.scrollHeight;
}

function toggleLiveCollapse() {
  state.liveCollapsed = !state.liveCollapsed;
  const box = document.getElementById('liveTraceList');
  if (box) box.style.display = state.liveCollapsed ? 'none' : 'block';
  renderDetail();
}

async function rerunStageWithInput(taskId, stage, inputId) {
  const feedback = (document.getElementById(inputId)?.value || '').trim();
  if (!feedback) { alert('请先输入补充要求或修复指令'); return; }
  try {
    await api(`/api/tasks/${taskId}/retry`, {
      method: 'POST',
      body: JSON.stringify({ stage, feedback, resume_session: true }),
    });
    toast(`已带补充指令重跑 [${stage}]`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('重跑失败：' + e.message); }
}

// ==================== 技术/业务问题分流与产品钉钉沟通 ====================

const PQA_STATUS_META = {
  DRAFT: { label: '草稿待发送', cls: 'st-WAIT_PLAN_APPROVAL' },
  SENT_WAITING: { label: '已发送 · 等待产品回复（每5分钟轮询）', cls: 'st-ANALYZING' },
  REPLIED_UPDATING: { label: '收到回复 · 正在更新方案', cls: 'st-ANALYZING' },
  REPLIED_DONE: { label: '已同步产品回复到方案', cls: 'st-DELIVERED' },
};

const PQA_SOURCE_LABEL = {
  dingtalk_table: { text: '来自钉钉项目进度表', cls: 'ok' },
  zentao_creator: { text: '来自禅道创建人', cls: '' },
  self_detected: { text: '检测到是本人·请改选产品', cls: 'warn' },
  manual: { text: '手工指定', cls: '' },
};

const PQA_GROUP_TAIL_HINT = '麻烦帮忙按序号确认一下，有补充也可以直接发群里，收到后我们就按确认口径开工~';
const PQA_DM_TAIL_HINT = '麻烦方便时直接「引用回复」这条消息按序号确认一下哈~';

function adaptPqaContentForChannel(content, channel) {
  const txt = String(content || '');
  if (channel === 'dm' && txt.includes(PQA_GROUP_TAIL_HINT)) {
    return txt.replace(PQA_GROUP_TAIL_HINT, PQA_DM_TAIL_HINT);
  }
  if (channel === 'group' && txt.includes(PQA_DM_TAIL_HINT)) {
    return txt.replace(PQA_DM_TAIL_HINT, PQA_GROUP_TAIL_HINT);
  }
  return txt;
}

function getEffectivePqaDraft(inq) {
  if (!inq) return null;
  const serverUpdatedAt = inq.updated_at || '';
  const serverContent = inq.draft_content || '';
  const serverTitle = inq.draft_title || '';

  if (state.pqaDraft && state.pqaDraft._inqId === inq.id) {
    // 后端原地更新了沟通单（如多轮续聊后更新了业务待确认问题）：未手工改过正文则自动同步最新草稿，避免发旧内容
    if (state.pqaDraft._updatedAt !== serverUpdatedAt) {
      state.pqaDraft._updatedAt = serverUpdatedAt;
      if (!state.pqaDraft._contentDirty) {
        state.pqaDraft.draft_title = serverTitle;
        state.pqaDraft.draft_content = serverContent;
        state.pqaDraft._staleWarning = false;
      } else if (serverContent !== state.pqaDraft._serverContent) {
        state.pqaDraft._staleWarning = true;
      }
      state.pqaDraft._serverContent = serverContent;
    }
    return state.pqaDraft;
  }
  state.pqaDraft = {
    _inqId: inq.id,
    _updatedAt: serverUpdatedAt,
    _serverContent: serverContent,
    _contentDirty: false,
    _staleWarning: false,
    product_name: inq.product_name || '',
    product_user_id: inq.product_user_id || '',
    product_open_id: inq.product_open_id || '',
    product_source: inq.product_source || '',
    tester_name: inq.tester_name || '',
    tester_user_id: inq.tester_user_id || '',
    group_name: inq.group_name || '',
    draft_title: serverTitle,
    draft_content: serverContent,
  };
  return state.pqaDraft;
}

function resetPqaDraftFromServer() {
  state.pqaDraft = null;
  renderDetail();
}

function updatePqaField(field, val) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const d = getEffectivePqaDraft(inq);
  d[field] = val;
  if (field === 'draft_content' || field === 'draft_title') {
    d._contentDirty = true;
  }
}

function renderProductQASection(t, inq, planMd) {
  if (!inq) {
    if (!planMd || !planMd.trim()) return '';
    return `
      <div class="pqa-empty-bar">
        <span>📋 方案已生成：可自动拆分「🔧 技术待你定」与「📋 业务问产品」，并从钉钉项目进度表自动匹配产品/测试同事。</span>
        <button class="primary mini-btn" ${state.pqaLoading ? 'disabled' : ''} onclick="prepareProductQA(${t.id})">
          ${state.pqaLoading ? '正在查钉钉表并拆分...' : '自动拆分问题 & 匹配产品同事'}
        </button>
      </div>
    `;
  }

  const draft = getEffectivePqaDraft(inq);
  const stMeta = PQA_STATUS_META[inq.status] || { label: inq.status, cls: 'st-QUEUED' };
  const srcMeta = PQA_SOURCE_LABEL[draft.product_source] || (draft.product_user_id ? { text: draft.product_source || '已匹配', cls: '' } : { text: '未匹配·请搜索选择', cls: 'warn' });
  const techQs = inq.tech_questions || [];
  const bizQs = inq.biz_questions || [];
  const replies = inq.replies || [];
  const pendingReplies = inq.pending_replies || [];
  const isSent = inq.status === 'SENT_WAITING' || inq.status === 'REPLIED_UPDATING' || inq.status === 'REPLIED_DONE';
  const showComposer = !isSent || state.pqaShowComposer;

  const hitsHtml = (state.pqaSearchHits || []).length
    ? `<div class="pqa-search-hits">
        ${state.pqaSearchHits.map((u, idx) => `
          <button class="pqa-hit-btn" onclick="pickDingTalkUser(${idx})" title="点击设为${state.pqaSearchRole === 'tester' ? '测试同事' : '产品同事'}">
            ${esc(u.name || u.user_id)}${u.title ? ' · ' + esc(u.title) : ''}${u.dept ? ' (' + esc(u.dept) + ')' : ''}${u.open_id ? ' ✓@' : ''}
          </button>
        `).join('')}
       </div>`
    : '';

  const sentInfoHtml = isSent ? `
    <div class="pqa-people" style="background:#f0fdf4;border-color:#bbf7d0;">
      <div class="row" style="justify-content:space-between;">
        <div>
          <strong>发送方式：</strong>
          ${inq.channel === 'group'
            ? `任务专项群 <code>${esc(inq.group_name || inq.group_id)}</code>（已 @${esc(inq.product_name || '产品')}）`
            : `钉钉私聊 <strong>${esc(inq.product_name || inq.product_user_id)}</strong>（防串单：引用或带 #${esc(t.zentao_id)} 自动吸收）`}
          <span class="muted-sm" style="margin-left:8px;">发送于 ${esc(inq.sent_at || '-')} · 上次轮询 ${esc(inq.last_polled_at || '尚未轮询')}</span>
        </div>
        <div class="row" style="gap:6px;">
          <button class="mini-btn" onclick="togglePqaComposer()">${state.pqaShowComposer ? '收起追问框' : '继续追问'}</button>
          <button class="primary mini-btn" ${state.pqaLoading ? 'disabled' : ''} onclick="pollProductQA(${t.id})">${state.pqaLoading ? '拉取中...' : '🔄 立即拉取产品回复'}</button>
        </div>
      </div>
    </div>
  ` : '';

  const pendingHtml = pendingReplies.length ? `
    <div class="pqa-pending-box">
      <div style="font-weight:700;color:#92400e;margin-bottom:6px;">
        ⚠️ 私聊收到 ${pendingReplies.length} 条未引用消息（防串单保护，请勾选属于 #${esc(t.zentao_id)} 的回复后吸收到方案）
      </div>
      ${pendingReplies.map(r => `
        <label class="check-row" style="font-weight:400;align-items:flex-start;margin-bottom:6px;">
          <input type="checkbox" class="pqa-pending-cb" value="${esc(r.id)}" checked style="margin-top:3px;" />
          <span><strong>${esc(r.sender || '产品')}</strong> <span class="muted-sm">[${esc(r.time || '')}]</span>：${esc(r.content || '')}</span>
        </label>
      `).join('')}
      <div class="row" style="margin-top:8px;">
        <input type="text" id="pqaAbsorbNote" class="flex-1" placeholder="可选：给 AI 修订方案时的补充说明..." />
        <button class="success mini-btn" ${t.is_running ? 'disabled' : ''} onclick="absorbProductReplies(${t.id})">✓ 确认属于本单并吸收到方案</button>
      </div>
    </div>
  ` : '';

  const repliesHtml = replies.length ? `
    <div class="pqa-replies">
      <div class="row" style="justify-content:space-between;margin-bottom:6px;">
        <strong style="font-size:12.5px;color:#166534;">✅ 已确认的产品/群内回复（${replies.length} 条）</strong>
        ${!t.is_running ? `<button class="mini-btn" onclick="absorbProductReplies(${t.id})">再次带入方案续聊</button>` : ''}
      </div>
      ${replies.map(r => `
        <div class="pqa-reply-item">
          <div><strong>${esc(r.sender || '同事')}</strong> <span class="muted-sm">[${esc(r.time || '')}]</span></div>
          ${r.quoted ? `<div class="muted-sm" style="border-left:2px solid #cbd5e1;padding-left:6px;margin:2px 0;">引用：${esc(r.quoted)}</div>` : ''}
          <div class="md-body md-compact">${renderMarkdown(r.content || '')}</div>
        </div>
      `).join('')}
    </div>
  ` : '';

  return `
    <div class="pqa-card">
      <div class="pqa-head">
        <div class="pqa-head-title">
          <span>🔧 技术待你定 vs 📋 业务问产品</span>
          <span class="status-badge ${stMeta.cls}">${esc(stMeta.label)}</span>
        </div>
        <div class="row" style="gap:6px;">
          <button class="mini-btn" ${state.pqaLoading ? 'disabled' : ''} onclick="prepareProductQA(${t.id})" title="重新解析 docs/plan.md 并回查钉钉项目表">
            ${state.pqaLoading ? '处理中...' : '重新提取/查人'}
          </button>
        </div>
      </div>

      <div class="pqa-split">
        <div class="pqa-box tech">
          <div class="pqa-box-head">
            <span>🔧 技术 / 研发待确认（待你定 · ${techQs.length} 项）</span>
            ${techQs.length ? `<button class="mini-btn" onclick="fillTechQuestionsToChat()">填入续聊框</button>` : ''}
          </div>
          ${techQs.length
            ? `<div class="md-body pqa-q-md">${renderMarkdown(formatQuestionsAsMarkdown(techQs))}</div>`
            : `<div class="hint">无纯技术待拍板项（或在下方续聊框直接回复技术意见）。</div>`}
        </div>
        <div class="pqa-box biz">
          <div class="pqa-box-head">
            <span>📋 业务 / 需求待确认（问产品 · ${bizQs.length} 项）</span>
          </div>
          ${bizQs.length
            ? `<div class="md-body pqa-q-md">${renderMarkdown(formatQuestionsAsMarkdown(bizQs))}</div>`
            : `<div class="hint">未识别到需要问产品的业务问题；如需沟通可直接在下方编辑内容发送。</div>`}
        </div>
      </div>

      ${inq.error_message ? `<div class="err-banner" style="margin-bottom:10px;padding:8px 10px;">钉钉调用提示：${esc(inq.error_message)}</div>` : ''}

      <div class="pqa-people">
        <div class="pqa-people-row">
          <span><strong>产品同事：</strong>${draft.product_name ? `<strong>${esc(draft.product_name)}</strong>` : '<span style="color:var(--warn);">未识别</span>'}</span>
          <span class="pqa-src-tag ${srcMeta.cls}">${esc(srcMeta.text)}</span>
          ${draft.product_user_id ? `<code style="font-size:11px;">uid:${esc(draft.product_user_id)}</code>` : ''}
          ${draft.product_open_id ? `<span class="muted-sm" style="color:var(--success);">✓ 支持群内 @提醒</span>` : (draft.product_user_id ? `<span class="muted-sm">（发群消息时自动补查 @ID）</span>` : '')}
        </div>
        <div class="pqa-people-row">
          <span><strong>测试同事（建专项群自动拉入）：</strong>${draft.tester_name ? `<strong>${esc(draft.tester_name)}</strong>` : '<span class="muted-sm">未匹配（可不拉或下方搜索添加）</span>'}</span>
          ${draft.tester_user_id ? `<code style="font-size:11px;">uid:${esc(draft.tester_user_id)}</code><button class="mini-btn" onclick="clearProductQATester()">移除测试</button>` : ''}
        </div>
        <div class="row" style="gap:6px;">
          <select id="pqaSearchRole" style="width:120px;padding:4px 6px;font-size:12px;" onchange="state.pqaSearchRole=this.value">
            <option value="product" ${state.pqaSearchRole !== 'tester' ? 'selected' : ''}>改选产品</option>
            <option value="tester" ${state.pqaSearchRole === 'tester' ? 'selected' : ''}>改选测试</option>
          </select>
          <input type="text" id="pqaUserSearchInput" class="flex-1" style="padding:5px 8px;font-size:12.5px;"
            value="${esc(state.pqaSearchQuery || '')}"
            oninput="state.pqaSearchQuery=this.value"
            onkeydown="if(event.key==='Enter'){event.preventDefault();searchDingTalkUsers();}"
            placeholder="输入姓名搜索钉钉通讯录（如：张三）..." />
          <button class="mini-btn" onclick="searchDingTalkUsers()">搜钉钉通讯录</button>
        </div>
        ${hitsHtml}
      </div>

      ${sentInfoHtml}

      ${showComposer ? `
      <div class="pqa-people" style="margin-bottom:0;">
        <div class="row" style="margin-bottom:8px;">
          <div class="flex-1">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">专项群名称（点“建群”时生效）</label>
            <input type="text" id="pqaGroupName" value="${esc(draft.group_name)}" oninput="updatePqaField('group_name', this.value)" placeholder="#编号 任务简称" />
          </div>
          <div class="flex-1">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">消息标题</label>
            <input type="text" id="pqaDraftTitle" value="${esc(draft.draft_title)}" oninput="updatePqaField('draft_title', this.value)" />
          </div>
        </div>
        <div class="form-field" style="margin-bottom:8px;">
          ${draft._staleWarning ? `
          <div class="err-banner" style="margin-bottom:8px;padding:6px 10px;background:#fffbeb;border-color:#d97706;color:#92400e;">
            <div class="row" style="justify-content:space-between;">
              <span>⚠️ 方案已更新，上方业务待确认问题已变化；当前编辑区仍保留你之前的手动修改。</span>
              <button class="mini-btn" onclick="resetPqaDraftFromServer()">同步最新问题草稿</button>
            </div>
          </div>` : ''}
          <div class="row" style="justify-content:space-between;margin-bottom:5px;">
            <label style="margin:0;">发给产品同事的消息草稿（发前可切“编辑源码”任意修改）</label>
            <span class="mode-switch">
              <button class="${!state.pqaDraftEditMode ? 'active' : ''}" onclick="setPqaDraftMode(false)">Markdown 预览</button>
              <button class="${state.pqaDraftEditMode ? 'active' : ''}" onclick="setPqaDraftMode(true)">编辑源码</button>
            </span>
          </div>
          ${state.pqaDraftEditMode
            ? `<textarea id="pqaDraftContent" rows="8" oninput="updatePqaField('draft_content', this.value)">${esc(draft.draft_content)}</textarea>`
            : `<div class="md-body pqa-draft-preview">${renderMarkdown(draft.draft_content)}</div>`
          }
        </div>
        <div class="row" style="justify-content:space-between;">
          <span class="muted-sm">发送后后台每 5 分钟自动轮询回复（零 AI 额度），收到回复自动 --resume 更新方案。</span>
          <div class="row" style="gap:6px;">
            <button class="mini-btn" ${state.pqaLoading ? 'disabled' : ''} onclick="saveProductQADraft(${t.id})">保存草稿</button>
            <button ${state.pqaLoading ? 'disabled' : ''} onclick="sendProductQA(${t.id}, 'dm')" title="仅适合1条简单确认；收到未引用私聊会先挂起等你确认防串单">💬 直接钉钉私聊产品</button>
            <button class="primary" ${state.pqaLoading ? 'disabled' : ''} onclick="sendProductQA(${t.id}, 'group')" title="建立内部专项群（你 + 产品${draft.tester_name ? ' + 测试 ' + draft.tester_name : ''}），彻底零串单">
              👥 ${inq.group_id ? '在任务专项群继续 @产品' : '建任务专项群并 @产品（推荐）'}
            </button>
          </div>
        </div>
      </div>` : ''}

      ${pendingHtml}
      ${repliesHtml}
    </div>
  `;
}

function formatQuestionsAsMarkdown(items) {
  return (items || []).map((q, idx) => {
    const lines = String(q || '').split('\n');
    const first = (lines[0] || '').trim();
    const rest = lines.slice(1).filter(l => l.trim()).map(l => `   ${l.trim()}`);
    return [`${idx + 1}. ${first}`, ...rest].join('\n');
  }).join('\n');
}

function setPqaDraftMode(isEdit) {
  if (!isEdit) {
    const ta = document.getElementById('pqaDraftContent');
    if (ta) updatePqaField('draft_content', ta.value);
  }
  state.pqaDraftEditMode = isEdit;
  renderDetail();
}

function togglePqaComposer() {
  state.pqaShowComposer = !state.pqaShowComposer;
  renderDetail();
}

function fillTechQuestionsToChat() {
  const techQs = state.selectedDetail?.product_inquiry?.tech_questions || [];
  if (!techQs.length) return;
  const tpl = '关于技术/研发待确认项，我的决定如下：\n' +
    techQs.map((q, i) => `${i + 1}. （请填写结论）  // 原问题：${q.split('\n')[0].slice(0, 60)}`).join('\n');
  state.planChatDraft = state.planChatDraft ? `${state.planChatDraft}\n\n${tpl}` : tpl;
  renderDetail();
  const ta = document.getElementById('planChatInput');
  if (ta) ta.focus();
}

async function prepareProductQA(taskId) {
  state.pqaLoading = true;
  renderDetail();
  try {
    await api(`/api/tasks/${taskId}/product-qa/prepare`, { method: 'POST' });
    state.pqaDraft = null;
    state.pqaSearchHits = [];
    toast('已完成问题分流并匹配产品/测试同事');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('拆分/匹配失败：' + e.message);
  } finally {
    state.pqaLoading = false;
    renderDetail();
  }
}

async function searchDingTalkUsers() {
  const kw = (document.getElementById('pqaUserSearchInput')?.value || state.pqaSearchQuery || '').trim();
  if (!kw) { alert('请输入同事姓名关键词'); return; }
  state.pqaSearchQuery = kw;
  try {
    const res = await api(`/api/dingtalk/users/search?q=${encodeURIComponent(kw)}`);
    state.pqaSearchHits = res.users || [];
    if (!state.pqaSearchHits.length) toast(`未在钉钉通讯录查到「${kw}」`);
    renderDetail();
  } catch (e) {
    alert('搜索钉钉通讯录失败：' + e.message);
  }
}

function pickDingTalkUser(idx) {
  const u = (state.pqaSearchHits || [])[idx];
  const inq = state.selectedDetail?.product_inquiry;
  if (!u || !inq) return;
  const d = getEffectivePqaDraft(inq);
  if (state.pqaSearchRole === 'tester') {
    d.tester_name = u.name || '';
    d.tester_user_id = u.user_id || '';
    toast(`已设为测试同事：${u.name}`);
  } else {
    d.product_name = u.name || '';
    d.product_user_id = u.user_id || '';
    d.product_open_id = u.open_id || '';
    d.product_source = 'manual';
    toast(`已设为产品同事：${u.name}`);
  }
  state.pqaSearchHits = [];
  renderDetail();
}

function clearProductQATester() {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const d = getEffectivePqaDraft(inq);
  d.tester_name = '';
  d.tester_user_id = '';
  renderDetail();
}

async function saveProductQADraft(taskId) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const d = getEffectivePqaDraft(inq);
  state.pqaLoading = true;
  renderDetail();
  try {
    await api(`/api/tasks/${taskId}/product-qa`, {
      method: 'PUT',
      body: JSON.stringify({
        product_name: d.product_name,
        product_user_id: d.product_user_id,
        product_open_id: d.product_open_id,
        product_source: d.product_source || 'manual',
        tester_name: d.tester_name,
        tester_user_id: d.tester_user_id,
        group_name: d.group_name,
        draft_title: d.draft_title,
        draft_content: d.draft_content,
      }),
    });
    state.pqaDraft = null;
    toast('产品沟通草稿已保存');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('保存草稿失败：' + e.message);
  } finally {
    state.pqaLoading = false;
    renderDetail();
  }
}

async function sendProductQA(taskId, channel) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const d = getEffectivePqaDraft(inq);
  if (!d.product_user_id) {
    alert('请先在上方搜索并选择产品同事的钉钉账号');
    return;
  }
  if (!(d.draft_content || '').trim()) {
    alert('请填写要发给产品同事的消息正文');
    return;
  }
  const adaptedContent = adaptPqaContentForChannel(d.draft_content, channel);
  const previewText = adaptedContent.length > 260 ? adaptedContent.slice(0, 260) + '...' : adaptedContent;
  const chDesc = channel === 'group'
    ? (inq.group_id
      ? `在已有任务专项群「${d.group_name || inq.group_id}」发送并 @${d.product_name || d.product_user_id}`
      : `新建内部任务专项群「${d.group_name}」（成员：你 + 产品 ${d.product_name || d.product_user_id}${d.tester_name ? ' + 测试 ' + d.tester_name : ''}）并 @产品`)
    : `直接钉钉私聊发给产品同事 ${d.product_name || d.product_user_id}`;
  if (!confirm(`确认真实发送到钉钉吗？\n\n方式：${chDesc}\n标题：${d.draft_title}\n\n发送正文预览：\n${previewText}\n\n发送后将每 5 分钟自动轮询回复并续聊更新方案。`)) {
    return;
  }

  state.pqaLoading = true;
  renderDetail();
  try {
    await api(`/api/tasks/${taskId}/product-qa/send`, {
      method: 'POST',
      body: JSON.stringify({
        channel,
        product_user_id: d.product_user_id,
        product_name: d.product_name,
        product_open_id: d.product_open_id,
        product_source: d.product_source || 'manual',
        tester_name: d.tester_name,
        tester_user_id: d.tester_user_id,
        group_name: d.group_name,
        draft_title: d.draft_title || '【业务口径确认】',
        draft_content: adaptedContent,
      }),
    });
    state.pqaDraft = null;
    state.pqaShowComposer = false;
    toast(channel === 'group' ? '已建群并 @产品，后台每 5 分钟自动拉取回复' : '已私聊产品同事，后台每 5 分钟自动拉取回复');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('钉钉发送失败：' + e.message);
  } finally {
    state.pqaLoading = false;
    renderDetail();
  }
}

async function pollProductQA(taskId) {
  state.pqaLoading = true;
  renderDetail();
  try {
    const res = await api(`/api/tasks/${taskId}/product-qa/poll`, { method: 'POST' });
    if (res.new_confirmed > 0) {
      toast(`拉取到 ${res.new_confirmed} 条产品确认回复，已自动续聊更新方案`);
    } else if (res.new_unconfirmed > 0) {
      toast(`私聊拉取到 ${res.new_unconfirmed} 条未引用消息，请核对后点“吸收到方案”`);
    } else {
      toast('暂未收到产品同事的新回复');
    }
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('拉取产品回复失败：' + e.message);
  } finally {
    state.pqaLoading = false;
    renderDetail();
  }
}

async function absorbProductReplies(taskId) {
  const cbs = Array.from(document.querySelectorAll('.pqa-pending-cb:checked'));
  const reply_ids = cbs.length ? cbs.map(c => c.value) : null;
  const extra_note = (document.getElementById('pqaAbsorbNote')?.value || '').trim();
  try {
    const res = await api(`/api/tasks/${taskId}/product-qa/absorb`, {
      method: 'POST',
      body: JSON.stringify({ reply_ids, extra_note }),
    });
    toast(`已吸收 ${res.absorbed_count} 条产品回复，正在原会话 --resume 更新方案...`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) {
    alert('吸收回复失败：' + e.message);
  }
}

// ==================== 交互操作 ====================

function switchTab(tab) {
  state.activeTab = tab;
  renderDetail();
}

function setPlanMode(isEdit) {
  if (!isEdit) {
    const ed = document.getElementById('planEditor');
    if (ed) state.planDraftText = ed.value;
  }
  state.planEditMode = isEdit;
  renderDetail();
}

function setMrDescMode(isEdit) {
  state.mrDescEditMode = isEdit;
  const ta = document.getElementById('draftMrDesc');
  const pv = document.getElementById('draftMrDescPreview');
  if (ta && pv) {
    ta.style.display = isEdit ? 'block' : 'none';
    pv.style.display = isEdit ? 'none' : 'block';
    if (!isEdit) pv.innerHTML = renderMarkdown(ta.value);
    document.querySelectorAll('.mode-switch').forEach(sw => {
      if (sw.closest('.section-card')?.querySelector('#draftMrDesc')) {
        const btns = sw.querySelectorAll('button');
        if (btns.length === 2) {
          btns[0].classList.toggle('active', !isEdit);
          btns[1].classList.toggle('active', isEdit);
        }
      }
    });
  } else {
    renderDetail();
  }
}

function openModal(id) { document.getElementById(id).classList.add('open'); }
function closeModal(id) { document.getElementById(id).classList.remove('open'); }
function openCreateModal() { loadRepos(); openModal('createModal'); }
function openRepoModal() { loadRepos(); openModal('repoModal'); }

async function openInboxModal() {
  openModal('inboxModal');
  await loadZentaoInbox(false);
}

async function loadZentaoInbox(forceRefresh = false) {
  state.inboxLoading = true;
  const wrap = document.getElementById('inboxTableWrap');
  if (forceRefresh && wrap) {
    wrap.innerHTML = '<div class="empty-state" style="padding:36px 12px;">正在重新登录禅道拉取指派给你的 Bug / Task...</div>';
  }
  try {
    const data = await api(`/api/zentao/inbox${forceRefresh ? '?refresh=1' : ''}`);
    state.inbox = data;
    const badge = document.getElementById('inboxBadge');
    if (badge) badge.textContent = String(data.total ?? 0);
    const meta = document.getElementById('inboxMetaText');
    if (meta) {
      meta.textContent = `账号: ${data.account || '-'} · Bug ${data.bug_count || 0} / Task ${data.task_count || 0} · 扫描时间: ${data.fetched_at || '-'}`;
    }
    // 更新筛选芯片计数
    document.querySelectorAll('#inboxFilterChips .chip').forEach(c => {
      const t = c.dataset.type;
      if (t === 'all') c.textContent = `全部 (${data.total || 0})`;
      if (t === 'bug') c.textContent = `Bug (${data.bug_count || 0})`;
      if (t === 'task') c.textContent = `Task (${data.task_count || 0})`;
    });
    renderInboxTable();
  } catch (e) {
    const badge = document.getElementById('inboxBadge');
    if (badge) badge.textContent = '!';
    if (wrap) {
      wrap.innerHTML = `<div class="err-banner" style="margin:12px;">扫描禅道失败：${esc(e.message)}</div>`;
    }
  } finally {
    state.inboxLoading = false;
  }
}

function setInboxTypeFilter(t) {
  state.inboxTypeFilter = t;
  document.querySelectorAll('#inboxFilterChips .chip').forEach(c => {
    c.classList.toggle('active', c.dataset.type === t);
  });
  renderInboxTable();
}

function renderInboxTable() {
  const wrap = document.getElementById('inboxTableWrap');
  if (!wrap || !state.inbox) return;
  const kw = (document.getElementById('inboxSearchInput')?.value || '').trim().toLowerCase();
  const hideIn = !!document.getElementById('inboxHideInPipeline')?.checked;
  const items = (state.inbox.items || []).filter(it => {
    if (state.inboxTypeFilter !== 'all' && it.item_type !== state.inboxTypeFilter) return false;
    if (hideIn && it.in_pipeline) return false;
    if (kw && !(`${it.zentao_id} ${it.title} ${it.opened_by}`.toLowerCase().includes(kw))) return false;
    return true;
  });

  if (!items.length) {
    wrap.innerHTML = '<div class="empty-state" style="padding:36px 12px;">没有符合条件的禅道待办</div>';
    updateInboxSelectedCount();
    return;
  }

  const projects = (state.health?.projects && state.health.projects.length)
    ? state.health.projects
    : (Object.keys(state.health?.projects_config || {}).length
      ? Object.keys(state.health.projects_config)
      : ['backend-service', 'web-app']);

  wrap.innerHTML = `
    <table>
      <thead>
        <tr>
          <th style="width:34px;"><input type="checkbox" id="inboxSelectAll" onchange="toggleInboxSelectAll(this.checked)" /></th>
          <th style="width:110px;">类型 / 编号</th>
          <th>标题与信息</th>
          <th style="width:145px;">目标项目</th>
          <th style="width:130px;">自测模式</th>
          <th style="width:170px;">操作</th>
        </tr>
      </thead>
      <tbody>
        ${items.map(it => {
          const rowKey = `${it.item_type}_${it.zentao_id}`;
          const projOpts = projects.map(p =>
            `<option value="${esc(p)}" ${p === it.suggested_project ? 'selected' : ''}>${esc(p)}</option>`
          ).join('');
          const actionCell = it.in_pipeline
            ? `<button class="mini-btn" onclick="jumpToPipelineTask(${it.pipeline_task_id})">查看流水台 #${it.pipeline_task_id} (${esc(STATUS_LABEL[it.pipeline_status] || it.pipeline_status)})</button>`
            : `<div class="row" style="gap:5px;">
                <button class="primary mini-btn" onclick="enqueueSingleInbox('${esc(it.item_type)}', '${esc(it.zentao_id)}')">进入流水台</button>
                <button class="mini-btn" onclick="prefillCreateFromInbox('${esc(it.item_type)}', '${esc(it.zentao_id)}')">定制录单</button>
              </div>`;
          return `
            <tr data-row-key="${esc(rowKey)}">
              <td>
                <input type="checkbox" class="inbox-cb" value="${esc(rowKey)}"
                  data-type="${esc(it.item_type)}" data-id="${esc(it.zentao_id)}"
                  ${it.in_pipeline ? 'disabled' : ''} onchange="updateInboxSelectedCount()" />
              </td>
              <td>
                <span class="type-pill type-${esc(it.item_type)}">${it.item_type.toUpperCase()}</span>
                <span class="pri-pill pri-${esc(it.pri)}">P${esc(it.pri)}</span>
                <div style="margin-top:3px;font-family:var(--mono);font-size:12px;">
                  <a href="${esc(it.url)}" target="_blank">#${esc(it.zentao_id)}</a>
                </div>
              </td>
              <td>
                <div style="font-weight:600;line-height:1.4;">${esc(it.title)}</div>
                <div class="muted-sm" style="margin-top:3px;">
                  状态: ${esc(it.status || '-')} · 发起: ${esc(it.opened_by || '-')}${it.deadline ? ' · 截止: ' + esc(it.deadline) : ''}
                </div>
              </td>
              <td>
                <select id="inbox_proj_${esc(rowKey)}" ${it.in_pipeline ? 'disabled' : ''}>${projOpts}</select>
              </td>
              <td>
                <select id="inbox_mode_${esc(rowKey)}" ${it.in_pipeline ? 'disabled' : ''}>
                  <option value="auto_local">自动受管联调</option>
                  <option value="unit_only">仅编译单测</option>
                  <option value="manual_local">人工本地自测</option>
                </select>
              </td>
              <td>${actionCell}</td>
            </tr>
          `;
        }).join('')}
      </tbody>
    </table>
  `;
  updateInboxSelectedCount();
}

function toggleInboxSelectAll(checked) {
  document.querySelectorAll('.inbox-cb:not(:disabled)').forEach(cb => { cb.checked = checked; });
  updateInboxSelectedCount();
}

function updateInboxSelectedCount() {
  const cnt = document.querySelectorAll('.inbox-cb:checked').length;
  const el = document.getElementById('inboxSelectedCount');
  const btn = document.getElementById('btnBatchEnqueue');
  if (el) el.textContent = `已选 ${cnt} 条`;
  if (btn) btn.disabled = cnt === 0;
}

function findInboxItem(itemType, zentaoId) {
  return (state.inbox?.items || []).find(
    x => x.item_type === itemType && String(x.zentao_id) === String(zentaoId)
  );
}

function jumpToPipelineTask(taskId) {
  closeModal('inboxModal');
  selectTask(taskId);
}

function prefillCreateFromInbox(itemType, zentaoId) {
  const it = findInboxItem(itemType, zentaoId);
  const rowKey = `${itemType}_${zentaoId}`;
  const proj = document.getElementById(`inbox_proj_${rowKey}`)?.value || it?.suggested_project || 'trade_cloud';
  const mode = document.getElementById(`inbox_mode_${rowKey}`)?.value || 'auto_local';
  closeModal('inboxModal');
  document.getElementById('inZentaoRef').value = it?.url || `${itemType}-${zentaoId}`;
  document.getElementById('inItemType').value = itemType;
  document.getElementById('inProject').value = proj;
  document.getElementById('inSelftestMode').value = mode;
  renderRepoSlotOptions();
  openModal('createModal');
}

async function enqueueSingleInbox(itemType, zentaoId) {
  const it = findInboxItem(itemType, zentaoId);
  const rowKey = `${itemType}_${zentaoId}`;
  const project = document.getElementById(`inbox_proj_${rowKey}`)?.value || it?.suggested_project || 'trade_cloud';
  const selftest_mode = document.getElementById(`inbox_mode_${rowKey}`)?.value || 'auto_local';
  try {
    const res = await api('/api/zentao/inbox/enqueue', {
      method: 'POST',
      body: JSON.stringify({
        items: [{ zentao_id: zentaoId, item_type: itemType, title: it?.title || null, project, selftest_mode }],
        auto_start: true,
      }),
    });
    if (res.created && res.created.length) {
      const t = res.created[0];
      closeModal('inboxModal');
      toast(`已选入 #${t.zentao_id} 进入流水台，正在启动接单与分析`);
      await refreshAll();
      await selectTask(t.id);
      loadZentaoInbox(false).catch(() => {});
    } else if (res.skipped && res.skipped.length) {
      toast(res.skipped[0].reason || '该任务已在流水台中');
      if (res.skipped[0].pipeline_task_id) {
        jumpToPipelineTask(res.skipped[0].pipeline_task_id);
      }
    }
  } catch (e) {
    alert('加入流水台失败：' + e.message);
  }
}

async function batchEnqueueInbox() {
  const cbs = Array.from(document.querySelectorAll('.inbox-cb:checked'));
  if (!cbs.length) return;
  const auto_start = !!document.getElementById('inboxBatchAutoStart')?.checked;
  const items = cbs.map(cb => {
    const itemType = cb.dataset.type;
    const zentaoId = cb.dataset.id;
    const it = findInboxItem(itemType, zentaoId);
    const rowKey = `${itemType}_${zentaoId}`;
    return {
      zentao_id: zentaoId,
      item_type: itemType,
      title: it?.title || null,
      project: document.getElementById(`inbox_proj_${rowKey}`)?.value || it?.suggested_project || 'trade_cloud',
      selftest_mode: document.getElementById(`inbox_mode_${rowKey}`)?.value || 'auto_local',
    };
  });
  try {
    const res = await api('/api/zentao/inbox/enqueue', {
      method: 'POST',
      body: JSON.stringify({ items, auto_start }),
    });
    const createdCnt = (res.created || []).length;
    const skippedCnt = (res.skipped || []).length;
    closeModal('inboxModal');
    toast(`已加入 ${createdCnt} 条到流水台${skippedCnt ? `（跳过 ${skippedCnt} 条已在台内）` : ''}`);
    await refreshAll();
    if (createdCnt) {
      await selectTask(res.created[0].id);
    }
    loadZentaoInbox(false).catch(() => {});
  } catch (e) {
    alert('批量加入失败：' + e.message);
  }
}

function renderRepoSlotOptions() {
  const proj = document.getElementById('inProject').value;
  const sel = document.getElementById('inRepoSlot');
  const matching = state.repos.filter(r => r.project === proj);
  const opts = ['<option value="">自动分配空闲且干净的槽位（推荐）</option>'];
  matching.forEach(r => {
    const tag = r.lock_task_id
      ? `已锁定(#${r.lock_zentao_id || r.lock_task_id})`
      : (r.is_clean ? '空闲·干净' : `空闲·有${(r.dirty_files||[]).length}处未提交`);
    opts.push(`<option value="${esc(r.name)}">${esc(r.name)} [${tag} | ${esc(r.branch || '无git')}]</option>`);
  });
  sel.innerHTML = opts.join('');
}

function renderEngineOverrideInputs() {
  const box = document.getElementById('engineOverridesBox');
  if (!box || !state.health) return;
  const stages = ['analyze', 'implement', 'selftest', 'review', 'draft_mr'];
  const defs = state.health.default_engines || {};
  box.innerHTML = stages.map(st => {
    const d = defs[st] || { engine: 'claude', model: '' };
    const meta = STEP_MAP[st];
    return `
      <div class="engine-grid" title="${esc(meta ? meta.label + '：' + meta.desc : st)}">
        <code style="font-size:12px;cursor:help;">${esc(meta ? meta.label : st)}</code>
        <select id="eng_${st}">
          <option value="${esc(d.engine)}">默认 (${esc(d.engine)})</option>
          <option value="claude">claude</option>
          <option value="agy">agy</option>
          <option value="codex">codex</option>
          <option value="mock">mock (零额度演练)</option>
        </select>
        <input type="text" id="mod_${st}" value="${esc(d.model || '')}" placeholder="模型名（留空用默认）" />
      </div>
    `;
  }).join('');
}

function renderRepoModalBody() {
  const body = document.getElementById('repoModalBody');
  if (!body) return;
  body.innerHTML = `
    <table>
      <thead><tr><th>槽位 / 绝对路径</th><th>项目</th><th>当前分支</th><th>工作区</th><th>锁定状态</th><th>操作</th></tr></thead>
      <tbody>
        ${state.repos.map(r => `
          <tr>
            <td>
              <code>${esc(r.name)}</code>
              <div class="repo-path" onclick="copyText(${JSON.stringify(r.path)}, '已复制路径')" title="点击复制">${esc(r.path)}</div>
            </td>
            <td>${esc(r.project)}</td>
            <td><code>${esc(r.branch || '-')}</code></td>
            <td>${!r.exists ? '<span style="color:var(--danger)">目录缺失</span>' : r.is_clean ? '<span style="color:var(--success)">干净</span>' : `<span style="color:var(--warn);cursor:pointer;text-decoration:underline;" onclick="showRepoDirtyFiles('${esc(r.name)}')" title="${esc((r.dirty_files||[]).join('\n'))}">未提交 (${r.dirty_files.length})</span>`}</td>
            <td>${r.lock_task_id ? `任务 #${r.lock_task_id} (${esc(r.lock_zentao_id || '')})` : '<span class="muted-sm">空闲</span>'}</td>
            <td>${r.lock_task_id ? `<button class="mini-btn" onclick="releaseSlot('${esc(r.name)}')">释放锁</button>` : '-'}</td>
          </tr>
        `).join('')}
      </tbody>
    </table>
  `;
}

function showRepoDirtyFiles(slotName) {
  const r = state.repos.find(x => x.name === slotName);
  if (!r) return;
  document.getElementById('logModalTitle').textContent = `未提交文件明细 · ${r.name}`;
  const files = (r.dirty_files || []).join('\n') || '（无）';
  const ignored = (r.ignored_dirty_files || []).slice(0, 50).join('\n');
  document.getElementById('logModalBody').innerHTML = `
    <div style="margin-bottom:10px;font-size:12.5px;">
      <strong>绝对路径：</strong><code>${esc(r.path)}</code>
      <button class="mini-btn" style="margin-left:8px;" onclick="copyText(${JSON.stringify(r.path)}, '已复制绝对路径')">复制路径</button>
    </div>
    <div style="margin-bottom:6px;font-weight:600;">未提交 / 未跟踪文件（${(r.dirty_files || []).length} 项）：</div>
    <pre class="doc-view" style="max-height:42vh;margin-bottom:12px;">${esc(files)}</pre>
    ${ignored ? `<div style="margin-bottom:6px;font-weight:600;color:var(--muted);">已自动忽略的工具目录/文件（共 ${(r.ignored_dirty_files || []).length} 项，展示前 50）：</div><pre class="doc-view" style="max-height:24vh;">${esc(ignored)}</pre>` : ''}
  `;
  openModal('logModal');
}

async function submitCreateTask() {
  const zentao_ref = document.getElementById('inZentaoRef').value.trim();
  if (!zentao_ref) { alert('请填写禅道编号或链接'); return; }
  const engine_overrides = {};
  ['analyze', 'implement', 'selftest', 'review', 'draft_mr'].forEach(st => {
    const eng = document.getElementById(`eng_${st}`)?.value;
    const mod = document.getElementById(`mod_${st}`)?.value?.trim();
    if (eng) engine_overrides[st] = { engine: eng, model: mod || '' };
  });
  const payload = {
    zentao_ref,
    item_type: document.getElementById('inItemType').value || null,
    project: document.getElementById('inProject').value,
    selftest_mode: document.getElementById('inSelftestMode').value,
    test_command: document.getElementById('inTestCommand').value.trim(),
    repo_slot: document.getElementById('inRepoSlot').value || null,
    existing_branch: document.getElementById('inExistingBranch').value.trim() || null,
    user_notes: document.getElementById('inUserNotes').value.trim(),
    skip_zentao_fetch: document.getElementById('inSkipZentao').checked,
    manual_title: document.getElementById('inManualTitle').value.trim() || null,
    manual_desc: document.getElementById('inManualDesc').value.trim() || null,
    engine_overrides,
    auto_start: true,
  };
  try {
    const res = await api('/api/tasks', { method: 'POST', body: JSON.stringify(payload) });
    closeModal('createModal');
    toast(`已创建任务 #${res.task.id}，开始接单与只读分析`);
    await refreshAll();
    await selectTask(res.task.id);
  } catch (e) { alert('创建失败：' + e.message); }
}

async function chatPlan(taskId, freshSession) {
  const msg = (document.getElementById('planChatInput')?.value || state.planChatDraft || '').trim();
  if (!msg) { alert('请先输入回复或修改意见'); return; }
  // 乐观保留用户刚发出的消息，绝不让输入“瞬间蒸发”
  state.pendingUserMessage = { role: 'user', content: msg, created_at: '刚刚发送' };
  state.planChatDraft = '';
  state.pqaDraft = null;
  state.liveCollapsed = false;
  state.liveStartedMs = Date.now();
  if (state.selectedDetail?.task) {
    state.selectedDetail.task.status = 'ANALYZING';
    state.selectedDetail.task.is_running = true;
    state.selectedDetail.task.current_stage = 'analyze';
  }
  renderDetail();

  try {
    await api(`/api/tasks/${taskId}/chat-plan`, {
      method: 'POST',
      body: JSON.stringify({ message: msg, fresh_session: freshSession }),
    });
    state.planDraftText = null;
    toast(freshSession ? '已新开会话重新分析' : '已发送，正在续聊原会话修订方案...');
    // 稍微等 250ms 让后台 step_run 建好后再拉一次详情，避免拿到空的 live_progress
    setTimeout(() => {
      if (state.selectedTaskId === taskId) {
        reloadSelectedDetail(true).catch(() => {});
        loadTasks().catch(() => {});
      }
    }, 250);
  } catch (e) {
    state.pendingUserMessage = null;
    state.planChatDraft = msg;
    renderDetail();
    alert('操作失败：' + e.message);
  }
}

async function approvePlan(taskId) {
  const ed = document.getElementById('planEditor');
  const plan_content = ed ? ed.value : state.planDraftText;
  const extra_instructions = document.getElementById('planExtraInput')?.value || '';
  const selftest_mode = document.getElementById('gateASelftestMode')?.value || null;
  const test_command = document.getElementById('gateATestCmd')?.value ?? null;
  try {
    await api(`/api/tasks/${taskId}/approve-plan`, {
      method: 'POST',
      body: JSON.stringify({ plan_content, extra_instructions, selftest_mode, test_command }),
    });
    state.planEditMode = false;
    state.planDraftText = null;
    toast('方案已批准，开始编码 → 确定性构建单测 → 自测 → 独立审查');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('操作失败：' + e.message); }
}

async function submitManualSelftest(taskId, passed) {
  const evidence_note = (document.getElementById('manualSelftestInput')?.value || '').trim();
  if (!evidence_note) { alert('请填写自测证据或发现的问题描述'); return; }
  const fresh_session = document.getElementById('chkManualFresh') ? !!document.getElementById('chkManualFresh').checked : true;
  try {
    await api(`/api/tasks/${taskId}/confirm-selftest`, {
      method: 'POST',
      body: JSON.stringify({ evidence_note, passed, fresh_session }),
    });
    toast(passed ? '已确认人工自测通过，进入独立审查' : (fresh_session ? '已开新会话打回编码修复' : '已打回原编码会话修复'));
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('提交失败：' + e.message); }
}

async function submitReviewDecision(taskId, decision) {
  const note = (document.getElementById('reviewDecisionNote')?.value || '').trim();
  const fresh_session = document.getElementById('chkReviewFresh') ? !!document.getElementById('chkReviewFresh').checked : true;
  try {
    await api(`/api/tasks/${taskId}/review-decision`, {
      method: 'POST',
      body: JSON.stringify({ decision, note, fresh_session }),
    });
    toast(decision === 'fix' ? (fresh_session ? '已开新会话按审查意见修复' : '已续聊原编码会话按审查意见修复') : '已忽略审查阻断，继续起草 MR');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('操作失败：' + e.message); }
}

async function pollMrWatch(taskId) {
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/poll`, { method: 'POST' });
    toast(res.new_count ? `拉取到 ${res.new_count} 条新 MR 评审意见` : '已完成拉取，暂无新评审评论');
    await reloadSelectedDetail(true);
  } catch (e) { alert('拉取 MR 评论失败：' + e.message); }
}

async function toggleMrWatch(taskId, enabled) {
  try {
    await api(`/api/tasks/${taskId}/mr-watch/toggle`, {
      method: 'POST',
      body: JSON.stringify({ enabled }),
    });
    toast(enabled ? '已开启 MR 评审意见监听' : '已暂停 MR 评审意见监听');
    await reloadSelectedDetail(true);
  } catch (e) { alert('切换监听失败：' + e.message); }
}

async function triggerMrWatchFix(taskId) {
  const note_ids = Array.from(document.querySelectorAll('.mr-comment-cb:checked')).map(c => Number(c.value));
  if (!note_ids.length) { alert('请至少勾选 1 条评审评论'); return; }
  const extra_note = (document.getElementById('mrWatchExtraNote')?.value || '').trim();
  const fresh_session = document.getElementById('chkMrWatchFresh') ? !!document.getElementById('chkMrWatchFresh').checked : true;
  const override_escalation = !!document.getElementById('chkMrWatchOverride')?.checked;
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/fix`, {
      method: 'POST',
      body: JSON.stringify({ note_ids, extra_note, fresh_session, override_escalation }),
    });
    toast(`已打包 ${res.consumed_count} 条评审意见启动合并修复（第 ${res.fix_rounds} 轮，修完停在闸门 B）`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('触发修复失败：' + e.message); }
}

const BUDGET_STAGE_ORDER = ['analyze', 'implement', 'selftest', 'review', 'draft_mr'];

function openBudgetModal(taskId) {
  state.budgetTaskId = taskId;
  const d = state.selectedDetail;
  const t = d?.task;
  const budget = d?.budget || { spent_usd: 0, limit_usd: 0, default_limit_usd: 8, stage_budgets: {} };
  const sMap = budget.stage_budgets || {};
  const titleEl = document.getElementById('budgetModalTitle');
  if (titleEl) {
    titleEl.textContent = t ? `调整预算限额 · #${t.zentao_id}` : `调整预算限额 · 任务 #${taskId}`;
  }
  const rowsHtml = BUDGET_STAGE_ORDER.map(st => {
    const meta = STEP_MAP[st] || { label: st, desc: '' };
    const info = sMap[st] || { limit_usd: 0, default_usd: 0, max_tool_calls: 0, default_tool_calls: 0, overridden: false };
    return `
      <tr title="${esc(meta.desc)}">
        <td>
          <strong>${esc(meta.label)}</strong> <code>${esc(st)}</code>
          ${info.overridden ? '<span class="pqa-src-tag" style="margin-left:4px;">已定制</span>' : ''}
        </td>
        <td>
          <input type="number" step="0.5" min="0" id="bg_stage_usd_${esc(st)}" value="${Number(info.limit_usd || 0)}" />
          <div class="muted-sm">默认 ${info.default_usd > 0 ? '$' + Number(info.default_usd).toFixed(2) : '不限'}</div>
        </td>
        <td>
          <input type="number" step="10" min="0" id="bg_stage_tools_${esc(st)}" value="${Number(info.max_tool_calls || 0)}" />
          <div class="muted-sm">默认 ${info.default_tool_calls > 0 ? info.default_tool_calls + '次' : '不限'}</div>
        </td>
      </tr>
    `;
  }).join('');

  document.getElementById('budgetModalBody').innerHTML = `
    <div class="budget-summary-bar">
      <div>
        <div><strong>本任务累计总预算上限（USD，填 0 表示不限）</strong></div>
        <div class="muted-sm">当前累计已花 $${Number(budget.spent_usd || 0).toFixed(3)} · 全局默认 $${Number(budget.default_limit_usd || 0).toFixed(2)}</div>
      </div>
      <div class="row" style="gap:6px;">
        <input type="number" step="1" min="0" id="bg_total_usd" value="${Number(budget.limit_usd || 0)}" style="width:110px;border:1px solid #cbd5e1;border-radius:6px;padding:6px 8px;font-family:var(--mono);" />
        <span class="muted-sm">USD</span>
      </div>
    </div>
    <div style="font-size:12.5px;color:var(--muted);margin-bottom:8px;">
      以下仅对<strong>当前任务</strong>生效（填 <code>0</code> 表示不限；<code>--resume</code> 续聊按单轮真实增量计费，不再重复累加历史费用）：
    </div>
    <table class="budget-table">
      <thead>
        <tr>
          <th>阶段</th>
          <th>单轮费用上限 (USD)</th>
          <th>单轮工具调用上限 (次)</th>
        </tr>
      </thead>
      <tbody>${rowsHtml}</tbody>
    </table>
  `;
  openModal('budgetModal');
}

function setBudgetModalAllUnlimited() {
  const totalEl = document.getElementById('bg_total_usd');
  if (totalEl) totalEl.value = '0';
  BUDGET_STAGE_ORDER.forEach(st => {
    const u = document.getElementById(`bg_stage_usd_${st}`);
    const tc = document.getElementById(`bg_stage_tools_${st}`);
    if (u) u.value = '0';
    if (tc) tc.value = '0';
  });
}

async function submitBudgetModal() {
  const taskId = state.budgetTaskId;
  if (!taskId) return;
  const totalVal = Number(document.getElementById('bg_total_usd')?.value ?? 0);
  if (!Number.isFinite(totalVal) || totalVal < 0) {
    alert('总预算必须为大于等于 0 的数字（0 表示不限）');
    return;
  }
  const stage_budgets = {};
  const stage_tool_calls = {};
  for (const st of BUDGET_STAGE_ORDER) {
    const u = Number(document.getElementById(`bg_stage_usd_${st}`)?.value ?? 0);
    const tc = Number(document.getElementById(`bg_stage_tools_${st}`)?.value ?? 0);
    if (!Number.isFinite(u) || u < 0 || !Number.isFinite(tc) || tc < 0) {
      alert(`阶段 ${st} 的数值不合法`);
      return;
    }
    stage_budgets[st] = u;
    stage_tool_calls[st] = Math.floor(tc);
  }
  try {
    await api(`/api/tasks/${taskId}/budget`, {
      method: 'POST',
      body: JSON.stringify({
        max_task_cost_usd: totalVal,
        stage_budgets,
        stage_tool_calls,
      }),
    });
    closeModal('budgetModal');
    toast('已保存本任务及各阶段预算（立即生效）');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('调整预算失败：' + e.message);
  }
}

// 保留兼容入口
function raiseBudgetPrompt(taskId) {
  openBudgetModal(taskId);
}

function readDraftForm() {
  return {
    mr_title: document.getElementById('draftMrTitle')?.value || '',
    commit_message: document.getElementById('draftCommitMsg')?.value || '',
    mr_description: document.getElementById('draftMrDesc')?.value || '',
    zentao_note: document.getElementById('draftZentaoNote')?.value || '',
  };
}

async function saveDraft(taskId) {
  try {
    await api(`/api/tasks/${taskId}/draft`, {
      method: 'PUT',
      body: JSON.stringify(readDraftForm()),
    });
    toast('草稿已保存到 agent-workspace');
  } catch (e) { alert('保存失败：' + e.message); }
}

async function approveMr(taskId, dryRunOnly) {
  const files = Array.from(document.querySelectorAll('.mr-file-cb:checked')).map(c => c.value);
  const write_zentao_note = !!document.getElementById('chkWriteZentao')?.checked;
  const force_ignore_pow = !!document.getElementById('chkForcePow')?.checked;
  const force_reason = (document.getElementById('powForceReason')?.value || '').trim();
  if (!dryRunOnly) {
    if (!files.length) { alert('请至少勾选 1 个要提交的文件'); return; }
    const ok = confirm(
      `确认执行真实交付吗？\n\n将执行 git add（${files.length} 个文件）、commit、push、创建 MR` +
      (write_zentao_note ? ' 并写入禅道备注（删不掉）' : '（不写禅道备注）') + '。'
    );
    if (!ok) return;
  }
  try {
    await api(`/api/tasks/${taskId}/approve-mr`, {
      method: 'POST',
      body: JSON.stringify({
        files,
        write_zentao_note,
        dry_run_only: dryRunOnly,
        force_ignore_pow,
        force_reason,
        ...readDraftForm(),
      }),
    });
    toast(dryRunOnly ? '已发起 Dry-Run 预检' : '已批准交付，正在执行 mr-create.sh');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('交付失败：' + e.message); }
}

async function quickRetryStage(taskId, stage) {
  try {
    await api(`/api/tasks/${taskId}/retry`, {
      method: 'POST',
      body: JSON.stringify({ stage, feedback: '' }),
    });
    toast(`已重新启动阶段 [${stage}]`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('重跑失败：' + e.message); }
}

function retryPrompt(taskId) {
  state.retryTaskId = taskId;
  const t = state.selectedDetail?.task;
  const retrySteps = STEPS.filter(s => s.canRetry);
  const cur = retrySteps.some(s => s.key === t?.current_stage) ? t.current_stage : 'analyze';
  const titleEl = document.getElementById('retryModalTitle');
  if (titleEl) {
    titleEl.textContent = t ? `指定阶段重跑 · #${t.zentao_id}` : `指定阶段重跑 · 任务 #${taskId}`;
  }
  const sel = document.getElementById('retryStageSelect');
  sel.innerHTML = retrySteps.map(s =>
    `<option value="${esc(s.key)}" ${s.key === cur ? 'selected' : ''} title="${esc(s.desc)}">${esc(s.label)} (${esc(s.key)}) — ${esc(s.short)}</option>`
  ).join('');
  document.getElementById('retryFeedbackInput').value = '';
  document.getElementById('retryResumeSession').checked = true;
  onRetryStageChange();
  openModal('retryModal');
}

function onRetryStageChange() {
  const key = document.getElementById('retryStageSelect')?.value || 'analyze';
  const meta = STEP_MAP[key];
  const box = document.getElementById('retryStageDescBox');
  if (!box || !meta) return;
  box.innerHTML = `
    <div class="rsd-head">
      <span>${esc(meta.label)}（<code>${esc(meta.key)}</code>）</span>
      <span class="pqa-src-tag">${esc(meta.mode)}</span>
    </div>
    <div>${esc(meta.desc)}</div>
  `;
}

async function submitRetryModal() {
  const taskId = state.retryTaskId;
  if (!taskId) return;
  const stage = document.getElementById('retryStageSelect')?.value;
  const feedback = (document.getElementById('retryFeedbackInput')?.value || '').trim();
  const resume_session = !!document.getElementById('retryResumeSession')?.checked;
  if (!stage) return;
  try {
    await api(`/api/tasks/${taskId}/retry`, {
      method: 'POST',
      body: JSON.stringify({ stage, feedback, resume_session }),
    });
    closeModal('retryModal');
    toast(`已从 [${STEP_MAP[stage]?.label || stage}] 启动重跑`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('重跑失败：' + e.message); }
}

async function stopTask(taskId) {
  if (!confirm(`确认中止任务 #${taskId} 当前正在运行的步骤吗？`)) return;
  try {
    await api(`/api/tasks/${taskId}/stop`, { method: 'POST' });
    toast('已发送中止指令');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('中止失败：' + e.message); }
}

async function releaseSlot(slotName) {
  if (!confirm(`确认释放仓库槽位 ${slotName} 的锁吗？（不会改动仓库中的 git 分支和文件）`)) return;
  try {
    await api(`/api/repos/${encodeURIComponent(slotName)}/release`, { method: 'POST' });
    toast(`已释放仓库锁：${slotName}`);
    await refreshAll();
  } catch (e) { alert('释放失败：' + e.message); }
}

async function cancelTask(taskId) {
  if (!confirm(`确认取消任务 #${taskId} 并释放仓库锁吗？`)) return;
  try {
    await api(`/api/tasks/${taskId}/cancel`, { method: 'POST' });
    toast('任务已取消');
    await refreshAll();
    await reloadSelectedDetail(true);
  } catch (e) { alert('取消失败：' + e.message); }
}

async function openRunTrace(taskId, runId, stage) {
  document.getElementById('logModalTitle').textContent = `结构化轨迹 · #${taskId} [${stage}] run-${runId}`;
  document.getElementById('logModalBody').innerHTML = '<div class="hint">加载中...</div>';
  openModal('logModal');
  try {
    const data = await api(`/api/tasks/${taskId}/runs/${runId}/trace`);
    const entries = data.entries || [];
    if (!entries.length) {
      document.getElementById('logModalBody').innerHTML = '<div class="hint">暂无结构化轨迹记录</div>';
      return;
    }
    document.getElementById('logModalBody').innerHTML =
      `<div class="trace-list" style="max-height:70vh;">${entries.map(renderTraceEntryHtml).join('')}</div>`;
  } catch (e) {
    document.getElementById('logModalBody').innerHTML = `<div class="err-banner">读取轨迹失败：${esc(e.message)}</div>`;
  }
}

async function openRunLog(taskId, runId, stage) {
  document.getElementById('logModalTitle').textContent = `原始日志 · #${taskId} [${stage}] run-${runId}`;
  document.getElementById('logModalBody').innerHTML = '<div class="hint">加载中...</div>';
  openModal('logModal');
  try {
    const text = await api(`/api/tasks/${taskId}/runs/${runId}/log`);
    document.getElementById('logModalBody').innerHTML =
      `<pre class="doc-view" style="max-height:72vh;">${esc(text)}</pre>`;
  } catch (e) {
    document.getElementById('logModalBody').innerHTML = `<div class="err-banner">读取日志失败：${esc(e.message)}</div>`;
  }
}

async function refreshAll() {
  await Promise.all([loadTasks(), loadRepos()]);
  loadZentaoInbox(true).catch(() => {});
  loadQuotas(false).catch(() => {});
  if (state.selectedTaskId) {
    await reloadSelectedDetail(true);
  }
}

async function boot() {
  await loadHealth();
  // 如果浏览器记住了用户自定义的额度缓存周期，先静默同步给后端
  try {
    const savedTtl = localStorage.getItem('mt_quota_ttl_sec');
    if (savedTtl !== null && savedTtl !== '') {
      const ttlNum = Number(savedTtl);
      const curTtl = Number(state.health?.quotas?.cache_ttl_sec ?? 600);
      if (!Number.isNaN(ttlNum) && ttlNum !== curTtl) {
        await api('/api/quotas/config', {
          method: 'POST',
          body: JSON.stringify({ cache_ttl_sec: ttlNum }),
        }).catch(() => {});
      }
    }
  } catch (_) {}
  await Promise.all([loadTasks(), loadRepos()]);
  // 静默拉取指派给我的禅道待办计数和 AI 套餐额度，不阻塞首屏
  loadZentaoInbox(false).catch(() => {});
  loadQuotas(false).catch(() => {});
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    const ttl = Number(state.quotas?.cache_ttl_sec ?? state.health?.quotas?.cache_ttl_sec ?? 600);
    if (ttl > 0 && state.quotaLastLoadedMs > 0 && (Date.now() - state.quotaLastLoadedMs) >= ttl * 1000) {
      loadQuotas(false).catch(() => {});
    }
  });
  const m = location.hash.match(/^#task-(\d+)$/);
  if (m) {
    await selectTask(Number(m[1]));
  } else if (state.tasks.length) {
    await selectTask(state.tasks[0].id);
  }
}

boot().catch(e => alert('初始化失败：' + e.message));
