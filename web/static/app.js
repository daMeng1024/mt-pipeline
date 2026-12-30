/* mt-pipeline v0.2 前端控制逻辑：marked+DOMPurify 渲染、SSE 局部推流、多轮续聊与双闸门交互 */

const STATUS_LABEL = {
  QUEUED: '排队中',
  INTAKE: '接单中',
  CLARIFYING: '需求解读中',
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
  MANUAL_TAKEOVER: '人工接管',
};

function taskStatusLabel(t) {
  if (!t) return '';
  if (t.status === 'DELIVERED' && t.release_label) return t.release_label;
  return STATUS_LABEL[t.status] || t.status;
}

function taskStatusBadgeClass(t) {
  if (!t) return '';
  if (t.status === 'DELIVERED') {
    const p = t.release_phase || '';
    if (p === 'review_fixes' || p === 'blocked') return 'st-DELIVERED-warn';
    if (p === 'promoted') return 'st-DELIVERED-promoted';
    if (p === 'pending_test') return 'st-DELIVERED-pending';
    return 'st-DELIVERED';
  }
  return `st-${esc(t.status)}`;
}

const WAIT_STATUSES = [
  'WAIT_PLAN_APPROVAL',
  'WAIT_MANUAL_SELFTEST',
  'WAIT_REVIEW_DECISION',
  'WAIT_MR_APPROVAL',
];

const RUN_STATUSES = [
  'INTAKE',
  'CLARIFYING',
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
    desc: '拉取禅道 Task/Bug 详情，下载引用的 Seafile 文件，自动分配并锁定空闲干净的独立仓库槽位，初始化 ~/agent-workspace 任务目录与 zentao.md。',
    canRetry: true,
  },
  {
    key: 'clarify',
    label: '2.需求解读',
    short: '几句大白话 + 流程图重写产品需求',
    mode: '只读 · 自动衔接方案',
    desc: '基于禅道图文与历史备注（遇到含糊黑话允许轻查代码枚举/文案），用几句通俗大白话 + Mermaid 业务流程图重写产品需求到 docs/requirement.md，便于一眼看懂业务全貌，完成后自动进入方案分析。',
    canRetry: true,
  },
  {
    key: 'analyze',
    label: '3.方案',
    short: '只读扫库 · 写 plan.md · 拆分问题（停闸门A）',
    mode: '只读 · 停在闸门 A',
    desc: '结合需求解读只读扫描仓库代码，输出大白话摘要、改动范围与「技术待核实 / 业务问产品」清单到 docs/plan.md，自动匹配钉钉项目表产品/测试同事，出稿后由另外两家模型挑问题，核实改完再停在闸门 A 等你确认。',
    canRetry: true,
  },
  {
    key: 'implement',
    label: '4.编码',
    short: '切开发分支 · 按方案编码写单测',
    mode: '修改代码 · 自动衔接构建单测',
    desc: '从最新 origin/master 切出规范开发分支（或沿用已有分支），严格按已批准的 docs/plan.md 修改代码、补充单元测试，并输出编码报告。',
    canRetry: true,
  },
  {
    key: 'build_test',
    label: '5.构建单测',
    short: '按项目配置编译与单测',
    mode: '硬门禁 · 失败自动修最多2轮',
    desc: '按项目配置执行编译与单测。print 和 app 直接构建，cloud 和 web 走全局队列。print 无测试源码时只编译，有测试源码时必须实际跑出用例。失败自动回炉修复（最多 2 轮）。',
    canRetry: true,
  },
  {
    key: 'review',
    label: '6.审查',
    short: '独立引擎审 diff · 查 P0 风险',
    mode: '只读 · 独立引擎（默认 agy）',
    desc: '切换独立审查引擎基于真实 git diff 审查代码正确性、事务、SQL、并发与回归风险；若检出 P0 / NEEDS_FIX 阻断项则暂停等你决策，放行后才开始自测。',
    canRetry: true,
  },
  {
    key: 'selftest',
    label: '7.自测',
    short: '按自测模式联调或人工核验',
    mode: '按自测模式执行',
    desc: '按设定模式执行验证：unit_only 仅靠编译单测放行；auto_local 受管启本地服务联调；manual_local 暂停等你人工本地验证并填证据后放行。',
    canRetry: true,
  },
  {
    key: 'draft_mr',
    label: '8.MR草稿',
    short: '起草 Commit/MR/禅道备注 + dry-run（停闸门B）',
    mode: '只读预检 · 停在闸门 B',
    desc: '汇总编码、自测与审查结论，自动生成 Commit 信息、MR 标题/描述、禅道纯文本备注，并执行 mr-create.sh --dry-run 预检，停在闸门 B 等你批准。',
    canRetry: true,
  },
  {
    key: 'deliver',
    label: '9.交付',
    short: '执行 mr-create.sh 提交建 MR 写禅道 + MR 评审闭环',
    mode: '外部写操作 · 仅闸门 B 确认触发',
    desc: '仅在你于闸门 B 勾选要提交的文件并二次确认后，调用 mr-create.sh 完成 git add、commit、push、建 dev/master MR 与回写禅道备注，并进入 GitLab MR 评审意见闭环。',
    canRetry: false,
  },
  {
    key: 'acceptance',
    label: '10.验收',
    short: '确认部署后，查看测试环境实时画面与验收报告',
    mode: '本人必测 · 其他人选测 · 手动启动',
    desc: '使用 Claude 在公共测试环境逐项核对，保留最终截图与报告，不自动触发上线。',
    canRetry: false,
  },
  {
    key: 'release',
    label: '11.上线',
    short: '测试通过后 · 核验 SQL 并转正 Master MR，全部合并后通知、提单',
    mode: '通知群 0 额度监听自动触发 · 支持只读预检与一键执行',
    desc: '监听订单组代码提交通知群的提 master 消息，也可手动触发。先处理冲突、核验生产 SQL 并转正 MR。全部合并后只通知「个人工作消息处理」，再按需提 ODC 工单。',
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
  mainPage: 'workbench',
  flowDir: 'TD',
  flowZoom: 100,
  flowBlueprintOnly: false,
  activeTab: 'analyze',
  userPinnedTab: false,
  reqEditMode: false,
  reqDraftText: null,
  planEditMode: false,
  planDraftText: null,
  mrDescEditMode: false,
  repoOverviewExpanded: false,
  quotas: null,
  quotasLoading: false,
  quotaTimer: null,
  quotaLastLoadedMs: 0,
  sse: null,
  timerInterval: null,
  syncInterval: null,
  liveStartedMs: null,
  liveCollapsed: false,
  composerDrafts: {},
  composerImages: {},
  composerUploading: {},
  sectionToggles: {},
  pendingUserMessage: null,
  inbox: null,
  inboxTypeFilter: 'all',
  inboxLoading: false,
  pqaDraft: null,
  pqaSearchHits: [],
  pqaSearchRole: 'product',
  pqaSearchQuery: '',
  pqaShowComposer: false,
  pqaForceComposer: false,
  pqaDraftEditMode: false,
  pqaLoading: false,
  pqaTriage: { sig: '', tech: {}, biz: {} },
  // MR 评审闭环前端缓存（防止 SSE 重绘打断输入）
  mrCheckedNotes: {},
  mrReplyDrafts: {},
  mrReplyResolve: {},
  mrReplyOpen: {},
  mrAnswersDraft: null,
  mrAnswersDirty: false,
  mrPqaOpen: false,
  mrPqaDraft: null,
  mrPqaShowComposer: false,
  mrPqaLoading: false,
  mrPqaSearchHits: [],
  mrPqaSearchQuery: '',
  mrReplyBusy: false,
  retryTaskId: null,
  budgetTaskId: null,
  // 实景监控（最新证据图 + PDA 真机按需实时看屏）
  liveVisualOpen: null,
  liveVisualTab: 'evidence',
  evidenceItems: [],
  evidenceSelectedPath: '',
  evidenceTaskId: null,
  evidenceTimer: null,
  adbDevices: [],
  adbSelectedSerial: '',
  adbStreaming: false,
  engineModels: null,
  mrDecFilter: '',
  adbTimer: null,
  adbLoadingDevices: false,
  adbError: '',
  adbFrameUrl: '',
  adbLastUpdated: '',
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

let _mermaidInited = false;
let _mermaidSeq = 0;
const _mermaidSvgCache = new Map();

function ensureMermaidInit() {
  if (_mermaidInited || !window.mermaid) return Boolean(window.mermaid);
  window.mermaid.initialize({
    startOnLoad: false,
    theme: 'default',
    securityLevel: 'strict',
    flowchart: { useMaxWidth: true, htmlLabels: true },
  });
  _mermaidInited = true;
  return true;
}

function _buildMermaidCardEl(src, svgHtml) {
  const card = document.createElement('div');
  card.className = 'mermaid-card';
  card.dataset.mmdRaw = src;
  card.innerHTML = `
    <div class="mermaid-card-head">
      <span>📊 业务流程图（Mermaid）</span>
      <div class="row" style="gap:5px;">
        <button type="button" class="mini-btn" onclick="toggleMermaidRaw(this)">查看源码</button>
        <button type="button" class="mini-btn" onclick="copyMermaidRaw(this)">复制源码</button>
      </div>
    </div>
    <div class="mermaid-svg-box">${svgHtml}</div>
    <pre class="doc-view mermaid-raw-box" style="display:none;"></pre>
  `;
  const pre = card.querySelector('.mermaid-raw-box');
  if (pre) pre.textContent = src;
  return card;
}

function toggleMermaidRaw(btn) {
  const card = btn?.closest('.mermaid-card');
  const pre = card?.querySelector('.mermaid-raw-box');
  if (!pre) return;
  const open = pre.style.display === 'none';
  pre.style.display = open ? 'block' : 'none';
  btn.textContent = open ? '收起源码' : '查看源码';
}

function copyMermaidRaw(btn) {
  const src = btn?.closest('.mermaid-card')?.dataset?.mmdRaw || '';
  if (src) copyText(src, '已复制 Mermaid 流程图源码');
}

function hydrateMermaidDiagrams(rootEl) {
  if (!rootEl || !ensureMermaidInit()) return;
  const blocks = Array.from(rootEl.querySelectorAll('.md-body pre > code.language-mermaid'));
  blocks.forEach((codeEl) => {
    const pre = codeEl.parentElement;
    const src = String(codeEl.textContent || '').trim();
    if (!pre || !src) return;
    const cached = _mermaidSvgCache.get(src);
    if (cached) {
      pre.replaceWith(_buildMermaidCardEl(src, cached));
      return;
    }
    const uid = `mt_mmd_${++_mermaidSeq}_${Date.now()}`;
    window.mermaid.render(uid, src).then((res) => {
      if (res && res.svg) {
        if (_mermaidSvgCache.size > 120) _mermaidSvgCache.clear();
        _mermaidSvgCache.set(src, res.svg);
        if (pre.isConnected) {
          pre.replaceWith(_buildMermaidCardEl(src, res.svg));
        }
      }
    }).catch((err) => {
      const stale = document.getElementById('d' + uid) || document.getElementById(uid);
      if (stale) stale.remove();
      if (pre.isConnected && !pre.dataset.mmdErr) {
        pre.dataset.mmdErr = '1';
        const note = document.createElement('div');
        note.className = 'hint';
        note.style.color = '#b45309';
        note.textContent = `流程图语法含特殊字符未能渲染为图形，已保留源码供查看（${String(err?.message || err).slice(0, 120)}）`;
        pre.parentNode?.insertBefore(note, pre);
      }
    });
  });
}

function fmtElapsed(sec) {
  const s = Math.max(0, Math.floor(sec || 0));
  const m = String(Math.floor(s / 60)).padStart(2, '0');
  const r = String(s % 60).padStart(2, '0');
  return `${m}:${r}`;
}

function api(url, {background = false, ...opts} = {}) {
  const send = () => requestData(url, opts);
  if (background || /^(GET|HEAD)$/i.test(opts.method || 'GET')) return send();
  // 限制浏览器等待时间，不重试也不停止已受理的后台任务。
  if (!opts.signal && AbortSignal.timeout) opts.signal = AbortSignal.timeout(600000);
  return withSubmission(url, opts, send);
}

async function requestData(url, opts) {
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

function openImageLightbox(src, alt = '') {
  if (!src || !/^(https?:\/\/|\/|data:image\/)/i.test(src)) return;
  const mask = document.getElementById('imgLightbox');
  const img = document.getElementById('imgLightboxImg');
  const cap = document.getElementById('imgLightboxCaption');
  const link = document.getElementById('imgLightboxLink');
  if (!mask || !img) {
    window.open(src, '_blank');
    return;
  }
  img.src = src;
  img.alt = alt || '';
  if (cap) cap.textContent = alt || src.split('/').pop() || '';
  if (link) link.href = src;
  mask.style.display = 'flex';
}

function closeImageLightbox() {
  const mask = document.getElementById('imgLightbox');
  const img = document.getElementById('imgLightboxImg');
  if (mask) mask.style.display = 'none';
  if (img) img.src = '';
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
      if (document.getElementById('acceptanceFrame')) return;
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

  es.addEventListener('selftest_progress', (ev) => {
    try {
      const p = JSON.parse(ev.data);
      const el = document.getElementById('selftestProgressHead');
      if (el && p.summary) el.textContent = `${p.summary}（点刷新看清单）`;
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
  syncFeatureTabsFromHealth();
}

function syncFeatureTabsFromHealth() {
  const feat = state.health?.features || {};
  const cronBtn = document.getElementById('tabBtnCron');
  const memBtn = document.getElementById('tabBtnMemory');
  if (cronBtn) cronBtn.style.display = feat.cron_admin === false ? 'none' : '';
  if (memBtn) memBtn.style.display = feat.memory_web ? '' : 'none';
  if ((state.mainPage === 'memory' && !feat.memory_web) || (state.mainPage === 'cron' && feat.cron_admin === false)) {
    switchMainPage('workbench');
  }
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
    if (state.quotas && force) {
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
  // 额度固定在标题栏下一行：只渲染一行概览 pill，各窗口剩余与重置时间放在鼠标悬停提示里
  const sec = document.getElementById('quotaOverviewSection');
  const meta = document.getElementById('quotaMetaText');
  const strip = document.getElementById('quotaPreviewStrip');
  if (!sec || !meta || !strip) return;

  const data = state.quotas;
  if (!data) return;
  if (data.enabled === false) {
    sec.style.display = 'none';
    syncWorkbenchHeight();
    return;
  }
  sec.style.display = '';

  const ttl = Number(data.cache_ttl_sec || 0);
  const ttlText = ttl === 0 ? '仅手动' : `${Math.round(ttl / 60)} 分钟缓存`;
  const sourceText = data.from_cache ? '命中缓存' : '实时刷新';
  meta.title = data.fetched_at
    ? `上次刷新 ${data.fetched_at} · ${sourceText} · ${ttlText}`
    : `0 AI 额度 · ${ttlText}`;

  meta.textContent = data.fetched_at ? `更新于 ${String(data.fetched_at).slice(-8)}` : ttlText;
  const providers = data.providers || [];
  if (!providers.length) {
    strip.innerHTML = '<span class="muted-sm">暂未配置额度提供商</span>';
    syncWorkbenchHeight();
    return;
  }
  const renderGroupPill = (pillName, titleHead, g, p) => {
    const buckets = g?.buckets || [];
    const tips = [];
    if (g?.description) tips.push(`包含模型：${g.description}`);
    let worst = 'ok';
    const bTexts = buckets.map(b => {
      const rem = Number(b.remaining_pct ?? 0);
      const st = b.status || (rem < 15 ? 'critical' : (rem < 30 ? 'warn' : 'ok'));
      if (st === 'critical') worst = 'err';
      else if (st === 'warn' && worst !== 'err') worst = 'warn';
      const shortLbl = String(b.label || '').replace('小时窗口', 'h').replace('天窗口', 'd').replace('窗口', '').trim();
      const reset = [b.reset_at_local && `重置 ${b.reset_at_local}`, b.reset_in_text].filter(Boolean).join(' · ');
      tips.push(`${b.label || ''} 剩余 ${rem.toFixed(1)}%${reset ? '，' + reset : ''}`);
      return `${shortLbl ? shortLbl + ' ' : ''}${Math.round(rem)}%`;
    });
    if (!p.ok) {
      if (worst === 'ok') worst = 'warn';
      if (p.error) tips.push(`${p.stale ? '本次刷新失败（保留旧值）：' : ''}${p.error}`);
    }
    const title = [titleHead, ...tips].filter(Boolean).join('\n');
    return `<span class="ov-pill ${worst}" title="${esc(title)}"><strong>${esc(pillName)}</strong> ${esc(bTexts.join('/') || '正常')}</span>`;
  };

  strip.innerHTML = providers.flatMap(p => {
    const name = p.title || p.provider || '';
    const planText = p.plan ? `（${p.plan}）` : '';
    const validGroups = (p.groups || []).filter(g => (g.buckets || []).length > 0);
    if (!p.ok && !validGroups.length) {
      return [`<span class="ov-pill err" title="${esc(name + '：' + (p.error || '异常'))}">${esc(name)}: 异常</span>`];
    }
    if (!validGroups.length) {
      return [`<span class="ov-pill ok" title="${esc(name + planText)}"><strong>${esc(name)}</strong> 正常</span>`];
    }
    if (validGroups.length > 1) {
      const prefix = p.provider === 'agy' ? 'AGY' : name;
      return validGroups.map(g => {
        const gShort = (g.name || '').replace(/模型池$/, '').trim();
        const pillName = gShort ? `${prefix} · ${gShort}` : prefix;
        const titleHead = `${name}${planText}${g.name ? ' · ' + g.name : ''}`;
        return renderGroupPill(pillName, titleHead, g, p);
      });
    }
    return [renderGroupPill(name, `${name}${planText}`, validGroups[0], p)];
  }).join('');
  syncWorkbenchHeight();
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
  if (state.tasks.some(t => t.repo_slot && t.extra_context?.released_repo_slots?.length)) renderTaskList();
}

async function loadTasks() {
  const data = await api('/api/tasks');
  state.tasks = data.tasks || [];
  document.getElementById('taskList').removeAttribute('aria-busy');
  const runCnt = state.tasks.filter(t => t.is_running).length;
  const waitCnt = state.tasks.filter(t => WAIT_STATUSES.includes(t.status)).length;
  const doneCnt = state.tasks.filter(t => t.status === 'DELIVERED').length;
  document.getElementById('kpiRun').textContent = runCnt;
  document.getElementById('kpiWait').textContent = waitCnt;
  document.getElementById('kpiDone').textContent = doneCnt;
  renderTaskList();
}

function syncWorkbenchHeight() {
  const grid = document.getElementById('workbenchGrid');
  if (!grid || grid.style.display === 'none') return;
  const top = grid.getBoundingClientRect().top + window.scrollY;
  document.documentElement.style.setProperty('--wb-top', `${Math.round(top)}px`);
}

function toggleRepoOverview(forceOpen = false) {
  state.repoOverviewExpanded = forceOpen ? true : !state.repoOverviewExpanded;
  document.getElementById('repoOverviewBody').style.display = state.repoOverviewExpanded ? 'flex' : 'none';
  document.getElementById('btnToggleRepoOverview').textContent = state.repoOverviewExpanded ? '收起' : '展开';
  const arr = document.getElementById('repoOverviewArrow');
  if (arr) arr.textContent = state.repoOverviewExpanded ? '▾' : '▸';
  syncWorkbenchHeight();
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
    `仓库池 ${freeClean}/${total} 空闲`;

  const repoStrip = document.getElementById('repoPreviewStrip');
  if (repoStrip) {
    repoStrip.innerHTML = keys.map(proj => {
      const list = grouped[proj] || [];
      const cleanCnt = list.filter(r => r.exists && !r.lock_task_id && r.is_clean).length;
      const locked = list.filter(r => r.lock_task_id);
      const dirtyCnt = list.filter(r => r.exists && !r.lock_task_id && !r.is_clean).length;
      const shortLbl = projCfg[proj]?.short_name || proj;
      const cls = cleanCnt === 0 ? (locked.length ? 'warn' : 'err') : (dirtyCnt > 0 ? 'warn' : 'ok');
      const lockHint = locked.length
        ? ` · 锁${locked.map(x => '#' + (x.lock_zentao_id || x.lock_task_id)).join(',')}`
        : '';
      const dirtyHint = dirtyCnt > 0 ? ` · 脏${dirtyCnt}` : '';
      return `<span class="ov-pill ${cls}" title="${esc(projMeta[proj] || proj)}：空闲干净 ${cleanCnt}/${list.length}${lockHint}${dirtyHint}"><strong>${esc(shortLbl)}</strong> ${cleanCnt}/${list.length}${esc(lockHint)}${esc(dirtyHint)}</span>`;
    }).join('');
  }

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
  syncWorkbenchHeight();
}

function toggleKpiFilter(f) {
  setFilter(state.filter === f ? 'all' : f);
  if (matchMedia('(max-width: 900px)').matches) showTaskQueue(true);
}

function setFilter(f) {
  state.filter = f;
  document.querySelectorAll('#filterBar .chip').forEach(c => {
    c.classList.toggle('active', c.dataset.filter === f);
  });
  document.querySelectorAll('#kpiBar .kpi-chip').forEach(c => {
    c.classList.toggle('active', c.dataset.kpiFilter === f);
  });
  renderTaskList();
}

function renderTaskList() {
  const query = document.getElementById('taskSearch').value.trim().toLowerCase();
  const list = state.tasks.filter(t => {
    if (query && ![`#${t.zentao_id}`, t.title, t.project, ...(t.extra_context?.target_projects || [])]
      .some(value => String(value || '').toLowerCase().includes(query))) return false;
    if (state.filter === 'wait') return WAIT_STATUSES.includes(t.status);
    if (state.filter === 'running') return t.is_running || RUN_STATUSES.includes(t.status);
    if (state.filter === 'manual') return t.status === 'MANUAL_TAKEOVER';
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
  container.innerHTML = list.map(t => {
    return `
    <button type="button" class="task-item ${t.id === state.selectedTaskId ? 'active' : ''}" aria-current="${t.id === state.selectedTaskId}" onclick="selectTask(${t.id})">
      <div class="task-item-top">
        <span style="font-family:var(--mono);font-size:12px;color:var(--muted);">#${esc(t.zentao_id)} · ${esc(t.item_type)}</span>
        <span class="status-badge ${taskStatusBadgeClass(t)}">${t.is_running ? '● ' : ''}${esc(taskStatusLabel(t))}</span>
      </div>
      <div class="task-title">${esc(t.title)}</div>
      <div class="task-meta">
        <span>${esc(taskRepoLabel(t, state.repos))}</span>
        ${t.total_cost_usd > 0 ? `<span>$${Number(t.total_cost_usd).toFixed(3)}</span>` : ''}
      </div>
    </button>
  `;
  }).join('');
}

function normalizeStageTab(tab) {
  const legacyMap = {
    plan: 'analyze',
    plan_review: 'analyze',
    zentao: 'intake',
    mr: 'draft_mr',
    verify: 'build_test',
    acceptance_confirm: 'acceptance',
  };
  const mapped = legacyMap[tab] || tab;
  if (mapped === 'logs' || mapped === 'flow' || STEP_MAP[mapped]) return mapped;
  return 'analyze';
}

function defaultStageForTask(task, liveStage) {
  if (liveStage === 'acceptance' || liveStage === 'acceptance_confirm') return 'acceptance';
  if (!task) return 'analyze';
  const st = task.status;
  if (st === 'QUEUED' || st === 'INTAKE') return 'intake';
  if (st === 'CLARIFYING') return 'clarify';
  if (st === 'ANALYZING' || st === 'WAIT_PLAN_APPROVAL') return 'analyze';
  if (st === 'IMPLEMENTING') return 'implement';
  if (st === 'BUILDING_TESTING') return 'build_test';
  if (st === 'SELFTESTING' || st === 'WAIT_MANUAL_SELFTEST') return 'selftest';
  if (st === 'REVIEWING' || st === 'WAIT_REVIEW_DECISION') return 'review';
  if (st === 'DRAFTING_MR' || st === 'WAIT_MR_APPROVAL') return 'draft_mr';
  if (st === 'DELIVERING') return 'deliver';
  if (st === 'DELIVERED') {
    const rp = task.release_phase || '';
    if (rp === 'review_fixes') return 'deliver';
    if (['promoted', 'merged', 'blocked'].includes(rp) || task.current_stage === 'release') return 'release';
    return 'deliver';
  }
  if (task.current_stage && STEP_MAP[task.current_stage]) return task.current_stage;
  return 'analyze';
}

let detailRequest = 0;
async function reloadSelectedDetail(preserveTab = true) {
  if (!state.selectedTaskId) return;
  const request = ++detailRequest;
  const detail = await api(`/api/tasks/${state.selectedTaskId}`);
  if (request !== detailRequest || state.selectedTaskId !== detail.task.id) return;
  state.selectedDetail = detail;
  loadAcceptancePolicy(detail.task);
  if (detail.live_progress) {
    state.liveStartedMs = Date.now() - (detail.live_progress.elapsed_sec || 0) * 1000;
  } else if (detail.task?.is_running) {
    if (!state.liveStartedMs) state.liveStartedMs = Date.now();
  } else {
    state.liveStartedMs = null;
  }
  // 服务端 messages 已落库后清除本地乐观占位
  if (state.pendingUserMessage) {
    const hasSaved = isPendingPlanMessageSaved(detail.messages, state.pendingUserMessage);
    if (hasSaved || !detail.task?.is_running) {
      state.pendingUserMessage = null;
    }
  }
  if (!preserveTab) {
    state.userPinnedTab = false;
    state.activeTab = defaultStageForTask(detail.task, detail.live_progress?.stage);
  } else if (!state.userPinnedTab && state.activeTab !== 'logs' && state.activeTab !== 'flow') {
    state.activeTab = defaultStageForTask(detail.task, detail.live_progress?.stage);
  } else {
    state.activeTab = normalizeStageTab(state.activeTab);
  }
  if (state.activeTab === 'acceptance' && acceptanceMode(detail.task) === 'inactive') {
    state.activeTab = defaultStageForTask(detail.task);
  }
  if (state.activeTab === 'acceptance') state.userPinnedTab = true;
  renderDetail();
  if (state.mainPage === 'flowmap') {
    renderFlowmapPage();
  }
}

let selectionRequest = 0;
async function selectTask(taskId, preserveTab = false) {
  showTaskQueue(false);
  const switching = state.selectedTaskId !== taskId || !state.selectedDetail;
  const selection = ++selectionRequest;
  state.selectedTaskId = taskId;
  if (switching) {
    closeSSE();
    state.selectedDetail = null;
    showDetailLoading();
    stopLiveVisualTimers();
    state.userPinnedTab = false;
    state.reqEditMode = false;
    state.reqDraftText = null;
    state.planEditMode = false;
    state.planDraftText = null;
    state.mrDescEditMode = false;
    state.composerDrafts = {};
    state.composerImages = {};
    state.composerUploading = {};
    state.pendingUserMessage = null;
    state.pqaDraft = null;
    state.pqaSearchHits = [];
    state.pqaSearchQuery = '';
    state.pqaShowComposer = false;
    state.pqaForceComposer = false;
    state.pqaDraftEditMode = false;
    state.pqaTriage = { sig: '', tech: {}, biz: {} };
    state.mrCheckedNotes = {};
    state.mrReplyDrafts = {};
    state.mrReplyResolve = {};
    state.mrReplyOpen = {};
    state.mrAnswersDraft = null;
    state.mrAnswersDirty = false;
    state.mrPqaOpen = false;
    state.mrPqaDraft = null;
    state.mrPqaShowComposer = false;
    state.mrPqaLoading = false;
    state.mrPqaSearchHits = [];
    state.mrPqaSearchQuery = '';
    state.mrReplyBusy = false;
    state.liveVisualOpen = null;
    state.evidenceItems = [];
    state.evidenceSelectedPath = '';
    state.evidenceTaskId = null;
    state.adbStreaming = false;
    state.adbFrameUrl = '';
    state.adbError = '';
  }
  location.hash = `task-${taskId}`;
  renderTaskList();
  try {
    await reloadSelectedDetail(preserveTab);
  } catch (error) {
    if (selection !== selectionRequest) return;
    if (!state.selectedDetail) showDetailError();
    else toast('刷新任务失败。' + error.message);
    return;
  } finally {
    if (selection === selectionRequest) document.getElementById('detailBody').removeAttribute('aria-busy');
  }
  if (switching && selection === selectionRequest && state.selectedDetail?.task.id === taskId) {
    const db = document.getElementById('detailBody');
    if (db) db.scrollTop = 0;
    openSSE(taskId);
  }
}

// 自测失败还没复测通过，包括上轮失败、本轮还没开始测
function selftestUnresolved(task) {
  const gate = task?.selftest_gate || {};
  return ['fail', 'blocked'].includes(gate.status) || Boolean(gate.was);
}

function stepClass(task, stepKey, runs) {
  if (stepKey === 'acceptance') {
    const run = runs.find(r => r.stage === 'acceptance');
    return ({RUNNING: 'curr', SUCCESS: 'done', FAILED: 'fail'})[run?.status] || '';
  }
  const order = STEPS.map(s => s.key);
  const curIdx = order.indexOf(task.current_stage);
  const idx = order.indexOf(stepKey);
  // 停在审查决策时，自测可能还没开始，也可能已经测完
  const testedBeforeDecision = task.status === 'WAIT_REVIEW_DECISION' && ['pass', 'warn', 'fail', 'blocked'].includes(task.selftest_gate?.status);
  if (stepKey === 'selftest' && (idx < curIdx || testedBeforeDecision)) {
    if (['blocked', 'fail'].includes(task.selftest_gate?.status)) return 'fail';
    if (task.selftest_gate?.status === 'warn') return 'wait';
    if (testedBeforeDecision) return 'done';
  }
  if (task.status === 'DELIVERED') {
    if (stepKey !== 'release') return 'done';
    const rp = task.release_phase || '';
    if (rp === 'merged' || rp === 'promoted') return 'done';
    if (rp === 'blocked') return 'fail';
    if (rp === 'pending_test' && !runs.some(r => r.stage === 'acceptance' && r.status === 'RUNNING')) return 'curr';
    return '';
  }
  if (task.status === 'FAILED' && idx === curIdx) return 'fail';
  if (task.status === 'WAIT_PLAN_APPROVAL' && stepKey === 'analyze') return 'wait';
  if (task.status === 'WAIT_MANUAL_SELFTEST' && stepKey === 'selftest') return 'wait';
  if (task.status === 'WAIT_REVIEW_DECISION' && stepKey === 'review') return 'wait';
  if (task.status === 'WAIT_MR_APPROVAL' && stepKey === 'draft_mr') return 'wait';
  if (idx < curIdx) return 'done';
  if (idx === curIdx) return 'curr';
  return '';
}

function renderSpecLibrary(t, release = false) {
  const meta = t.extra_context?.openspec;
  if (!meta?.module) return '';
  const archive = t.extra_context.spec_archive;
  const stateText = archive?.status === 'done' ? '已归档' : archive?.status === 'failed' ? '归档失败' : '待正式上线核验';
  return `<div class="section-card" style="overflow-wrap:anywhere">
    <strong>长期规格 · ${esc(t.project)} / ${esc(meta.module)}</strong>
    <span class="muted-sm">${stateText}</span>
    ${archive?.path ? `<div><code>${esc(archive.path)}</code></div>` : ''}
    ${archive?.reason ? `<div class="hint">${esc(archive.reason)}</div>` : ''}
    ${release && archive?.status !== 'done' && t.release_phase === 'merged'
      ? `<button class="mini-btn" onclick="retrySpecArchive(${t.id})">重试本地归档</button>` : ''}
    <div class="row" style="margin-top:8px;flex-wrap:wrap;gap:6px">
      <button class="mini-btn" onclick="searchSpecLibrary(${t.id}, true)">本版引用（${meta.references.length}）</button>
      <input id="specQuery" placeholder="输入模块或业务关键词" aria-label="长期规格关键词"
        onkeydown="if(event.key==='Enter'){event.preventDefault();searchSpecLibrary(${t.id})}" />
      <button class="mini-btn" onclick="searchSpecLibrary(${t.id})">查询本项目现行规则</button>
    </div>
    <div class="muted-sm">查询只供阅读。如需纳入方案，请把要求写入「更新方案」。</div>
    <div id="specMatches"></div>
  </div>`;
}

async function searchSpecLibrary(id, snapshot = false) {
  const out = document.getElementById('specMatches');
  const q = snapshot ? '' : document.getElementById('specQuery').value.trim();
  if (!snapshot && !q) { out.textContent = '请先输入关键词'; return; }
  out.textContent = '查询中…';
  try {
    const data = await api(`/api/tasks/${id}/spec-library?q=${encodeURIComponent(q)}`);
    out.innerHTML = data.items.map(r => `<details><summary>${esc(r.title)} · ${esc(r.source || r.module)} · ${esc(r.ref)}</summary>
      <pre style="white-space:pre-wrap">${esc(r.text)}</pre></details>`).join('') || '暂无匹配条款';
  } catch (e) { out.textContent = e.message; }
}

async function retrySpecArchive(id) {
  const version = state.selectedDetail.task.extra_context.openspec.version;
  try {
    await api(`/api/tasks/${id}/spec-library/archive?spec_version=${encodeURIComponent(version)}`, {method: 'POST'});
    await reloadSelectedDetail(true);
    toast('长期规格已归档');
  } catch (e) { alert(e.message); }
}

function renderDetail() {
  const d = state.selectedDetail;
  if (!d) return;
  const t = d.task;
  const specMode = t.extra_context?.planning_mode === 'openspec';
  const spec = t.extra_context?.openspec;
  const art = d.artifacts || {};
  const draft = art.mr_draft || {};
  const files = d.changed_files || [];
  const takeover = d.takeover_commands || {};
  const messages = d.messages || [];

  const budget = d.budget || { spent_usd: t.total_cost_usd || 0, limit_usd: 0, stage_budgets: {} };
  const budgetWarn = budget.limit_usd > 0 && budget.spent_usd >= budget.limit_usd;
  const curStageBudget = (budget.stage_budgets || {})[t.current_stage];
  const curStageEngText = curStageBudget?.engine
    ? ` · 引擎 ${curStageBudget.engine}${curStageBudget.model ? '/' + curStageBudget.model : ''}`
    : '';
  const curStageCapText = curStageBudget
    ? ` · 上限 ${curStageBudget.limit_usd > 0 ? '$' + Number(curStageBudget.limit_usd).toFixed(2) : '不限'}`
    : '';
  document.getElementById('detailHeaderTitle').innerHTML =
    `<span>#${esc(t.zentao_id)} ${esc(t.title)}</span>` +
    `<span class="status-badge ${taskStatusBadgeClass(t)}">${esc(taskStatusLabel(t))}</span>`;

  const POST_CODE_STATUSES = [
    'IMPLEMENTING', 'BUILDING_TESTING', 'SELFTESTING', 'WAIT_MANUAL_SELFTEST',
    'REVIEWING', 'WAIT_REVIEW_DECISION', 'DRAFTING_MR', 'WAIT_MR_APPROVAL',
    'DELIVERING', 'DELIVERED',
  ];
  const hasEnteredCoding = POST_CODE_STATUSES.includes(t.status) || Boolean((t.branch_name || '').trim());
  const selfGate = t.selftest_gate || {};
  const selfBlocked = ['blocked', 'fail'].includes(selfGate.status);
  const selfPending = selfGate.status === 'pending';
  const keySkipped = !selfBlocked && !selfPending && Boolean(selfGate.key_skipped?.length);
  const retest = t.extra_context?.retest;
  const manual = t.status === 'MANUAL_TAKEOVER';
  const selfIssues = renderSelftestIssues(t, art.selftest_progress);
  // 只有完全相同的自测判定才合并到中断提示，权限、预算等独立错误必须原样展示。
  const issuesInError = selfIssues && t.current_stage === 'selftest' && t.error_message === `[selftest] ${selfGate.detail}`;
  let selfNotice = '';
  if (selfIssues) {
    if (manual || !issuesInError) selfNotice = `<div class="gate-banner">${selfIssues}</div>`;
  } else if (selfGate.detail && !manual && !['SELFTESTING', 'WAIT_MANUAL_SELFTEST'].includes(t.status)) {
    selfNotice = `
    <div class="gate-banner" style="overflow-wrap:anywhere;${selfPending ? '' : `color:var(--${selfBlocked ? 'danger' : selfGate.status === 'warn' ? 'warn' : 'success'})`}">
      <strong>${selfPending ? '自测未开始' : selfBlocked ? '自测未通过' : keySkipped ? '关键场景未验证' : selfGate.status === 'warn' ? '自测有跳过项' : selfGate.reused ? '沿用已通过的自测结果' : '自测结果'}</strong>
      · ${esc(selfGate.detail)}
      ${selfBlocked ? '<div>请修复或补测。忽略审查意见不能清除自测失败。</div>' : ''}
      ${selfPending ? '<div>审查放行后自动开始，下方报告是上一轮的。</div>' : ''}
    </div>`;
  }
  const canRetryStage = !manual && !t.is_running && t.status !== 'CANCELLED';
  const canCodeFeedback = canRetryStage && hasEnteredCoding;
  const canReleaseSlot = !t.is_running && Boolean(t.repo_slot);
  const canCancelTask = canRetryStage && t.status !== 'DELIVERED';
  const mode = acceptanceMode(t);
  const showAcceptance = mode === 'required' || state.activeTab === 'acceptance' || d.live_progress?.stage === 'acceptance';
  const visibleSteps = STEPS.filter(s => s.key !== 'acceptance' || showAcceptance);
  const keepMoreOpen = state.lastHeaderTaskId === t.id && Boolean(document.querySelector('#detailHeaderActions details.more-menu[open]'));
  state.lastHeaderTaskId = t.id;
  document.getElementById('detailHeaderActions').innerHTML = `
    ${canCodeFeedback ? `<button type="button" class="mini-btn warn" title="核实修改意见，按实际改动复测，交付前仍需人工确认" onclick="openCodeFeedbackModal(${t.id})">提意见改代码</button>` : ''}
    <button type="button" class="mini-btn icon-btn" aria-label="刷新当前任务" title="刷新当前任务详情和测试人" onclick="acceptancePolicy = null; refreshButton(this, () => reloadSelectedDetail(true))">⟳</button>
    ${manual ? '' : `<details class="more-menu" ${keepMoreOpen ? 'open' : ''}>
      <summary class="mini-btn">⋯ 更多</summary>
      <div class="more-menu-list">
        ${mode !== 'inactive' && mode !== 'required' ? `<button type="button" onclick="this.closest('details').open=false; switchTab('acceptance')">测试环境验收 · ${esc(acceptanceLabel(mode))}</button>` : ''}
        <button type="button" onclick="openBudgetModal(${t.id})">引擎 / 预算</button>
        ${canRetryStage ? `<button type="button" onclick="retryPrompt(${t.id})">指定阶段重跑</button>` : ''}
        ${t.can_take_over ? `<button type="button" onclick="takeOverTask(${t.id})">人工接管并释放仓库锁</button>` : ''}
        ${canReleaseSlot ? `<button type="button" onclick="releaseSlot('${esc(t.repo_slot)}')">释放仓库锁</button>` : ''}
        ${canCancelTask ? `<div class="more-menu-sep"></div><button type="button" class="danger-text" onclick="cancelTask(${t.id})">取消任务</button>` : ''}
      </div>
    </details>`}
  `;

  const activeStage = normalizeStageTab(state.activeTab);
  const runs = d.step_runs || [];

  const stepperHtml = `
    <div class="stepper-wrap">
      <div class="stepper" style="--step-count:${visibleSteps.length}">${visibleSteps.map(s => {
        let cls = stepClass(t, s.key, runs);
        if (s.key === 'acceptance' && d.acceptance_confirmation?.status !== 'sent' && mode === 'required' && (!cls || cls === 'done')) cls = 'wait';
        const selCls = activeStage === s.key ? ' selected' : '';
        const [number, name] = s.label.split('.');
        const stepLbl = s.key === 'acceptance' && mode === 'required' ? '验收·必测' : name;
        return `<button type="button" class="step-box ${cls}${selCls}" aria-label="${esc(s.label)}" aria-pressed="${Boolean(selCls)}" onclick="switchTab('${esc(s.key)}')" title="${esc('点击查看「' + s.label + '」做了什么 · ' + s.short)}">
           <span class="step-no">${esc(number)}</span>
           <span class="step-label">${esc(stepLbl)}</span>
           <div class="step-tip">
             <div class="step-tip-title">${esc(s.label)}（<code>${esc(s.key)}</code>）· 点击查看本节点</div>
             <div>${esc(s.desc)}</div>
             <div class="step-tip-tag">${esc(s.mode)}</div>
           </div>
         </button>`;
      }).join('')}</div>
      <button type="button" class="step-logs-btn ${activeStage === 'flow' ? 'selected' : ''}" onclick="switchTab('flow')" title="查看本任务在 11 阶段双闸门全链路中的实时流转位置与回炉闭环图">
        流转图
      </button>
      <button type="button" class="step-logs-btn ${activeStage === 'logs' ? 'selected' : ''}" onclick="switchTab('logs')" title="查看全流程阶段执行记录与审计事件流">
        轨迹 (${runs.length})
      </button>
    </div>
  `;

  // 一键终端接管命令（取当前阶段或最近阶段的 session，并标明所属阶段防混淆）
  const takeoverStageOrder = [t.current_stage, 'implement', 'analyze', 'selftest', 'review', 'draft_mr', 'clarify'].filter(Boolean);
  const takeoverStageKey = takeoverStageOrder.find(k => takeover[k]) || '';
  const activeTakeoverCmd = takeoverStageKey ? takeover[takeoverStageKey] : '';
  const takeoverStageLabel = STEP_MAP[takeoverStageKey]?.label || takeoverStageKey;
  const costText = budget.limit_usd > 0
    ? `$${Number(budget.spent_usd || 0).toFixed(3)} / $${Number(budget.limit_usd).toFixed(2)}`
    : `$${Number(budget.spent_usd || 0).toFixed(3)}`;
  const costTip = `费用 $${Number(budget.spent_usd || 0).toFixed(3)} / ${budget.limit_usd > 0 ? '$' + Number(budget.limit_usd).toFixed(2) : '总预算不限'}${curStageEngText}${curStageCapText}`;

  const boundRepos = Array.isArray(d.bound_repos) ? d.bound_repos : [];
  const targetProjects = (Array.isArray(d.target_projects) && d.target_projects.length)
    ? d.target_projects
    : [t.project];
  const availableProjects = (Array.isArray(d.available_projects) && d.available_projects.length)
    ? d.available_projects
    : (state.health?.projects?.length ? state.health.projects : targetProjects);
  const releasedSlots = Array.isArray(t.extra_context?.released_repo_slots) && t.extra_context.released_repo_slots.length
    ? t.extra_context.released_repo_slots.join(', ')
    : (t.extra_context?.released_repo_slot || '');
  let repoMetaHtml = '';
  if (boundRepos.length > 1 && t.repo_slot) {
    repoMetaHtml = boundRepos.map(b => `${esc(b.project)}/<code>${esc(b.repo_slot)}</code>`).join(' + ');
  } else if (t.repo_slot) {
    repoMetaHtml = `${esc(t.project)} / <code>${esc(t.repo_slot)}</code>`;
  } else if (manual || t.status === 'DELIVERED' || t.status === 'CANCELLED') {
    repoMetaHtml = `${targetProjects.map(p => esc(p)).join(' + ')} / <span class="muted-sm">${releasedSlots ? esc(releasedSlots) + ' (已释放)' : '已释放'}</span>`;
  } else {
    const refSlot = t.extra_context?.readonly_ref_slot ? `参考:${esc(t.extra_context.readonly_ref_slot)} · ` : '';
    repoMetaHtml = `${targetProjects.map(p => esc(p)).join(' + ')} / <span class="muted-sm">${refSlot}免锁只读 · 待编码锁仓</span>`;
  }

  const metaHtml = `
    <div class="meta-line">
      <span>禅道 <a href="${esc(t.zentao_url)}" target="_blank">${esc(t.item_type)}-${esc(t.zentao_id)}</a></span>
      <span>${repoMetaHtml}</span>
      ${t.branch_name
        ? `<span>分支 <code class="meta-code" data-copy="${esc(t.branch_name)}" onclick="copyText(this.dataset.copy, '已复制分支名')" title="${esc('点击复制分支名：' + t.branch_name)}">${esc(t.branch_name)}</code></span>`
        : '<span>分支 <code>-</code></span>'}
      <span>自测 <code>${esc(t.selftest_mode || 'auto_local')}</code></span>
      <span title="${esc(costTip)}" style="cursor:help;${budgetWarn ? 'color:var(--danger);font-weight:600;' : ''}">费用 ${esc(costText)}</span>
      ${(activeTakeoverCmd || t.workspace_dir) ? `
        <span class="meta-line-actions">
          ${activeTakeoverCmd ? `<button type="button" class="mini-btn" data-copy="${esc(activeTakeoverCmd)}" onclick="copyText(this.dataset.copy, '已复制终端接管命令')" title="${esc('终端无缝接管' + (takeoverStageLabel ? '（' + takeoverStageLabel + '）' : '') + '：' + activeTakeoverCmd)}">接管命令</button>` : ''}
          ${t.workspace_dir ? `<button type="button" class="mini-btn" data-copy="${esc(t.workspace_dir)}" onclick="copyText(this.dataset.copy, '已复制产物目录')" title="${esc('产物目录（点击复制）：' + t.workspace_dir)}">产物目录</button>` : ''}
        </span>` : ''}
    </div>
  `;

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
          <button class="mini-btn" onclick="toggleLiveVisualPanel('${esc(liveStage)}')">${isLiveVisualOpen(liveStage) ? '收起实景看屏' : '📺 实景看屏'}</button>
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
      ${liveStage === 'selftest' ? renderSelftestProgress(t, art.selftest_progress, true) : ''}
      ${liveStage === 'selftest' ? renderServiceLogsPanel(t, true) : ''}
      ${isLiveVisualOpen(liveStage) ? renderLiveVisualShell(t) : ''}
    </div>
  ` : '';

  // 中断告警横幅
  const isBudgetErr = /熔断|预算/.test(t.error_message || '');
  const isResourceBlockedErr = /全局构建锁冲突|task-resource:\s*blocked|RUN 租约/.test(t.error_message || '');
  const isRealBuildFail = t.current_stage === 'build_test' && !isResourceBlockedErr && !isBudgetErr;
  const errHtml = manual ? `
    <div class="gate-banner manual-takeover">
      <strong>人工接管</strong> · 流水线已停止，仓库锁已释放。以下为接管前的记录。
      ${t.error_message ? `<details><summary>查看原中断原因</summary>${esc(t.error_message)}</details>` : ''}
    </div>
  ` : t.error_message ? `
    <div class="err-banner${issuesInError ? ' with-selftest-issues' : ''}">
      <div class="row" style="justify-content:space-between;margin-bottom:6px;flex-wrap:wrap;gap:6px;">
        <strong>⚠️ 流水线已中断阻塞（阶段：${esc(t.current_stage)}${isResourceBlockedErr ? ' · 环境锁占用未扣回炉次数' : ''}）</strong>
        <div class="row" style="gap:6px;">
          ${isBudgetErr ? `<button class="mini-btn" onclick="openBudgetModal(${t.id})">调本阶段/总预算</button>` : ''}
          ${!t.is_running && isRealBuildFail ? `<button class="primary mini-btn" onclick="quickRetryStage(${t.id}, 'implement')" title="自动携带最新 build-test-report.md 中的编译/单测报错回到 4.编码 定点修复，修完自动继续构建单测">🔧 带此报错回 4.编码 修复</button>` : ''}
          ${!t.is_running && isRealBuildFail ? `<button class="mini-btn" onclick="openBuildFixInImplementModal(${t.id})" title="打开重跑弹窗，可切换编码引擎（如 claude/codex）或补充修复说明后带报错修复">换引擎回 4.编码 修</button>` : ''}
          ${!t.is_running ? `<button class="warn mini-btn" onclick="quickRetryStage(${t.id}, '${esc(t.current_stage)}')">重跑 [${esc(t.current_stage)}] 阶段</button>` : ''}
        </div>
      </div>
      ${issuesInError ? selfIssues : `<div>${esc(t.error_message)}</div>`}
    </div>
  ` : '';

  // 跨单并发改同文件冲突预警横幅（仅高亮预警，不阻断开工）
  const conflicts = d.file_conflicts || [];
  const conflictHtml = conflicts.length ? `
    <div class="gate-banner" style="border-color:#d97706;background:#fffbeb;margin-bottom:10px;">
      <strong style="color:#92400e;">⚠️ 跨单改同文件冲突预警（仅提醒不阻断，建议留意合并顺序）</strong>
      <div style="margin-top:6px;font-size:13px;">
        ${conflicts.map(c =>
          `<div>• 与任务 <strong>#${esc(c.zentao_id)}</strong>（${esc(c.status_label || STATUS_LABEL[c.status] || c.status)}，${esc(c.title)}）重叠文件：<code>${(c.overlap_files || []).map(esc).join(', ')}</code></div>`
        ).join('')}
      </div>
    </div>
  ` : '';

  // 人工本地自测确认横幅（manual_local 模式）
  const manualSelfHtml = t.status === 'WAIT_MANUAL_SELFTEST' ? `
    <div class="gate-banner">
      <h3>🧪 等待你完成本地人工自测（manual_local）</h3>
      <div class="hint" style="margin-bottom:8px;">
        构建与单测硬门禁已通过。请在本地验证（LMS 入口：<a href="http://localhost:18051/lms/login.html" target="_blank">http://localhost:18051/lms/login.html</a>），填写验证证据或贴自测截图后放行或打回修复。
      </div>
      <div class="form-field">
        ${renderReplyComposer({
          taskId: t.id,
          slotKey: 'manualSelftest',
          inputId: 'manualSelftestInput',
          rows: 3,
          placeholder: '填写实际验证场景、单号/traceUUID/查库核对结果，或描述发现的问题（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
          disabled: Boolean(t.is_running),
          hintText: '支持 Ctrl+V 贴图 · 截图会写入自测报告并同步给 AI 查看',
        })}
      </div>
      <label class="check-row" style="margin-bottom:8px;">
        <input type="checkbox" id="chkManualFresh" checked /> 打回修复时开新会话（Fresh Context，防历史长会话腐化）
      </label>
      <div class="row">
        <button class="success" ${t.is_running ? 'disabled' : ''} onclick="submitManualSelftest(${t.id}, true)">✓ 确认自测通过，起草 MR</button>
        <button class="warn" ${t.is_running ? 'disabled' : ''} onclick="submitManualSelftest(${t.id}, false)">发现问题，打回编码修复</button>
      </div>
    </div>
  ` : '';

  // 独立审查 P0 / 需求缺失 / 越界阻断决策横幅
  const casePending = !manual && t.extra_context?.pending_case_changes?.length;
  const reviseFailed = !casePending && selfBlocked && !t.is_running && t.selftest_mode === 'auto_local'
    && ['WAIT_REVIEW_DECISION', 'FAILED'].includes(t.status) && ['review', 'selftest'].includes(t.current_stage)
    ? revisionEditor(t, 'resume') : '';
  const reviewDecisionHtml = casePending ? revisionEditor(t, 'pending') : t.status === 'WAIT_REVIEW_DECISION' ? `
    <div class="gate-banner" style="border-color:#dc2626;background:#fef2f2;">
      <h3 style="color:#991b1b;">${selfBlocked ? '请一并核对自测与审查问题' : keySkipped ? `关键场景 ${esc(selfGate.key_skipped.join('、'))} 未验证，请决定补测或接受` : selfPending ? '独立审查发现阻断问题，自测还没开始，请决策' : '独立审查发现阻断问题，请决策'}</h3>
      ${revisionEditor(t, 'review')}
      ${pickListHtml(`decision-${t.id}`, t.review_issues, {
        title: '勾选本轮要修复的审查意见，P2 默认不勾',
        checked: text => !text.startsWith('[P2]'),
      })}
      <div class="form-field">
        ${renderReplyComposer({
          taskId: t.id,
          slotKey: 'reviewDecision',
          inputId: 'reviewDecisionNote',
          rows: 3,
          placeholder: '可选：补充要求修复的重点、说明或忽略理由（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
          disabled: Boolean(t.is_running),
          hintText: '支持 Ctrl+V 贴图 · 附带截图会自动交给修复代理查看',
        })}
      </div>
      <div class="row" style="flex-wrap:wrap;gap:12px;margin-bottom:8px;">
        <label class="check-row">
          <input type="checkbox" id="chkReviewFresh" checked /> 回炉修复时开新会话（Fresh Context：喂入方案 + 真实 diff + 审查清单，防上下文腐化）
        </label>
        <label class="muted-sm" style="display:inline-flex;align-items:center;gap:6px;">
          本轮自测模式：
          <select id="selReviewSelftestMode" style="width:auto;padding:3px 8px;">
            <option value="auto_local" ${t.selftest_mode === 'auto_local' ? 'selected' : ''}>auto_local（自动起服务联调）</option>
            <option value="unit_only" ${selftestUnresolved(t) ? 'disabled' : ''} ${t.selftest_mode === 'unit_only' ? 'selected' : ''}>unit_only（仅跑编译单测，小改推荐）</option>
            <option value="manual_local" ${t.selftest_mode === 'manual_local' ? 'selected' : ''}>manual_local（人工自测）</option>
          </select>
        </label>
      </div>
      <div class="row">
        <button class="primary" ${t.is_running ? 'disabled' : ''} onclick="submitReviewDecision(${t.id}, 'fix')">${selfBlocked ? '一并修复自测与审查问题' : '按审查意见自动修复'}</button>
        ${selfBlocked || keySkipped ? `<button ${t.is_running ? 'disabled' : ''} onclick="retryPrompt(${t.id}, 'selftest')">回到自测补测</button>` : ''}
        <button class="warn" ${t.is_running || selfBlocked ? 'disabled' : ''} onclick="submitReviewDecision(${t.id}, 'ignore')">${keySkipped ? '接受未验证的关键场景，继续起草 MR' : selfPending ? '已知晓，忽略阻断开始自测' : '已知晓，忽略阻断继续起草 MR'}</button>
      </div>
    </div>
  ` : '';

  // 若任务正在某个闸门/节点等待人工操作，但用户当前点在其它节点回看，顶部给一行轻量跳转条（不把大表单塞进无关节点）
  const waitStageMap = {
    WAIT_PLAN_APPROVAL: { stage: 'analyze', label: '3.方案（闸门 A 方案审批）' },
    WAIT_MANUAL_SELFTEST: { stage: 'selftest', label: '7.自测（人工本地自测确认）' },
    WAIT_REVIEW_DECISION: { stage: 'review', label: casePending ? '验收标准待确认' : '6.审查（独立审查阻断决策）' },
    WAIT_MR_APPROVAL: { stage: 'draft_mr', label: '8.MR草稿（闸门 B 勾选文件交付）' },
  };
  const waitTarget = waitStageMap[t.status];
  const gateJumpHtml = (waitTarget && activeStage !== waitTarget.stage) ? `
    <div class="gate-jump-bar">
      <span>⏳ 当前任务正停在 <strong>${esc(waitTarget.label)}</strong> 等待你确认（当前正在查看：${esc(STEP_MAP[activeStage]?.label || '全局轨迹')}）</span>
      <button class="warn mini-btn" onclick="switchTab('${esc(waitTarget.stage)}')">切回审批节点 →</button>
    </div>
  ` : '';

  // 工具函数：生成每个模块的最近运行状态与内嵌日志/轨迹条（含本节点多次重跑/续聊历史折叠表）
  const latestRunOf = (stKey) => runs.find(r => r.stage === stKey);
  const runsOfStage = (stKey) => runs.filter(r => r.stage === stKey);
  const renderStageHistoryDetails = (stKey) => {
    const list = runsOfStage(stKey);
    if (list.length <= 1) return '';
    return `
      <details class="details-box" style="margin:6px 0 10px;">
        <summary style="font-size:12px;">查看本节点全部 ${list.length} 次执行记录</summary>
        <div class="details-inner" style="padding:8px;">
          <table>
            <thead><tr><th>ID</th><th>轮次</th><th>引擎</th><th>状态</th><th>耗时 / 费用</th><th>摘要</th><th>轨迹 / 日志</th></tr></thead>
            <tbody>
              ${list.map(r => `
                <tr>
                  <td>#${r.id}</td>
                  <td>#${r.attempt}</td>
                  <td>${esc(r.engine)}${r.model ? ' / ' + esc(r.model) : ''}</td>
                  <td><span class="status-badge ${r.status==='SUCCESS'?'st-DELIVERED':r.status==='FAILED'?'st-FAILED':r.status==='WARN'?'st-WAIT_REVIEW_DECISION':'st-ANALYZING'}">${esc(r.status)}</span></td>
                  <td>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + 's' : '-'}${r.cost_usd > 0 ? ' · $' + Number(r.cost_usd).toFixed(3) : ''}</td>
                  <td style="max-width:260px;word-break:break-word;">${esc(r.summary || '-')}</td>
                  <td>
                    <div class="row" style="gap:4px;">
                      ${r.trace_path ? `<button class="mini-btn" onclick="openRunTrace(${t.id}, ${r.id}, '${esc(r.stage)}')">轨迹</button>` : ''}
                      ${r.log_path ? `<button class="mini-btn" onclick="openRunLog(${t.id}, ${r.id}, '${esc(r.stage)}')">日志</button>` : ''}
${r.log_path && r.engine !== 'script' ? `<button class="mini-btn" onclick="openRunPrompt(${t.id}, ${r.id}, '${esc(r.stage)}')">提示词</button>` : ''}
                    </div>
                  </td>
                </tr>
              `).join('')}
            </tbody>
          </table>
        </div>
      </details>
    `;
  };
  const renderModuleRunBar = (stKey, label, allowRerun = true) => {
    let r = latestRunOf(stKey);
    // 升级前的 SUCCESS 只表示引擎退出正常，历史运行记录保留原值。
    if (stKey === 'selftest' && r?.status === 'SUCCESS' && (selfBlocked || selfGate.status === 'warn')) {
      r = {...r, status: selfBlocked ? 'FAILED' : 'WARN', summary: selfGate.detail};
    }
    const runStatusHtml = r
      ? `<span class="status-badge ${r.status==='SUCCESS'?'st-DELIVERED':r.status==='FAILED'?'st-FAILED':r.status==='WARN'?'st-WAIT_REVIEW_DECISION':'st-ANALYZING'}">${esc(r.status)}</span>
         <span>${esc(r.engine)}${r.model ? ' / ' + esc(r.model) : ''}</span>
         <span>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + 's' : (r.status==='RUNNING' ? '运行中...' : '-')}</span>
         ${r.cost_usd > 0 ? `<span>$${Number(r.cost_usd).toFixed(3)}</span>` : ''}
         <span class="muted-sm" style="max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(r.summary || '')}">${esc(r.summary || '')}</span>`
      : `<span class="muted-sm">尚未执行 ${esc(label)}</span>`;
    return `
      <div class="module-run-bar">
        <div class="row" style="gap:8px;min-width:0;">${runStatusHtml}</div>
        <div class="row" style="gap:5px;">
          ${r?.trace_path ? `<button class="mini-btn" onclick="openRunTrace(${t.id}, ${r.id}, '${esc(stKey)}')">查看轨迹</button>` : ''}
          ${r?.log_path ? `<button class="mini-btn" onclick="openRunLog(${t.id}, ${r.id}, '${esc(stKey)}')">原始日志</button>` : ''}
          ${r?.log_path && r.engine !== 'script' ? `<button class="mini-btn" onclick="openRunPrompt(${t.id}, ${r.id}, '${esc(stKey)}')">提示词</button>` : ''}
          ${allowRerun && canRetryStage ? `<button class="mini-btn" onclick="quickRetryStage(${t.id}, '${esc(stKey)}')">重跑</button>` : ''}
        </div>
      </div>
      ${renderStageHistoryDetails(stKey)}
    `;
  };

  // 已完成流程节点自动折叠辅助函数（保留用户手动点开/点合状态，SSE 刷新不冲掉）
  const PAST_GATE_A_STATUSES = [
    'IMPLEMENTING', 'BUILDING_TESTING', 'SELFTESTING', 'WAIT_MANUAL_SELFTEST',
    'REVIEWING', 'WAIT_REVIEW_DECISION', 'DRAFTING_MR', 'WAIT_MR_APPROVAL',
    'DELIVERING', 'DELIVERED',
  ];
  const pastGateA = PAST_GATE_A_STATUSES.includes(t.status);
  const isDelivered = t.status === 'DELIVERED';
  const nodeBadge = (r, doneText = '已完成', extraText = '') => {
    if (r) {
      const cls = r.status === 'SUCCESS' ? 'st-DELIVERED' : (r.status === 'FAILED' ? 'st-FAILED' : 'st-ANALYZING');
      const dur = r.duration_ms ? ` · ${(r.duration_ms / 1000).toFixed(1)}s` : '';
      return `<span class="status-badge ${cls}">${r.status === 'SUCCESS' ? '✓ ' : ''}${esc(r.status)}${dur}</span>` +
        (r.summary ? `<span class="collapse-summary" title="${esc(r.summary)}">${esc(r.summary)}</span>` : '');
    }
    return doneText ? `<span class="status-badge st-DELIVERED">✓ ${esc(doneText)}</span>${extraText ? `<span class="collapse-summary">${esc(extraText)}</span>` : ''}` : '';
  };
  const renderCard = ({ key, title, badgeHtml = '', rightHtml = '', defaultOpen = true, extraStyle = '', bodyHtml = '' }) => {
    const open = isSectionOpen(t.id, key, defaultOpen);
    return `
      <div class="section-card ${open ? '' : 'is-collapsed'}"${extraStyle ? ` style="${extraStyle}"` : ''}>
        <h4 class="collapsible-head" onclick="toggleSection(${t.id}, '${esc(key)}', ${defaultOpen ? 'true' : 'false'})">
          <span class="collapsible-title-wrap">
            <span class="collapse-arrow">${open ? '▾' : '▸'}</span>
            <span>${title}</span>
            ${badgeHtml}
          </span>
          <span class="row" style="gap:6px;flex-shrink:0;" onclick="event.stopPropagation()">
            ${rightHtml}
            <span class="muted-sm" style="font-size:11.5px;">${open ? '收起' : '展开'}</span>
          </span>
        </h4>
        ${open ? bodyHtml : ''}
      </div>
    `;
  };

  // 公共 Proof of Work 核验卡（8.MR草稿 与 9.交付 共用）
  const pow = d.proof_of_work;
  const powIcon = (st) => st === 'pass' ? '✅' : (st === 'fail' ? '❌' : '⚠️');
  const powBorder = pow ? (pow.overall === 'fail' ? '#dc2626' : (pow.overall === 'warn' ? '#d97706' : '#16a34a')) : '#cbd5e1';
  const powBg = pow ? (pow.overall === 'fail' ? '#fef2f2' : (pow.overall === 'warn' ? '#fffbeb' : '#f0fdf4')) : '#f8fafc';
  const renderPowCard = (cardKey, defaultOpenVal) => pow ? renderCard({
    key: cardKey,
    title: `📋 交付证明核验（Proof of Work · ${pow.passed_count}/${pow.total_count} 通过）`,
    badgeHtml: `<span class="muted-sm">${pow.has_blocking_issues ? '存在红灯项，请核对或勾选强行放行' : (pow.warn_count ? '存在黄灯提示项' : '全部达标')}</span>`,
    defaultOpen: defaultOpenVal,
    extraStyle: `border-color:${powBorder};background:${powBg};`,
    bodyHtml: `
      <div style="display:flex;flex-direction:column;gap:5px;font-size:13px;">
        ${(pow.items || []).map(it =>
          `<div>${powIcon(it.status)} <strong>${esc(it.label)}</strong>：<span class="muted-sm" style="color:inherit;">${esc(it.detail)}</span></div>`
        ).join('')}
      </div>
    `,
  }) : '';

  let tabBody = '';
  if (activeStage === 'intake') {
    const rIntake = latestRunOf('intake');
    tabBody = `
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">1. 接单节点执行摘要（拉取禅道 · 锁定独立仓库 · 初始化产物目录）</h4>
          ${rIntake ? nodeBadge(rIntake) : ''}
        </div>
        ${renderModuleRunBar('intake', '接单与锁仓', true)}
        <div class="meta-grid" style="margin:8px 0 0;">
          <div><strong>禅道单据：</strong><a href="${esc(t.zentao_url)}" target="_blank">${esc(t.item_type)}-${esc(t.zentao_id)}</a>（${esc(t.title)}）</div>
          <div><strong>分配独立仓库：</strong><code>${esc(t.repo_slot || (t.extra_context?.released_repo_slot ? t.extra_context.released_repo_slot + ' (已释放)' : '未分配'))}</code>${t.repo_path ? ` · <code>${esc(t.repo_path)}</code>` : ''}</div>
          <div><strong>目标开发分支：</strong><code>${esc(t.branch_name || '-')}</code></div>
          <div><strong>产物归档目录：</strong><code>${esc(t.workspace_dir || '-')}</code></div>
          ${t.user_notes ? `<div style="grid-column:1 / -1;"><strong>录单补充口径：</strong>${esc(t.user_notes)}</div>` : ''}
        </div>
      </div>
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">禅道原始信息与历史备注（docs/zentao.md）</h4>
          ${art.zentao_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/zentao" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
        </div>
        <div class="md-body">${renderMarkdown(art.zentao_md)}</div>
      </div>
    `;
  } else if (activeStage === 'clarify') {
    const rClarify = latestRunOf('clarify');
    const isClarifying = t.status === 'CLARIFYING' || (t.is_running && t.current_stage === 'clarify');
    const currentReq = state.reqDraftText !== null ? state.reqDraftText : (art.requirement_md || '');
    const hasReq = Boolean((art.requirement_md || '').trim());
    const defaultReanalyze = !pastGateA && t.status !== 'DELIVERED';

    tabBody = `
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">📖 2. 产品需求重写：大白话 + 业务流程图（docs/requirement.md）</h4>
          <div class="row" style="gap:6px;">
            ${manual ? '' : specMode ? '<span>OpenSpec · 请在方案页统一更新</span>' : hasReq ? `
              <span class="mode-switch">
                <button class="${!state.reqEditMode ? 'active' : ''}" onclick="setReqMode(false)">图文预览</button>
                <button class="${state.reqEditMode ? 'active' : ''}" onclick="setReqMode(true)">编辑源码</button>
              </span>
              ${state.reqEditMode ? `<button class="primary mini-btn" onclick="saveRequirementDoc(${t.id})">保存修改</button>` : ''}
              <a class="mini-btn" href="/api/tasks/${t.id}/docs/requirement" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>
            ` : ''}
            ${!specMode && canRetryStage ? `<button class="${hasReq ? 'mini-btn' : 'primary mini-btn'}" onclick="triggerClarifyRequirement(${t.id}, false)">${hasReq ? '🔄 重新生成解读' : '✨ 立即生成大白话+流程图'}</button>` : ''}
          </div>
        </div>
        <div class="row" style="gap:8px;flex-wrap:wrap;margin-bottom:8px;">
          ${manual || specMode ? '' : `<button class="mini-btn" id="syncRequirement" disabled onclick="syncRequirementFromPlan(${t.id})">按方案同步解读和流程图</button>`}
          <span class="muted-sm" id="requirementSyncHint"></span>
        </div>
        <details style="margin-bottom:10px" ontoggle="loadRequirementHistory(this, ${t.id})">
          <summary>方案与需求解读变更记录</summary>
          <div style="line-height:1.9;overflow-wrap:anywhere"></div>
        </details>
        ${specMode ? '' : renderModuleRunBar('clarify', '需求解读与流程图', false)}
        ${!manual && !specMode && state.reqEditMode
          ? `<textarea id="reqEditor" class="code-area" style="min-height:360px;" oninput="state.reqDraftText=this.value">${esc(currentReq)}</textarea>`
          : (hasReq
            ? `<div class="md-body">${renderMarkdown(currentReq)}</div>`
            : `<div class="empty-state" style="padding:36px 16px;">
                 <div class="empty-title">${isClarifying ? '正在将禅道需求翻译为大白话与业务流程图...' : '本单尚未生成「大白话 + 流程图」需求解读'}</div>
                 <div style="margin-bottom:12px;">${isClarifying ? '完成后自动在此渲染可视化业务流程图，并自动衔接进入「3.方案」分析。' : '新接单任务会自动生成；历史存量任务可点击下方按钮只读补跑（不会重置当前后续阶段进度）。'}</div>
                 ${!specMode && canRetryStage ? `<button class="primary" onclick="triggerClarifyRequirement(${t.id}, false)">✨ 立即生成本单「大白话 + 流程图」需求解读</button>` : ''}
               </div>`)
        }
      </div>

      ${!specMode && canRetryStage ? `
      <div class="section-card">
        <h4 style="margin-top:0;margin-bottom:8px;">✏️ 纠偏需求理解 / 贴图重绘流程图</h4>
        <label class="check-row" style="margin-bottom:8px;">
          <input type="checkbox" id="chkClarifyAlsoAnalyze" ${defaultReanalyze ? 'checked' : ''} />
          生成后同步重跑「3.方案」更新 <code>docs/plan.md</code>${pastGateA ? '（当前已过闸门 A，默认仅刷新需求解读不回退进度）' : ''}
        </label>
        ${renderReplyComposer({
          taskId: t.id,
          slotKey: 'clarifyRerun',
          inputId: 'clarifyFeedbackInput',
          rows: 2,
          placeholder: '例如：补充说明业务边界、纠正某个状态流转，或粘贴原型截图让 AI 重画流程图（支持 Ctrl+V 贴图）...',
          disabled: Boolean(t.is_running),
          onCtrlEnter: `triggerClarifyRequirement(${t.id}, true)`,
          hintText: '支持 Ctrl+V 贴图 · Ctrl+Enter 发送',
          rightHtml: `<button class="warn mini-btn" onclick="triggerClarifyRequirement(${t.id}, true)">按补充口径重跑解读</button>`,
        })}
      </div>` : ''}
    `;
  } else if (activeStage === 'analyze') {
    const showGateA = t.status === 'WAIT_PLAN_APPROVAL' || (t.status === 'FAILED' && t.current_stage === 'implement');
    const isAnalyzing = t.status === 'ANALYZING' || (t.is_running && t.current_stage === 'analyze');
    const currentPlan = state.planDraftText !== null ? state.planDraftText : (art.plan_md || '');
    const planMsgs = messages.filter(m => m.stage === 'analyze').slice();
    if (state.pendingUserMessage && !isPendingPlanMessageSaved(planMsgs, state.pendingUserMessage)) {
      planMsgs.push(state.pendingUserMessage);
    }
    const productQaHtml = manual ? '' : renderProductQASection(t, d.product_inquiry, currentPlan, pastGateA);

    const chatDefaultOpen = !pastGateA || isAnalyzing;
    const chatOpen = isSectionOpen(t.id, 'plan_chat', chatDefaultOpen);
    const planChatUploading = Boolean(state.composerUploading.planChat);
    const chatSess = d.plan_chat_session || {
      session_index: 0,
      session_round: 0,
      session_resume_rounds: d.plan_chat_rounds || 0,
      total_rounds: d.plan_chat_rounds || 0,
      session_order: {},
      fresh_hint: Boolean(d.plan_chat_fresh_hint),
    };
    const sessBadgeText = chatSess.session_index > 0
      ? `第 ${chatSess.session_index} 次会话 · 第 ${chatSess.session_round} 轮`
      : '';
    const totalRoundHint = chatSess.session_index > 1 && chatSess.total_rounds > chatSess.session_round
      ? `（累计 ${chatSess.total_rounds} 轮）`
      : '';
    const chatStatusHint = specMode ? '追问使用独立会话 · 更新方案会保存新版本' : isAnalyzing
      ? '正在执行分析，完成后自动刷新下方方案并可继续回复'
      : chatSess.fresh_hint
        ? `${sessBadgeText}（本会话已续聊 ${chatSess.session_resume_rounds} 轮${chatSess.session_index > 1 ? '，累计 ' + chatSess.total_rounds + ' 轮' : ''}），建议改点右侧「新会话重分析」防止上下文腐化`
        : `${sessBadgeText ? sessBadgeText + totalRoundHint + ' · ' : ''}支持 Ctrl+V 贴图 · 默认续聊原会话（--resume）`;

    const sessOrderMap = chatSess.session_order || {};
    const roundCounterBySid = {};
    let lastShownSessIdx = 0;
    const chatMsgsHtml = planMsgs.length ? planMsgs.map((m, idx) => {
      let effSid = (m.session_id || '').trim();
      if (!effSid && m.role === 'user') {
        const nextMsg = planMsgs[idx + 1];
        if (nextMsg && nextMsg.role === 'assistant' && nextMsg.session_id) {
          effSid = String(nextMsg.session_id).trim();
        }
      }
      const sIdx = effSid ? (sessOrderMap[effSid] || 0) : 0;
      let dividerHtml = '';
      if (sIdx > 1 && lastShownSessIdx > 0 && sIdx !== lastShownSessIdx) {
        dividerHtml = `<div class="chat-session-divider"><span>✨ 已开启第 ${sIdx} 次新会话（上下文已重置）</span></div>`;
      }
      if (sIdx > 0) lastShownSessIdx = sIdx;
      let roundTag = '';
      if (m.role !== 'user' && effSid && sIdx > 0) {
        roundCounterBySid[effSid] = (roundCounterBySid[effSid] || 0) + 1;
        roundTag = ` · 第 ${sIdx} 次会话 第 ${roundCounterBySid[effSid]} 轮`;
      }
      const displayContent = m.role === 'user' ? cleanChatUserDisplayMarkdown(m.content) : m.content;
      return `${dividerHtml}
        <div class="chat-msg ${m.role === 'user' ? 'user' : 'assistant'}">
          <div class="chat-meta">${m.role === 'user' ? '你' : 'AI 方案代理'}${roundTag} · ${esc(m.created_at || '刚刚')}</div>
          <div class="md-body md-compact">${renderMarkdown(displayContent)}</div>
        </div>
      `;
    }).join('') : '<div class="hint">尚无讨论记录。方案生成后可直接在这里回复待确认项、贴图或提出修改意见。</div>';

    const planDocDefaultOpen = !pastGateA || state.planEditMode;
    const planDocHtml = renderCard({
      key: 'plan_doc',
      title: '实施方案（docs/plan.md）',
      badgeHtml: pastGateA ? '<span class="status-badge st-DELIVERED">✓ 已批准</span>' : '',
      rightHtml: `
        <span class="mode-switch">
          <button class="${!state.planEditMode ? 'active' : ''}" onclick="setPlanMode(false)">Markdown 预览</button>
          ${manual || specMode ? '' : `<button class="${state.planEditMode ? 'active' : ''}" onclick="setPlanMode(true)">编辑源码</button>`}
        </span>
        <a class="mini-btn" href="/api/tasks/${t.id}/docs/plan" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>
      `,
      defaultOpen: planDocDefaultOpen,
      bodyHtml: !manual && !specMode && state.planEditMode
        ? `<textarea id="planEditor" class="code-area" style="min-height:380px;" oninput="state.planDraftText=this.value">${esc(currentPlan)}</textarea>`
        : `<div class="md-body">${renderPlan(currentPlan)}</div>`,
    });

    tabBody = `
      ${specMode ? `<div class="section-card" style="overflow-wrap:anywhere">
        <strong>OpenSpec · ${spec ? '第 ' + spec.number + ' 版 · ' + spec.ids.length + ' 个验收场景 · ' + spec.steps + ' 个开发步骤' : '等待分析'}</strong>
        <div>追问只回答问题。要修改需求、方案或验收条件，请点「更新方案」。</div>
        ${spec ? `<code>${esc(t.workspace_dir + '/' + spec.path)}</code>` : ''}
      </div>` : ''}
      ${renderSpecLibrary(t)}
      ${productQaHtml}

      <div class="chat-panel ${chatOpen ? '' : 'is-collapsed'}">
        <div class="chat-panel-head collapsible-head" onclick="toggleSection(${t.id}, 'plan_chat', ${chatDefaultOpen ? 'true' : 'false'})">
          <span class="collapsible-title-wrap">
            <span class="collapse-arrow">${chatOpen ? '▾' : '▸'}</span>
            <span>💬 方案讨论与原会话续聊（输入与历史全程保留）</span>
            ${sessBadgeText ? `<span class="ov-pill ${chatSess.fresh_hint ? 'warn' : 'ok'}">${esc(sessBadgeText)}</span>` : ''}
            ${pastGateA ? '<span class="status-badge st-DELIVERED">✓ 已过闸门 A</span>' : ''}
          </span>
          <span class="muted-sm">${planMsgs.length} 条记录 · ${chatOpen ? '支持粘贴截图 / Ctrl+Enter 发送' : '点击展开'}</span>
        </div>
        ${chatOpen ? `
        ${renderModuleRunBar('analyze', '方案分析', false)}
        <div class="chat-list" id="planChatList">
          ${chatMsgsHtml}
          ${isAnalyzing ? `
            <div class="chat-msg thinking">
              <div class="chat-meta"><span class="pulse-dot"></span>${specMode ? (lp?.stage === 'plan_review' ? '正在复核，方案作者将合并意见并核实改稿' : '正在处理本次请求…') : lp?.stage === 'plan_review' ? `${esc((d.plan_reviewers || []).join('、'))} 正在复核方案，核实改完后给你最终版...` : 'AI 方案代理正在思考并更新方案...'}</div>
              <div id="chatThinkingText">${esc(liveSummary)}</div>
            </div>` : ''}
        </div>
        ${manual ? '' : `<div class="chat-composer" id="planChatComposer"
          ondragover="event.preventDefault();this.classList.add('drag-over');"
          ondragleave="this.classList.remove('drag-over');"
          ondrop="handleSlotDrop(event, ${t.id}, 'planChat')">
          <div id="imgStrip_planChat">${renderSlotImageStripInner('planChat')}</div>
          <textarea id="planChatInput" placeholder="直接回复待确认取舍点或提出纠偏意见（支持 Ctrl+V 粘贴截图 / 拖拽图片 / Ctrl+Enter 发送）..."
            oninput="setComposerDraft('planChat', this.value)"
            onpaste="handleSlotPaste(event, ${t.id}, 'planChat')"
            onkeydown="if((event.ctrlKey||event.metaKey)&&event.key==='Enter'){event.preventDefault();chatPlan(${t.id}, false);}">${esc(getComposerDraft('planChat'))}</textarea>
          <input type="file" id="imgFile_planChat" accept="image/*" multiple style="display:none;" onchange="handleSlotFileInput(event, ${t.id}, 'planChat')" />
          <div class="row" style="justify-content:space-between;flex-wrap:wrap;gap:6px;">
            <div class="row" style="gap:8px;align-items:center;">
              <button type="button" class="mini-btn" id="imgBtn_planChat" ${t.is_running || planChatUploading ? 'disabled' : ''} onclick="document.getElementById('imgFile_planChat').click()" title="选择图片或直接 Ctrl+V 粘贴截图">
                ${planChatUploading ? '上传中...' : '🖼️ 添加图片'}
              </button>
              <span class="muted-sm" style="${chatSess.fresh_hint && !isAnalyzing ? 'color:#b45309;font-weight:600;' : ''}">${esc(chatStatusHint)}</span>
            </div>
            <div class="row">
              <button ${t.is_running || planChatUploading ? 'disabled' : ''} onclick="chatPlan(${t.id}, true, 'revise')" title="放弃原会话重新扫描仓库分析">新会话重分析</button>
              <button class="warn" ${t.is_running || planChatUploading ? 'disabled' : ''} onclick="chatPlan(${t.id}, false)">${specMode ? '仅追问 (Ctrl+Enter)' : isAnalyzing ? 'AI 分析中...' : '发送并续聊修订方案'}</button>
              ${specMode ? `<button class="primary" ${t.is_running || planChatUploading ? 'disabled' : ''} onclick="chatPlan(${t.id}, false, 'revise')">更新方案</button>` : ''}
            </div>
          </div>
        </div>`}
        ` : ''}
      </div>

      ${manual ? '' : renderPlanReview(t, d)}

      ${showGateA ? `
      <div class="gate-banner">
        <h3>🛑 闸门 A：确认方案无误后放行编码</h3>
        <div style="margin-bottom:8px;padding:7px 10px;border:1px solid var(--border);border-radius:6px;background:#fff;">
          <div style="font-size:12px;font-weight:600;margin-bottom:5px;">
            📦 本次编码目标仓库 <span class="muted-sm" style="font-weight:400;">${specMode ? '（OpenSpec 单仓，按当前版本锁定）' : '（已按 AI 方案自动勾选，可多选跨多个仓库协同修改、统一构建与合并提 MR）'}</span>
          </div>
          <div class="row" style="gap:12px;flex-wrap:wrap;">
            ${(specMode ? [t.project] : availableProjects).map(p => {
              const checked = targetProjects.includes(p);
              const poolStats = state.repos.filter(r => r.project === p);
              const cleanFree = poolStats.filter(r => r.exists && !r.lock_task_id && r.is_clean).length;
              return `
                <label style="display:inline-flex;align-items:center;gap:5px;font-size:12.5px;cursor:pointer;padding:2px 6px;border-radius:4px;background:${checked ? 'rgba(37,99,235,0.08)' : 'transparent'};">
                  <input type="checkbox" class="gate-a-proj-cb" value="${esc(p)}" ${checked ? 'checked' : ''} ${specMode ? 'disabled' : ''} />
                  <code>${esc(p)}</code>
                  <span class="muted-sm">(${cleanFree}/${poolStats.length} 空闲)</span>
                </label>
              `;
            }).join('')}
          </div>
        </div>
        <div class="row" style="margin-bottom:8px;flex-wrap:wrap;">
          <div style="min-width:150px;">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">编码阶段 AI 引擎</label>
            <select id="gateAImplEngine" onchange="onGateAEngineChange()">
              ${['claude', 'agy', 'codex', 'mock'].map(eng => {
                const curEng = (budget.stage_budgets?.implement?.engine) || 'claude';
                return `<option value="${eng}" ${curEng === eng ? 'selected' : ''}>${eng}</option>`;
              }).join('')}
            </select>
          </div>
          <div style="min-width:160px;">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">编码模型（留空默认）</label>
            <input type="text" id="gateAImplModel" value="${esc(isIncompatibleModelForEngine(budget.stage_budgets?.implement?.engine || 'claude', budget.stage_budgets?.implement?.model || '') ? '' : (budget.stage_budgets?.implement?.model || ''))}" placeholder="留空按引擎默认" />
          </div>
          <div class="flex-1" style="min-width:200px;">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">本次自测模式</label>
            <select id="gateASelftestMode">
              <option value="unit_only" ${selftestUnresolved(t) ? 'disabled' : ''} ${t.selftest_mode==='unit_only'?'selected':''}>unit_only — 仅跑编译与单测硬门禁</option>
              <option value="auto_local" ${(!t.selftest_mode || t.selftest_mode==='auto_local')?'selected':''}>auto_local — 自动受管起服务联调</option>
              <option value="manual_local" ${t.selftest_mode==='manual_local'?'selected':''}>manual_local — 单测通过后等你人工自测</option>
            </select>
          </div>
          <div class="flex-1" style="min-width:200px;">
            <label style="font-size:12px;font-weight:600;display:block;margin-bottom:3px;">自定义单测命令（留空自动推断）</label>
            <input type="text" id="gateATestCmd" value="${esc(t.test_command || '')}" placeholder="例：mvn -pl trade-module/trade-logistics -am test -Dtest=LogisticMappingTest" />
          </div>
        </div>
        <label style="display:block;margin-bottom:8px;font-size:12px;">
          <input type="checkbox" id="gateATestSchemaReady" />
          已确认方案涉及的测试库表结构已就绪（可选，自动自测前仍会只读核对，不授权执行变更）
        </label>
        <div style="margin-bottom:8px;padding:7px 10px;border:1px dashed var(--border);border-radius:6px;background:rgba(245,158,11,0.06);">
          <label style="font-size:12px;display:flex;align-items:center;gap:6px;cursor:pointer;font-weight:600;">
            <input type="checkbox" id="gateAAllowExtApi" ${(t.extra_context?.allow_external_api && t.extra_context?.external_api_whitelist) ? 'checked' : ''} onchange="const box=document.getElementById('gateAExtApiBox');if(box)box.style.display=this.checked?'block':'none';" />
            <span>⚠️ 显式允许本次造数/自测调用指定外部三方 API（默认不勾选：严禁触发一切外部 API，仅走内部正常业务流程造数）</span>
          </label>
          <div id="gateAExtApiBox" style="margin-top:6px;display:${(t.extra_context?.allow_external_api && t.extra_context?.external_api_whitelist) ? 'block' : 'none'};">
            <textarea id="gateAExtApiWhitelist" rows="3" placeholder="必填：仅允许触发的外部三方名称与具体接口/业务动作范围（未列入范围仍一律禁止）">${esc(t.extra_context?.external_api_whitelist || art.external_api_scope || '')}</textarea>
            ${!t.extra_context?.external_api_whitelist && art.external_api_scope ? '<div class="hint">已带入方案建议的范围，请核对后删改。间接触发的接口没列出也会被拒绝。</div>' : ''}
          </div>
        </div>
        ${specMode ? `<div class="row"><span class="muted-sm">${esc(planReviewGateHint(d) || '补充要求请先在上方更新方案，再批准当前版本。')}</span>
          <button class="success" ${t.is_running || !spec ? 'disabled' : ''} onclick="approvePlan(${t.id})">批准第 ${spec?.number || '—'} 版并开始编码</button></div>`
          : renderReplyComposer({
          taskId: t.id,
          slotKey: 'planApprove',
          inputId: 'planExtraInput',
          rows: 2,
          placeholder: '可选：批准时附带给编码阶段的补充要求（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
          disabled: Boolean(t.is_running),
          hintText: planReviewGateHint(d) || '支持 Ctrl+V 贴图给编码代理参考',
          rightHtml: `<button class="success" ${t.is_running?'disabled':''} onclick="approvePlan(${t.id})">✓ 批准方案并开始编码 → 构建单测 → 审查 → 自测</button>`,
        })}
      </div>` : ''}

      ${planDocHtml}
    `;
  } else if (activeStage === 'implement') {
    const rImpl = latestRunOf('implement');
    const implDone = rImpl?.status === 'SUCCESS' && !(t.is_running && t.current_stage === 'implement');
    const filesHtml = files.length
      ? `<div class="file-list" style="max-height:190px;">${files.map(f => `<div class="file-row"><span style="color:var(--primary);min-width:24px;font-family:var(--mono);">${esc(f.status)}</span><code>${esc(f.path)}</code></div>`).join('')}</div>`
      : '<div class="hint">当前仓库工作区暂无未提交变更文件（或已提交交付）</div>';

    tabBody = `
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">4. 编码实现报告（docs/implement-report.md）</h4>
          <div class="row" style="gap:6px;">
            ${implDone ? nodeBadge(rImpl) : ''}
            ${art.implement_report_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/implement" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
          </div>
        </div>
        ${renderModuleRunBar('implement', '编码实现', false)}
        <div class="md-body">${renderMarkdown(art.implement_report_md)}</div>
        ${canRetryStage ? `
        <div class="inline-rerun-box" style="display:block;margin-top:12px;">
          ${renderReplyComposer({
            taskId: t.id,
            slotKey: 'implRerun',
            inputId: 'implRerunNote',
            rows: 2,
            placeholder: '输入补充要求或修复指令，直接续聊原编码会话并重跑构建单测（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
            disabled: Boolean(t.is_running),
            onCtrlEnter: `rerunStageWithInput(${t.id}, 'implement', 'implRerunNote', 'implRerun')`,
            hintText: '支持 Ctrl+V 贴图 · Ctrl+Enter 发送',
            rightHtml: `<button class="warn mini-btn" onclick="rerunStageWithInput(${t.id}, 'implement', 'implRerunNote', 'implRerun')">续聊编码并重跑</button>`,
          })}
        </div>` : ''}
      </div>
      ${renderCard({
        key: 'impl_changed_files',
        title: `工作区当前变更文件清单（${files.length} 个）`,
        defaultOpen: files.length > 0 && files.length <= 20,
        bodyHtml: filesHtml,
      })}
    `;
  } else if (activeStage === 'build_test') {
    const rBuild = latestRunOf('build_test');
    const buildDone = rBuild?.status === 'SUCCESS' && !(t.is_running && t.current_stage === 'build_test');
    const rPrepBuild = latestRunOf('prep_test_data');
    const prepBuildCard = (rPrepBuild || art.selftest_data_md || art.selftest_data_invalid) ? renderCard({
      key: 'build_prep_data',
      title: '🧪 并行测试数据准备（docs/selftest-data.md · 与编码/构建并行）',
      rightHtml: `
        ${rPrepBuild ? nodeBadge({ ...rPrepBuild, summary: prepStatus(art, rPrepBuild) }) : esc(prepStatus(art))}
        ${art.selftest_data_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/selftest_data" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
      `,
      defaultOpen: Boolean(rPrepBuild && rPrepBuild.status === 'RUNNING'),
      bodyHtml: `<div class="md-body">${renderMarkdown(art.selftest_data_md || prepStatus(art, rPrepBuild))}</div>`,
    }) : '';
    tabBody = `
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">5. 编译与单测硬门禁（docs/build-test-report.md）</h4>
          <div class="row" style="gap:6px;">
            ${buildDone ? nodeBadge(rBuild) : ''}
            ${art.build_test_report_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/build_test" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
          </div>
        </div>
        ${renderModuleRunBar('build_test', '编译与单测', true)}
        <div class="md-body">${renderMarkdown(art.build_test_report_md)}</div>
      </div>
      ${prepBuildCard}
    `;
  } else if (activeStage === 'selftest') {
    const rSelf = latestRunOf('selftest');
    const selfDone = !selfBlocked && !selfPending && selfGate.status !== 'warn' && (rSelf?.status === 'SUCCESS' || (Boolean(art.selftest_report_md) && ['DRAFTING_MR', 'WAIT_MR_APPROVAL', 'DELIVERING', 'DELIVERED'].includes(t.status)))
      && t.status !== 'WAIT_MANUAL_SELFTEST' && !(t.is_running && t.current_stage === 'selftest');
    const rPrepSelf = latestRunOf('prep_test_data');
    const prepSelfCard = (art.selftest_data_md || rPrepSelf || art.selftest_data_invalid) ? renderCard({
      key: 'selftest_prep_data',
      title: '🧪 测试数据准备清单（docs/selftest-data.md）',
      rightHtml: `
        ${rPrepSelf ? nodeBadge({ ...rPrepSelf, summary: prepStatus(art, rPrepSelf) }) : esc(prepStatus(art))}
        ${art.selftest_data_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/selftest_data" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
      `,
      defaultOpen: t.status === 'WAIT_MANUAL_SELFTEST',
      bodyHtml: `<div class="md-body">${renderMarkdown(art.selftest_data_md || prepStatus(art, rPrepSelf))}</div>`,
    }) : '';
    tabBody = `
      ${manualSelfHtml}
      ${selfNotice}
      ${reviseFailed}
      ${retest?.reason ? `<p><strong>${retest.ids?.length ? '定向复测' : ['unchanged', 'docs', 'tests'].includes(retest.scope) ? '复用验证' : '完整回归'}</strong> · ${esc(retest.reason)} ${esc((retest.ids || []).join('、'))}</p>` : ''}
      ${prepSelfCard}
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">7. 本地自测报告（docs/selftest-report.md · 模式：<code>${esc(t.selftest_mode || 'auto_local')}</code>）</h4>
          <div class="row" style="gap:8px;">
            ${selfDone ? nodeBadge(rSelf, '已完成', t.selftest_mode === 'unit_only' ? 'unit_only 模式' : '') : ''}
            <a href="http://localhost:18051/lms/login.html" target="_blank" style="font-size:12px;font-weight:500;">打开本地 LMS ↗</a>
            ${art.selftest_report_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/selftest" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
          </div>
        </div>
        ${renderModuleRunBar('selftest', '本地自测', true)}
        ${!(showLive && liveStage === 'selftest') ? renderSelftestProgress(t, art.selftest_progress, false) : ''}
        ${!(showLive && liveStage === 'selftest') ? renderServiceLogsPanel(t, false) : ''}
        <div class="md-body">${renderMarkdown(art.selftest_report_md)}</div>
        ${!showLive ? renderLiveVisualShell(t, true) : ''}
      </div>
    `;
  } else if (activeStage === 'review') {
    const rRev = latestRunOf('review');
    const revDone = rRev?.status === 'SUCCESS' && t.status !== 'WAIT_REVIEW_DECISION' && !(t.is_running && t.current_stage === 'review');
    tabBody = `
      ${casePending ? '' : selfNotice}
      ${reviseFailed}
      ${reviewDecisionHtml}
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">6. 独立代码审查与需求覆盖核对（docs/code-review.md）</h4>
          <div class="row" style="gap:6px;">
            ${revDone ? nodeBadge(rRev) : ''}
            ${canCodeFeedback ? `<button type="button" class="mini-btn warn" onclick="openCodeFeedbackModal(${t.id})">提意见改代码</button>` : ''}
            ${art.review_report_md ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/review" target="_blank" style="text-decoration:none;">全屏阅读页 ↗</a>` : ''}
          </div>
        </div>
        ${renderModuleRunBar('review', '独立代码审查', true)}
        <div class="md-body">${renderMarkdown(art.review_report_md)}</div>
      </div>
    `;
  } else if (activeStage === 'draft_mr') {
    const showGateB = t.status === 'WAIT_MR_APPROVAL' || (t.status === 'FAILED' && t.current_stage === 'deliver');
    const suggested = new Set(draft.suggested_files || []);
    const isMultiRepoFiles = boundRepos.length > 1 || files.some(f => String(f.path || '').includes('::'));
    // 本地临时测试只展示不能勾选，后端同样拒绝提交，正式交付时备份并清理
    const fileRow = f => `
      <label class="file-row" ${f.lock_reason ? 'style="opacity:.6;cursor:not-allowed;"' : ''}>
        <input type="checkbox" class="mr-file-cb" value="${esc(f.path)}" ${f.lock_reason ? 'disabled' : suggested.size === 0 || suggested.has(f.path) ? 'checked' : ''} />
        <span style="color:var(--primary);min-width:24px;">${esc(f.status)}</span>
        <span>${esc(f.rel_path || f.path)}${f.lock_reason ? ` <strong>不提交，交付时自动清理 · ${esc(f.lock_reason)}</strong>` : ''}</span>
      </label>
    `;
    let fileChecks = '<div class="hint">当前仓库没有未提交变更文件</div>';
    if (files.length) {
      if (!isMultiRepoFiles) {
        fileChecks = files.map(fileRow).join('');
      } else {
        const bySlot = new Map();
        for (const f of files) {
          const grpKey = f.repo_slot ? `${f.project || ''} (${f.repo_slot})` : '默认仓库';
          if (!bySlot.has(grpKey)) bySlot.set(grpKey, []);
          bySlot.get(grpKey).push(f);
        }
        fileChecks = Array.from(bySlot.entries()).map(([grpTitle, grpFiles]) => `
          <div style="margin-bottom:8px;">
            <div style="font-size:12px;font-weight:600;color:var(--primary);padding:3px 4px;border-bottom:1px dashed var(--border);margin-bottom:4px;">
              📦 ${esc(grpTitle)}（${grpFiles.length} 个文件）
            </div>
            ${grpFiles.map(fileRow).join('')}
          </div>
        `).join('');
      }
    }

    const deliveredBadge = isDelivered ? '<span class="status-badge st-DELIVERED">✓ 已交付</span>' : '';
    // 只有「带禅道备注的交付真正执行成功过」才默认不勾；交付失败时 deliver_result 也会落盘，不能据此判断
    const previouslyDelivered = Boolean(d.zentao_note_delivered);
    const mwGate = d.mr_watch || {};
    const draftReplyMap = (draft && typeof draft.mr_comment_replies === 'object' && draft.mr_comment_replies) || {};
    const gateMrReplyItems = [
      ...(mwGate.handled_comments || [])
        .filter(c => (c.resolution_status === 'fixing' || c.resolution_status === 'fixed_pending_reply') && c.note_id != null)
        .map(c => {
          const nid = String(c.note_id);
          const tr = c.triage || {};
          const defTxt = draftReplyMap[nid]
            || c.reply_draft
            || (tr.decision === 'fix' && tr.reply_draft ? tr.reply_draft : '')
            || (tr.summary ? `已按评审意见与确认口径修复（${String(tr.summary).slice(0, 120)}），请复核。` : '已按评审意见修复，请复核。');
          return { comment: c, tag: '已修复', defaultText: defTxt };
        }),
      ...(mwGate.pending_comments || [])
        .filter(c => c?.triage?.decision === 'wontfix' && c.note_id != null)
        .map(c => {
          const nid = String(c.note_id);
          const tr = c.triage || {};
          const defTxt = draftReplyMap[nid]
            || c.reply_draft
            || tr.reply_draft
            || (tr.summary ? `核实说明：${tr.summary}` : '');
          return { comment: c, tag: '建议不改', defaultText: defTxt };
        }),
    ];
    const gateMrReplyHtml = gateMrReplyItems.length ? `
        <label class="check-row">
          <input type="checkbox" id="chkAutoReplyMr" checked /> 推送成功后自动回复并标记 Resolved 本轮 MR 评审评论（${isMultiRepoFiles ? '仅处理本次勾选文件所属仓库，' : ''}共 ${gateMrReplyItems.length} 条候选）
        </label>
        <details style="margin:4px 0 8px 22px;font-size:12px;">
          <summary style="cursor:pointer;color:var(--primary);">预览 / 微调各条 GitLab 回复内容（已修复项推送后自动补 commit 号；清空某条则跳过）</summary>
          <div style="display:flex;flex-direction:column;gap:6px;margin-top:6px;">
            ${gateMrReplyItems.map(({ comment: c, tag, defaultText }) => `
              <div style="padding:6px 8px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;">
                <div class="muted-sm" style="margin-bottom:3px;">
                  <strong>[${esc(tag)}]</strong> <strong>${esc(c.author || '')}</strong>
                  [${esc(mrCommentLabel(c))} ${esc(c.mr_target)}]${c.file_path ? ' ' + esc(c.file_path) + (c.line ? ':' + c.line : '') : ''}
                  · ${esc(String(c.body || '').replace(/\s+/g, ' ').slice(0, 90))}
                </div>
                <textarea class="gate-mr-reply-ta" data-note-id="${esc(String(c.note_id))}" data-repo-slot="${esc(c.repo_slot || '')}" rows="2" style="width:100%;font-size:12px;">${esc(defaultText)}</textarea>
              </div>
            `).join('')}
          </div>
        </details>` : '';

    tabBody = `
      ${selfBlocked ? selfNotice : ''}
      ${renderPowCard('mr_pow', !(isDelivered && pow?.overall === 'pass'))}
      ${renderModuleRunBar('draft_mr', '起草 MR 草稿', true)}
      ${showGateB ? `
      <div class="gate-banner">
        <h3>🛑 闸门 B：复核验证报告与草稿后，勾选文件批准执行 mr-create.sh</h3>
        <div class="form-field">
          <label>选择本次 git add 要提交的文件（逐个文件添加，绝不 git add -A）</label>
          <div class="file-list">${fileChecks}</div>
        </div>
        <label class="check-row">
          <input type="checkbox" id="chkWriteZentao" ${previouslyDelivered ? '' : 'checked'} /> 同步写入禅道备注（禅道备注删不掉${previouslyDelivered ? '，检测到本单已成功写过禅道备注，默认不重复勾选' : '，请核对下方纯文本内容'}）
        </label>${gateMrReplyHtml}
        ${gateSqlBox(t.id, draft.zentao_note)}
        ${pow?.has_blocking_issues ? `
        <div style="margin:8px 0;padding:8px;border:1px dashed #dc2626;border-radius:6px;background:#fff;">
          <label class="check-row" style="color:#991b1b;">
            <input type="checkbox" id="chkForcePow" /> 交付证明存在红灯项，我已人工复核确认强制放行
          </label>
          <input type="text" id="powForceReason" placeholder="可选：填写放行说明（会记录到审计事件流）..." style="margin-top:4px;" />
        </div>` : ''}
        <div class="row" style="flex-wrap:wrap;gap:8px;">
          <button onclick="saveDraft(${t.id})">仅保存草稿修改</button>
          <button class="warn" onclick="openCodeFeedbackModal(${t.id})" ${t.is_running?'disabled':''}>提意见改代码</button>
          <button onclick="approveMr(${t.id}, true)" ${t.is_running?'disabled':''}>再跑一次 Dry-Run 预检</button>
          <button class="success" onclick="approveMr(${t.id}, false)" ${t.is_running || selfBlocked ? 'disabled' : ''}>✓ 确认批准并执行 mr-create.sh 交付</button>
        </div>
      </div>` : ''}
      ${renderCard({
        key: 'mr_dryrun',
        title: 'mr-create.sh --dry-run 预检输出',
        badgeHtml: deliveredBadge,
        defaultOpen: true,
        bodyHtml: `<pre class="doc-view" style="max-height:170px;">${esc(draft.dry_run_output || '（尚未运行 dry-run）')}</pre>`,
      })}
      ${renderCard({
        key: 'mr_commit',
        title: 'MR 标题与 Commit 信息',
        badgeHtml: deliveredBadge,
        defaultOpen: true,
        bodyHtml: `
          <div class="form-field">
            <label>MR 标题（不带 Draft:）</label>
            <input type="text" id="draftMrTitle" value="${esc(draft.mr_title || '')}" />
          </div>
          <div class="form-field">
            <label>Commit 信息（mr-commit.txt）</label>
            <textarea id="draftCommitMsg" class="code-area" style="min-height:95px;">${esc(draft.commit_message || '')}</textarea>
          </div>
        `,
      })}
      ${renderCard({
        key: 'mr_desc',
        title: 'MR 描述（mr-desc.md）',
        badgeHtml: deliveredBadge,
        rightHtml: `
          <span class="mode-switch">
            <button class="${!state.mrDescEditMode ? 'active' : ''}" onclick="setMrDescMode(false)">Markdown 预览</button>
            <button class="${state.mrDescEditMode ? 'active' : ''}" onclick="setMrDescMode(true)">编辑源码</button>
          </span>
        `,
        defaultOpen: true,
        bodyHtml: `
          <textarea id="draftMrDesc" class="code-area" style="min-height:190px;display:${state.mrDescEditMode ? 'block' : 'none'};">${esc(draft.mr_description || '')}</textarea>
          <div class="md-body" id="draftMrDescPreview" style="display:${state.mrDescEditMode ? 'none' : 'block'};">${renderMarkdown(draft.mr_description)}</div>
        `,
      })}
      ${renderCard({
        key: 'mr_zentao',
        title: '禅道备注（纯文本，绝不写测试库自测 SQL）',
        badgeHtml: deliveredBadge,
        defaultOpen: true,
        bodyHtml: `<textarea id="draftZentaoNote" class="code-area" style="min-height:220px;" onchange="loadGateSql(${t.id}, this.value)">${esc(draft.zentao_note || '')}</textarea>`,
      })}
    `;
  } else if (activeStage === 'deliver') {
    const mw = d.mr_watch;
    const mwPending = mw?.pending_comments || [];
    const showMrWatch = !manual && (t.status === 'DELIVERED' || Boolean(mw));
    const mrWatchHtml = showMrWatch ? renderMrWatchSection(t, mw, d.mr_product_inquiry || null, art) : '';
    const deliveredBadge = isDelivered ? '<span class="status-badge st-DELIVERED">✓ 已交付</span>' : '';

    tabBody = `
      ${mrWatchHtml}
      <div class="section-card">
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <h4 style="margin:0;">9. mr-create.sh 正式交付回读结果</h4>
          <div class="row" style="gap:6px;">
            ${canCodeFeedback ? `<button type="button" class="mini-btn warn" onclick="openCodeFeedbackModal(${t.id})">提意见改代码</button>` : ''}
            ${deliveredBadge}
          </div>
        </div>
        ${renderModuleRunBar('deliver', '执行交付', false)}
        ${art.deliver_result
          ? `<pre class="doc-view">${esc(art.deliver_result)}</pre>`
          : `<div class="empty-state" style="padding:28px 16px;">
               <div class="empty-title">尚未执行正式交付</div>
               <div style="margin-bottom:10px;">请在「8.MR草稿」节点核对草稿并勾选要提交的文件后，点击确认交付触发 <code>mr-create.sh</code>。</div>
               <button class="primary mini-btn" onclick="switchTab('draft_mr')">前往 8.MR草稿 节点 →</button>
             </div>`
        }
      </div>
    `;
  } else if (activeStage === 'acceptance') {
    tabBody = acceptanceCard(d, latestRunOf('acceptance'),
      renderModuleRunBar('acceptance', '测试环境验收', false));
  } else if (activeStage === 'release') {
    tabBody = typeof renderTaskReleaseStageHtml === 'function'
      ? renderTaskReleaseStageHtml(t, d)
      : '<div class="section-card"><div class="hint">上线模块加载中...</div></div>';
    tabBody = renderSpecLibrary(t, true) + tabBody;
  } else if (activeStage === 'flow') {
    tabBody = renderPipelineFlowPanelHtml(d, { isFullPage: false });
  } else if (activeStage === 'logs') {
    const events = d.events || [];
    tabBody = `
      <div class="section-card">
        <h4>全流程阶段执行记录与结构化轨迹</h4>
        <table>
          <thead><tr><th>ID</th><th>阶段</th><th>引擎</th><th>状态</th><th>耗时 / 费用</th><th>摘要</th><th>轨迹 / 日志</th></tr></thead>
          <tbody>
            ${runs.map(r => `
              <tr>
                <td>#${r.id}</td>
                <td><code style="cursor:pointer;color:var(--primary);" onclick="switchTab('${esc(r.stage)}')" title="点击跳转到该节点视图">${esc(r.stage)}</code> #${r.attempt}</td>
                <td>${esc(r.engine)}${r.model ? '<br/><span class="muted-sm">' + esc(r.model) + '</span>' : ''}</td>
                <td><span class="status-badge ${r.status==='SUCCESS'?'st-DELIVERED':r.status==='FAILED'?'st-FAILED':r.status==='WARN'?'st-WAIT_REVIEW_DECISION':'st-ANALYZING'}">${esc(r.status)}</span></td>
                <td>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + 's' : '-'}${r.cost_usd > 0 ? '<br/><span class="muted-sm">$' + Number(r.cost_usd).toFixed(3) + '</span>' : ''}</td>
                <td style="max-width:250px;word-break:break-word;">${esc(r.summary || '-')}</td>
                <td>
                  <div class="row" style="gap:4px;">
                    ${r.trace_path ? `<button class="mini-btn" onclick="openRunTrace(${t.id}, ${r.id}, '${esc(r.stage)}')">轨迹</button>` : ''}
                    ${r.log_path ? `<button class="mini-btn" onclick="openRunLog(${t.id}, ${r.id}, '${esc(r.stage)}')">日志</button>` : ''}
${r.log_path && r.engine !== 'script' ? `<button class="mini-btn" onclick="openRunPrompt(${t.id}, ${r.id}, '${esc(r.stage)}')">提示词</button>` : ''}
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

  const detailRoot = document.getElementById('detailBody');
  detailRoot.innerHTML = activeStage === 'acceptance'
    ? stepperHtml + tabBody
    : metaHtml + stepperHtml + conflictHtml + liveHtml + errHtml + gateJumpHtml + tabBody;
  syncAcceptanceFeed();
  if (activeStage === 'clarify') showRequirementSyncState();
  hydrateMermaidDiagrams(detailRoot);
  if (activeStage === 'flow') {
    mountPipelineFlowCanvas(detailRoot, d);
  }

  const traceBox = document.getElementById('liveTraceList');
  if (traceBox) traceBox.scrollTop = traceBox.scrollHeight;
  const chatList = document.getElementById('planChatList');
  if (chatList) chatList.scrollTop = chatList.scrollHeight;
  if (document.getElementById('liveVisualBody')) {
    updateLiveVisualDom(t.id);
    syncLiveVisualPolling(t.id, Boolean(t.is_running && liveStage === 'selftest'));
  } else {
    stopLiveVisualTimers();
  }
  syncServiceLogsPolling(t.id, Boolean(t.is_running && liveStage === 'selftest'));
}

// 自测打卡进度清单（docs/selftest-progress.json），手动点刷新拉最新
const SELFTEST_STATUS_META = {
  todo: { icon: '⬜', label: '待测', color: 'var(--muted, #6b7280)' },
  doing: { icon: '🔄', label: '进行中', color: 'var(--primary, #2563eb)' },
  pass: { icon: '✅', label: '通过', color: 'var(--success)' },
  fail: { icon: '❌', label: '失败', color: 'var(--danger)' },
  skip: { icon: '⏭', label: '跳过', color: 'var(--warn)' },
  blocked: { icon: '⏸', label: '受阻', color: 'var(--danger)' },
  investigating: { icon: '🔍', label: '排查中', color: 'var(--danger)' },
};

function parseLocalTs(s) {
  if (!s) return null;
  const ms = new Date(String(s).replace(' ', 'T')).getTime();
  return Number.isFinite(ms) ? ms : null;
}

function formatLocalDateTime(d = new Date()) {
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function renderSelftestProgress(task, prog, isLive) {
  if (!prog || !Array.isArray(prog.items) || !prog.items.length) {
    return isLive ? `
      <div class="selftest-progress" style="margin:8px 0;padding:8px 10px;border:1px dashed var(--border, #d1d5db);border-radius:8px;font-size:12px;">
        🧾 自测进度：<span id="selftestProgressHead">Agent 尚未打卡（等待拆分检查点）</span>
        <button class="mini-btn" style="margin-left:8px;" onclick="reloadSelectedDetail(true)">刷新</button>
      </div>` : '';
  }
  const s = prog.summary || {};
  const total = s.total || prog.items.length;
  const done = s.done || 0;
  const pct = total ? Math.round((done / total) * 100) : 0;
  const now = Date.now();
  const stallMin = Number(prog.stall_alert_min || 0);
  const lastMs = parseLocalTs(prog.updated_at);
  const idleMin = lastMs ? Math.floor((now - lastMs) / 60000) : 0;
  const stalled = isLive && stallMin > 0 && !s.all_finished && idleMin >= stallMin;
  const failCnt = s.counts?.fail || 0;
  const invCnt = s.counts?.investigating || 0;

  const groups = [];
  const byKey = {};
  for (const it of prog.items) {
    const key = it.scenario || String(it.id || '').split('.')[0] || '其他';
    if (!byKey[key]) {
      byKey[key] = { name: key, items: [] };
      groups.push(byKey[key]);
    }
    byKey[key].items.push(it);
  }

  const itemHtml = (it) => {
    const m = SELFTEST_STATUS_META[it.status] || SELFTEST_STATUS_META.todo;
    const isCur = it.id === prog.current && ['doing', 'investigating'].includes(it.status);
    let extra = '';
    if (isCur && isLive) {
      const st = parseLocalTs(it.started_at);
      if (st) extra = ` · 本步 ${fmtElapsed(Math.floor((now - st) / 1000))}`;
    }
    const ev = (it.evidence || []).length ? ` · 🖼 ${esc((it.evidence || []).join(', '))}` : '';
    return `<div id="selftest-checkpoint-${esc(it.id)}" tabindex="-1" style="padding:2px 0 2px 18px;${isCur ? 'font-weight:600;' : ''}">
      ${m.icon} <code>${esc(it.id)}</code> ${esc(it.title || '')}
      ${task.extra_context?.validation_cases?.some(c => c.added && c.id === it.id) ? '<span class="muted-sm">新增场景</span>' : ''}
      <span style="color:${m.color};">${m.label}</span>${isCur ? ' ← 当前' : ''}
      ${it.note ? `<span style="color:var(--muted, #6b7280);">：${esc(it.note)}</span>` : ''}
      <span style="color:var(--muted, #6b7280);font-size:11px;">${esc(extra + ev)}</span>
    </div>`;
  };

  const groupHtml = groups.map(g => {
    const gDone = g.items.filter(x => ['pass', 'fail', 'skip'].includes(x.status)).length;
    const gBad = g.items.some(x => ['fail', 'blocked', 'investigating'].includes(x.status));
    const gIcon = gBad ? '❗' : g.items.some(x => x.status === 'skip') ? '⚠️' : gDone === g.items.length ? '✅' : g.items.some(x => x.status !== 'todo') ? '🔄' : '⬜';
    return `<div style="margin-top:4px;">
      <div>${gIcon} <strong>${esc(g.name)}</strong> <span style="color:var(--muted, #6b7280);">(${gDone}/${g.items.length})</span></div>
      ${g.items.map(itemHtml).join('')}
    </div>`;
  }).join('');

  const borderColor = stalled ? 'var(--warn)' : (failCnt || invCnt) ? 'var(--danger)' : 'var(--border, #d1d5db)';
  const barColor = failCnt || s.counts?.blocked ? 'var(--danger)' : s.counts?.skip ? 'var(--warn)' : 'var(--success)';
  const headLine = `自测 ${done}/${total}` + (failCnt ? ` · 失败 ${failCnt}` : '') + (invCnt ? ` · 排查中 ${invCnt}` : '');
  return `
    <div class="selftest-progress" style="margin:8px 0;padding:8px 10px;border:2px solid ${borderColor};border-radius:8px;font-size:12px;line-height:1.6;">
      <div class="row" style="justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
        <div>🧾 <strong>自测进度</strong> <span id="selftestProgressHead">${esc(headLine)}</span>
          <span style="color:var(--muted, #6b7280);"> · 最后打卡 ${esc(prog.updated_at || '-')}${isLive && lastMs ? `（${idleMin} 分钟前）` : ''}</span>
          ${stalled ? `<span style="color:var(--warn);font-weight:600;"> ⚠ 超过 ${stallMin} 分钟未打卡，可能卡住</span>` : ''}
        </div>
        <button class="mini-btn" onclick="reloadSelectedDetail(true)">刷新</button>
      </div>
      <div style="height:6px;background:var(--border, #e5e7eb);border-radius:3px;margin:6px 0;overflow:hidden;">
        <div style="height:100%;width:${pct}%;background:${barColor};"></div>
      </div>
      ${groupHtml}
    </div>
  `;
}

function isLiveVisualOpen(liveStage) {
  if (state.liveVisualOpen !== null) return Boolean(state.liveVisualOpen);
  return liveStage === 'selftest';
}

function toggleLiveVisualPanel(liveStage) {
  const next = !isLiveVisualOpen(liveStage);
  state.liveVisualOpen = next;
  if (!next) {
    stopLiveVisualTimers();
    state.adbStreaming = false;
  }
  renderDetail();
}

function stopLiveVisualTimers() {
  if (state.evidenceTimer) {
    clearInterval(state.evidenceTimer);
    state.evidenceTimer = null;
  }
  if (state.adbTimer) {
    clearTimeout(state.adbTimer);
    state.adbTimer = null;
  }
}

function stopServiceLogsTimer() {
  if (state.serviceLogTimer) {
    clearInterval(state.serviceLogTimer);
    state.serviceLogTimer = null;
  }
}

function formatBytesShort(bytes) {
  const n = Number(bytes || 0);
  if (!Number.isFinite(n) || n <= 0) return '0 B';
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function renderServiceLogsPanel(task, isLiveBanner) {
  const open = isSectionOpen(task.id, 'service_logs', false);
  const cached = (state.serviceLogTaskId === task.id) ? state.serviceLogData : null;
  const metaText = cached?.selected
    ? `${cached.selected} · ${formatBytesShort(cached.size_bytes)} · ${cached.mtime_str || ''}`
    : (cached && cached.files && !cached.files.length ? '暂无服务日志文件' : '点击展开查看最新打包 / LMS / 网关日志尾部');
  const fileOptions = (cached?.files || []).map(f =>
    `<option value="${esc(f.name)}" ${f.name === cached.selected ? 'selected' : ''}>${esc(f.name)} (${esc(formatBytesShort(f.size_bytes))})</option>`
  ).join('');
  const wrapStyle = isLiveBanner
    ? 'margin-top:8px;border:1px solid #cbd5e1;border-radius:8px;background:#f8fafc;'
    : 'margin:8px 0 10px;border:1px solid #cbd5e1;border-radius:8px;background:#f8fafc;';
  return `
    <div id="serviceLogsCard" style="${wrapStyle}">
      <div class="collapsible-head" style="padding:7px 10px;display:flex;justify-content:space-between;align-items:center;cursor:pointer;gap:8px;flex-wrap:wrap;" onclick="toggleServiceLogsPanel(${task.id})">
        <span style="display:inline-flex;align-items:center;gap:6px;min-width:0;">
          <span class="collapse-arrow">${open ? '▾' : '▸'}</span>
          <strong style="font-size:12.5px;">📄 打包 / 本地服务日志</strong>
          <span class="muted-sm" id="serviceLogsMeta" style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:440px;">${esc(metaText)}</span>
        </span>
        <span class="row" style="gap:6px;" onclick="event.stopPropagation()">
          ${open ? `
            ${fileOptions ? `<select id="serviceLogsSelect" style="width:auto;max-width:260px;padding:2px 6px;font-size:12px;" onchange="onSelectServiceLogFile(${task.id}, this.value)">${fileOptions}</select>` : ''}
            <button type="button" class="mini-btn" onclick="loadTaskServiceLogs(${task.id}, true)">刷新日志</button>
            ${cached?.tail_cmd ? `<button type="button" class="mini-btn" onclick="copyServiceLogTailCmd(${task.id})">复制 tail -f</button>` : ''}
          ` : `<span class="muted-sm" style="font-size:11.5px;">展开（运行中每 3s 自动刷新）</span>`}
        </span>
      </div>
      ${open ? `
        <div style="padding:0 10px 10px;">
          <pre id="serviceLogsPre" class="trace-list" style="margin:0;max-height:260px;overflow:auto;white-space:pre-wrap;word-break:break-word;font-size:11.5px;line-height:1.45;">${esc(cached ? (cached.content || '（日志暂无内容或尚未生成 /mnt/d/agent/logs/trade-cloud/task-' + task.zentao_id + '/*.log）') : '正在读取最新服务日志尾部...')}</pre>
        </div>
      ` : ''}
    </div>
  `;
}

function toggleServiceLogsPanel(taskId) {
  const next = !isSectionOpen(taskId, 'service_logs', false);
  state.sectionToggles[`${taskId}:service_logs`] = next;
  if (!next) {
    stopServiceLogsTimer();
  }
  renderDetail();
  if (next) {
    loadTaskServiceLogs(taskId, false);
  }
}

function onSelectServiceLogFile(taskId, filename) {
  state.serviceLogSelectedFile = filename || '';
  loadTaskServiceLogs(taskId, false);
}

async function copyServiceLogTailCmd(taskId) {
  const cmd = (state.serviceLogTaskId === taskId && state.serviceLogData?.tail_cmd) || '';
  if (!cmd) return;
  try {
    await navigator.clipboard.writeText(cmd);
    toast('已复制：' + cmd);
  } catch (_) {
    prompt('请手动复制以下命令：', cmd);
  }
}

function syncServiceLogsPolling(taskId, shouldAutoPoll) {
  const isOpen = isSectionOpen(taskId, 'service_logs', false);
  const card = document.getElementById('serviceLogsCard');
  if (!isOpen || !card) {
    stopServiceLogsTimer();
    return;
  }
  if (state.serviceLogTaskId !== taskId) {
    state.serviceLogTaskId = taskId;
    state.serviceLogSelectedFile = '';
    state.serviceLogData = null;
    loadTaskServiceLogs(taskId, false);
  } else if (!state.serviceLogData && !state.serviceLogLoading) {
    loadTaskServiceLogs(taskId, false);
  }
  if (shouldAutoPoll) {
    if (!state.serviceLogTimer) {
      state.serviceLogTimer = setInterval(() => {
        if (document.hidden || state.selectedTaskId !== taskId) return;
        if (isSectionOpen(taskId, 'service_logs', false) && document.getElementById('serviceLogsPre')) {
          loadTaskServiceLogs(taskId, false);
        }
      }, 3000);
    }
  } else {
    stopServiceLogsTimer();
  }
}

async function loadTaskServiceLogs(taskId, notify) {
  if (state.serviceLogLoading && !notify) return;
  state.serviceLogLoading = true;
  try {
    const fileParam = (state.serviceLogTaskId === taskId && state.serviceLogSelectedFile)
      ? `&file=${encodeURIComponent(state.serviceLogSelectedFile)}`
      : '';
    const res = await api(`/api/tasks/${taskId}/service-logs?tail=100${fileParam}`);
    if (state.selectedTaskId !== taskId) return;
    state.serviceLogTaskId = taskId;
    state.serviceLogData = res;
    if (res.selected && !state.serviceLogSelectedFile) {
      state.serviceLogSelectedFile = res.selected;
    }
    const pre = document.getElementById('serviceLogsPre');
    if (pre) {
      const wasAtBottom = (pre.scrollHeight - pre.scrollTop - pre.clientHeight) < 40;
      pre.textContent = res.content || `（暂无日志文件：${res.dir || '/mnt/d/agent/logs/trade-cloud/'}）`;
      if (wasAtBottom) pre.scrollTop = pre.scrollHeight;
    }
    const meta = document.getElementById('serviceLogsMeta');
    if (meta) {
      meta.textContent = res.selected
        ? `${res.selected} · ${formatBytesShort(res.size_bytes)} · ${res.mtime_str || ''}`
        : '暂无服务日志文件';
    }
    const sel = document.getElementById('serviceLogsSelect');
    if (sel && Array.isArray(res.files)) {
      const html = res.files.map(f =>
        `<option value="${esc(f.name)}" ${f.name === res.selected ? 'selected' : ''}>${esc(f.name)} (${esc(formatBytesShort(f.size_bytes))})</option>`
      ).join('');
      if (sel.innerHTML !== html) sel.innerHTML = html;
    } else if (!sel && Array.isArray(res.files) && res.files.length && isSectionOpen(taskId, 'service_logs', false)) {
      renderDetail();
    }
    if (notify) toast(res.selected ? `已刷新 ${res.selected}` : '暂无服务日志文件');
  } catch (e) {
    if (notify) toast('读取服务日志失败：' + e.message);
  } finally {
    state.serviceLogLoading = false;
  }
}

function renderLiveVisualShell(task, isEmbedded = false) {
  const isPdaTab = state.liveVisualTab === 'pda';
  const titleTxt = isEmbedded ? '📺 自测实景证据 & PDA 实时看屏' : '📺 实景监控（最新 PDA / PC 截图 & 真机实时看屏）';
  return `
    <div class="live-visual-panel ${isEmbedded ? 'embedded' : ''}">
      <div class="live-visual-head">
        <div class="row" style="gap:8px;align-items:center;flex-wrap:wrap;">
          <strong>${titleTxt}</strong>
          <div class="live-visual-tabs">
            <button class="mini-btn ${!isPdaTab ? 'primary' : ''}" onclick="switchLiveVisualTab(${task.id}, 'evidence')">🖼 最新证据图 (${state.evidenceItems.length})</button>
            <button class="mini-btn ${isPdaTab ? 'primary' : ''}" onclick="switchLiveVisualTab(${task.id}, 'pda')">📱 PDA 实时看屏${state.adbStreaming ? ' ●' : ''}</button>
          </div>
        </div>
        <div class="row" style="gap:6px;">
          ${!isPdaTab
            ? `<button class="mini-btn" onclick="loadTaskEvidence(${task.id}, true)">刷新截图</button>`
            : `<button class="mini-btn" onclick="loadAdbDevices(${task.id}, true)">刷新设备</button>`}
        </div>
      </div>
      <div id="liveVisualBody" class="live-visual-body"></div>
    </div>
  `;
}

function switchLiveVisualTab(taskId, tab) {
  state.liveVisualTab = tab;
  if (tab !== 'pda') {
    if (state.adbTimer) { clearTimeout(state.adbTimer); state.adbTimer = null; }
    state.adbStreaming = false;
  } else if (!state.adbDevices.length && !state.adbLoadingDevices) {
    loadAdbDevices(taskId, false);
  }
  renderDetail();
}

function syncLiveVisualPolling(taskId, autoPollEvidence) {
  if (state.evidenceTaskId !== taskId) {
    state.evidenceTaskId = taskId;
    loadTaskEvidence(taskId, false);
  }
  if (state.liveVisualTab === 'pda' && !state.adbDevices.length && !state.adbLoadingDevices) {
    loadAdbDevices(taskId, false);
  }
  if (autoPollEvidence) {
    if (!state.evidenceTimer) {
      state.evidenceTimer = setInterval(() => {
        if (document.hidden || state.selectedTaskId !== taskId) return;
        if (state.liveVisualTab === 'evidence' && document.getElementById('liveVisualBody')) {
          loadTaskEvidence(taskId, false);
        }
      }, 3000);
    }
  } else if (state.evidenceTimer) {
    clearInterval(state.evidenceTimer);
    state.evidenceTimer = null;
  }
}

async function loadTaskEvidence(taskId, notify) {
  try {
    const res = await api(`/api/tasks/${taskId}/evidence?limit=30`);
    if (state.selectedTaskId !== taskId) return;
    const items = Array.isArray(res.items) ? res.items : [];
    const prevTop = state.evidenceItems[0]?.rel_path || '';
    const prevSelected = state.evidenceSelectedPath;
    state.evidenceItems = items;
    if (!prevSelected || prevSelected === prevTop || !items.some(x => x.rel_path === prevSelected)) {
      state.evidenceSelectedPath = items[0]?.rel_path || '';
    }
    updateLiveVisualDom(taskId);
    if (notify) toast(`已刷新证据图（共 ${items.length} 张）`);
  } catch (e) {
    if (notify) toast('刷新证据图失败：' + e.message);
  }
}

function selectEvidenceImage(taskId, relPath) {
  state.evidenceSelectedPath = relPath;
  updateLiveVisualDom(taskId);
}

async function loadAdbDevices(taskId, notify) {
  state.adbLoadingDevices = true;
  state.adbError = '';
  updateLiveVisualDom(taskId);
  try {
    const res = await api('/api/live/adb/devices');
    state.adbDevices = Array.isArray(res.devices) ? res.devices : [];
    if (res.error) state.adbError = res.error;
    const online = state.adbDevices.filter(d => d.state === 'device');
    if (!online.some(d => d.serial === state.adbSelectedSerial)) {
      state.adbSelectedSerial = online[0]?.serial || state.adbDevices[0]?.serial || '';
    }
    if (notify) toast(`检测到 ${online.length} 台在线 PDA 设备`);
  } catch (e) {
    state.adbError = e.message;
  } finally {
    state.adbLoadingDevices = false;
    updateLiveVisualDom(taskId);
  }
}

function onSelectAdbDevice(taskId, serial) {
  state.adbSelectedSerial = serial;
  state.adbError = '';
  if (state.adbStreaming) {
    if (state.adbTimer) { clearTimeout(state.adbTimer); state.adbTimer = null; }
    fetchNextAdbFrame(taskId);
  } else {
    updateLiveVisualDom(taskId);
  }
}

function toggleAdbStream(taskId) {
  if (state.adbStreaming) {
    state.adbStreaming = false;
    if (state.adbTimer) { clearTimeout(state.adbTimer); state.adbTimer = null; }
    updateLiveVisualDom(taskId);
    return;
  }
  if (!state.adbSelectedSerial) {
    toast('请先选择一台在线 PDA 设备');
    return;
  }
  state.adbStreaming = true;
  state.adbError = '';
  updateLiveVisualDom(taskId);
  fetchNextAdbFrame(taskId);
}

function captureSingleAdbFrame(taskId) {
  if (!state.adbSelectedSerial) {
    toast('请先选择一台在线 PDA 设备');
    return;
  }
  state.adbError = '';
  fetchNextAdbFrame(taskId, true);
}

function fetchNextAdbFrame(taskId, onceOnly = false) {
  const serial = state.adbSelectedSerial;
  if (!serial || state.selectedTaskId !== taskId) return;
  const frameUrl = `/api/live/adb/screen?serial=${encodeURIComponent(serial)}&t=${Date.now()}`;
  const img = new Image();
  img.onload = () => {
    if (state.selectedTaskId !== taskId) return;
    state.adbFrameUrl = frameUrl;
    state.adbError = '';
    state.adbLastUpdated = formatLocalDateTime(new Date());
    updateLiveVisualDom(taskId);
    if (!onceOnly && state.adbStreaming && !document.hidden) {
      state.adbTimer = setTimeout(() => fetchNextAdbFrame(taskId, false), 1500);
    }
  };
  img.onerror = () => {
    if (state.selectedTaskId !== taskId) return;
    state.adbError = `读取设备 ${serial} 画面失败（可能已息屏或断开 USB/ADB）`;
    updateLiveVisualDom(taskId);
    if (!onceOnly && state.adbStreaming && !document.hidden) {
      state.adbTimer = setTimeout(() => fetchNextAdbFrame(taskId, false), 3000);
    }
  };
  img.src = frameUrl;
}

function fmtRelativeSec(mtimeSec) {
  if (!mtimeSec) return '';
  const diff = Math.max(0, Math.floor(Date.now() / 1000) - Number(mtimeSec));
  if (diff < 60) return `${diff}秒前`;
  if (diff < 3600) return `${Math.floor(diff / 60)}分钟前`;
  const d = new Date(Number(mtimeSec) * 1000);
  return formatLocalDateTime(d);
}

function updateLiveVisualDom(taskId) {
  const box = document.getElementById('liveVisualBody');
  if (!box) return;
  const tabBtns = box.closest('.live-visual-panel')?.querySelectorAll('.live-visual-tabs button');
  if (tabBtns && tabBtns.length >= 2) {
    tabBtns[0].textContent = `🖼 最新证据图 (${state.evidenceItems.length})`;
    tabBtns[1].textContent = `📱 PDA 实时看屏${state.adbStreaming ? ' ●' : ''}`;
  }
  if (state.liveVisualTab === 'evidence') {
    const items = state.evidenceItems || [];
    if (!items.length) {
      box.innerHTML = `<div class="hint" style="padding:10px 4px;">暂无证据截图。AI 在 PDA 真机或 PC 浏览器自测截屏写入 <code>evidence/</code> 后，这里每 3 秒自动刷新展示。</div>`;
      return;
    }
    const cur = items.find(x => x.rel_path === state.evidenceSelectedPath) || items[0];
    const groupTag = cur.group && cur.group !== 'root' ? `<span class="badge-pill">${esc(cur.group.toUpperCase())}</span>` : '';
    const imgUrl = `${cur.url}&t=${cur.mtime}`;
    box.innerHTML = `
      <div class="live-evidence-grid">
        <div class="live-evidence-stage">
          <div class="live-evidence-meta">
            ${groupTag}
            <code title="${esc(cur.rel_path)}">${esc(cur.rel_path)}</code>
            <span class="hint">${esc(fmtRelativeSec(cur.mtime))}</span>
            <a href="${esc(imgUrl)}" target="_blank" style="margin-left:auto;font-size:12px;">新窗口放大</a>
          </div>
          <a href="${esc(imgUrl)}" target="_blank" class="live-evidence-main-link">
            <img src="${esc(imgUrl)}" alt="${esc(cur.name)}" class="live-evidence-main-img" />
          </a>
        </div>
        <div class="live-evidence-thumbs">
          ${items.slice(0, 12).map(it => {
            const active = it.rel_path === cur.rel_path;
            const thumbUrl = `${it.url}&t=${it.mtime}`;
            const tag = it.group && it.group !== 'root' ? `[${it.group}] ` : '';
            return `
              <button type="button" class="live-thumb-btn ${active ? 'active' : ''}" onclick="selectEvidenceImage(${taskId}, '${esc(it.rel_path).replace(/'/g, "\\'")}')">
                <img src="${esc(thumbUrl)}" alt="${esc(it.name)}" loading="lazy" />
                <span class="live-thumb-cap" title="${esc(it.rel_path)}">${esc(tag + it.name)}</span>
                <span class="live-thumb-time">${esc(fmtRelativeSec(it.mtime))}</span>
              </button>
            `;
          }).join('')}
        </div>
      </div>
    `;
    return;
  }

  const devices = state.adbDevices || [];
  const online = devices.filter(d => d.state === 'device');
  const optsHtml = devices.length
    ? devices.map(d => {
        const label = `${d.model || 'PDA'} (${d.serial})${d.state !== 'device' ? ' [' + d.state + ']' : ''}`;
        return `<option value="${esc(d.serial)}" ${d.serial === state.adbSelectedSerial ? 'selected' : ''}>${esc(label)}</option>`;
      }).join('')
    : '<option value="">未检测到在线 PDA 设备</option>';
  box.innerHTML = `
    <div class="live-pda-controls">
      <select class="mini-select" onchange="onSelectAdbDevice(${taskId}, this.value)">${optsHtml}</select>
      <button class="${state.adbStreaming ? 'danger' : 'primary'} mini-btn" onclick="toggleAdbStream(${taskId})" ${!online.length ? 'disabled' : ''}>
        ${state.adbStreaming ? '⏹ 停止看屏' : '▶ 开启实时看屏 (1.5s/帧)'}
      </button>
      <button class="mini-btn" onclick="captureSingleAdbFrame(${taskId})" ${!online.length ? 'disabled' : ''}>📸 抓当前一帧</button>
      ${state.adbLastUpdated ? `<span class="hint">上次刷新：${esc(state.adbLastUpdated)}</span>` : ''}
      ${state.adbLoadingDevices ? `<span class="hint">正在扫描设备...</span>` : ''}
    </div>
    ${state.adbError ? `<div class="hint" style="color:var(--danger);margin-top:6px;">⚠️ ${esc(state.adbError)}</div>` : ''}
    <div class="live-pda-stage">
      ${state.adbFrameUrl
        ? `<a href="${esc(state.adbFrameUrl)}" target="_blank"><img src="${esc(state.adbFrameUrl)}" alt="PDA Live Screen" class="live-pda-img" /></a>`
        : `<div class="hint" style="padding:18px 8px;">点击「开启实时看屏」或「抓当前一帧」，直接查看所选 PDA 真机屏幕（停止或切换任务后自动断开，零后台开销）。</div>`
      }
    </div>
  `;
}

function toggleLiveCollapse() {
  state.liveCollapsed = !state.liveCollapsed;
  const box = document.getElementById('liveTraceList');
  if (box) box.style.display = state.liveCollapsed ? 'none' : 'block';
  renderDetail();
}

async function rerunStageWithInput(taskId, stage, inputId, slotKey = '') {
  const feedback = (document.getElementById(inputId)?.value || (slotKey ? getComposerDraft(slotKey) : '') || '').trim();
  const images = slotKey ? getSlotImageFilenames(slotKey) : [];
  if (!feedback && !images.length) { alert('请先输入补充要求/修复指令或附加图片'); return; }
  try {
    await api(`/api/tasks/${taskId}/retry`, {
      method: 'POST',
      body: JSON.stringify({ stage, feedback, images, resume_session: true }),
    });
    if (slotKey) clearSlot(slotKey);
    state.userPinnedTab = false;
    state.activeTab = stage;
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

function isSectionOpen(taskId, key, defaultOpen) {
  const k = `${taskId}:${key}`;
  if (Object.prototype.hasOwnProperty.call(state.sectionToggles, k)) {
    return Boolean(state.sectionToggles[k]);
  }
  return Boolean(defaultOpen);
}

function toggleSection(taskId, key, defaultOpen) {
  const cur = isSectionOpen(taskId, key, defaultOpen);
  state.sectionToggles[`${taskId}:${key}`] = !cur;
  renderDetail();
}

function extractPqaQuestionMeta(rawQ) {
  const txt = String(rawQ || '').trim();
  const firstLine = (txt.split('\n')[0] || '')
    .replace(/\*\*/g, '')
    .replace(/^`+|`+$/g, '')
    .trim();
  let rec = '';
  const m = txt.match(/(?:我方推荐|推荐方案|推荐口径|推荐|建议)\s*[：:]\s*([^\n]+)/);
  if (m && m[1]) {
    rec = m[1].replace(/\*\*$/g, '').replace(/^\*\*/g, '').trim();
  }
  return {
    title: firstLine || txt.slice(0, 50),
    recommendation: rec || '按推荐方案处理',
    hasExplicitRec: Boolean(rec),
  };
}

function ensurePqaTriageSync(techQs, bizQs) {
  const sig = JSON.stringify({ t: techQs || [], b: bizQs || [] });
  if (!state.pqaTriage || state.pqaTriage.sig !== sig) {
    state.pqaTriage = { sig, tech: {}, biz: {} };
    state.pqaForceComposer = false;
  }
  return state.pqaTriage;
}

function buildClientProductDraftContent(t, remainingBizQs, channel = 'group') {
  const cleanTitle = String(t?.title || `禅道 #${t?.zentao_id || ''}`).trim();
  const refLink = t?.zentao_url
    ? `[#${t.zentao_id}《${cleanTitle}》](${t.zentao_url})`
    : `#${t?.zentao_id || ''}《${cleanTitle}》`;
  const numbered = remainingBizQs.length
    ? remainingBizQs.map((q, i) => {
        const lines = String(q || '').split('\n');
        const first = (lines[0] || '').trim();
        const rest = lines.slice(1).filter(l => l.trim()).map(l => `   ${l.trim()}`);
        return [`${i + 1}. ${first}`, ...rest].join('\n');
      }).join('\n')
    : '1. （请补充需要产品确认的业务问题）';
  const tail = channel === 'dm' ? PQA_DM_TAIL_HINT : PQA_GROUP_TAIL_HINT;
  return `关于禅道 ${refLink}，开发前有几个业务口径麻烦确认下：\n\n${numbered}\n\n${tail}`;
}

function syncPqaDraftWithBizTriage() {
  const d = state.selectedDetail;
  const t = d?.task;
  const inq = d?.product_inquiry;
  if (!t || !inq) return;
  const techQs = inq.tech_questions || [];
  const bizQs = inq.biz_questions || [];
  const tri = ensurePqaTriageSync(techQs, bizQs);
  const remaining = bizQs.filter((_, idx) => {
    const mode = tri.biz[idx]?.mode || 'ask';
    return mode === 'ask';
  });
  const draft = getEffectivePqaDraft(inq);
  if (!draft) return;
  if (remaining.length === bizQs.length) {
    draft.draft_content = inq.draft_content || buildClientProductDraftContent(t, remaining, inq.channel || 'group');
    draft._contentDirty = false;
  } else if (remaining.length > 0) {
    draft.draft_content = buildClientProductDraftContent(t, remaining, inq.channel || 'group');
    draft._contentDirty = true;
  }
}

function setPqaItemMode(kind, idx, mode) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const techQs = inq.tech_questions || [];
  const bizQs = inq.biz_questions || [];
  const tri = ensurePqaTriageSync(techQs, bizQs);
  const bucket = kind === 'tech' ? tri.tech : tri.biz;
  const rawQ = (kind === 'tech' ? techQs : bizQs)[idx] || '';
  const meta = extractPqaQuestionMeta(rawQ);
  const cur = bucket[idx] || { mode: kind === 'tech' ? 'pending' : 'ask', answer: '' };
  const defaultIdle = kind === 'tech' ? 'pending' : 'ask';
  const nextMode = (cur.mode === mode && mode !== defaultIdle) ? defaultIdle : mode;
  let nextAns = cur.answer || '';
  if (nextMode === 'rec') {
    nextAns = meta.recommendation;
  } else if (nextMode === 'custom' && !nextAns) {
    nextAns = meta.hasExplicitRec ? meta.recommendation : '';
  }
  bucket[idx] = { mode: nextMode, answer: nextAns };
  if (kind === 'biz') {
    syncPqaDraftWithBizTriage();
  }
  renderDetail();
  if (nextMode === 'custom') {
    const inp = document.getElementById(`pqa_ans_${kind}_${idx}`);
    if (inp) {
      inp.focus();
      inp.select();
    }
  }
}

function setPqaItemAnswer(kind, idx, val) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const tri = ensurePqaTriageSync(inq.tech_questions || [], inq.biz_questions || []);
  const bucket = kind === 'tech' ? tri.tech : tri.biz;
  if (!bucket[idx]) bucket[idx] = { mode: 'custom', answer: '' };
  bucket[idx].answer = String(val || '');
}

function setAllPqaMode(kind, mode) {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return;
  const techQs = inq.tech_questions || [];
  const bizQs = inq.biz_questions || [];
  const tri = ensurePqaTriageSync(techQs, bizQs);
  const list = kind === 'tech' ? techQs : bizQs;
  const bucket = kind === 'tech' ? tri.tech : tri.biz;
  list.forEach((rawQ, idx) => {
    const meta = extractPqaQuestionMeta(rawQ);
    bucket[idx] = {
      mode,
      answer: mode === 'rec' ? meta.recommendation : (bucket[idx]?.answer || ''),
    };
  });
  if (kind === 'biz') {
    syncPqaDraftWithBizTriage();
  }
  renderDetail();
}

function buildSelfDecidedChatText() {
  const inq = state.selectedDetail?.product_inquiry;
  if (!inq) return '';
  const techQs = inq.tech_questions || [];
  const bizQs = inq.biz_questions || [];
  const tri = ensurePqaTriageSync(techQs, bizQs);

  const techLines = [];
  techQs.forEach((q, idx) => {
    const st = tri.tech[idx];
    if (st && (st.mode === 'rec' || st.mode === 'custom')) {
      const meta = extractPqaQuestionMeta(q);
      const ans = (st.answer || '').trim() || meta.recommendation;
      techLines.push(`- 技术第 ${idx + 1} 项（${meta.title.slice(0, 48)}）：${ans}`);
    }
  });

  const bizLines = [];
  bizQs.forEach((q, idx) => {
    const st = tri.biz[idx];
    if (st && (st.mode === 'rec' || st.mode === 'custom')) {
      const meta = extractPqaQuestionMeta(q);
      const ans = (st.answer || '').trim() || meta.recommendation;
      bizLines.push(`- 业务原第 ${idx + 1} 项（${meta.title.slice(0, 48)}）：${ans}`);
    }
  });

  if (!techLines.length && !bizLines.length) return '';
  const parts = ['以下待确认项由我直接拍板，请写入已拍板决策并从待确认清单中移除：'];
  if (techLines.length) {
    parts.push('【技术/研发拍板】\n' + techLines.join('\n'));
  }
  if (bizLines.length) {
    parts.push('【业务口径我直接定（无需再问产品）】\n' + bizLines.join('\n'));
  }
  return parts.join('\n\n');
}

async function applySelfDecidedToChat(taskId, sendNow = false) {
  const text = buildSelfDecidedChatText();
  if (!text) {
    toast('请先在问题右上角点选「按推荐」或「我自己定」');
    return;
  }
  const cur = getComposerDraft('planChat').trim();
  const nextText = cur ? `${cur}\n\n${text}` : text;
  setComposerDraft('planChat', nextText);
  // 确保方案讨论区处于展开状态
  state.sectionToggles[`${taskId}:plan_chat`] = true;
  renderDetail();
  if (sendNow) {
    await chatPlan(taskId, false, 'revise');
    return;
  }
  const ta = document.getElementById('planChatInput');
  if (ta) {
    ta.scrollIntoView({ behavior: 'smooth', block: 'center' });
    ta.focus();
  }
  toast('已填入下方方案续聊框，可补充修改后点发送');
}

function renderPqaInteractiveList(kind, items) {
  const inq = state.selectedDetail?.product_inquiry;
  const tri = ensurePqaTriageSync(inq?.tech_questions || [], inq?.biz_questions || []);
  const bucket = kind === 'tech' ? tri.tech : tri.biz;
  return `<div class="pqa-q-list">${items.map((q, idx) => {
    const meta = extractPqaQuestionMeta(q);
    const cur = bucket[idx] || { mode: kind === 'tech' ? 'pending' : 'ask', answer: '' };
    const isDecided = cur.mode === 'rec' || cur.mode === 'custom';
    const pillsHtml = kind === 'biz'
      ? `
        <button type="button" class="pqa-pill ${cur.mode === 'ask' ? 'active-ask' : ''}" onclick="setPqaItemMode('biz', ${idx}, 'ask')" title="保留在下方发给产品同事的钉钉草稿中">👥 问产品</button>
        <button type="button" class="pqa-pill ${cur.mode === 'rec' ? 'active-rec' : ''}" onclick="setPqaItemMode('biz', ${idx}, 'rec')" title="采用推荐口径由我直接拍板，并自动从问产品草稿剔除">✓ 我定(按推荐)</button>
        <button type="button" class="pqa-pill ${cur.mode === 'custom' ? 'active-custom' : ''}" onclick="setPqaItemMode('biz', ${idx}, 'custom')" title="由我自定义输入口径，并自动从问产品草稿剔除">✎ 我自己定</button>
      `
      : `
        <button type="button" class="pqa-pill ${cur.mode === 'rec' ? 'active-rec' : ''}" onclick="setPqaItemMode('tech', ${idx}, 'rec')" title="一键采用推荐技术方案">✓ 按推荐</button>
        <button type="button" class="pqa-pill ${cur.mode === 'custom' ? 'active-custom' : ''}" onclick="setPqaItemMode('tech', ${idx}, 'custom')" title="自定义填写技术决策">✎ 自定义</button>
      `;
    return `
      <div class="pqa-q-item ${isDecided ? 'is-decided' : ''}">
        <div class="pqa-q-item-top">
          <span class="pqa-q-idx">#${idx + 1}${isDecided ? ' · 已由你拍板' : (kind === 'biz' ? ' · 待问产品' : '')}</span>
          <div class="pqa-q-pills">${pillsHtml}</div>
        </div>
        <div class="md-body pqa-q-body">${renderMarkdown(q)}</div>
        ${cur.mode === 'rec' ? `<div class="pqa-q-ans-preview"><strong>✓ 你的拍板：</strong>${esc(cur.answer || meta.recommendation)}</div>` : ''}
        ${cur.mode === 'custom' ? `<input type="text" id="pqa_ans_${kind}_${idx}" class="pqa-q-ans-input" value="${esc(cur.answer)}" oninput="setPqaItemAnswer('${kind}', ${idx}, this.value)" placeholder="输入你对第 ${idx + 1} 项的决定..." />` : ''}
      </div>
    `;
  }).join('')}</div>`;
}

function renderProductQASection(t, inq, planMd, pastGateA = false) {
  if (!inq) {
    if (!planMd || !planMd.trim()) return '';
    return `
      <div class="pqa-empty-bar">
        <span>📋 方案已生成：可自动拆分「🔧 技术待核实」与「📋 业务问产品」，并从钉钉项目进度表自动匹配产品/测试同事。</span>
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
  const tri = ensurePqaTriageSync(techQs, bizQs);
  const decidedTechCount = techQs.filter((_, i) => ['rec', 'custom'].includes(tri.tech[i]?.mode)).length;
  const decidedBizCount = bizQs.filter((_, i) => ['rec', 'custom'].includes(tri.biz[i]?.mode)).length;
  const askBizCount = Math.max(0, bizQs.length - decidedBizCount);
  const totalSelfDecided = decidedTechCount + decidedBizCount;

  const replies = inq.replies || [];
  const pendingReplies = inq.pending_replies || [];
  const isSent = inq.status === 'SENT_WAITING' || inq.status === 'REPLIED_UPDATING' || inq.status === 'REPLIED_DONE';
  const showDingTalkSendArea = (!isSent || state.pqaShowComposer) && (askBizCount > 0 || state.pqaForceComposer);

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
      <div style="margin-top:8px;">
        ${renderReplyComposer({
          taskId: t.id,
          slotKey: 'pqaAbsorb',
          inputId: 'pqaAbsorbNote',
          rows: 2,
          placeholder: '可选：给 AI 修订方案时的补充说明（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
          disabled: Boolean(t.is_running),
          hintText: '支持 Ctrl+V 贴图随产品回复一起交给 AI',
          rightHtml: `<button class="success mini-btn" ${t.is_running ? 'disabled' : ''} onclick="absorbProductReplies(${t.id})">✓ 确认属于本单并吸收到方案</button>`,
        })}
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

  const pqaDone = (inq.status === 'REPLIED_DONE' && pendingReplies.length === 0) || pastGateA;
  const pqaDefaultOpen = !pqaDone;
  const pqaOpen = isSectionOpen(t.id, 'pqa', pqaDefaultOpen);

  return `
    <div class="pqa-card ${pqaOpen ? '' : 'is-collapsed'}">
      <div class="pqa-head collapsible-head" onclick="toggleSection(${t.id}, 'pqa', ${pqaDefaultOpen ? 'true' : 'false'})">
        <div class="pqa-head-title collapsible-title-wrap">
          <span class="collapse-arrow">${pqaOpen ? '▾' : '▸'}</span>
          <span>🔧 技术待核实 vs 📋 业务问产品</span>
          <span class="status-badge ${stMeta.cls}">${esc(stMeta.label)}</span>
          ${!pqaOpen ? `<span class="collapse-summary">技术 ${techQs.length} 项 · 业务 ${bizQs.length} 项 · 回复 ${replies.length} 条</span>` : ''}
        </div>
        <div class="row" style="gap:6px;" onclick="event.stopPropagation()">
          <button class="mini-btn" ${state.pqaLoading ? 'disabled' : ''} onclick="prepareProductQA(${t.id})" title="重新解析 docs/plan.md 并回查钉钉项目表">
            ${state.pqaLoading ? '处理中...' : '重新提取/查人'}
          </button>
          <span class="muted-sm" style="font-size:11.5px;cursor:pointer;" onclick="toggleSection(${t.id}, 'pqa', ${pqaDefaultOpen ? 'true' : 'false'})">${pqaOpen ? '收起' : '展开'}</span>
        </div>
      </div>

      ${pqaOpen ? `
      <div class="pqa-split">
        <div class="pqa-box tech">
          <div class="pqa-box-head">
            <span>🔧 技术待核实（${techQs.length} 项）</span>
            <div class="row" style="gap:4px;">
              ${techQs.length ? `<button class="mini-btn" onclick="setAllPqaMode('tech', 'rec')" title="全部技术待确认项一键采用推荐方案">全按推荐</button>` : ''}
              ${techQs.length ? `<button class="mini-btn" onclick="fillTechQuestionsToChat()">填入续聊框</button>` : ''}
            </div>
          </div>
          ${techQs.length
            ? renderPqaInteractiveList('tech', techQs)
            : `<div class="hint">暂无需要补充核实的技术问题。</div>`}
        </div>
        <div class="pqa-box biz">
          <div class="pqa-box-head">
            <span>📋 业务 / 需求待确认（问产品 ${askBizCount} · 我定 ${decidedBizCount}）</span>
            ${bizQs.length ? `
            <div class="row" style="gap:4px;">
              <button class="mini-btn" onclick="setAllPqaMode('biz', 'rec')" title="全部业务问题由我按推荐直接拍板，不发钉钉问产品">全按推荐我定</button>
              ${decidedBizCount > 0 ? `<button class="mini-btn" onclick="setAllPqaMode('biz', 'ask')" title="全部恢复为发钉钉问产品">全归问产品</button>` : ''}
            </div>` : ''}
          </div>
          ${bizQs.length
            ? renderPqaInteractiveList('biz', bizQs)
            : `<div class="hint">未识别到需要问产品的业务问题；如需沟通可直接在下方编辑内容发送。</div>`}
        </div>
      </div>

      ${totalSelfDecided > 0 ? `
      <div class="pqa-self-bar">
        <div>
          <strong>✅ 你已直接拍板 ${totalSelfDecided} 项</strong>（技术 ${decidedTechCount} · 业务 ${decidedBizCount}）
          <span style="margin-left:6px;opacity:.9;">
            ${askBizCount > 0 ? `· 下方问产品草稿已自动剔除并重排剩余 ${askBizCount} 项，两边可同时发` : '· 无需再发钉钉问产品，直接发给 AI 落入方案即可'}
          </span>
        </div>
        <div class="row" style="gap:6px;">
          <button class="mini-btn" onclick="applySelfDecidedToChat(${t.id}, false)">⬇️ 填入下方续聊框 (${totalSelfDecided})</button>
          <button class="success mini-btn" ${t.is_running ? 'disabled' : ''} onclick="applySelfDecidedToChat(${t.id}, true)">⚡ 直接发给 AI 更新方案</button>
        </div>
      </div>` : ''}

      ${inq.error_message ? `<div class="err-banner" style="margin-bottom:10px;padding:8px 10px;">钉钉调用提示：${esc(inq.error_message)}</div>` : ''}

      ${(!isSent && askBizCount === 0 && !state.pqaForceComposer) ? `
      <div class="pqa-people" style="margin-bottom:0;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;background:#f0fdf4;border-color:#bbf7d0;">
        <span style="color:#166534;font-size:12.5px;">✅ 当前没有需要发钉钉问产品的条目（${bizQs.length ? '全部业务问题均已切为你自行拍板' : '无业务待确认问题'}）。</span>
        <button class="mini-btn" onclick="state.pqaForceComposer=true;renderDetail()">仍要手工发钉钉消息</button>
      </div>
      ` : `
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

      ${showDingTalkSendArea ? `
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
            <label style="margin:0;">发给产品同事的消息草稿（仅含上方标为「👥 问产品」的 ${askBizCount} 项，发前可切“编辑源码”任意修改）</label>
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
      `}

      ${pendingHtml}
      ${repliesHtml}
      ` : ''}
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
  const inq = state.selectedDetail?.product_inquiry;
  const techQs = inq?.tech_questions || [];
  if (!techQs.length) return;
  const tri = ensurePqaTriageSync(techQs, inq?.biz_questions || []);
  const lines = techQs.map((q, i) => {
    const meta = extractPqaQuestionMeta(q);
    const st = tri.tech[i];
    const ans = (st && (st.mode === 'rec' || st.mode === 'custom') && (st.answer || '').trim())
      ? st.answer.trim()
      : '（请填写结论）';
    return `- 技术第 ${i + 1} 项（${meta.title.slice(0, 48)}）：${ans}`;
  });
  const tpl = '关于技术/研发待确认项，我的决定如下：\n' + lines.join('\n');
  const cur = getComposerDraft('planChat');
  setComposerDraft('planChat', cur ? `${cur}\n\n${tpl}` : tpl);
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
  const extra_note = (document.getElementById('pqaAbsorbNote')?.value || getComposerDraft('pqaAbsorb') || '').trim();
  const images = getSlotImageFilenames('pqaAbsorb');
  try {
    const res = await api(`/api/tasks/${taskId}/product-qa/absorb`, {
      method: 'POST',
      body: JSON.stringify({ reply_ids, extra_note, images, spec_version: state.selectedDetail.task.extra_context?.openspec?.version }),
    });
    clearSlot('pqaAbsorb');
    toast(`已吸收 ${res.absorbed_count} 条产品回复，正在原会话 --resume 更新方案...`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) {
    alert('吸收回复失败：' + e.message);
  }
}

// ==================== 交互操作 ====================

function switchMainPage(page) {
  const feat = state.health?.features || {};
  const allowed = ['release', 'odc', 'flowmap'];
  if (feat.cron_admin !== false) allowed.push('cron');
  if (feat.memory_web) allowed.push('memory');
  state.mainPage = allowed.includes(page) ? page : 'workbench';
  document.querySelectorAll('#topPageTabs .top-tab-btn').forEach(btn => {
    btn.classList.toggle('active', btn.dataset.page === state.mainPage);
  });
  const wb = document.getElementById('workbenchGrid');
  const rp = document.getElementById('releasePage');
  const op = document.getElementById('odcPage');
  const fm = document.getElementById('flowmapPage');
  const cp = document.getElementById('cronPage');
  const mp = document.getElementById('memoryPage');
  if (wb) wb.style.display = state.mainPage === 'workbench' ? '' : 'none';
  if (rp) rp.style.display = state.mainPage === 'release' ? 'block' : 'none';
  if (op) op.style.display = state.mainPage === 'odc' ? 'block' : 'none';
  if (fm) fm.style.display = state.mainPage === 'flowmap' ? 'block' : 'none';
  if (cp) cp.style.display = state.mainPage === 'cron' ? 'block' : 'none';
  if (mp) mp.style.display = state.mainPage === 'memory' ? 'block' : 'none';
  ['kpiBar', 'repoOverviewSection', 'headerActions'].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.style.display = state.mainPage === 'workbench' ? '' : 'none';
  });
  if (state.mainPage === 'release') {
    if (typeof loadReleasePage === 'function') loadReleasePage();
  } else if (state.mainPage === 'odc') {
    loadOdcPage();
  } else if (state.mainPage === 'flowmap') {
    renderFlowmapPage();
  } else if (state.mainPage === 'cron') {
    if (typeof loadCronPage === 'function') loadCronPage();
  } else if (state.mainPage === 'memory') {
    if (typeof loadMemoryPage === 'function') loadMemoryPage();
  } else {
    renderDetail();
    syncWorkbenchHeight();
  }
}

function setFlowDir(dir) {
  state.flowDir = dir === 'LR' ? 'LR' : 'TD';
  if (state.mainPage === 'flowmap') renderFlowmapPage();
  else renderDetail();
}

function setFlowZoom(delta, exact = null) {
  const next = exact !== null ? exact : (state.flowZoom + delta);
  state.flowZoom = Math.max(60, Math.min(180, next));
  document.querySelectorAll('.flowmap-canvas-inner').forEach(el => {
    el.style.width = `${state.flowZoom}%`;
  });
  document.querySelectorAll('.flow-zoom-val').forEach(el => {
    el.textContent = `${state.flowZoom}%`;
  });
}

async function onFlowOverlayTaskChange(val) {
  if (val === '__blueprint__') {
    state.flowBlueprintOnly = true;
    renderFlowmapPage();
    return;
  }
  state.flowBlueprintOnly = false;
  const tid = Number(val);
  if (tid && tid !== state.selectedTaskId) {
    await selectTask(tid, true);
  }
  renderFlowmapPage();
}

function buildPipelineFlowMermaid(detail, dir = 'TD') {
  const d = (!state.flowBlueprintOnly || state.mainPage !== 'flowmap') ? detail : null;
  const t = d?.task || null;
  const runs = d?.step_runs || [];
  const pqa = d?.product_inquiry || null;
  const mw = d?.mr_watch || null;

  const stageStats = (stKey) => {
    if (!t) return '';
    const list = runs.filter(r => r.stage === stKey);
    if (!list.length) {
      if (t.is_running && t.current_stage === stKey) return '\\n[● 正在执行...]';
      return '';
    }
    const totalSec = list.reduce((s, r) => s + (Number(r.duration_ms || 0) / 1000), 0);
    const totalUsd = list.reduce((s, r) => s + Number(r.cost_usd || 0), 0);
    const parts = [`${list.length}次`];
    if (totalSec > 0) parts.push(`${totalSec.toFixed(1)}s`);
    if (totalUsd > 0) parts.push(`$${totalUsd.toFixed(2)}`);
    if (t.is_running && t.current_stage === stKey) parts.unshift('● 运行中');
    return `\\n[${parts.join(' · ')}]`;
  };

  const showAcceptance = !t || acceptanceMode(t) === 'required' || d.live_progress?.stage === 'acceptance';
  const clsMap = {};
  const setCls = (nodeId, cls) => { clsMap[nodeId] = cls; };
  const allNodes = [
    'G_entry', 'S_intake', 'S_clarify', 'S_analyze', 'G_gateA', 'B_chat', 'B_pqa',
    'S_implement', 'S_build_test', 'S_selftest', 'G_manual_self', 'S_review', 'G_rev_dec',
    'S_draft_mr', 'G_gateB', 'S_deliver', 'S_acceptance', 'S_release', 'B_mr_watch', 'B_mr_triage', 'B_mr_pqa', 'B_mr_reply',
  ];
  allNodes.filter(n => showAcceptance || n !== 'S_acceptance').forEach(n => setCls(n, 'stIdle'));

  if (t) {
    setCls('G_entry', 'stDone');
    STEPS.forEach(s => {
      if (s.key === 'acceptance' && !showAcceptance) return;
      const sc = stepClass(t, s.key, runs);
      const nid = `S_${s.key}`;
      if (sc === 'done') setCls(nid, 'stDone');
      else if (sc === 'curr') setCls(nid, 'stCurr');
      else if (sc === 'wait') setCls(nid, 'stWait');
      else if (sc === 'fail') setCls(nid, 'stFail');
    });

    const pastGateA = [
      'IMPLEMENTING', 'BUILDING_TESTING', 'SELFTESTING', 'WAIT_MANUAL_SELFTEST',
      'REVIEWING', 'WAIT_REVIEW_DECISION', 'DRAFTING_MR', 'WAIT_MR_APPROVAL',
      'DELIVERING', 'DELIVERED',
    ].includes(t.status);

    if (t.status === 'WAIT_PLAN_APPROVAL') setCls('G_gateA', 'stWait');
    else if (pastGateA) setCls('G_gateA', 'stDone');

    if ((d?.messages || []).filter(m => m.stage === 'analyze' && m.role === 'user').length > 0) {
      setCls('B_chat', 'stDone');
    }
    if (pqa && ['SENT_WAITING', 'REPLIED_UPDATING'].includes(pqa.status)) setCls('B_pqa', 'stWait');
    else if (pqa && pqa.status === 'REPLIED_DONE') setCls('B_pqa', 'stDone');

    if (t.status === 'WAIT_MANUAL_SELFTEST') setCls('G_manual_self', 'stWait');
    else if (t.selftest_mode === 'manual_local' && ['DRAFTING_MR', 'WAIT_MR_APPROVAL', 'DELIVERING', 'DELIVERED'].includes(t.status)) {
      setCls('G_manual_self', 'stDone');
    }

    if (t.status === 'WAIT_REVIEW_DECISION') setCls('G_rev_dec', 'stWait');

    if (t.status === 'WAIT_MR_APPROVAL') setCls('G_gateB', 'stWait');
    else if (t.status === 'DELIVERING' || t.status === 'DELIVERED') setCls('G_gateB', 'stDone');

    if (t.status === 'DELIVERED' || mw) {
      const pendingCnt = (mw?.pending_comments || []).length;
      setCls('B_mr_watch', pendingCnt > 0 ? 'stWait' : (t.status === 'DELIVERED' ? 'stDone' : 'stIdle'));
      if (runs.some(r => r.stage === 'mr_triage')) setCls('B_mr_triage', 'stDone');
      if ((mw?.handled_comments || []).length > 0) setCls('B_mr_reply', 'stDone');
      if (d?.mr_product_inquiry && d.mr_product_inquiry.status !== 'DRAFT') setCls('B_mr_pqa', 'stDone');
    }
  }

  const classLines = Object.entries(clsMap).map(([nid, c]) => `  class ${nid} ${c};`).join('\n');
  const selfModeLabel = t?.selftest_mode ? ` (当前: ${t.selftest_mode})` : '';

  return [
    `flowchart ${dir === 'LR' ? 'LR' : 'TD'}`,
    '  classDef stDone fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d;',
    '  classDef stCurr fill:#dbeafe,stroke:#2563eb,stroke-width:2.5px,color:#1e3a8a;',
    '  classDef stWait fill:#fef3c7,stroke:#d97706,stroke-width:2.5px,color:#78350f;',
    '  classDef stFail fill:#fee2e2,stroke:#dc2626,stroke-width:2.5px,color:#7f1d1d;',
    '  classDef stIdle fill:#f8fafc,stroke:#94a3b8,stroke-width:1.3px,color:#334155;',
    '',
    '  G_entry(["禅道待办池选入 / 手工录单"]) --> S_intake',
    `  S_intake["1.接单 (intake)\\n拉禅道 · 下载 Seafile 文件 · 锁干净独立仓库 · 建 zentao.md${stageStats('intake')}"] --> S_clarify`,
    `  S_clarify["2.需求解读 (clarify)\\n几句大白话 + 流程图重写需求 requirement.md${stageStats('clarify')}"] -- "自动衔接 · 不卡点" --> S_analyze`,
    `  S_analyze["3.方案 (analyze)\\n只读扫仓写 plan.md · 拆技术与业务问题${stageStats('analyze')}"] --> G_gateA`,
    '  G_gateA{"🛑 闸门 A：方案审批\\n(你定技术+部分业务 / 其余问产品)"}',
    '',
    '  G_gateA -- "你直接拍板 / 提意见" --> B_chat["原会话续聊 (--resume)\\n或开新会话更新方案"]',
    '  B_chat --> S_analyze',
    '  G_gateA -- "剩余业务问题发钉钉" --> B_pqa["建任务专项群@产品 / 私聊\\n5分钟0额度轮询自动回读"]',
    '  B_pqa -- "吸收回复更新方案" --> S_analyze',
    '',
    `  G_gateA -- "✓ 批准方案放行" --> S_implement["4.编码 (implement)\\n切开发分支 · 最小改动 + 聚焦单测${stageStats('implement')}"]`,
    `  S_implement --> S_build_test{"5.构建单测硬门禁 (build_test)\\n按项目配置编译与单测${stageStats('build_test')}"}`,
    '  S_build_test -- "失败喂报错自动回炉 (最多2轮)" --> S_implement',
    '',
    `  S_build_test -- "编译单测通过" --> S_review["6.审查 (review)\\n独立引擎查需求覆盖 + 越界 + 代码质量${stageStats('review')}"]`,
    '  S_build_test -. "只改了测试代码" .-> S_draft_mr',
    '  S_review -- "PASS / PASS_WITH_NOTES" --> S_selftest',
    '  S_review -- "命中 P0 / NEEDS_FIX" --> G_rev_dec{"🔍 审查与自测人工决策"}',
    '  G_rev_dec -- "按意见自动修复 (Fresh Context)" --> S_implement',
    '  G_rev_dec -- "忽略阻断，还没自测" --> S_selftest',
    '  G_rev_dec -- "忽略阻断，已自测" --> S_draft_mr',
    '',
    `  S_selftest["7.自测 (selftest)${selfModeLabel}\\nunit_only | auto_local | manual_local${stageStats('selftest')}"] -- "通过" --> S_draft_mr`,
    '  S_selftest -- "失败 / 关键场景跳过" --> G_rev_dec',
    '  S_selftest -- "manual_local 暂停" --> G_manual_self{"🧪 人工本地自测确认\\n(贴证据图放行或打回)"}',
    '  G_manual_self -- "打回修复 (Fresh Context)" --> S_implement',
    '  G_manual_self -- "确认通过" --> S_draft_mr',
    '',
    `  S_draft_mr["8.MR草稿 (draft_mr)\\n交付证明 PoW + 起草 MR/禅道 + dry-run${stageStats('draft_mr')}"] --> G_gateB`,
    '  G_gateB{"🛑 闸门 B：复核报告与草稿\\n逐个勾选文件 (绝不自动 push)"}',
    `  G_gateB -- "✓ 二次确认执行交付" --> S_deliver["9.交付 (deliver)\\nmr-create.sh 提交 + 建 dev/master MR + 写禅道${stageStats('deliver')}"]`,
    '',
    showAcceptance ? `  S_deliver -. "已部署后手动启动" .-> S_acceptance["10.验收 (acceptance)\\n测试环境实时画面与验收报告${stageStats('acceptance')}"]` : '',
    '  S_deliver --> B_mr_watch["GitLab MR 评审意见监听\\n5分钟0额度轮询新评论"]',
    '  B_mr_watch -- "收到评审意见" --> B_mr_triage["AI 只读核实分流 (mr-triage.md)\\n建议改 | 不改 | 需问产品"]',
    '  B_mr_triage -- "不改项" --> B_mr_reply["一键礼貌回复并 Resolve"]',
    '  B_mr_triage -- "需问产品项" --> B_mr_pqa["钉钉问产品确认口径"]',
    '  B_mr_pqa --> B_mr_triage',
    '  B_mr_triage -- "合并修复待改项 (Fresh Context, 停闸门B)" --> S_implement',
    `  S_deliver -- "测试通过 (@提master / 手动触发)" --> S_release["11.上线 (release)\\n转正 Master MR · 全部合并后通知并按需提单${stageStats('release')}"]`,
    '',
    classLines,
  ].join('\n');
}

function renderPipelineFlowPanelHtml(detail, { isFullPage = false } = {}) {
  const effectiveDetail = (isFullPage && state.flowBlueprintOnly) ? null : detail;
  const t = effectiveDetail?.task || null;
  const runsChrono = (effectiveDetail?.step_runs || []).slice().reverse();

  const taskSelectorHtml = isFullPage ? `
    <select class="mini-select" onchange="onFlowOverlayTaskChange(this.value)" title="选择要叠加实时流转状态的任务">
      <option value="__blueprint__" ${state.flowBlueprintOnly || !t ? 'selected' : ''}>纯净标准全景图（不叠加具体任务）</option>
      ${(state.tasks || []).map(item => `
        <option value="${item.id}" ${(!state.flowBlueprintOnly && t && item.id === t.id) ? 'selected' : ''}>
          叠加实时进度：#${esc(item.zentao_id)} [${esc(taskStatusLabel(item))}] ${esc((item.title || '').slice(0, 26))}
        </option>
      `).join('')}
    </select>
  ` : '';

  const trailHtml = (t && runsChrono.length) ? `
    <div class="flow-trail-strip">
      <strong>👣 #${esc(t.zentao_id)} 实际走过的流转足迹（共 ${runsChrono.length} 步，点击可跳转对应节点）：</strong>
      ${runsChrono.map((r, i) => {
        const cls = r.status === 'SUCCESS' ? 'ok' : (r.status === 'FAILED' ? 'fail' : 'run');
        const stLabel = STEP_MAP[r.stage]?.label || r.stage;
        const dur = r.duration_ms ? `${(r.duration_ms / 1000).toFixed(1)}s` : '运行中';
        return `${i > 0 ? '<span class="muted-sm">→</span>' : ''}
          <span class="flow-trail-pill ${cls}" onclick="jumpFromFlowToStage('${esc(r.stage)}')" title="${esc(r.summary || '')}">
            ${esc(stLabel)}${r.attempt > 1 ? ` #${r.attempt}` : ''} <span style="opacity:.75;">(${esc(dur)})</span>
          </span>`;
      }).join('')}
    </div>
  ` : '';

  return `
    <div class="${isFullPage ? 'flowmap-shell' : 'section-card'}">
      <div class="flowmap-toolbar">
        <div class="row" style="gap:8px;">
          <strong style="font-size:14.5px;">🗺️ mt-pipeline 研发任务全生命周期流转图（11 阶段 · 双人工闸门 · 5 大自动闭环）</strong>
          ${t ? `<span class="status-badge ${taskStatusBadgeClass(t)}">当前叠加：#${esc(t.zentao_id)} · ${esc(taskStatusLabel(t))}</span>` : '<span class="muted-sm">标准流程蓝图</span>'}
        </div>
        <div class="row" style="gap:6px;">
          ${taskSelectorHtml}
          <span class="mode-switch">
            <button type="button" class="${state.flowDir !== 'LR' ? 'active' : ''}" onclick="setFlowDir('TD')">↕ 纵向 (TD)</button>
            <button type="button" class="${state.flowDir === 'LR' ? 'active' : ''}" onclick="setFlowDir('LR')">↔ 横向 (LR)</button>
          </span>
          <button type="button" class="mini-btn" onclick="setFlowZoom(-15)">缩小 -</button>
          <button type="button" class="mini-btn flow-zoom-val" onclick="setFlowZoom(0, 100)" title="点击重置为 100%">${state.flowZoom}%</button>
          <button type="button" class="mini-btn" onclick="setFlowZoom(15)">放大 +</button>
          <button type="button" class="mini-btn" onclick="copyCurrentFlowMermaid()">复制 Mermaid</button>
        </div>
      </div>

      <div class="flowmap-legend">
        <span><i class="flow-dot done"></i>已完成节点（附真实轮次/耗时/费用）</span>
        <span><i class="flow-dot curr"></i>当前正在执行</span>
        <span><i class="flow-dot wait"></i>人工闸门 / 待你决策</span>
        <span><i class="flow-dot fail"></i>中断阻塞</span>
        <span><i class="flow-dot idle"></i>尚未到达</span>
        ${t ? '<span style="margin-left:auto;color:var(--primary);font-weight:500;">💡 点击图中任意「1.接单 ～ 11.上线」框可直接跳到该节点详情</span>' : ''}
      </div>

      <div class="flowmap-canvas">
        <div class="flowmap-canvas-inner" style="width:${state.flowZoom}%;">
          <div class="flow-svg-mount"><div class="hint" style="padding:40px;">正在渲染流程流转矢量图...</div></div>
        </div>
      </div>

      ${trailHtml}

      <div class="flow-rules-grid">
        <div class="flow-rule-card">
          <strong>1️⃣ 需求重写 + 闸门 A 分流闭环</strong>
          接单后先自动输出大白话 + 业务流程图（不卡点），再扫仓生成方案并拆出「技术待核实 / 业务问产品」；你能定的直接拍板落方案，剩下的建专项群 @产品 5 分钟 0 额度轮询回读。
        </div>
        <div class="flow-rule-card">
          <strong>2️⃣ 构建单测硬门禁 & 自动回炉</strong>
          编码后按项目配置构建。print 和 app 可与本地服务并行，cloud 和 web 走全局队列。执行单测时校验用例数 &gt; 0，失败自动喂入真实报错尾段回炉修复（最多 2 轮，第 2 轮自动切全新上下文防腐化）。
        </div>
        <div class="flow-rule-card">
          <strong>3️⃣ 独立引擎审查 & Fresh Context</strong>
          默认切换独立审查引擎核对「需求覆盖 + 越界改动 + P0 代码风险」；人工自测打回或审查打回均默认开启 Fresh Context（喂入批准方案 + 真实 diff + 问题清单）定点修复。
        </div>
        <div class="flow-rule-card">
          <strong>4️⃣ 闸门 B 禁自动 push & MR 评审闭环</strong>
          任何首次编码或 MR 评论修复均<strong>绝不自动 push</strong>，一律停在闸门 B 核验 Proof of Work 并由你勾选文件确认；交付后自动监听 GitLab MR 评审意见，支持只读核实分流、一键回复 Resolve 与合并修复。
        </div>
      </div>
    </div>
  `;
}

function jumpFromFlowToStage(stageKey) {
  if (!STEP_MAP[stageKey]) return;
  if (state.mainPage === 'flowmap') {
    state.activeTab = stageKey;
    state.userPinnedTab = true;
    switchMainPage('workbench');
    return;
  }
  switchTab(stageKey);
}

function copyCurrentFlowMermaid() {
  const src = buildPipelineFlowMermaid(state.selectedDetail, state.flowDir);
  copyText(src, '已复制任务流程流转图 Mermaid 源码');
}

function mountPipelineFlowCanvas(rootEl, detail) {
  if (!rootEl || !ensureMermaidInit()) return;
  const mount = rootEl.querySelector('.flow-svg-mount');
  if (!mount) return;
  const src = buildPipelineFlowMermaid(detail, state.flowDir);

  const bindStageClicks = (container) => {
    container.querySelectorAll('g.node').forEach(g => {
      const idAttr = g.id || '';
      const m = idAttr.match(/S_(intake|clarify|analyze|implement|build_test|selftest|review|draft_mr|deliver|acceptance|release)\b/);
      if (m && m[1]) {
        const stKey = m[1];
        g.classList.add('clickable-stage');
        g.setAttribute('title', `点击查看「${STEP_MAP[stKey]?.label || stKey}」节点详情`);
        g.addEventListener('click', () => jumpFromFlowToStage(stKey));
      }
    });
  };

  const cached = _mermaidSvgCache.get(src);
  if (cached) {
    mount.innerHTML = cached;
    bindStageClicks(mount);
    return;
  }
  const uid = `mt_flow_${++_mermaidSeq}_${Date.now()}`;
  window.mermaid.render(uid, src).then((res) => {
    if (res && res.svg) {
      if (_mermaidSvgCache.size > 120) _mermaidSvgCache.clear();
      _mermaidSvgCache.set(src, res.svg);
      if (mount.isConnected) {
        mount.innerHTML = res.svg;
        bindStageClicks(mount);
      }
    }
  }).catch((err) => {
    const stale = document.getElementById('d' + uid) || document.getElementById(uid);
    if (stale) stale.remove();
    if (mount.isConnected) {
      mount.innerHTML = `<div class="err-banner">流程图渲染失败：${esc(err?.message || String(err))}</div><pre class="doc-view">${esc(src)}</pre>`;
    }
  });
}

function renderFlowmapPage() {
  const pageEl = document.getElementById('flowmapPage');
  if (!pageEl) return;
  pageEl.innerHTML = renderPipelineFlowPanelHtml(state.selectedDetail, { isFullPage: true });
  mountPipelineFlowCanvas(pageEl, state.selectedDetail);
}

function switchTab(tab) {
  state.activeTab = normalizeStageTab(tab);
  state.userPinnedTab = true;
  renderDetail();
  const db = document.getElementById('detailBody');
  if (db) db.scrollTop = 0;
}

function setReqMode(isEdit) {
  if (!isEdit) {
    const ed = document.getElementById('reqEditor');
    if (ed) state.reqDraftText = ed.value === state.selectedDetail.artifacts.requirement_md ? null : ed.value;
  }
  state.reqEditMode = isEdit;
  renderDetail();
}

async function saveRequirementDoc(taskId) {
  const ed = document.getElementById('reqEditor');
  const content = ed ? ed.value : (state.reqDraftText ?? state.selectedDetail?.artifacts?.requirement_md ?? '');
  try {
    await api(`/api/tasks/${taskId}/requirement`, {
      method: 'PUT',
      body: JSON.stringify({ content }),
    });
    state.reqEditMode = false;
    state.reqDraftText = null;
    toast('已保存需求解读 docs/requirement.md');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('保存需求解读失败：' + e.message);
  }
}

async function triggerClarifyRequirement(taskId, withInput = false) {
  const feedback = withInput
    ? (document.getElementById('clarifyFeedbackInput')?.value || getComposerDraft('clarifyRerun')).trim()
    : '';
  const images = withInput ? getSlotImageFilenames('clarifyRerun') : [];
  const also_reanalyze = withInput
    ? Boolean(document.getElementById('chkClarifyAlsoAnalyze')?.checked)
    : false;
  if (withInput && !feedback && !images.length) {
    alert('请先输入补充/纠偏说明或粘贴截图（若仅需重新生成，可点右上角「重新生成解读」）');
    return;
  }
  try {
    await api(`/api/tasks/${taskId}/clarify`, {
      method: 'POST',
      body: JSON.stringify({
        feedback,
        images,
        also_reanalyze,
        fresh_session: !withInput,
      }),
    });
    if (withInput) clearSlot('clarifyRerun');
    state.reqEditMode = false;
    state.reqDraftText = null;
    state.liveCollapsed = false;
    state.liveStartedMs = Date.now();
    if (also_reanalyze) {
      state.userPinnedTab = false;
    } else {
      state.activeTab = 'clarify';
      state.userPinnedTab = true;
    }
    toast(also_reanalyze ? '已启动需求重解读，完成后自动重跑方案分析' : '正在生成大白话需求解读与流程图...');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) {
    alert('触发需求解读失败：' + e.message);
  }
}

function setPlanMode(isEdit) {
  if (!isEdit) {
    const ed = document.getElementById('planEditor');
    if (ed) state.planDraftText = ed.value === state.selectedDetail.artifacts.plan_md ? null : ed.value;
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
    if (!isEdit) {
      pv.innerHTML = renderMarkdown(ta.value);
      hydrateMermaidDiagrams(pv.parentElement || pv);
    }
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
    syncWorkbenchHeight();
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
          <th style="width:155px;">目标仓库</th>
          <th style="width:130px;">自测模式</th>
          <th style="width:170px;">操作</th>
        </tr>
      </thead>
      <tbody>
        ${items.map(it => {
          const rowKey = `${it.item_type}_${it.zentao_id}`;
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
              <td title="接单阶段免锁只读，AI 在 3.方案 核实代码后自动确定需修改的 1~N 个仓库（闸门 A 可随时勾选调整）">
                <div style="font-size:12px;font-weight:600;color:var(--primary);">🤖 分析自动识别</div>
                <div class="muted-sm" style="margin-top:2px;">初判: <code>${esc(it.suggested_project || 'trade_cloud')}</code></div>
              </td>
              <td>
                <select aria-label="方案模式" id="inbox_planning_${esc(rowKey)}" ${it.in_pipeline ? 'disabled' : ''}>
                  <option value="legacy">原流程</option>
                  <option value="openspec">OpenSpec（单仓 · Codex 分析）</option>
                </select>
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
  document.getElementById('inPlanningMode').value = inboxPlanningMode(rowKey);
  syncPlanningMode();
  renderRepoSlotOptions();
  openModal('createModal');
}

async function enqueueSingleInbox(itemType, zentaoId) {
  const it = findInboxItem(itemType, zentaoId);
  const rowKey = `${itemType}_${zentaoId}`;
  const selftest_mode = document.getElementById(`inbox_mode_${rowKey}`)?.value || 'auto_local';
  try {
    const res = await api('/api/zentao/inbox/enqueue', {
      method: 'POST',
      body: JSON.stringify({
        items: [{ zentao_id: zentaoId, item_type: itemType, title: it?.title || null, project: null, selftest_mode, planning_mode: inboxPlanningMode(rowKey) }],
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
      project: null,
      planning_mode: inboxPlanningMode(rowKey),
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
  const stages = ['clarify', 'analyze', 'implement', 'review', 'selftest', 'draft_mr'];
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
  syncPlanningMode();
}

function inboxPlanningMode(key) {
  return document.getElementById(`inbox_planning_${key}`)?.value || 'legacy';
}

function syncPlanningMode() {
  const spec = document.getElementById('inPlanningMode')?.value === 'openspec';
  document.getElementById('specHint').hidden = !spec;
  const eng = document.getElementById('eng_analyze');
  const mod = document.getElementById('mod_analyze');
  if (!eng || !mod) return;
  const clarify = document.getElementById('eng_clarify')?.closest('.engine-grid');
  if (clarify) clarify.style.display = spec ? 'none' : '';
  if (spec && !eng.disabled) {
    eng.dataset.previous = eng.value;
    mod.dataset.previous = mod.value;
    if (!['codex', 'mock'].includes(eng.value)) { eng.value = 'codex'; mod.value = ''; }
  } else if (!spec && eng.disabled) {
    eng.value = eng.dataset.previous;
    mod.value = mod.dataset.previous;
  }
  eng.disabled = spec;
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
  ['clarify', 'analyze', 'implement', 'review', 'selftest', 'draft_mr'].forEach(st => {
    const eng = document.getElementById(`eng_${st}`)?.value;
    const mod = document.getElementById(`mod_${st}`)?.value?.trim();
    if (eng) engine_overrides[st] = { engine: eng, model: mod || '' };
  });
  const planning_mode = document.getElementById('inPlanningMode').value;
  if (planning_mode === 'openspec') delete engine_overrides.clarify;
  const payload = {
    planning_mode,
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
    document.getElementById('inPlanningMode').value = 'legacy';
    syncPlanningMode();
    toast(`已创建任务 #${res.task.id}，开始接单与只读分析`);
    await refreshAll();
    await selectTask(res.task.id);
  } catch (e) { alert('创建失败：' + e.message); }
}

function _readFileAsDataUrl(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result || ''));
    reader.onerror = () => reject(new Error('读取图片失败'));
    reader.readAsDataURL(file);
  });
}

function getComposerDraft(slotKey) {
  return String(state.composerDrafts[slotKey] || '');
}

function setComposerDraft(slotKey, val) {
  state.composerDrafts[slotKey] = String(val || '');
}

function getSlotImages(slotKey) {
  if (!Array.isArray(state.composerImages[slotKey])) {
    state.composerImages[slotKey] = [];
  }
  return state.composerImages[slotKey];
}

function getSlotImageFilenames(slotKey) {
  return getSlotImages(slotKey).map(im => im.filename);
}

function clearSlot(slotKey) {
  state.composerDrafts[slotKey] = '';
  state.composerImages[slotKey] = [];
  state.composerUploading[slotKey] = false;
  refreshSlotImageUi(slotKey);
}

function renderSlotImageStripInner(slotKey) {
  const imgs = getSlotImages(slotKey);
  if (!imgs.length) return '';
  return `
    <div class="chat-img-strip">
      ${imgs.map((img, idx) => `
        <div class="chat-img-thumb" title="${esc(img.filename)}">
          <img src="${esc(img.url)}" alt="${esc(img.filename)}" onclick="window.open('${esc(img.url)}', '_blank')" />
          <button type="button" class="chat-img-remove" title="移除图片" onclick="removeSlotImage('${esc(slotKey)}', ${idx})">×</button>
        </div>
      `).join('')}
    </div>
  `;
}

function refreshSlotImageUi(slotKey) {
  const stripEl = document.getElementById(`imgStrip_${slotKey}`);
  if (stripEl) {
    stripEl.innerHTML = renderSlotImageStripInner(slotKey);
  }
  const btnEl = document.getElementById(`imgBtn_${slotKey}`);
  if (btnEl) {
    const uploading = Boolean(state.composerUploading[slotKey]);
    btnEl.textContent = uploading ? '上传中...' : '🖼️ 添加图片';
    const running = Boolean(state.selectedDetail?.task?.is_running) && slotKey !== 'retryModal' && slotKey !== 'codeFeedbackModal';
    btnEl.disabled = uploading || running;
  }
}

function renderReplyComposer({
  taskId,
  slotKey,
  inputId,
  rows = 3,
  placeholder = '',
  disabled = false,
  onCtrlEnter = '',
  hintText = '支持 Ctrl+V 贴图 / 拖拽上传',
  rightHtml = '',
}) {
  const uploading = Boolean(state.composerUploading[slotKey]);
  const keydownAttr = onCtrlEnter
    ? `onkeydown="if((event.ctrlKey||event.metaKey)&&event.key==='Enter'){event.preventDefault();${onCtrlEnter};}"`
    : '';
  return `
    <div class="reply-img-box" id="replyBox_${esc(slotKey)}"
      ondragover="event.preventDefault();this.classList.add('drag-over');"
      ondragleave="this.classList.remove('drag-over');"
      ondrop="handleSlotDrop(event, ${taskId}, '${esc(slotKey)}')">
      <div id="imgStrip_${esc(slotKey)}">${renderSlotImageStripInner(slotKey)}</div>
      <textarea id="${esc(inputId)}" rows="${rows}" placeholder="${esc(placeholder)}"
        oninput="setComposerDraft('${esc(slotKey)}', this.value)"
        onpaste="handleSlotPaste(event, ${taskId}, '${esc(slotKey)}')"
        ${keydownAttr}>${esc(getComposerDraft(slotKey))}</textarea>
      <input type="file" id="imgFile_${esc(slotKey)}" accept="image/*" multiple style="display:none;"
        onchange="handleSlotFileInput(event, ${taskId}, '${esc(slotKey)}')" />
      <div class="reply-img-toolbar">
        <div class="reply-img-toolbar-left">
          <button type="button" class="mini-btn" id="imgBtn_${esc(slotKey)}" ${disabled || uploading ? 'disabled' : ''}
            onclick="document.getElementById('imgFile_${esc(slotKey)}').click()"
            title="选择图片或直接 Ctrl+V 粘贴截图">${uploading ? '上传中...' : '🖼️ 添加图片'}</button>
          <span class="muted-sm">${esc(hintText)}</span>
        </div>
        ${rightHtml ? `<div class="row" style="gap:6px;">${rightHtml}</div>` : ''}
      </div>
    </div>
  `;
}

async function uploadSlotImages(taskId, slotKey, fileList) {
  if (!taskId) return;
  const imgs = Array.from(fileList || []).filter(f => f && String(f.type || '').startsWith('image/'));
  if (!imgs.length) return;
  state.composerUploading[slotKey] = true;
  refreshSlotImageUi(slotKey);
  let uploadedCount = 0;
  try {
    const arr = getSlotImages(slotKey);
    for (const file of imgs) {
      if (file.size > 10 * 1024 * 1024) {
        toast(`图片 ${file.name || ''} 超过 10MB 已跳过`);
        continue;
      }
      const dataUrl = await _readFileAsDataUrl(file);
      const res = await api(`/api/tasks/${taskId}/attachments`, {
        method: 'POST',
        body: JSON.stringify({ filename: file.name || 'screenshot.png', data_url: dataUrl }),
      });
      arr.push(res);
      uploadedCount += 1;
      refreshSlotImageUi(slotKey);
    }
    if (uploadedCount > 0) {
      toast(`已附加 ${uploadedCount} 张图片，提交后 AI 将自动查看图片`);
    }
  } catch (e) {
    alert('上传图片失败：' + e.message);
  } finally {
    state.composerUploading[slotKey] = false;
    refreshSlotImageUi(slotKey);
  }
}

function handleSlotPaste(event, taskId, slotKey) {
  const items = event.clipboardData?.items;
  if (!items) return;
  const imgFiles = [];
  for (const it of items) {
    if (it.kind === 'file' && String(it.type || '').startsWith('image/')) {
      const f = it.getAsFile();
      if (f) imgFiles.push(f);
    }
  }
  if (imgFiles.length) {
    event.preventDefault();
    uploadSlotImages(taskId, slotKey, imgFiles);
  }
}

function handleSlotDrop(event, taskId, slotKey) {
  event.preventDefault();
  event.currentTarget?.classList?.remove('drag-over');
  const files = event.dataTransfer?.files;
  if (files && files.length) {
    uploadSlotImages(taskId, slotKey, files);
  }
}

function handleSlotFileInput(event, taskId, slotKey) {
  const files = event.target?.files;
  if (files && files.length) {
    uploadSlotImages(taskId, slotKey, files);
  }
  if (event.target) event.target.value = '';
}

function removeSlotImage(slotKey, idx) {
  const arr = getSlotImages(slotKey);
  arr.splice(idx, 1);
  refreshSlotImageUi(slotKey);
}

function cleanChatUserDisplayMarkdown(content) {
  return String(content || '')
    .replace(/^### 附带图片（共 \d+ 张，请使用 Read 工具查看本地图片路径中的截图内容）\r?\n+/gm, '')
    .replace(/^\s*-\s*本地图片路径：`[^`\r\n]+`\r?\n?/gm, '')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

function isPendingPlanMessageSaved(messages, pending) {
  if (!pending) return false;
  const analyzeMsgs = (messages || []).filter(m => !m.stage || m.stage === 'analyze');
  if (
    Number.isFinite(pending.baselineMaxId)
    && analyzeMsgs.some(m => m.role === 'user' && Number(m.id || 0) > pending.baselineMaxId)
  ) {
    return true;
  }
  if (Number.isFinite(pending.baselineCount) && analyzeMsgs.length > pending.baselineCount) {
    return true;
  }
  return analyzeMsgs.some(m => {
    if (m.role !== 'user') return false;
    const c = String(m.content || '');
    if (c === pending.content || cleanChatUserDisplayMarkdown(c) === pending.content) return true;
    if (pending.imageNames?.length && pending.imageNames.every(fn => c.includes(fn))) {
      return !pending.rawText || c.includes(pending.rawText);
    }
    return false;
  });
}

async function chatPlan(taskId, freshSession, action = 'ask') {
  const spec_version = state.selectedDetail?.task?.extra_context?.openspec?.version;
  const msg = (document.getElementById('planChatInput')?.value || getComposerDraft('planChat')).trim();
  const images = getSlotImages('planChat').slice();
  if (!msg && !images.length) { alert('请先输入回复或附加图片'); return; }
  const optimisticParts = [];
  if (msg) optimisticParts.push(msg);
  if (images.length) {
    optimisticParts.push(images.map(im => `![${im.filename}](${im.url})`).join('\n\n'));
  }
  const prevAnalyzeMsgs = (state.selectedDetail?.messages || []).filter(m => m.stage === 'analyze');
  const baselineMaxId = prevAnalyzeMsgs.reduce((mx, m) => Math.max(mx, Number(m.id || 0)), 0);
  // 乐观保留用户刚发出的消息与图片，绝不让输入“瞬间蒸发”；记录发送前消息水位以便带图落库后精准消除占位
  state.pendingUserMessage = {
    role: 'user',
    stage: 'analyze',
    content: optimisticParts.join('\n\n'),
    rawText: msg,
    imageNames: images.map(im => im.filename),
    baselineMaxId,
    baselineCount: prevAnalyzeMsgs.length,
    created_at: '刚刚发送',
  };
  state.composerDrafts.planChat = '';
  state.composerImages.planChat = [];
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
      body: JSON.stringify({
        action, spec_version,
        message: msg,
        images: images.map(im => im.filename),
        fresh_session: freshSession,
      }),
    });
    state.planDraftText = null;
    toast(spec_version && action === 'ask' ? '正在回答，规格保持不变' : freshSession ? '已新开会话重新分析' : '已发送，正在续聊原会话修订方案...');
    // 稍微等 250ms 让后台 step_run 建好后再拉一次详情，避免拿到空的 live_progress
    setTimeout(() => {
      if (state.selectedTaskId === taskId) {
        reloadSelectedDetail(true).catch(() => {});
        loadTasks().catch(() => {});
      }
    }, 250);
  } catch (e) {
    state.pendingUserMessage = null;
    state.composerDrafts.planChat = msg;
    state.composerImages.planChat = images;
    if (spec_version && state.selectedTaskId === taskId) await reloadSelectedDetail(true).catch(() => {});
    renderDetail();
    alert('操作失败：' + e.message);
  }
}

async function approvePlan(taskId, deny_external_api = false) {
  const ed = document.getElementById('planEditor');
  const spec_version = state.selectedDetail?.task?.extra_context?.openspec?.version;
  const plan_content = spec_version ? null : (ed ? ed.value : state.planDraftText);
  const extra_instructions = (document.getElementById('planExtraInput')?.value || getComposerDraft('planApprove')).trim();
  const images = getSlotImageFilenames('planApprove');
  const selftest_mode = document.getElementById('gateASelftestMode')?.value || null;
  const test_command = document.getElementById('gateATestCmd')?.value ?? null;
  const implement_engine = document.getElementById('gateAImplEngine')?.value || null;
  const implement_model = document.getElementById('gateAImplModel')?.value ?? null;
  const projBoxes = Array.from(document.querySelectorAll('.gate-a-proj-cb'));
  const target_projects = projBoxes.length
    ? projBoxes.filter(cb => cb.checked).map(cb => cb.value)
    : null;
  if (projBoxes.length && (!target_projects || !target_projects.length)) {
    alert('请至少勾选 1 个本次编码需修改的目标仓库');
    return;
  }
  const allow_external_api = Boolean(document.getElementById('gateAAllowExtApi')?.checked);
  const test_schema_ready = Boolean(document.getElementById('gateATestSchemaReady')?.checked);
  const external_api_whitelist = (document.getElementById('gateAExtApiWhitelist')?.value || '').trim();
  if (allow_external_api && !external_api_whitelist) {
    alert('开启外部三方 API 授权时，必须填写具体允许的外部接口/动作白名单范围');
    return;
  }
  try {
    await api(`/api/tasks/${taskId}/approve-plan`, {
      method: 'POST',
      body: JSON.stringify({
        spec_version, plan_content,
        extra_instructions,
        images,
        selftest_mode,
        test_command,
        implement_engine,
        implement_model,
        target_projects,
        test_schema_ready,
        allow_external_api,
        external_api_whitelist: allow_external_api ? external_api_whitelist : '',
        deny_external_api,
      }),
    });
    clearSlot('planApprove');
    state.planEditMode = false;
    state.planDraftText = null;
    state.userPinnedTab = false;
    toast(spec_version ? '当前版本已批准，正在核对编码仓基线' : '方案已批准，检查并同步需求变更后开始编码');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) {
    if (!deny_external_api && e.message.startsWith('方案标注涉及外部 API')) {
      if (confirm(`${e.message}\n\n点「确定」按不授权继续，点「取消」返回勾选授权并填写范围。`)) return approvePlan(taskId, true);
      return;
    }
    alert('操作失败：' + e.message);
  }
}

async function submitManualSelftest(taskId, passed) {
  const evidence_note = (document.getElementById('manualSelftestInput')?.value || getComposerDraft('manualSelftest')).trim();
  const images = getSlotImageFilenames('manualSelftest');
  if (!evidence_note && !images.length) { alert('请填写自测证据/问题描述，或附加至少一张自测截图'); return; }
  const fresh_session = document.getElementById('chkManualFresh') ? !!document.getElementById('chkManualFresh').checked : true;
  try {
    await api(`/api/tasks/${taskId}/confirm-selftest`, {
      method: 'POST',
      body: JSON.stringify({ evidence_note, images, passed, fresh_session }),
    });
    clearSlot('manualSelftest');
    state.userPinnedTab = false;
    toast(passed ? '已确认人工自测通过，开始起草 MR' : (fresh_session ? '已开新会话打回编码修复' : '已打回原编码会话修复'));
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('提交失败：' + e.message); }
}

async function submitReviewDecision(taskId, decision) {
  let note = (document.getElementById('reviewDecisionNote')?.value || getComposerDraft('reviewDecision')).trim();
  const images = getSlotImageFilenames('reviewDecision');
  if (decision === 'fix') {
    const pickId = `decision-${taskId}`;
    const selfFailed = ['fail', 'blocked'].includes(state.selectedDetail?.task?.selftest_gate?.status);
    if (pickLists[pickId] && !pickedIndexes(pickId).length && !note && !images.length && !selfFailed) {
      alert('请至少勾选一条要修复的审查意见，或填写补充说明');
      return;
    }
    const picked = pickedIssueText(pickId);
    note = [picked, picked && selfFailed ? '自测失败项须一并修复。' : '', note].filter(Boolean).join('\n');
  }
  const fresh_session = document.getElementById('chkReviewFresh') ? !!document.getElementById('chkReviewFresh').checked : true;
  const selftest_mode = document.getElementById('selReviewSelftestMode')?.value || undefined;
  const untested = state.selectedDetail?.task?.selftest_gate?.status === 'pending';
  try {
    await api(`/api/tasks/${taskId}/review-decision`, {
      method: 'POST',
      body: JSON.stringify({ decision, note, images, fresh_session, selftest_mode,
        case_changes: decision === 'fix' ? selectedRevisions('review') : [] }),
    });
    clearSlot('reviewDecision');
    state.userPinnedTab = false;
    toast(decision === 'fix' ? (fresh_session ? '已开新会话按审查意见修复' : '已续聊原编码会话按审查意见修复') : `已忽略审查阻断，${untested ? '开始自测' : '继续起草 MR'}`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('操作失败：' + e.message); }
}

async function pollMrWatch(taskId) {
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/poll`, { method: 'POST' });
    toast(res.mr_watch?.error_message
      ? `部分仓库拉取失败，已新增 ${res.new_count} 条，详情见拉取告警`
      : (res.new_count ? `拉取到 ${res.new_count} 条新 MR 评审意见` : '已完成拉取，暂无新评审评论'));
    await reloadSelectedDetail(true);
  } catch (e) { alert('拉取 MR 评论失败：' + e.message); }
}

async function triggerMasterRelease(taskId, dryRun) {
  const selEl = document.getElementById(`relTaskStrategySelect-${taskId}`);
  const strategyOverride = selEl ? selEl.value : '';
  if (!dryRun) {
    const stratTip = `【${SQL_RUN_TEXT[strategyOverride] || '按交付时确认的方式执行 SQL'}】`;
    if (!confirm(`确认执行 11.上线 自动化？\n\n• 冲突处理：如有冲突先自动尝试合入最新 master\n• Master MR 去掉 Draft 并指派组长 wupy\n• 全部合并后通知个人群，再按需提交 ODC 工单 ${stratTip}`)) {
      return;
    }
  }
  const box = document.getElementById(`masterReleaseResultBox-${taskId}`);
  if (box) {
    box.style.display = 'block';
    box.style.borderColor = '#cbd5e1';
    box.innerHTML = `<div class="hint">${dryRun ? '正在只读核验 Master MR、亿品/梦旋生产库 SQL 执行状态与 ODC 工单...' : '正在检查冲突、核验 SQL 并转正 Master MR...'}</div>`;
  }
  try {
    const res = await api(`/api/tasks/${taskId}/master-release`, {
      method: 'POST',
      body: JSON.stringify({
        dry_run: Boolean(dryRun),
        strategy_override: strategyOverride,
      }),
    });
    toast(res.ok ? (dryRun ? '11.上线 只读预检完成' : '11.上线 自动化执行完成') : '需人工介入，请查看上线报告');
    await Promise.all([reloadSelectedDetail(true), loadTasks()]);
  } catch (e) {
    if (box) {
      box.style.display = 'block';
      box.style.borderColor = '#dc2626';
      box.innerHTML = `<div class="hint" style="color:var(--danger);">执行异常：${esc(e.message)}</div>`;
    }
    alert('11.上线 操作失败：' + e.message);
  }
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

async function triggerMrWatchTriage(taskId) {
  const note_ids = Array.from(document.querySelectorAll('.mr-comment-cb:checked')).map(c => Number(c.value));
  if (!note_ids.length) { alert('请至少勾选 1 条评审评论'); return; }
  const extra_note = (document.getElementById('mrWatchExtraNote')?.value || getComposerDraft('mrWatchFix')).trim();
  const images = getSlotImageFilenames('mrWatchFix');
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/triage`, {
      method: 'POST',
      body: JSON.stringify({ note_ids, extra_note, images }),
    });
    toast(`已启动 AI 只读核实（共 ${res.triage_count} 条评论，绝不改代码），完成后自动展示逐条结论`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('触发只读核实失败：' + e.message); }
}

async function triggerMrWatchFix(taskId) {
  const note_ids = Array.from(document.querySelectorAll('.mr-comment-cb:checked')).map(c => Number(c.value));
  if (!note_ids.length) { alert('请至少勾选 1 条评审评论'); return; }
  // 如果用户改了产品口径框还没点保存，先静默保存再发修复请求
  if (state.mrAnswersDirty && state.mrAnswersDraft !== null) {
    try {
      await api(`/api/tasks/${taskId}/mr-watch/product-answers`, {
        method: 'PUT',
        body: JSON.stringify({ product_answers: state.mrAnswersDraft }),
      });
      state.mrAnswersDirty = false;
    } catch (_) {}
  }
  const extra_note = (document.getElementById('mrWatchExtraNote')?.value || getComposerDraft('mrWatchFix')).trim();
  const images = getSlotImageFilenames('mrWatchFix');
  const fresh_session = document.getElementById('chkMrWatchFresh') ? !!document.getElementById('chkMrWatchFresh').checked : true;
  const override_escalation = !!document.getElementById('chkMrWatchOverride')?.checked;
  const selftest_mode = document.getElementById('selMrWatchSelftestMode')?.value || undefined;
  const listId = mrRetestListId(taskId, state.selectedDetail?.mr_watch);
  const retest_ids = selftest_mode === 'auto_local' ? mrRetestPayload(listId) : [];
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/fix`, {
      method: 'POST',
      body: JSON.stringify({ note_ids, extra_note, images, fresh_session, override_escalation, selftest_mode, retest_ids,
        ...mrRevisionPayload() }),
    });
    clearSlot('mrWatchFix');
    resetPickList(listId);
    note_ids.forEach(nid => { delete state.mrCheckedNotes[nid]; });
    toast(`已打包 ${res.consumed_count} 条评审意见启动合并修复（第 ${res.fix_rounds} 轮，修完停在闸门 B）`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('触发修复失败：' + e.message); }
}

const MR_DECISION_META = {
  fix: { label: '🔧 建议改', cls: 'mr-dec-fix', cardCls: '' },
  wontfix: { label: '💬 建议不改', cls: 'mr-dec-wontfix', cardCls: 'is-wontfix' },
  ask_product: { label: '❓ 需问产品', cls: 'mr-dec-ask', cardCls: 'is-ask' },
  partial_ask: { label: '⚠️ 部分需问产品', cls: 'mr-dec-partial', cardCls: 'is-ask' },
};

function stripMrTriageJsonBlock(md) {
  return String(md || '').replace(/\n*```mr-triage-json[\s\S]*?```\s*/gi, '\n').trim();
}

function mrDecGroup(c) {
  const dec = c?.triage?.decision || '';
  if (dec === 'ask_product' || dec === 'partial_ask') return 'ask';
  return dec;
}

function toggleMrDecFilter(key) {
  state.mrDecFilter = !key || state.mrDecFilter === key ? '' : key;
  renderDetail();
}

function isMrCommentChecked(c) {
  const nid = c.note_id;
  if (Object.prototype.hasOwnProperty.call(state.mrCheckedNotes, nid)) {
    return Boolean(state.mrCheckedNotes[nid]);
  }
  const dec = c?.triage?.decision;
  if (!dec || dec === 'fix') return true;
  if (dec === 'ask_product' || dec === 'partial_ask') {
    return Boolean(getEffectiveMrAnswers(state.selectedDetail?.mr_watch).trim());
  }
  return false;
}

function getMrReplyDraft(c, fallback = '') {
  const nid = c.note_id;
  if (Object.prototype.hasOwnProperty.call(state.mrReplyDrafts, nid)) {
    return state.mrReplyDrafts[nid];
  }
  return String(c.reply_draft || c?.triage?.reply_draft || fallback || '');
}

function isMrReplyResolve(c) {
  const nid = c.note_id;
  if (Object.prototype.hasOwnProperty.call(state.mrReplyResolve, nid)) {
    return Boolean(state.mrReplyResolve[nid]);
  }
  return c.resolvable !== false;
}

function toggleMrCommentCheck(noteId, checked) {
  state.mrCheckedNotes[noteId] = Boolean(checked);
  refreshMrRetestPicker();
}

function refreshMrRetestPicker() {
  const box = document.getElementById('mrWatchRetest');
  if (box) box.innerHTML = mrRetestHtml(state.selectedDetail?.task, state.selectedDetail?.mr_watch);
}

/** 同批核实后“不改”项会自动取消选择。按整批标识人工调整，推荐项每次由所选评论重算。 */
function mrRetestListId(taskId, mw) {
  const ids = (mw?.pending_comments || []).map(c => Number(c.note_id)).sort((a, b) => a - b);
  return `mr-retest-${Number(taskId)}-${ids.join('_')}`;
}

function mrRetestHtml(t, mw) {
  const extra = t?.extra_context || {};
  const chosen = (mw?.pending_comments || []).filter(isMrCommentChecked);
  const id = mrRetestListId(t?.id, mw);
  const cases = extra.validation_cases || [];
  const groups = mrRevisionGroups(cases, chosen, t.id);
  const required = groups.filter(g => g.checked).flatMap(g => g.rows.map(r => r.c.id));
  return mrRevisionEditor(groups) + revisionEditor(t, 'mr', chosen) +
    mrRetestPicker(id, cases, chosen, extra, t.is_running, required);
}

function selectMrCommentsPreset(mode) {
  const pending = state.selectedDetail?.mr_watch?.pending_comments || [];
  pending.forEach(c => {
    const dec = c?.triage?.decision || '';
    if (mode === 'all') state.mrCheckedNotes[c.note_id] = true;
    else if (mode === 'none') state.mrCheckedNotes[c.note_id] = false;
    else if (mode === 'fix') state.mrCheckedNotes[c.note_id] = (dec === 'fix' || !dec);
    else if (mode === 'fix_and_ask') state.mrCheckedNotes[c.note_id] = (dec !== 'wontfix');
  });
  renderDetail();
}

function toggleMrReplyEditor(noteId) {
  state.mrReplyOpen[noteId] = !state.mrReplyOpen[noteId];
  renderDetail();
}

function onMrReplyDraftInput(noteId, val) {
  state.mrReplyDrafts[noteId] = val;
}

function onMrReplyResolveToggle(noteId, checked) {
  state.mrReplyResolve[noteId] = Boolean(checked);
}

function onMrAnswersInput(val) {
  state.mrAnswersDraft = val;
  state.mrAnswersDirty = true;
}

function getEffectiveMrAnswers(mw) {
  if (state.mrAnswersDirty && state.mrAnswersDraft !== null) {
    return state.mrAnswersDraft;
  }
  return String(mw?.product_answers || '');
}

async function saveMrProductAnswers(taskId) {
  const val = (document.getElementById('mrProductAnswersInput')?.value ?? getEffectiveMrAnswers(state.selectedDetail?.mr_watch)).trim();
  try {
    await api(`/api/tasks/${taskId}/mr-watch/product-answers`, {
      method: 'PUT',
      body: JSON.stringify({ product_answers: val }),
    });
    state.mrAnswersDraft = val;
    state.mrAnswersDirty = false;
    if (val) {
      (state.selectedDetail?.mr_watch?.pending_comments || []).forEach(c => {
        const dec = c?.triage?.decision;
        if (dec === 'ask_product' || dec === 'partial_ask') {
          delete state.mrCheckedNotes[c.note_id];
        }
      });
    }
    toast('已保存产品确认口径（需问产品条目已自动勾选，点击合并修复即可一并处理）');
    await reloadSelectedDetail(true);
  } catch (e) { alert('保存产品口径失败：' + e.message); }
}

async function syncMrWatchTriage(taskId) {
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/sync-triage`, { method: 'POST' });
    state.mrCheckedNotes = {};
    toast(res.matched_count ? `已解析并回填 ${res.matched_count} 条核实分流结论` : '未从 mr-triage.md 匹配到待处理评论');
    await reloadSelectedDetail(true);
  } catch (e) { alert('同步核实结论失败：' + e.message); }
}

function mrCommentLabel(c) {
  return `${c.project_path || ''}!${c.mr_iid}`;
}

async function replyResolveSingleMrComment(taskId, noteId, { archiveOnly = false } = {}) {
  const mw = state.selectedDetail?.mr_watch || {};
  const allList = [...(mw.pending_comments || []), ...(mw.handled_comments || [])];
  const c = allList.find(x => Number(x.note_id) === Number(noteId));
  if (!c) { alert('未找到该评论'); return; }
  const reply_body = archiveOnly ? '' : (document.getElementById(`mrReplyText_${noteId}`)?.value ?? getMrReplyDraft(c)).trim();
  const resolve = archiveOnly ? false : (document.getElementById(`mrReplyRes_${noteId}`) ? !!document.getElementById(`mrReplyRes_${noteId}`).checked : isMrReplyResolve(c));
  if (!archiveOnly && !reply_body && !resolve) {
    alert('请先填写回复内容，或勾选同时标记 Resolved');
    return;
  }
  const confirmMsg = archiveOnly
    ? '确认仅在本地归档该条评论（不向 GitLab 发送回复，也不修改 GitLab 状态）？'
    : `确认向 GitLab MR ${mrCommentLabel(c)} 发送回复${resolve ? '并标记为 Resolved' : ''}？\n\n回复内容：\n${reply_body || '（仅标记 Resolved）'}`;
  if (!confirm(confirmMsg)) return;
  state.mrReplyBusy = true;
  renderDetail();
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/reply-resolve`, {
      method: 'POST',
      body: JSON.stringify({
        items: [{ note_id: Number(noteId), reply_body, resolve, mark_handled: true }],
      }),
    });
    const first = (res.results || [])[0];
    if (first && !first.ok) {
      alert('处理失败：' + (first.error || '未知错误'));
    } else {
      delete state.mrReplyDrafts[noteId];
      delete state.mrReplyOpen[noteId];
      delete state.mrCheckedNotes[noteId];
      const warn = first?.resolve_warn ? `（提示：${first.resolve_warn}）` : '';
      toast((archiveOnly ? '已本地归档该条评论' : `已在 GitLab 完成回复${first?.resolved ? '并 Resolve' : ''}`) + warn);
    }
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('操作失败：' + e.message);
  } finally {
    state.mrReplyBusy = false;
    renderDetail();
  }
}

async function batchReplyResolveMrComments(taskId, mode) {
  const mw = state.selectedDetail?.mr_watch || {};
  const list = mode === 'fixed'
    ? (mw.handled_comments || []).filter(c => c.resolution_status === 'fixed_pending_reply')
    : (mw.pending_comments || []).filter(c => c?.triage?.decision === 'wontfix');
  if (!list.length) {
    alert(mode === 'fixed' ? '暂无待回复的已修复评论' : '暂无标注为「建议不改」的待处理评论');
    return;
  }
  const items = list.map(c => {
    const nid = Number(c.note_id);
    const body = (document.getElementById(`mrReplyText_${nid}`)?.value ?? getMrReplyDraft(c)).trim();
    const resolve = document.getElementById(`mrReplyRes_${nid}`) ? !!document.getElementById(`mrReplyRes_${nid}`).checked : isMrReplyResolve(c);
    return { note_id: nid, reply_body: body, resolve, mark_handled: true };
  }).filter(it => it.reply_body || it.resolve);
  if (!items.length) {
    alert('所选条目均未填写回复内容且未勾选 Resolve');
    return;
  }
  const label = mode === 'fixed' ? '已修复评论' : '「建议不改」评论';
  if (!confirm(`确认批量向 GitLab 回复并处理 ${items.length} 条${label}？`)) return;
  state.mrReplyBusy = true;
  renderDetail();
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/reply-resolve`, {
      method: 'POST',
      body: JSON.stringify({ items }),
    });
    items.forEach(it => {
      delete state.mrReplyDrafts[it.note_id];
      delete state.mrReplyOpen[it.note_id];
      delete state.mrCheckedNotes[it.note_id];
    });
    toast(`批量完成：成功 ${res.ok_count} 条（回复 ${res.replied_count}、Resolve ${res.resolved_count}${res.fail_count ? `，失败 ${res.fail_count}` : ''}）`);
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('批量回复失败：' + e.message);
  } finally {
    state.mrReplyBusy = false;
    renderDetail();
  }
}

function getEffectiveMrPqaDraft(inq) {
  if (!inq) return null;
  const serverUpdatedAt = inq.updated_at || '';
  const serverTitle = inq.draft_title || '';
  const serverContent = inq.draft_content || '';
  if (state.mrPqaDraft && state.mrPqaDraft._inqId === inq.id) {
    if (state.mrPqaDraft._updatedAt !== serverUpdatedAt) {
      state.mrPqaDraft._updatedAt = serverUpdatedAt;
      if (!state.mrPqaDraft._contentDirty) {
        state.mrPqaDraft.draft_title = serverTitle;
        state.mrPqaDraft.draft_content = serverContent;
      }
    }
    return state.mrPqaDraft;
  }
  state.mrPqaDraft = {
    _inqId: inq.id,
    _updatedAt: serverUpdatedAt,
    _contentDirty: false,
    channel: inq.channel || 'group',
    product_source: inq.product_source || '',
    product_name: inq.product_name || '',
    product_user_id: inq.product_user_id || '',
    product_open_id: inq.product_open_id || '',
    tester_name: inq.tester_name || '',
    tester_user_id: inq.tester_user_id || '',
    group_name: inq.group_name || '',
    draft_title: serverTitle,
    draft_content: serverContent,
  };
  return state.mrPqaDraft;
}

function updateMrPqaField(field, val) {
  const inq = state.selectedDetail?.mr_product_inquiry;
  if (!inq) return;
  const d = getEffectiveMrPqaDraft(inq);
  d[field] = val;
  if (field === 'draft_title' || field === 'draft_content') d._contentDirty = true;
}

async function prepareMrProductQA(taskId, onlySelected = false) {
  let note_ids = null;
  if (onlySelected) {
    note_ids = Array.from(document.querySelectorAll('.mr-comment-cb:checked')).map(c => Number(c.value));
    if (!note_ids.length) { alert('请至少勾选 1 条需要问产品的评论'); return; }
  }
  state.mrPqaLoading = true;
  state.mrPqaOpen = true;
  renderDetail();
  try {
    await api(`/api/tasks/${taskId}/mr-watch/product-qa/prepare`, {
      method: 'POST',
      body: JSON.stringify({ note_ids }),
    });
    state.mrPqaDraft = null;
    state.mrPqaShowComposer = true;
    toast('已整理待问产品清单并匹配产品同事');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('准备 MR 问产品草稿失败：' + e.message);
  } finally {
    state.mrPqaLoading = false;
    renderDetail();
  }
}

async function searchMrPqaUsers() {
  const q = (document.getElementById('mrPqaSearchInput')?.value || '').trim();
  if (!q) { alert('请输入同事姓名关键字'); return; }
  state.mrPqaSearchQuery = q;
  try {
    const res = await api(`/api/dingtalk/users/search?q=${encodeURIComponent(q)}`);
    state.mrPqaSearchHits = res.users || [];
    if (!state.mrPqaSearchHits.length) toast('未在钉钉通讯录查到匹配同事');
    renderDetail();
  } catch (e) { alert('查询钉钉通讯录失败：' + e.message); }
}

function pickMrPqaUser(idx) {
  const u = (state.mrPqaSearchHits || [])[idx];
  const inq = state.selectedDetail?.mr_product_inquiry;
  if (!u || !inq) return;
  const d = getEffectiveMrPqaDraft(inq);
  d.product_name = u.name || u.user_id;
  d.product_user_id = u.user_id || '';
  d.product_open_id = u.open_id || '';
  d.product_source = 'manual';
  state.mrPqaSearchHits = [];
  renderDetail();
}

async function sendMrProductQA(taskId) {
  const inq = state.selectedDetail?.mr_product_inquiry;
  if (!inq) return;
  const d = getEffectiveMrPqaDraft(inq);
  if (!d.product_user_id) { alert('请先搜索选择产品同事'); return; }
  if (!d.draft_content.trim()) { alert('提问内容不能为空'); return; }
  const modeDesc = d.channel === 'group'
    ? (inq.group_id ? `复用原任务专项群「${inq.group_name || d.group_name}」并 @${d.product_name}` : `新建专项群「${d.group_name}」并 @${d.product_name}`)
    : `钉钉私聊给 ${d.product_name}`;
  if (!confirm(`确认通过 ${modeDesc} 发送 MR 评审业务确认清单？`)) return;
  state.mrPqaLoading = true;
  renderDetail();
  try {
    await api(`/api/tasks/${taskId}/mr-watch/product-qa/send`, {
      method: 'POST',
      body: JSON.stringify({
        channel: d.channel,
        product_user_id: d.product_user_id,
        product_open_id: d.product_open_id,
        product_name: d.product_name,
        product_source: d.product_source || 'manual',
        tester_name: d.tester_name,
        tester_user_id: d.tester_user_id,
        group_name: d.group_name,
        extra_member_ids: [],
        draft_title: d.draft_title,
        draft_content: d.draft_content,
      }),
    });
    state.mrPqaDraft = null;
    state.mrPqaShowComposer = false;
    toast('已发送给产品同事，后台将自动轮询回复并写入修复口径');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('发送给产品失败：' + e.message);
  } finally {
    state.mrPqaLoading = false;
    renderDetail();
  }
}

async function pollMrProductQA(taskId) {
  state.mrPqaLoading = true;
  renderDetail();
  try {
    const res = await api(`/api/tasks/${taskId}/mr-watch/product-qa/poll`, { method: 'POST' });
    if (res.new_confirmed > 0) {
      state.mrAnswersDirty = false;
      toast(`已拉取到 ${res.new_confirmed} 条产品确认回复，并自动填入下方口径`);
    } else if (res.new_unconfirmed > 0) {
      toast(`私聊拉取到 ${res.new_unconfirmed} 条未引用消息，请在下方勾选确认`);
    } else {
      toast('暂未收到新的产品回复');
    }
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('拉取产品回复失败：' + e.message);
  } finally {
    state.mrPqaLoading = false;
    renderDetail();
  }
}

async function absorbMrProductReplies(taskId) {
  const reply_ids = Array.from(document.querySelectorAll('.mr-pqa-pending-cb:checked')).map(c => c.value);
  try {
    await api(`/api/tasks/${taskId}/mr-watch/product-qa/absorb`, {
      method: 'POST',
      body: JSON.stringify({ reply_ids, extra_note: '' }),
    });
    state.mrAnswersDirty = false;
    toast('已将产品回复吸收到 MR 评审产品口径');
    await reloadSelectedDetail(true);
  } catch (e) {
    alert('吸收产品回复失败：' + e.message);
  }
}

function renderWatchedMrs(mw) {
  const groups = new Map();
  const projectOf = row => row.project_path || mw.project_path || '';
  for (const mr of mw.mrs) {
    const project = projectOf(mr);
    if (!groups.has(project)) groups.set(project, []);
    groups.get(project).push(mr);
  }
  return Array.from(groups, ([project, mrs]) => {
    const pending = (mw.pending_comments || []).filter(c => projectOf(c) === project);
    const handled = (mw.handled_comments || []).filter(c => projectOf(c) === project);
    const resolved = handled.filter(c => c.resolved).length;
    const waiting = handled.filter(c => ['fixing', 'fixed_pending_reply'].includes(c.resolution_status)).length;
    return `<div style="margin-bottom:6px;font-size:13px;">
      <strong>${esc(project || '追踪 MR')}</strong> ·
      ${mrs.map(m => `<a href="${esc(m.web_url)}" target="_blank" rel="noopener">!${esc(m.iid)} (${esc(m.target)} · ${esc(m.state)})</a>`).join(' · ')}
      <span class="muted-sm"> · 已解决 ${resolved} · 待处理 ${pending.length}${waiting ? ' · 待交付或回复 ' + waiting : ''}</span>
    </div>`;
  }).join('');
}

function renderMrWatchSection(t, mw, mrInq, art) {
  const mwPending = mw?.pending_comments || [];
  const mwHandled = mw?.handled_comments || [];
  const mwMrs = mw?.mrs || [];
  const mwMaxRetries = state.health?.mr_watch?.max_retries ?? 2;

  const hasAnyTriage = mwPending.some(c => c && typeof c.triage === 'object' && c.triage);
  const cntFix = mwPending.filter(c => c?.triage?.decision === 'fix').length;
  const cntWont = mwPending.filter(c => c?.triage?.decision === 'wontfix').length;
  const cntAsk = mwPending.filter(c => c?.triage?.decision === 'ask_product' || c?.triage?.decision === 'partial_ask').length;
  const fixedPendingReply = mwHandled.filter(c => c.resolution_status === 'fixed_pending_reply');
  const archivedHandled = mwHandled.filter(c => c.resolution_status !== 'fixed_pending_reply');
  const productAnswersVal = getEffectiveMrAnswers(mw);
  const hasProductAnswers = Boolean(String(mw?.product_answers || '').trim() || productAnswersVal.trim());
  const mrPendingRepCnt = (mrInq?.pending_replies || []).length;
  const mrPqaMustOpen = cntAsk > 0 || mrPendingRepCnt > 0 || mrInq?.status === 'SENT_WAITING';
  const showMrPqaPanel = state.mrPqaOpen || mrPqaMustOpen;

  // 1. 待处理评论列表 HTML
  const pendingListHtml = mwPending.length ? `
    ${hasAnyTriage ? `
      <div class="mr-triage-bar">
        <div class="mr-triage-stats">
          <strong>核实分流：</strong>
          ${[['fix', 'mr-dec-fix', `🔧 建议改 ${cntFix}`], ['wontfix', 'mr-dec-wontfix', `💬 建议不改 ${cntWont}`], ['ask', 'mr-dec-ask', `❓ 需问产品 ${cntAsk}`]].map(([k, cls, txt]) => `
            <span class="mr-dec-badge ${cls}" role="button" title="${state.mrDecFilter === k ? '再点一次显示全部' : '点击只看这一类'}" onclick="toggleMrDecFilter('${k}')"
              style="cursor:pointer;${state.mrDecFilter === k ? 'outline:2px solid currentColor;outline-offset:1px;font-weight:700;' : (state.mrDecFilter ? 'opacity:.55;' : '')}">${txt}</span>`).join('')}
          ${state.mrDecFilter ? `<a href="javascript:void(0)" class="muted-sm" onclick="toggleMrDecFilter('')">显示全部</a>` : ''}
        </div>
        <div class="row" style="gap:5px;flex-wrap:wrap;">
          <button class="mini-btn" onclick="selectMrCommentsPreset('fix')">只选建议改</button>
          <button class="mini-btn" onclick="selectMrCommentsPreset('fix_and_ask')">选改+问产品</button>
          <button class="mini-btn" onclick="selectMrCommentsPreset('all')">全选</button>
          <button class="mini-btn" onclick="selectMrCommentsPreset('none')">全不选</button>
          ${cntWont > 0 ? `<button class="mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="batchReplyResolveMrComments(${t.id}, 'wontfix')" style="background:#f1f5f9;border-color:#94a3b8;color:#0f172a;">💬 批量回复并解决全部“不改”项 (${cntWont})</button>` : ''}
        </div>
      </div>
    ` : ''}
    <div class="form-field">
      <div class="row-between" style="margin-bottom:4px;">
        <label style="margin:0;">待处理评审评论（共 ${mwPending.length} 条；勾选要改代码项后一次性合并修复、只编译一次）：${state.mrDecFilter ? `<span style="color:var(--warn);"> 筛选中：显示 ${mwPending.filter(c => mrDecGroup(c) === state.mrDecFilter).length} 条，已勾选 ${mwPending.filter(c => isMrCommentChecked(c)).length} 条（含隐藏项）</span>` : ''}</label>
      </div>
      <div class="mr-comment-list">
        ${mwPending.map((c, idx) => {
          const nid = c.note_id;
          const tr = c.triage || null;
          const dec = tr?.decision || '';
          const meta = MR_DECISION_META[dec] || { label: '未核实', cls: 'mr-dec-none', cardCls: '' };
          const checked = isMrCommentChecked(c);
          const replyOpen = dec === 'wontfix' || Boolean(state.mrReplyOpen[nid]);
          const replyDraft = getMrReplyDraft(c, dec === 'wontfix' && tr?.summary ? `核实说明：${tr.summary}` : '');
          const resChecked = isMrReplyResolve(c);
          const hiddenByFilter = Boolean(state.mrDecFilter) && mrDecGroup(c) !== state.mrDecFilter;
          return `
            <div class="mr-comment-card ${meta.cardCls}" ${hiddenByFilter ? 'style="display:none;"' : ''}>
              <div class="mr-comment-head">
                <label class="mr-comment-meta" style="cursor:pointer;margin:0;font-weight:400;">
                  <input type="checkbox" class="mr-comment-cb" value="${nid}" ${checked ? 'checked' : ''} onchange="toggleMrCommentCheck(${nid}, this.checked)" />
                  <strong>#${idx + 1}</strong>
                  <span class="mr-dec-badge ${meta.cls}">${meta.label}</span>
                  <strong>${esc(c.author)}</strong>
                  <span class="muted-sm">[${esc(mrCommentLabel(c))} ${esc(c.mr_target)}]${c.file_path ? ' ' + esc(c.file_path) + (c.line ? ':' + c.line : '') : ''}</span>
                  ${tr?.duplicate_of ? `<span class="muted-sm" style="color:#b45309;">（与 ${esc(tr.duplicate_of)} 重复）</span>` : ''}
                </label>
                <div class="row" style="gap:4px;">
                  <button class="mini-btn" onclick="toggleMrReplyEditor(${nid})">${replyOpen ? '收起回复' : '💬 回复/归档'}</button>
                </div>
              </div>
              <div class="mr-comment-body">${esc(c.body)}</div>
              ${tr?.summary ? `<div class="mr-triage-summary"><strong>核实结论：</strong>${esc(tr.summary)}</div>` : ''}
              ${(dec === 'ask_product' || dec === 'partial_ask') && tr?.product_question ? `
                <div class="mr-ask-tip"><strong>❓ 待问产品：</strong>${esc(tr.product_question)}</div>
              ` : ''}
              ${replyOpen ? `
                <div class="mr-reply-box">
                  <div class="muted-sm" style="margin-bottom:4px;">给 GitLab MR 审核人的回复草稿（确认后发送）：</div>
                  <textarea id="mrReplyText_${nid}" rows="2" placeholder="填写给 MR 审核人的回复说明（如为什么维持现状/暂不修改）..." oninput="onMrReplyDraftInput(${nid}, this.value)">${esc(replyDraft)}</textarea>
                  <div class="row-between" style="margin-top:6px;flex-wrap:wrap;gap:6px;">
                    <label class="check-row" style="font-size:12px;margin:0;">
                      <input type="checkbox" id="mrReplyRes_${nid}" ${resChecked ? 'checked' : ''} onchange="onMrReplyResolveToggle(${nid}, this.checked)" /> 同时在 GitLab 标记 Resolved
                    </label>
                    <div class="row" style="gap:6px;">
                      <button class="mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="replyResolveSingleMrComment(${t.id}, ${nid}, {archiveOnly: true})">仅本地归档</button>
                      <button class="primary mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="replyResolveSingleMrComment(${t.id}, ${nid})">💬 回复并解决</button>
                    </div>
                  </div>
                </div>
              ` : ''}
            </div>
          `;
        }).join('')}
      </div>
    </div>
  ` : '<div class="hint">当前暂无待处理的新评审意见。</div>';

  // 2. MR 评审「问产品」与产品口径面板 HTML
  let mrPqaHtml = '';
  if (showMrPqaPanel) {
    const mrDraft = mrInq ? getEffectiveMrPqaDraft(mrInq) : null;
    const mrIsSent = mrInq && (mrInq.status === 'SENT_WAITING' || mrInq.status === 'REPLIED_DONE' || mrInq.status === 'REPLIED_UPDATING');
    const mrShowComp = mrInq && (!mrIsSent || state.mrPqaShowComposer);
    const mrPendingRep = mrInq?.pending_replies || [];
    const mrConfirmedRep = mrInq?.replies || [];
    const mrHitsHtml = (state.mrPqaSearchHits || []).length ? `
      <div class="pqa-search-hits" style="margin-top:6px;">
        ${state.mrPqaSearchHits.map((u, idx) => `
          <button class="pqa-hit-btn" onclick="pickMrPqaUser(${idx})">
            ${esc(u.name || u.user_id)}${u.title ? ' · ' + esc(u.title) : ''}${u.dept ? ' (' + esc(u.dept) + ')' : ''}${u.open_id ? ' ✓@' : ''}
          </button>
        `).join('')}
      </div>
    ` : '';

    mrPqaHtml = `
      <div class="mr-pqa-panel ${hasProductAnswers ? 'has-answers' : (!mrPqaMustOpen ? 'is-manual' : '')}">
        <div class="row-between" style="margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <strong>📋 MR 评审「问产品」与确认口径${cntAsk > 0 ? `（当前有 ${cntAsk} 条需问产品）` : ''}</strong>
          <div class="row" style="gap:6px;">
            <button class="mini-btn" ${state.mrPqaLoading ? 'disabled' : ''} onclick="prepareMrProductQA(${t.id}, false)">
              ${state.mrPqaLoading ? '处理中...' : (mrInq ? '重新提取待问项' : '一键提取待问清单 & 查产品同事')}
            </button>
            ${mwPending.length ? `<button class="mini-btn" ${state.mrPqaLoading ? 'disabled' : ''} onclick="prepareMrProductQA(${t.id}, true)">按已勾选评论生成提问</button>` : ''}
            ${!mrPqaMustOpen ? `<button type="button" class="mini-btn" onclick="state.mrPqaOpen=false;renderDetail()">收起</button>` : ''}
          </div>
        </div>
        ${mrInq ? `
          <div style="margin-bottom:8px;padding:8px 10px;border-radius:6px;background:#fff;border:1px solid #e2e8f0;font-size:12.5px;">
            ${mrIsSent ? `
              <div class="row-between" style="flex-wrap:wrap;gap:6px;margin-bottom:${mrShowComp ? '8px' : '0'};">
                <div>
                  <strong>钉钉已发：</strong>
                  ${mrInq.channel === 'group'
                    ? `专项群 <code>${esc(mrInq.group_name || mrInq.group_id)}</code>（@${esc(mrInq.product_name || '产品')}）`
                    : `私聊 <strong>${esc(mrInq.product_name || mrInq.product_user_id)}</strong>`}
                  <span class="muted-sm" style="margin-left:6px;">发送于 ${esc(mrInq.sent_at || '-')} · 上次拉取 ${esc(mrInq.last_polled_at || '尚未拉取')}</span>
                </div>
                <div class="row" style="gap:6px;">
                  <button class="mini-btn" onclick="state.mrPqaShowComposer=!state.mrPqaShowComposer;renderDetail()">${state.mrPqaShowComposer ? '收起追问' : '继续追问'}</button>
                  <button class="primary mini-btn" ${state.mrPqaLoading ? 'disabled' : ''} onclick="pollMrProductQA(${t.id})">${state.mrPqaLoading ? '拉取中...' : '🔄 立即拉取产品回复'}</button>
                </div>
              </div>
            ` : ''}
            ${mrPendingRep.length ? `
              <div class="pqa-pending-box" style="margin:6px 0;">
                <div style="font-weight:600;color:#92400e;margin-bottom:4px;">⚠️ 私聊收到 ${mrPendingRep.length} 条未引用消息，请勾选属于本单的回复：</div>
                ${mrPendingRep.map(r => `
                  <label class="check-row" style="font-weight:400;margin-bottom:4px;">
                    <input type="checkbox" class="mr-pqa-pending-cb" value="${esc(r.id)}" checked />
                    <span><strong>${esc(r.sender || '产品')}</strong> <span class="muted-sm">[${esc(r.time || '')}]</span>：${esc(r.content || '')}</span>
                  </label>
                `).join('')}
                <button class="success mini-btn" onclick="absorbMrProductReplies(${t.id})">✓ 确认并写入下方产品口径</button>
              </div>
            ` : ''}
            ${mrConfirmedRep.length ? `
              <div class="muted-sm" style="color:#166534;margin-top:4px;">
                ✅ 已收到 ${mrConfirmedRep.length} 条钉钉确认回复（已自动同步到下方口径框）
              </div>
            ` : ''}
            ${mrShowComp && mrDraft ? `
              <div style="margin-top:6px;">
                <div class="row" style="gap:8px;flex-wrap:wrap;margin-bottom:6px;align-items:center;">
                  <span>产品同事：<strong>${esc(mrDraft.product_name || '未识别')}</strong></span>
                  <input id="mrPqaSearchInput" type="text" value="${esc(state.mrPqaSearchQuery)}" placeholder="搜索钉钉同事姓名..." style="width:150px;padding:3px 7px;font-size:12px;" />
                  <button class="mini-btn" onclick="searchMrPqaUsers()">搜人</button>
                  <select style="padding:3px 6px;font-size:12px;" onchange="updateMrPqaField('channel', this.value);renderDetail()">
                    <option value="group" ${mrDraft.channel === 'group' ? 'selected' : ''}>${mrInq.group_id ? '复用任务专项群' : '建任务专项群'}</option>
                    <option value="dm" ${mrDraft.channel === 'dm' ? 'selected' : ''}>钉钉私聊</option>
                  </select>
                </div>
                ${mrHitsHtml}
                <textarea rows="4" style="width:100%;font-size:12px;padding:6px 8px;border:1px solid #cbd5e1;border-radius:5px;box-sizing:border-box;" oninput="updateMrPqaField('draft_content', this.value)">${esc(mrDraft.draft_content)}</textarea>
                <div class="row-between" style="margin-top:6px;">
                  <span class="muted-sm">${mrInq.group_id ? `将直接发送到已有专项群「${esc(mrInq.group_name || mrInq.group_id)}」` : '发送后后台每 5 分钟自动拉取产品回复并写入下方口径（不会打断原方案）'}</span>
                  <button class="primary mini-btn" ${state.mrPqaLoading ? 'disabled' : ''} onclick="sendMrProductQA(${t.id})">${state.mrPqaLoading ? '发送中...' : '📨 发送钉钉问产品'}</button>
                </div>
              </div>
            ` : ''}
          </div>
        ` : `<div class="hint" style="margin-bottom:8px;">可点右上角「一键提取待问清单」通过钉钉问产品并自动轮询回读，或口头/微信问完后直接把产品结论粘贴到下方口径框。</div>`}
        <div>
          <div class="row-between" style="margin-bottom:4px;">
            <label style="margin:0;font-size:12.5px;font-weight:600;">产品确认口径（钉钉回读自动填入，也支持手动粘贴；点「合并修复」时自动带入）：</label>
            <button class="mini-btn" onclick="saveMrProductAnswers(${t.id})">💾 保存口径</button>
          </div>
          <textarea id="mrProductAnswersInput" rows="3" style="width:100%;font-size:12.5px;padding:6px 8px;border:1px solid #cbd5e1;border-radius:5px;box-sizing:border-box;background:#fff;" placeholder="例如：产品确认：6. 交期+未超期不含无已发货货件的单；7. CANCELLED 货件不算已发货，需要排除..." oninput="onMrAnswersInput(this.value)">${esc(productAnswersVal)}</textarea>
          ${hasProductAnswers ? `<div class="muted-sm" style="color:#166534;margin-top:3px;">✓ 已就绪：勾选需要修改的评论（含原本需问产品的条目）后，点一次「合并修复」即可一并改完。</div>` : ''}
        </div>
      </div>
    `;
  } else {
    const mrPqaSummary = hasProductAnswers
      ? '已有产品口径'
      : (mrInq && (mrInq.status === 'REPLIED_DONE' || mrInq.status === 'REPLIED_UPDATING'))
        ? '已收到回复'
        : mrInq
          ? '有未发送的草稿'
          : '暂无';
    mrPqaHtml = `
      <div class="mr-pqa-collapsed" onclick="state.mrPqaOpen=true;renderDetail()">
        <span class="collapse-arrow">▸</span>
        <span>📋 问产品与确认口径</span>
        <span class="muted-sm">· ${esc(mrPqaSummary)}</span>
        <button type="button" class="mini-btn" style="margin-left:auto;">展开</button>
      </div>
    `;
  }

  // 3. 已修复待回复的 MR 评论面板（交付推送后出现）
  const fixedReplyHtml = fixedPendingReply.length ? `
    <div class="mr-fixed-panel">
      <div class="row-between" style="margin-bottom:8px;flex-wrap:wrap;gap:6px;">
        <strong style="color:#166534;">✅ 已修复并推送，待回复 GitLab 的评论（${fixedPendingReply.length} 条）</strong>
        <button class="success mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="batchReplyResolveMrComments(${t.id}, 'fixed')">✅ 一键批量回复并 Resolve 全部 (${fixedPendingReply.length})</button>
      </div>
      <div style="display:flex;flex-direction:column;gap:8px;">
        ${fixedPendingReply.map((c, idx) => {
          const nid = c.note_id;
          const draft = getMrReplyDraft(c, '已按评审意见修复，请复核。');
          const resChecked = isMrReplyResolve(c);
          return `
            <div class="mr-comment-card">
              <div class="mr-comment-head">
                <div class="mr-comment-meta">
                  <strong>#${idx + 1}</strong>
                  <strong>${esc(c.author)}</strong>
                  <span class="muted-sm">[${esc(mrCommentLabel(c))} ${esc(c.mr_target)}]${c.file_path ? ' ' + esc(c.file_path) + (c.line ? ':' + c.line : '') : ''}</span>
                  ${c.fix_commit_sha ? `<code>${esc(c.fix_commit_sha)}</code>` : ''}
                </div>
              </div>
              <div class="muted-sm" style="margin-top:3px;white-space:pre-wrap;max-height:56px;overflow:hidden;">原评论：${esc((c.body || '').slice(0, 180))}</div>
              <div class="mr-reply-box" style="margin-left:0;">
                <textarea id="mrReplyText_${nid}" rows="2" oninput="onMrReplyDraftInput(${nid}, this.value)">${esc(draft)}</textarea>
                <div class="row-between" style="margin-top:6px;flex-wrap:wrap;gap:6px;">
                  <label class="check-row" style="font-size:12px;margin:0;">
                    <input type="checkbox" id="mrReplyRes_${nid}" ${resChecked ? 'checked' : ''} onchange="onMrReplyResolveToggle(${nid}, this.checked)" /> 同时标记 Resolved
                  </label>
                  <div class="row" style="gap:6px;">
                    <button class="mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="replyResolveSingleMrComment(${t.id}, ${nid}, {archiveOnly: true})">已手动处理</button>
                    <button class="success mini-btn" ${state.mrReplyBusy ? 'disabled' : ''} onclick="replyResolveSingleMrComment(${t.id}, ${nid})">✓ 回复并解决</button>
                  </div>
                </div>
              </div>
            </div>
          `;
        }).join('')}
      </div>
    </div>
  ` : '';

  const triageCleanMd = stripMrTriageJsonBlock(art.mr_triage_md || '');
  const triageNeedsSync = Boolean(art.mr_triage_md) && mwPending.length > 0 && !hasAnyTriage;

  return `
    <div class="section-card" style="border-color:${mw?.escalated ? '#dc2626' : (mwPending.length ? '#d97706' : (fixedPendingReply.length ? '#16a34a' : '#cbd5e1'))};">
      <h4>
        <span>🔁 GitLab MR 评审意见闭环（核实分流 · 问产品 · 回复解决 · 合并修复）</span>
        <div class="row" style="gap:6px;flex-wrap:wrap;">
          ${triageNeedsSync ? `<button class="mini-btn" onclick="syncMrWatchTriage(${t.id})">同步解析核实结论</button>` : ''}
          <button class="mini-btn" ${t.is_running ? 'disabled' : ''} onclick="pollMrWatch(${t.id})">立即拉取评审评论</button>
          <button class="mini-btn" onclick="toggleMrWatch(${t.id}, ${mw?.enabled ? 'false' : 'true'})">${mw?.enabled ? '暂停监听' : '开启监听'}</button>
          <button class="mini-btn" onclick="switchTab('release')" title="前往 11.上线 阶段核验生产 SQL、转正 Master MR，全部合并后通知并按需提单">前往 11.上线 →</button>
        </div>
      </h4>
      <div class="hint" style="margin-bottom:8px;">
        监听状态：<strong>${mw?.enabled ? '运行中' : '已暂停/未登记'}</strong>
        · 已修复轮次：<code>${mw?.fix_rounds || 0} / ${mwMaxRetries}</code>
        · 上次拉取：<code>${esc(mw?.last_polled_at || '尚未拉取')}</code>
        ${mw?.waiting_quiet_sec ? ` · <span style="color:#b45309;">等待评审结束，静默期满后随下次轮询处理</span>` : ''}
      </div>
      ${mwMrs.length ? renderWatchedMrs(mw) : '<div class="hint" style="margin-bottom:8px;">尚未登记 open MR，可点右上角「立即拉取评审评论」按各仓任务分支发现。</div>'}
      ${mw?.escalated ? `
        <div class="err-banner" style="margin-bottom:8px;">
          <strong>🛑 已触发熔断升级叫人：</strong>${esc(mw.escalate_reason || '超过重试次数或超时上限')}
        </div>
      ` : ''}
      ${mw?.error_message ? `<div class="hint" style="color:var(--danger);margin-bottom:8px;">拉取告警：${esc(mw.error_message)}</div>` : ''}
      ${pendingListHtml}
      ${mrPqaHtml}
      ${mwPending.length ? `
        <div class="mr-ctx-chips">
          ${hasAnyTriage ? '<span class="mr-ctx-chip">✓ 修复时自动带入所选评论的核实结论</span>' : ''}
          ${hasProductAnswers ? '<span class="mr-ctx-chip">✓ 修复时自动带入产品确认口径</span>' : ''}
          ${cntAsk > 0 && !hasProductAnswers ? `<span class="mr-ctx-chip warn">⚠️ 还有 ${cntAsk} 条需问产品，建议问完填好上方口径后再勾选一起合并修复（只编译一次）</span>` : ''}
        </div>
        <div class="form-field">
          ${renderReplyComposer({
            taskId: t.id,
            slotKey: 'mrWatchFix',
            inputId: 'mrWatchExtraNote',
            rows: 2,
            placeholder: '可选：给核实/修复代理的额外补充说明（支持 Ctrl+V 粘贴截图 / 拖拽图片）...',
            disabled: Boolean(t.is_running),
            hintText: '核实结论与产品确认口径已自动带入，这里只填额外补充即可',
          })}
        </div>
        <div class="row" style="flex-wrap:wrap;gap:12px;margin-bottom:8px;">
          <label class="check-row"><input type="checkbox" id="chkMrWatchFresh" checked /> 开新会话修复（Fresh Context）</label>
          <label class="muted-sm" style="display:inline-flex;align-items:center;gap:6px;">
            本轮自测模式：
            <select id="selMrWatchSelftestMode" style="width:auto;padding:3px 8px;">
              <option value="auto_local" ${t.selftest_mode === 'auto_local' ? 'selected' : ''}>auto_local（自动起服务联调）</option>
              <option value="unit_only" ${selftestUnresolved(t) ? 'disabled' : ''} ${t.selftest_mode === 'unit_only' ? 'selected' : ''}>unit_only（仅跑编译单测，小改推荐）</option>
              <option value="manual_local" ${t.selftest_mode === 'manual_local' ? 'selected' : ''}>manual_local（人工自测）</option>
            </select>
          </label>
          ${mw?.escalated ? `<label class="check-row" style="color:var(--danger);"><input type="checkbox" id="chkMrWatchOverride" /> 人工确认解除熔断再修一轮</label>` : ''}
        </div>
        <div id="mrWatchRetest">${mrRetestHtml(t, mw)}</div>
        <div class="row" style="flex-wrap:wrap;gap:8px;">
          <button class="secondary" ${t.is_running ? 'disabled' : ''} onclick="triggerMrWatchTriage(${t.id})">🔍 AI 只读核实选中评论（不改代码）</button>
          <button class="primary" ${t.is_running ? 'disabled' : ''} onclick="triggerMrWatchFix(${t.id})">🔧 合并修复选中评论（修完停在闸门 B，绝不自动 push）</button>
        </div>
      ` : ''}
      ${fixedReplyHtml}
      ${triageCleanMd && mw?.triage_report_ids?.length !== 0 ? `
        <details style="margin-top:12px;padding:8px 12px;border:1px solid #cbd5e1;border-radius:8px;background:#f8fafc;" ${hasAnyTriage ? '' : 'open'}>
          <summary style="cursor:pointer;font-weight:600;display:flex;justify-content:space-between;align-items:center;">
            <span>🔍 最近一批 AI 只读核实报告（mr-triage.md）</span>
            <a href="/api/tasks/${t.id}/docs/mr_triage" target="_blank" class="muted-sm" onclick="event.stopPropagation()">独立阅读页 ↗</a>
          </summary>
          <div class="md-body" style="margin-top:8px;">${renderMarkdown(triageCleanMd)}</div>
        </details>
      ` : ''}
      ${archivedHandled.length ? `
        <details style="margin-top:8px;padding:7px 12px;border:1px solid #e2e8f0;border-radius:8px;background:#f8fafc;">
          <summary style="cursor:pointer;font-size:12.5px;color:#475569;">📦 已处理/已回复历史评论（${archivedHandled.length} 条）</summary>
          <div style="margin-top:6px;display:flex;flex-direction:column;gap:6px;font-size:12px;">
            ${archivedHandled.slice().reverse().map(c => {
              const stLabel = c.resolution_status === 'wontfix_replied'
                ? '💬 已回复不改'
                : (c.resolution_status === 'fixed_replied'
                  ? '✅ 已修并回复'
                  : (c.resolution_status === 'fixing' ? '🔧 修复中' : '📦 已归档'));
              return `
                <div style="padding:5px 8px;background:#fff;border:1px solid #e2e8f0;border-radius:5px;">
                  <div><strong>${stLabel}${c.resolved ? ' · Resolved' : ''}</strong> · ${esc(c.author)} <span class="muted-sm">[${esc(mrCommentLabel(c))}]</span></div>
                  <div class="muted-sm" style="margin-top:2px;">原评：${esc((c.body || '').slice(0, 120))}</div>
                  ${c.reply_body ? `<div style="color:#166534;margin-top:2px;">回复：${esc(c.reply_body)}</div>` : ''}
                </div>
              `;
            }).join('')}
          </div>
        </details>
      ` : ''}
    </div>
  `;
}

const BUDGET_STAGE_ORDER = ['clarify', 'analyze', 'implement', 'review', 'selftest', 'draft_mr'];

function isIncompatibleModelForEngine(eng, modelStr) {
  const s = (modelStr || '').trim();
  if (!s || eng === 'agy') return false;
  return /^Gemini\b/i.test(s) || /\s+\((?:None|Low|Medium|High|XHigh|Max|Carbon|Neon|Helium|Hydrogen)\)\s*$/i.test(s);
}

function agyModelHasEmbeddedEffort(modelVal) {
  const s = (modelVal || '').trim();
  if (!s) return false;
  return /(?:-(?:none|low|medium|high|xhigh|max)|\(\s*(?:none|low|medium|high|xhigh|max)\s*\))$/i.test(s);
}

function findCatalogModel(eng, modelVal) {
  const s = (modelVal || '').trim();
  if (!s) return null;
  const low = s.toLowerCase();
  const list = state.engineModels?.[eng]?.models || [];
  return list.find(m =>
    m.id === s
    || m.name === s
    || (m.id && m.id.toLowerCase() === low)
    || (m.name && m.name.toLowerCase() === low)
  ) || null;
}

function initBudgetModalDrafts(sMap) {
  const drafts = {};
  BUDGET_STAGE_ORDER.forEach(st => {
    const info = sMap[st] || {};
    const defEng = info.default_engine || 'claude';
    const curEng = info.engine || defEng;
    drafts[st] = {
      [defEng]: {
        model: info.default_model || '',
        effort: info.default_effort || '',
      },
    };
    if (!isIncompatibleModelForEngine(curEng, info.model || '')) {
      drafts[st][curEng] = {
        model: info.model || '',
        effort: info.effort || '',
      };
    }
  });
  state.budgetModalDrafts = drafts;
}

function rememberBudgetStageEngineChoice(st) {
  const eng = document.getElementById(`bg_stage_eng_${st}`)?.value || 'claude';
  const mod = (document.getElementById(`bg_stage_mod_${st}`)?.value || '').trim();
  const effEl = document.getElementById(`bg_stage_eff_${st}`);
  const eff = effEl ? (effEl.dataset.inited === '1' ? (effEl.dataset.cur ?? '') : (effEl.value || '')) : '';
  if (!state.budgetModalDrafts) state.budgetModalDrafts = {};
  if (!state.budgetModalDrafts[st]) state.budgetModalDrafts[st] = {};
  if (!isIncompatibleModelForEngine(eng, mod)) {
    state.budgetModalDrafts[st][eng] = { model: mod, effort: eff };
  }
}

function getActiveBudgetStageMap() {
  return state.budgetModalInfoMap || state.selectedDetail?.budget?.stage_budgets || {};
}

function refreshBudgetRowOverriddenTag(st) {
  const tag = document.getElementById(`bg_stage_ov_tag_${st}`);
  if (!tag) return;
  const info = getActiveBudgetStageMap()[st] || {};
  const eng = document.getElementById(`bg_stage_eng_${st}`)?.value || 'claude';
  const mod = (document.getElementById(`bg_stage_mod_${st}`)?.value || '').trim();
  const effEl = document.getElementById(`bg_stage_eff_${st}`);
  const eff = effEl ? (effEl.dataset.inited === '1' ? (effEl.dataset.cur ?? '') : (effEl.dataset.cur || '')) : '';
  const usd = Number(document.getElementById(`bg_stage_usd_${st}`)?.value ?? 0);
  const tc = Number(document.getElementById(`bg_stage_tools_${st}`)?.value ?? 0);
  const isOv = (
    eng !== (info.default_engine || 'claude')
    || mod !== (info.default_model || '')
    || eff !== (info.default_effort || '')
    || (Number.isFinite(usd) && Math.abs(usd - Number(info.default_usd || 0)) > 1e-6)
    || (Number.isFinite(tc) && Math.floor(tc) !== Number(info.default_tool_calls || 0))
  );
  tag.style.display = isOv ? 'inline-block' : 'none';
}

function closeAllBudgetModelMenus(exceptStage) {
  document.querySelectorAll('.model-combo-menu.open').forEach(el => {
    if (exceptStage && el.id === `bg_stage_menu_${exceptStage}`) return;
    el.classList.remove('open', 'drop-up');
  });
}

function renderBudgetModelMenu(st) {
  const menu = document.getElementById(`bg_stage_menu_${st}`);
  if (!menu) return;
  const eng = document.getElementById(`bg_stage_eng_${st}`)?.value || 'claude';
  const curMod = (document.getElementById(`bg_stage_mod_${st}`)?.value || '').trim();
  const info = getActiveBudgetStageMap()[st] || {};
  const defEng = info.default_engine || 'claude';
  const defModLabel = (eng === defEng && info.default_model)
    ? `默认：${info.default_model}`
    : '留空：按引擎默认模型';
  const models = state.engineModels?.[eng]?.models || [];
  let html = `
    <div class="model-combo-item ${curMod === '' ? 'active' : ''}" data-stage="${esc(st)}" data-model-id="">
      <span class="mci-id">（${esc(defModLabel)}）</span>
    </div>
  `;
  if (!models.length) {
    html += `<div class="muted-sm" style="padding:5px 8px;">当前引擎暂无候选列表，可直接手填模型名</div>`;
  } else {
    html += models.map(m => {
      const low = curMod.toLowerCase();
      const active = (
        curMod === m.id
        || (m.name && curMod === m.name)
        || (curMod && m.id && m.id.toLowerCase() === low)
        || (curMod && m.name && m.name.toLowerCase() === low)
      );
      const showSub = m.name && m.name !== m.id;
      return `
        <div class="model-combo-item ${active ? 'active' : ''}" data-stage="${esc(st)}" data-model-id="${esc(m.id)}">
          <span class="mci-id">${esc(m.id)}</span>
          ${showSub ? `<span class="mci-sub">${esc(m.name)}</span>` : ''}
        </div>
      `;
    }).join('');
  }
  menu.innerHTML = html;
}

function toggleBudgetModelMenu(ev, st) {
  if (ev) ev.stopPropagation();
  const menu = document.getElementById(`bg_stage_menu_${st}`);
  if (!menu) return;
  const willOpen = !menu.classList.contains('open');
  closeAllBudgetModelMenus(st);
  if (!willOpen) {
    menu.classList.remove('open', 'drop-up');
    return;
  }
  renderBudgetModelMenu(st);
  const combo = document.getElementById(`bg_stage_combo_${st}`);
  const modal = document.querySelector('#budgetModal .modal');
  if (combo && modal) {
    const cRect = combo.getBoundingClientRect();
    const mRect = modal.getBoundingClientRect();
    if (mRect.bottom - cRect.bottom < 210 && cRect.top - mRect.top > 180) {
      menu.classList.add('drop-up');
    } else {
      menu.classList.remove('drop-up');
    }
  }
  menu.classList.add('open');
}

function pickBudgetModelOption(st, modelId) {
  const modInput = document.getElementById(`bg_stage_mod_${st}`);
  if (modInput) modInput.value = modelId || '';
  closeAllBudgetModelMenus();
  onBudgetStageModelChange(st);
}

function onBudgetStageModelInput(st) {
  const menu = document.getElementById(`bg_stage_menu_${st}`);
  if (menu && menu.classList.contains('open')) {
    renderBudgetModelMenu(st);
  }
  refreshBudgetRowModelOptions(st, false, true);
  rememberBudgetStageEngineChoice(st);
}

function onBudgetStageModelChange(st) {
  refreshBudgetRowModelOptions(st, false, true);
  rememberBudgetStageEngineChoice(st);
}

function onBudgetStageEffortChange(st) {
  const sel = document.getElementById(`bg_stage_eff_${st}`);
  if (sel) {
    sel.dataset.cur = sel.value || '';
    sel.dataset.inited = '1';
  }
  rememberBudgetStageEngineChoice(st);
  refreshBudgetRowOverriddenTag(st);
}

function renderBudgetModalCore({ mode, taskId, title, budget, sMap, bannerHtml }) {
  state.budgetModalMode = mode;
  state.budgetTaskId = taskId;
  state.budgetModalInfoMap = sMap;
  initBudgetModalDrafts(sMap);
  const titleEl = document.getElementById('budgetModalTitle');
  if (titleEl) titleEl.textContent = title;
  const isGlobal = mode === 'global';
  const resetYamlBtn = document.getElementById('btnResetGlobalYaml');
  if (resetYamlBtn) resetYamlBtn.style.display = isGlobal ? 'inline-block' : 'none';
  const submitBtn = document.getElementById('btnSubmitBudgetModal');
  if (submitBtn) submitBtn.textContent = isGlobal ? '保存为全局默认（热生效）' : '保存引擎与预算（即时生效）';
  const ovLabel = isGlobal ? '已覆盖' : '已定制';
  const baseTag = isGlobal ? '基线 ' : '默认 ';

  const rowsHtml = BUDGET_STAGE_ORDER.map(st => {
    const meta = STEP_MAP[st] || { label: st, desc: '' };
    const info = sMap[st] || {
      engine: 'claude',
      model: '',
      default_engine: 'claude',
      default_model: '',
      limit_usd: 0,
      default_usd: 0,
      max_tool_calls: 0,
      default_tool_calls: 0,
      overridden: false,
    };
    const curEng = info.engine || 'claude';
    const initMod = isIncompatibleModelForEngine(curEng, info.model || '') ? '' : (info.model || '');
    const engOpts = ['claude', 'agy', 'codex', 'mock']
      .map(e => `<option value="${e}" ${curEng === e ? 'selected' : ''}>${e}</option>`)
      .join('');
    return `
      <tr title="${esc(meta.desc)}">
        <td>
          <strong>${esc(meta.label)}</strong> <code>${esc(st)}</code>
          <span id="bg_stage_ov_tag_${esc(st)}" class="pqa-src-tag" style="margin-left:4px;display:${info.overridden ? 'inline-block' : 'none'};">${ovLabel}</span>
        </td>
        <td>
          <select id="bg_stage_eng_${esc(st)}" style="width:98px;" onchange="refreshBudgetRowModelOptions('${esc(st)}', true)">${engOpts}</select>
          <div class="muted-sm">${baseTag}${esc(info.default_engine || 'claude')}</div>
        </td>
        <td>
          <div class="model-combo" id="bg_stage_combo_${esc(st)}">
            <input type="text" id="bg_stage_mod_${esc(st)}" value="${esc(initMod)}" placeholder="留空按默认（可下拉/手填）" autocomplete="off"
              oninput="onBudgetStageModelInput('${esc(st)}')" onchange="onBudgetStageModelChange('${esc(st)}')" />
            <button type="button" class="model-combo-btn" tabindex="-1" title="展开当前引擎全部可选模型" onclick="toggleBudgetModelMenu(event, '${esc(st)}')">▼</button>
            <div class="model-combo-menu" id="bg_stage_menu_${esc(st)}"></div>
          </div>
          <div class="muted-sm" id="bg_stage_mod_hint_${esc(st)}">${info.default_model ? baseTag + esc(info.default_model) : '默认模型'}</div>
        </td>
        <td>
          <select id="bg_stage_eff_${esc(st)}" data-cur="${esc(info.effort || '')}" data-inited="0" style="width:92px;" onchange="onBudgetStageEffortChange('${esc(st)}')"></select>
          <div class="muted-sm" id="bg_stage_eff_hint_${esc(st)}">${info.default_effort ? baseTag + esc(info.default_effort) : 'CLI 默认'}</div>
        </td>
        <td>
          <input type="number" step="0.5" min="0" id="bg_stage_usd_${esc(st)}" value="${Number(info.limit_usd || 0)}" style="width:82px;" oninput="refreshBudgetRowOverriddenTag('${esc(st)}')" />
          <div class="muted-sm">${baseTag}${info.default_usd > 0 ? '$' + Number(info.default_usd).toFixed(2) : '不限'}</div>
        </td>
        <td>
          <input type="number" step="10" min="0" id="bg_stage_tools_${esc(st)}" value="${Number(info.max_tool_calls || 0)}" style="width:78px;" oninput="refreshBudgetRowOverriddenTag('${esc(st)}')" />
          <div class="muted-sm">${baseTag}${info.default_tool_calls > 0 ? info.default_tool_calls + '次' : '不限'}</div>
        </td>
      </tr>
    `;
  }).join('');

  const summaryTitle = isGlobal
    ? '全局默认单任务累计总预算上限（USD，填 0 表示不限）'
    : '本任务累计总预算上限（USD，填 0 表示不限）';
  const summarySub = isGlobal
    ? `config.yaml 基线 $${Number(budget.default_limit_usd || 0).toFixed(2)}${budget.updated_at ? ' · 上次修改 ' + esc(budget.updated_at) : ''}`
    : `当前累计已花 $${Number(budget.spent_usd || 0).toFixed(3)} · 全局默认 $${Number(budget.default_limit_usd || 0).toFixed(2)}`;

  document.getElementById('budgetModalBody').innerHTML = `
    <div class="budget-summary-bar">
      <div>
        <div><strong>${summaryTitle}</strong></div>
        <div class="muted-sm">${summarySub}</div>
      </div>
      <div class="row" style="gap:6px;">
        <input type="number" step="1" min="0" id="bg_total_usd" value="${Number(budget.limit_usd || 0)}" style="width:110px;border:1px solid #cbd5e1;border-radius:6px;padding:6px 8px;font-family:var(--mono);" />
        <span class="muted-sm">USD</span>
      </div>
    </div>
    ${bannerHtml}
    <table class="budget-table">
      <thead>
        <tr>
          <th>阶段</th>
          <th>AI 引擎</th>
          <th>模型名（可选）</th>
          <th>思考强度</th>
          <th>单轮费用 (USD)</th>
          <th>工具上限 (次)</th>
        </tr>
      </thead>
      <tbody>${rowsHtml}</tbody>
    </table>
    <div class="muted-sm" id="bgEngineModelsHint" style="margin-top:6px;">正在从各引擎 CLI 拉取可选模型...</div>
  `;
  openModal('budgetModal');
  BUDGET_STAGE_ORDER.forEach(st => refreshBudgetRowModelOptions(st, false));
  loadEngineModelsForBudgetModal(false);
}

function openBudgetModal(taskId) {
  const d = state.selectedDetail;
  const t = d?.task;
  const budget = d?.budget || { spent_usd: 0, limit_usd: 0, default_limit_usd: 8, stage_budgets: {} };
  const sMap = budget.stage_budgets || {};
  renderBudgetModalCore({
    mode: 'task',
    taskId,
    title: t ? `调整 AI 引擎与预算 · #${t.zentao_id}` : `调整 AI 引擎与预算 · 任务 #${taskId}`,
    budget,
    sMap,
    bannerHtml: `
      <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
        <span style="font-size:12.5px;color:var(--muted);">
          仅对<strong>当前任务</strong>生效（跨引擎切换会自动清该阶段旧会话 ID，防 <code>--resume</code> 冲突）·
          <a href="javascript:void(0)" onclick="openGlobalEngineModal()">管理全局默认 ↗</a>
        </span>
        <div class="row" style="gap:5px;">
          <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('claude')">全切 claude</button>
          <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('agy')">全切 agy</button>
          <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('codex')">全切 codex</button>
          <button type="button" class="mini-btn" onclick="resetBudgetModalDefaultEngines()">恢复默认引擎</button>
        </div>
      </div>
    `,
  });
}

async function openGlobalEngineModal() {
  try {
    const snap = await api('/api/settings/engines');
    renderBudgetModalCore({
      mode: 'global',
      taskId: null,
      title: '⚙️ 全局默认引擎、模型与预算',
      budget: snap,
      sMap: snap.stages || {},
      bannerHtml: `
        <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
          <span style="font-size:12.5px;color:var(--muted);">
            <strong>即时热生效、免重启</strong>（存 SQLite，不动 <code>config.yaml</code>）；对新任务及未单独覆盖的存量任务生效，已定制任务不受影响。
          </span>
          <div class="row" style="gap:5px;">
            <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('claude')">全切 claude</button>
            <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('agy')">全切 agy</button>
            <button type="button" class="mini-btn" onclick="setBudgetModalAllEngine('codex')">全切 codex</button>
            <button type="button" class="mini-btn" onclick="resetBudgetModalDefaultEngines()">填入基线</button>
          </div>
        </div>
      `,
    });
  } catch (e) {
    alert('加载全局引擎配置失败：' + e.message);
  }
}

async function resetGlobalEngineDefaults() {
  if (!confirm('确认清除页面保存的全局覆盖，恢复为 config.yaml 的默认引擎、模型与预算？')) return;
  try {
    await api('/api/settings/engines', { method: 'DELETE' });
    closeModal('budgetModal');
    toast('已恢复为 config.yaml 全局默认配置（即时生效）');
    try { state.health = await api('/api/health'); } catch (_) {}
    if (state.selectedTaskId) await reloadSelectedDetail(true);
  } catch (e) {
    alert('恢复失败：' + e.message);
  }
}

async function loadEngineModelsForBudgetModal(refresh) {
  const hint = document.getElementById('bgEngineModelsHint');
  try {
    state.engineModels = await api(`/api/engines/models${refresh ? '?refresh=true' : ''}`);
    BUDGET_STAGE_ORDER.forEach(st => refreshBudgetRowModelOptions(st, false));
    if (hint) {
      const errs = ['agy', 'codex'].map(e => state.engineModels?.[e]?.error).filter(Boolean);
      hint.innerHTML = `模型列表拉取于 ${esc(state.engineModels?.fetched_at || '-')}（claude 无列表命令，仅内置别名，可手填完整模型名）`
        + ` <a href="javascript:void(0)" onclick="loadEngineModelsForBudgetModal(true)">重新拉取</a>`
        + (errs.length ? `<div style="color:var(--warn);">${esc(errs.join('；'))}</div>` : '');
    }
  } catch (e) {
    if (hint) hint.textContent = '模型列表拉取失败（仍可手填）：' + e.message;
  }
}

function resolveEngineSwitchModel(st, newEngine) {
  const info = state.selectedDetail?.budget?.stage_budgets?.[st] || {};
  if (info.engine === newEngine && info.model && !isIncompatibleModelForEngine(newEngine, info.model)) {
    return info.model;
  }
  const defEng = info.default_engine || 'claude';
  return newEngine === defEng ? (info.default_model || '') : '';
}

function onGateAEngineChange() {
  const eng = document.getElementById('gateAImplEngine')?.value || 'claude';
  const mod = document.getElementById('gateAImplModel');
  if (mod) mod.value = resolveEngineSwitchModel('implement', eng);
}

function refreshBudgetRowModelOptions(st, engineChanged, modelChanged) {
  const eng = document.getElementById(`bg_stage_eng_${st}`)?.value || 'claude';
  const info = getActiveBudgetStageMap()[st] || {};
  const defEng = info.default_engine || 'claude';
  const isDefaultEng = eng === defEng;
  const usd = document.getElementById(`bg_stage_usd_${st}`);
  if (usd) {
    usd.disabled = eng === 'codex';
    usd.title = eng === 'codex' ? 'Codex 仅上报 token 用量，无法按美元熔断。可设置工具次数上限。' : '';
    usd.nextElementSibling.textContent = eng === 'codex'
      ? '仅统计 token'
      : (state.budgetModalMode === 'global' ? '基线 ' : '默认 ') + (info.default_usd > 0 ? '$' + Number(info.default_usd).toFixed(2) : '不限');
  }
  const savedDraft = state.budgetModalDrafts?.[st]?.[eng];
  const modInput = document.getElementById(`bg_stage_mod_${st}`);
  if (engineChanged) {
    closeAllBudgetModelMenus();
    if (modInput) {
      modInput.value = savedDraft ? (savedDraft.model || '') : (isDefaultEng ? (info.default_model || '') : '');
    }
  }
  const curMod = (modInput?.value || '').trim();
  const matchedModel = findCatalogModel(eng, curMod);
  const cat = state.engineModels?.[eng] || { models: [], efforts: [] };
  const hasLiveCatalog = (eng === 'agy' || eng === 'codex') && Array.isArray(cat.models) && cat.models.length > 0 && !cat.error;

  const modHint = document.getElementById(`bg_stage_mod_hint_${st}`);
  if (modHint) {
    if (curMod && hasLiveCatalog && !matchedModel) {
      modHint.innerHTML = `<span style="color:var(--danger);font-weight:600;">⚠ 当前 ${esc(eng)} CLI 未识别此模型，建议下拉重选</span>`;
    } else if (curMod && matchedModel && matchedModel.id && matchedModel.id !== curMod) {
      modHint.textContent = `运行时自动对齐为稳定 ID：${matchedModel.id}`;
    } else if (!curMod && isDefaultEng && info.default_model && hasLiveCatalog && !findCatalogModel(eng, info.default_model)) {
      modHint.innerHTML = `<span style="color:var(--danger);font-weight:600;">⚠ 默认模型 ${esc(info.default_model)} 未被当前 CLI 识别</span>`;
    } else {
      modHint.textContent = (isDefaultEng && info.default_model) ? ('默认 ' + info.default_model) : '默认模型';
    }
  }

  const menu = document.getElementById(`bg_stage_menu_${st}`);
  if (menu && menu.classList.contains('open')) {
    renderBudgetModelMenu(st);
  }

  const supportedLevels = (matchedModel?.efforts && matchedModel.efforts.length)
    ? [...matchedModel.efforts]
    : [...(cat.efforts || [])];

  const sel = document.getElementById(`bg_stage_eff_${st}`);
  if (sel) {
    let cur = '';
    if (engineChanged) {
      cur = savedDraft ? (savedDraft.effort || '') : (isDefaultEng ? (info.default_effort || '') : '');
      if (eng === 'agy' && agyModelHasEmbeddedEffort(curMod) && !savedDraft?.effort) {
        cur = '';
      }
    } else if (sel.dataset.inited === '1') {
      cur = sel.dataset.cur ?? '';
    } else {
      cur = sel.dataset.cur || '';
    }
    if (modelChanged) {
      if (eng === 'agy' && agyModelHasEmbeddedEffort(curMod)) {
        cur = '';
      } else if (cur && supportedLevels.length && !supportedLevels.includes(cur)) {
        cur = '';
      }
    }
    const levels = [...supportedLevels];
    if (cur && !levels.includes(cur)) levels.push(cur);
    sel.innerHTML = `<option value="">默认</option>` + levels
      .map(lv => `<option value="${esc(lv)}" ${lv === cur ? 'selected' : ''}>${esc(lv)}</option>`)
      .join('');
    sel.value = cur;
    sel.dataset.cur = cur;
    sel.dataset.inited = '1';
  }

  const effHint = document.getElementById(`bg_stage_eff_hint_${st}`);
  if (effHint) {
    if (eng === 'agy' && agyModelHasEmbeddedEffort(curMod)) {
      effHint.textContent = '模型自带强度';
    } else if (isDefaultEng && info.default_effort) {
      effHint.textContent = '默认 ' + info.default_effort;
    } else if (matchedModel?.default_effort) {
      effHint.textContent = '默认 ' + matchedModel.default_effort;
    } else {
      effHint.textContent = 'CLI 默认';
    }
  }

  if (engineChanged) {
    rememberBudgetStageEngineChoice(st);
  }
  refreshBudgetRowOverriddenTag(st);
}

function setBudgetModalAllEngine(engineName) {
  closeAllBudgetModelMenus();
  BUDGET_STAGE_ORDER.forEach(st => {
    const sel = document.getElementById(`bg_stage_eng_${st}`);
    if (sel) sel.value = engineName;
    refreshBudgetRowModelOptions(st, true);
  });
}

function resetBudgetModalDefaultEngines() {
  closeAllBudgetModelMenus();
  const sMap = getActiveBudgetStageMap();
  state.budgetModalDrafts = {};
  BUDGET_STAGE_ORDER.forEach(st => {
    const info = sMap[st] || {};
    const defEng = info.default_engine || 'claude';
    const defMod = info.default_model || '';
    const defEff = info.default_effort || '';
    state.budgetModalDrafts[st] = { [defEng]: { model: defMod, effort: defEff } };
    const sel = document.getElementById(`bg_stage_eng_${st}`);
    const mod = document.getElementById(`bg_stage_mod_${st}`);
    if (sel) sel.value = defEng;
    if (mod) mod.value = defMod;
    const eff = document.getElementById(`bg_stage_eff_${st}`);
    if (eff) {
      eff.dataset.cur = defEff;
      eff.dataset.inited = '1';
    }
    refreshBudgetRowModelOptions(st, false);
  });
}

function setBudgetModalAllUnlimited() {
  const totalEl = document.getElementById('bg_total_usd');
  if (totalEl) totalEl.value = '0';
  BUDGET_STAGE_ORDER.forEach(st => {
    const u = document.getElementById(`bg_stage_usd_${st}`);
    const tc = document.getElementById(`bg_stage_tools_${st}`);
    if (u) u.value = '0';
    if (tc) tc.value = '0';
    refreshBudgetRowOverriddenTag(st);
  });
}

async function submitBudgetModal() {
  const isGlobal = state.budgetModalMode === 'global';
  const taskId = state.budgetTaskId;
  if (!isGlobal && !taskId) return;
  const totalVal = Number(document.getElementById('bg_total_usd')?.value ?? 0);
  if (!Number.isFinite(totalVal) || totalVal < 0) {
    alert('总预算必须为大于等于 0 的数字（0 表示不限）');
    return;
  }
  const stage_budgets = {};
  const stage_tool_calls = {};
  const stage_engines = {};
  const globalStages = {};
  for (const st of BUDGET_STAGE_ORDER) {
    const u = Number(document.getElementById(`bg_stage_usd_${st}`)?.value ?? 0);
    const tc = Number(document.getElementById(`bg_stage_tools_${st}`)?.value ?? 0);
    if (!Number.isFinite(u) || u < 0 || !Number.isFinite(tc) || tc < 0) {
      alert(`阶段 ${st} 的数值不合法`);
      return;
    }
    stage_budgets[st] = u;
    stage_tool_calls[st] = Math.floor(tc);
    const eng = document.getElementById(`bg_stage_eng_${st}`)?.value;
    const mod = (document.getElementById(`bg_stage_mod_${st}`)?.value || '').trim();
    const effort = document.getElementById(`bg_stage_eff_${st}`)?.value || '';
    if (eng) {
      stage_engines[st] = { engine: eng, model: mod, effort };
      globalStages[st] = {
        engine: eng,
        model: mod,
        effort,
        max_budget_usd: u,
        max_tool_calls: Math.floor(tc),
      };
    }
  }
  try {
    if (isGlobal) {
      const res = await api('/api/settings/engines', {
        method: 'PUT',
        body: JSON.stringify({
          max_task_cost_usd: totalVal,
          stages: globalStages,
        }),
      });
      closeModal('budgetModal');
      const normTip = (res.normalized_models && res.normalized_models.length)
        ? `（已自动对齐稳定 ID：${res.normalized_models.join('；')}）`
        : '';
      toast('已保存全局默认引擎与预算（即时热生效，免重启）' + normTip);
      try { state.health = await api('/api/health'); } catch (_) {}
      if (state.selectedTaskId) await reloadSelectedDetail(true);
    } else {
      await api(`/api/tasks/${taskId}/budget`, {
        method: 'POST',
        body: JSON.stringify({
          max_task_cost_usd: totalVal,
          stage_budgets,
          stage_tool_calls,
          stage_engines,
        }),
      });
      closeModal('budgetModal');
      toast('已保存本任务 AI 引擎与预算配置（下一次执行即刻生效）');
      await reloadSelectedDetail(true);
    }
  } catch (e) {
    alert('保存失败：' + e.message);
  }
}

// 保留兼容入口
function raiseBudgetPrompt(taskId) {
  openBudgetModal(taskId);
}

function readDraftForm() {
  const form = {
    mr_title: document.getElementById('draftMrTitle')?.value || '',
    commit_message: document.getElementById('draftCommitMsg')?.value || '',
    mr_description: document.getElementById('draftMrDesc')?.value || '',
    zentao_note: document.getElementById('draftZentaoNote')?.value || '',
  };
  const replyEls = Array.from(document.querySelectorAll('.gate-mr-reply-ta'));
  if (replyEls.length) {
    const replies = {};
    replyEls.forEach(el => {
      const nid = el.getAttribute('data-note-id');
      if (nid) replies[nid] = el.value || '';
    });
    form.mr_comment_replies = replies;
  }
  return form;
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
  const autoReplyEl = document.getElementById('chkAutoReplyMr');
  const auto_reply_mr_comments = autoReplyEl ? !!autoReplyEl.checked : true;
  const selectedSlots = new Set(files.filter(f => f.includes('::')).map(f => f.split('::')[0]));
  const replyTaCnt = Array.from(document.querySelectorAll('.gate-mr-reply-ta')).filter(el =>
    el.value.trim() && (!selectedSlots.size || selectedSlots.has(el.dataset.repoSlot))
  ).length;
  const force_ignore_pow = !!document.getElementById('chkForcePow')?.checked;
  const force_reason = (document.getElementById('powForceReason')?.value || '').trim();
  let sql_strategy = '';
  if (!dryRunOnly) {
    if (!files.length) { alert('请至少勾选 1 个要提交的文件'); return; }
    const mrReplyTip = autoReplyEl
      ? (auto_reply_mr_comments ? `，并自动回复/Resolve ${replyTaCnt} 条 MR 评论` : '（不自动回复 MR 评论）')
      : '';
    const sql = await gateSqlChoice(taskId, document.getElementById('draftZentaoNote')?.value || '');
    sql_strategy = sql.strategy;
    const ok = confirm(
      `确认执行真实交付吗？\n\n将执行 git add（${files.length} 个文件）、commit、push、创建 MR` +
      (write_zentao_note ? ' 并写入禅道备注（删不掉）' : '（不写禅道备注）') +
      mrReplyTip + '。' + sql.tip
    );
    if (!ok) return;
  }
  try {
    await api(`/api/tasks/${taskId}/approve-mr`, {
      method: 'POST',
      body: JSON.stringify({
        files,
        write_zentao_note,
        auto_reply_mr_comments,
        dry_run_only: dryRunOnly,
        force_ignore_pow,
        force_reason,
        sql_strategy,
        ...readDraftForm(),
      }),
    });
    if (!dryRunOnly) state.userPinnedTab = false;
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
    state.userPinnedTab = false;
    state.activeTab = stage;
    toast(`已重新启动阶段 [${stage}]`);
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('重跑失败：' + e.message); }
}

function openBuildFixInImplementModal(taskId) {
  retryPrompt(taskId, 'implement');
}

function openCodeFeedbackModal(taskId) {
  state.codeFeedbackTaskId = taskId;
  const t = state.selectedDetail?.task;
  const titleEl = document.getElementById('codeFeedbackModalTitle');
  if (titleEl) {
    titleEl.textContent = t ? `提意见改代码 · #${t.zentao_id}` : `提意见改代码 · 任务 #${taskId}`;
  }
  const hintBox = document.getElementById('codeFeedbackHintBox');
  if (hintBox) {
    const br = t?.branch_name || '-';
    const isReleased = t?.status === 'DELIVERED' && !t?.repo_slot;
    const slotTip = isReleased
      ? `<div style="color:#b45309;margin-top:4px;"><strong>提示：</strong>该任务原仓库槽位已释放，提交后将自动锁定空闲干净槽位并检出原分支 <code>${esc(br)}</code> 再增量修改。</div>`
      : '';
    const ztTip = t?.status === 'DELIVERED'
      ? `<div class="muted-sm" style="margin-top:3px;">本单已交付过，修完停在闸门 B 时不会重复默认勾选禅道备注（可安全二次推送更新原 MR）。</div>`
      : '';
    hintBox.innerHTML = `
      <div>针对分支 <code>${esc(br)}</code> 直接提问题清单，系统按本轮实际改动选择复测范围。高风险或范围不明时完整回归，交付前仍需人工确认。</div>
      ${slotTip}${ztTip}
    `;
  }
  const inputEl = document.getElementById('codeFeedbackInput');
  if (inputEl) inputEl.value = '';
  clearSlot('codeFeedbackModal');
  ['feedback', 'retest'].forEach(kind => resetPickList(`${kind}-${taskId}`));
  document.getElementById('codeFeedbackIssues').innerHTML = pickListHtml(`feedback-${taskId}`, t?.review_issues, {
    title: '最近一次审查意见，勾选本轮要改的，未勾选的只保留记录',
  });
  document.getElementById('codeFeedbackRetest').innerHTML = revisionEditor(t, 'feedback') + pickListHtml(
    `retest-${taskId}`,
    (t?.extra_context?.validation_cases || []).map(c => `${c.id} ${c.scenario} ${c.title}`),
    { title: '指定复测场景，不勾选则由系统按实际改动判断', open: false },
  );
  const freshEl = document.getElementById('codeFeedbackFresh');
  if (freshEl) freshEl.checked = true;
  const modeEl = document.getElementById('codeFeedbackSelftestMode');
  if (modeEl) {
    const option = modeEl.querySelector('option[value="unit_only"]');
    if (option) option.disabled = selftestUnresolved(t);
    modeEl.value = t?.selftest_mode || 'auto_local';
  }
  openModal('codeFeedbackModal');
  setTimeout(() => { try { inputEl?.focus(); } catch (_) {} }, 50);
}

async function submitCodeFeedbackModal() {
  const taskId = state.codeFeedbackTaskId;
  if (!taskId) return;
  const issues = pickedIndexes(`feedback-${taskId}`).map(i => pickLists[`feedback-${taskId}`].items[i]);
  const feedback = [
    issues.length ? '处理以下审查意见（完整说明见审查报告），其余意见不改：\n' + issues.map((s, n) => `${n + 1}. ${s}`).join('\n') : '',
    (document.getElementById('codeFeedbackInput')?.value || getComposerDraft('codeFeedbackModal')).trim(),
  ].filter(Boolean).join('\n\n');
  const images = getSlotImageFilenames('codeFeedbackModal');
  if (!feedback && !images.length) {
    alert('请先勾选审查意见、填写代码修改意见或附加截图');
    return;
  }
  const fresh_session = document.getElementById('codeFeedbackFresh') ? !!document.getElementById('codeFeedbackFresh').checked : true;
  const selftest_mode = document.getElementById('codeFeedbackSelftestMode')?.value || undefined;
  const cases = state.selectedDetail?.task?.extra_context?.validation_cases || [];
  const retest_ids = selftest_mode === 'auto_local' ? pickedIndexes(`retest-${taskId}`).map(i => cases[i].id) : [];
  const btn = document.getElementById('btnSubmitCodeFeedback');
  if (btn) btn.disabled = true;
  try {
    await api(`/api/tasks/${taskId}/code-feedback`, {
      method: 'POST',
      body: JSON.stringify({ feedback, images, fresh_session, selftest_mode, retest_ids, case_changes: selectedRevisions('feedback') }),
    });
    clearSlot('codeFeedbackModal');
    closeModal('codeFeedbackModal');
    state.userPinnedTab = false;
    state.activeTab = 'implement';
    toast(fresh_session ? '已开新会话按修改意见定点返工（修完停在闸门 B）' : '已续聊原编码会话定点返工（修完停在闸门 B）');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) {
    alert('提交修改意见失败：' + e.message);
  } finally {
    if (btn) btn.disabled = false;
  }
}

function retryPrompt(taskId, forceStage = '') {
  state.retryTaskId = taskId;
  const t = state.selectedDetail?.task;
  const retrySteps = STEPS.filter(s => s.canRetry);
  const preferred = forceStage || t?.current_stage;
  const cur = retrySteps.some(s => s.key === preferred) ? preferred : 'analyze';
  const titleEl = document.getElementById('retryModalTitle');
  if (titleEl) {
    titleEl.textContent = t ? `指定阶段重跑 · #${t.zentao_id}` : `指定阶段重跑 · 任务 #${taskId}`;
  }
  const sel = document.getElementById('retryStageSelect');
  sel.innerHTML = retrySteps.map(s =>
    `<option value="${esc(s.key)}" ${s.key === cur ? 'selected' : ''} title="${esc(s.desc)}">${esc(s.label)} (${esc(s.key)}) — ${esc(s.short)}</option>`
  ).join('');
  document.getElementById('retryFeedbackInput').value = '';
  document.getElementById('retryExtApiWhitelist').value = '';
  clearSlot('retryModal');
  document.getElementById('retryResumeSession').checked = true;
  onRetryStageChange();
  openModal('retryModal');
}

function onRetryStageChange() {
  const key = document.getElementById('retryStageSelect')?.value || 'analyze';
  const meta = STEP_MAP[key];
  const box = document.getElementById('retryStageDescBox');
  if (box && meta) {
    box.innerHTML = `
      <div class="rsd-head">
        <span>${esc(meta.label)}（<code>${esc(meta.key)}</code>）</span>
        <span class="pqa-src-tag">${esc(meta.mode)}</span>
      </div>
      <div>${esc(meta.desc)}</div>
    `;
  }
  document.getElementById('retryExtApiRow').style.display = key === 'selftest' ? '' : 'none';
  const engRow = document.getElementById('retryEngineRow');
  if (engRow) {
    const isAi = BUDGET_STAGE_ORDER.includes(key);
    engRow.style.display = isAi ? 'flex' : 'none';
    if (isAi) {
      const info = state.selectedDetail?.budget?.stage_budgets?.[key] || {};
      const curEng = info.engine || 'claude';
      const sel = document.getElementById('retryEngineSelect');
      const mod = document.getElementById('retryModelInput');
      if (sel) sel.value = curEng;
      if (mod) mod.value = isIncompatibleModelForEngine(curEng, info.model || '') ? '' : (info.model || '');
    }
  }
}

function onRetryEngineChange() {
  const stage = document.getElementById('retryStageSelect')?.value || 'analyze';
  const eng = document.getElementById('retryEngineSelect')?.value || 'claude';
  const mod = document.getElementById('retryModelInput');
  if (mod) mod.value = resolveEngineSwitchModel(stage, eng);
}

async function submitRetryModal() {
  const taskId = state.retryTaskId;
  if (!taskId) return;
  const stage = document.getElementById('retryStageSelect')?.value;
  const feedback = (document.getElementById('retryFeedbackInput')?.value || getComposerDraft('retryModal')).trim();
  const images = getSlotImageFilenames('retryModal');
  const resume_session = !!document.getElementById('retryResumeSession')?.checked;
  if (!stage) return;
  const payload = { stage, feedback, images, resume_session };
  if (stage === 'selftest') payload.external_api_whitelist = document.getElementById('retryExtApiWhitelist').value.trim();
  if (BUDGET_STAGE_ORDER.includes(stage)) {
    const eng = document.getElementById('retryEngineSelect')?.value;
    const mod = (document.getElementById('retryModelInput')?.value || '').trim();
    if (eng) {
      payload.engine = eng;
      payload.model = mod;
    }
  }
  try {
    await api(`/api/tasks/${taskId}/retry`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
    clearSlot('retryModal');
    closeModal('retryModal');
    state.userPinnedTab = false;
    state.activeTab = stage;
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

async function takeOverTask(taskId) {
  const t = state.selectedDetail?.task;
  if (!t?.can_take_over || t.id !== taskId) return;
  if (!confirm(`确认人工接管 #${t.zentao_id}？\n流水线将结束，释放本单全部仓库锁，无法继续重跑。保留分支、文件和历史记录，不停止本地服务。`)) return;
  try {
    await api(`/api/tasks/${taskId}/takeover`, { method: 'POST' });
    toast('已人工接管，仓库锁已释放');
    await refreshAll();
    await reloadSelectedDetail(true);
  } catch (e) { alert('接管失败：' + e.message); }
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

async function openRunPrompt(taskId, runId, stage) {
  document.getElementById('logModalTitle').textContent = `本轮完整提示词 · #${taskId} [${stage}] run-${runId}`;
  document.getElementById('logModalBody').innerHTML = '<div class="hint">加载中...</div>';
  openModal('logModal');
  try {
    const text = await api(`/api/tasks/${taskId}/runs/${runId}/prompt`);
    document.getElementById('logModalBody').innerHTML =
      `<div class="row" style="justify-content:flex-end;margin-bottom:6px;"><button class="mini-btn" onclick="copyText(document.getElementById('runPromptPre').textContent, '已复制提示词')">复制</button></div>`
      + `<pre class="doc-view" id="runPromptPre" style="max-height:72vh;white-space:pre-wrap;">${esc(text)}</pre>`;
  } catch (e) {
    document.getElementById('logModalBody').innerHTML = `<div class="err-banner">读取提示词失败：${esc(e.message)}</div>`;
  }
}

async function refreshAll() {
  await Promise.all([loadTasks(), loadRepos()]);
  loadZentaoInbox(true).catch(() => {});
  loadQuotas(false).catch(() => {});
  if (state.selectedTaskId && state.selectedDetail) {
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
          method: 'POST', background: true,
          body: JSON.stringify({ cache_ttl_sec: ttlNum }),
        }).catch(() => {});
      }
    }
  } catch (_) {}
  loadRepos().catch(() => toast('仓库状态获取失败，可点击刷新仓库重试'));
  await loadTasks();
  // 静默拉取指派给我的禅道待办计数和 AI 套餐额度，不阻塞首屏
  loadZentaoInbox(false).catch(() => {});
  loadQuotas(false).catch(() => {});
  refreshOdcBadge().catch(() => {});
  setInterval(() => refreshOdcBadge().catch(() => {}), 60000);
  document.addEventListener('click', (e) => {
    const comboItem = e.target.closest('.model-combo-item');
    if (comboItem && comboItem.dataset.stage) {
      e.preventDefault();
      e.stopPropagation();
      pickBudgetModelOption(comboItem.dataset.stage, comboItem.dataset.modelId || '');
      return;
    }
    if (!e.target.closest('.model-combo')) {
      closeAllBudgetModelMenus();
    }
    const mdImg = e.target.closest('.md-body img');
    if (mdImg && mdImg.src && !mdImg.closest('a')) {
      e.preventDefault();
      openImageLightbox(mdImg.src, mdImg.alt || '');
      return;
    }
    const sum = e.target.closest('details.more-menu > summary');
    if (sum) {
      document.querySelectorAll('details.more-menu[open]').forEach(el => {
        if (el !== sum.parentElement) el.removeAttribute('open');
      });
      return;
    }
    if (e.target.closest('.more-menu-list button') || !e.target.closest('details.more-menu')) {
      document.querySelectorAll('details.more-menu[open]').forEach(el => el.removeAttribute('open'));
    }
  });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      closeAllBudgetModelMenus();
      closeImageLightbox();
    }
  });
  window.addEventListener('resize', syncWorkbenchHeight);
  if (typeof ResizeObserver !== 'undefined') {
    const ro = new ResizeObserver(() => syncWorkbenchHeight());
    ['quotaOverviewSection', 'repoOverviewSection'].forEach(id => {
      const el = document.getElementById(id);
      if (el) ro.observe(el);
    });
    const hdr = document.querySelector('header');
    if (hdr) ro.observe(hdr);
  }
  syncWorkbenchHeight();

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      if (state.adbTimer) { clearTimeout(state.adbTimer); state.adbTimer = null; }
      return;
    }
    if (state.adbStreaming && state.selectedTaskId) {
      fetchNextAdbFrame(state.selectedTaskId, false);
    }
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
  } else {
    document.getElementById('detailHeaderTitle').textContent = '任务详情';
    document.getElementById('detailBody').removeAttribute('aria-busy');
    document.getElementById('detailBody').innerHTML = '<div class="empty-state">暂无任务，点击「手工录单」开始。</div>';
  }
}

showDetailLoading();
boot().catch(() => {
  const list = document.getElementById('taskList');
  list.removeAttribute('aria-busy');
  list.textContent = '任务队列暂时不可用';
  const detail = document.getElementById('detailBody');
  detail.removeAttribute('aria-busy');
  document.getElementById('detailHeaderTitle').textContent = '工作台加载失败';
  detail.innerHTML = '<div class="empty-state" role="alert">无法连接控制台，请检查服务后 <button onclick="location.reload()">重新加载</button></div>';
});
