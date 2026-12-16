// 定时任务工作台（当前用户 crontab）。依赖 app.js 的 api / esc / toast / openModal / closeModal。
// 原则：日常查看 0 AI 额度；所有写入先看 diff，确认后才写（后端会先备份）。

const cronState = {
  snap: null,
  loading: false,
  ai: { line: null, request: '', plan: '', files: [], warnings: [], view: '', jobId: null, job: null, poll: null, info: null },
  pending: null, // { base_hash, new_text }
  editLine: null, // null=新增；数字=编辑该行
};

function cronRel(ts) {
  if (!ts) return '';
  const diff = Math.floor(Number(ts) - Date.now() / 1000);
  const abs = Math.abs(diff);
  let s;
  if (abs < 60) s = `${abs} 秒`;
  else if (abs < 3600) s = `${Math.floor(abs / 60)} 分钟`;
  else if (abs < 86400) s = `${Math.floor(abs / 3600)} 小时`;
  else s = `${Math.floor(abs / 86400)} 天`;
  return diff >= 0 ? `${s}后` : `${s}前`;
}

function cronJob(line) {
  return (cronState.snap?.jobs || []).find(j => j.line === line) || null;
}

async function loadCronPage() {
  const el = document.getElementById('cronPage');
  if (!el) return;
  if (!cronState.snap) el.innerHTML = '<div class="flowmap-shell"><div class="hint">正在读取 crontab…</div></div>';
  cronState.loading = true;
  try {
    cronState.snap = await api('/api/cron');
    cronAiRefreshInfo();
  } catch (e) {
    el.innerHTML = `<div class="flowmap-shell"><div class="cron-error">读取 crontab 失败：${esc(e.message)}</div></div>`;
    return;
  } finally {
    cronState.loading = false;
  }
  renderCronPage();
}

function renderCronLastRun(j) {
  const parts = [];
  const logs = j.logs || [];
  const existing = logs.filter(l => l.exists);
  if (existing.length) {
    const l = existing[0];
    const tail = (l.tail || []).filter(x => x.trim());
    parts.push(`<div><b>${esc(cronRel(l.mtime_ts))}</b> <span class="hint">${esc(l.mtime || '')}</span></div>`);
    if (tail.length) parts.push(`<div class="cron-tail" title="${esc(tail.join('\n'))}">${esc(tail[tail.length - 1])}</div>`);
  } else if (logs.length) {
    parts.push(`<div class="hint">日志文件还不存在</div>`);
  } else {
    parts.push(`<div class="hint">无日志（输出被丢弃或未重定向）</div>`);
  }
  const mr = j.last_manual_run;
  if (mr) {
    const st = mr.running ? `手动执行中（pid ${esc(mr.pid)}）` : `手动执行已结束（退出码 ${esc(mr.exit_code)}）`;
    parts.push(`<div class="cron-manual ${mr.running ? 'running' : ''}">${st} · ${esc(mr.started_at)}</div>`);
  }
  return parts.join('');
}

function renderCronPage() {
  const el = document.getElementById('cronPage');
  const s = cronState.snap;
  if (!el || !s) return;
  // 生效任务排前、暂停的沉底；同状态内保持 crontab 原顺序
  const jobs = [...(s.jobs || [])].sort((a, b) => (a.paused - b.paused) || (a.line - b.line));
  const active = jobs.filter(j => !j.paused).length;

  const rows = jobs.map(j => {
    const notes = (j.notes || []).map(n => `<div class="hint">${esc(n)}</div>`).join('');
    const guess = j.has_comment ? '' : '<span class="hint">（无注释，按命令猜的名字）</span>';
    return `
      <tr class="${j.paused ? 'paused' : ''}">
        <td><span class="cron-badge ${j.paused ? 'off' : 'on'}">${j.paused ? '已暂停' : '生效'}</span></td>
        <td class="cron-title"><div><b>${esc(j.title)}</b>${guess}</div>${notes}<code class="cron-cmd" title="${esc(j.command)}">${esc(j.command)}</code></td>
        <td class="cron-sched"><div>${esc(j.schedule_text)}</div><code class="cron-expr">${esc(j.schedule)}</code>
          ${j.next_run ? `<div class="cron-next">下次 ${esc(j.next_run)}<br><span class="hint">${esc(cronRel(j.next_run_ts))}</span></div>` : '<div class="hint">暂停中，不会运行</div>'}</td>
        <td class="cron-last">${renderCronLastRun(j)}</td>
        <td class="cron-ops">
          <button class="mini-btn cron-ai-btn" onclick="cronAiOpen(${j.line})" title="描述想怎么改，AI 分析给建议，确认后执行并自测">🤖 AI</button>
          <button class="mini-btn" onclick="cronToggle(${j.line})">${j.paused ? '▶ 恢复' : '⏸ 暂停'}</button>
          <button class="mini-btn" onclick="cronOpenEdit(${j.line})">✏️ 编辑</button>
          <button class="mini-btn" onclick="cronShowLog(${j.line})">📄 日志</button>
          <button class="mini-btn" onclick="cronRunNow(${j.line})">⚡ 立即执行</button>
          <button class="mini-btn cron-del" onclick="cronDelete(${j.line})">🗑 删除</button>
        </td>
      </tr>`;
  }).join('');

  const unknown = (s.unknown_lines || []).length
    ? `<div class="cron-warn">有 ${s.unknown_lines.length} 行无法识别，会原样保留：${s.unknown_lines.map(u => `<code>${esc(u.raw)}</code>`).join(' ')}</div>`
    : '';

  el.innerHTML = `
    <div class="flowmap-shell">
      <div class="flowmap-toolbar">
        <div><b>⏰ 定时任务</b> <span class="hint">当前用户 crontab · 生效 ${active} 条 / 共 ${jobs.length} 条 · 读取于 ${esc(s.now)}</span></div>
        <div class="row" style="gap:8px;">
          <button class="mini-btn" onclick="loadCronPage()">刷新</button>
          <button class="mini-btn" onclick="cronShowRaw()">查看原文</button>
          <button class="mini-btn primary" onclick="cronAiOpen(null)">+ 新增任务</button>
        </div>
      </div>
      ${cronAiBannerHtml()}
      <div class="cron-env">${(s.env || []).map(e => `<code>${esc(e)}</code>`).join(' ')}</div>
      ${unknown}
      <div class="cron-table-wrap">
        <table class="cron-table">
          <thead><tr><th>状态</th><th>用途 / 命令</th><th>调度 / 下次运行</th><th>最近运行</th><th>操作</th></tr></thead>
          <tbody>${rows || '<tr><td colspan="5" class="hint">crontab 里还没有任务</td></tr>'}</tbody>
        </table>
      </div>
      <div class="hint">每次写入前会备份当前 crontab 到 <code>${esc(s.backup_dir)}</code></div>
    </div>`;
}

function cronModal(title, bodyHtml, footHtml) {
  document.getElementById('cronModalTitle').textContent = title;
  document.getElementById('cronModalBody').innerHTML = bodyHtml;
  document.getElementById('cronModalFoot').innerHTML = footHtml || '<button onclick="closeModal(\'cronModal\')">关闭</button>';
  openModal('cronModal');
}

function cronHandleError(e, prefix) {
  toast(`${prefix}：${e.message}`);
  if (/已被其他地方修改/.test(e.message)) loadCronPage();
}

function renderCronDiff(diff) {
  if (!diff) return '<div class="hint">（没有差异）</div>';
  const lines = diff.split('\n').map(l => {
    let cls = '';
    if (l.startsWith('+++') || l.startsWith('---')) cls = 'meta';
    else if (l.startsWith('@@')) cls = 'hunk';
    else if (l.startsWith('+')) cls = 'add';
    else if (l.startsWith('-')) cls = 'del';
    return `<div class="${cls}">${esc(l) || '&nbsp;'}</div>`;
  }).join('');
  return `<div class="cron-diff">${lines}</div>`;
}

function cronShowPreview(title, pv, explanation) {
  cronState.pending = { base_hash: pv.base_hash, new_text: pv.new_text };
  const parts = [];
  if (explanation) parts.push(`<div class="cron-explain">${renderMarkdown(explanation)}</div>`);
  (pv.errors || []).forEach(x => parts.push(`<div class="cron-error">✖ ${esc(x)}</div>`));
  (pv.warnings || []).forEach(x => parts.push(`<div class="cron-warn">⚠ ${esc(x)}</div>`));
  if (!pv.changed) parts.push('<div class="hint">没有需要写入的改动。</div>');
  else parts.push(renderCronDiff(pv.diff));
  const canApply = pv.changed && !(pv.errors || []).length;
  const foot = `
    <button onclick="closeModal('cronModal')">取消</button>
    ${canApply ? '<button class="primary" onclick="cronApplyPending()">确认写入 crontab</button>' : ''}`;
  cronModal(title, parts.join(''), foot);
}

async function cronPreviewOp(op, title) {
  if (!cronState.snap) return;
  try {
    const pv = await api('/api/cron/preview', {
      method: 'POST',
      body: JSON.stringify({ base_hash: cronState.snap.hash, op }),
    });
    cronShowPreview(title, pv);
  } catch (e) {
    cronHandleError(e, '预览失败');
  }
}

async function cronApplyPending() {
  const p = cronState.pending;
  if (!p) return;
  try {
    const snap = await api('/api/cron/apply', { method: 'POST', body: JSON.stringify(p) });
    cronState.pending = null;
    cronState.snap = snap;
    closeModal('cronModal');
    renderCronPage();
    toast(`已写入 crontab，原内容备份到 ${snap.backup || ''}`);
  } catch (e) {
    cronHandleError(e, '写入失败');
  }
}

function cronToggle(line) {
  const j = cronJob(line);
  if (!j) return;
  cronPreviewOp({ op: j.paused ? 'resume' : 'pause', line }, `${j.paused ? '恢复' : '暂停'}：${j.title}`);
}

function cronDelete(line) {
  const j = cronJob(line);
  if (!j) return;
  cronPreviewOp({ op: 'delete', line }, `删除：${j.title}（连同上方注释）`);
}

function cronOpenEdit(line) {
  const j = line === null ? null : cronJob(line);
  cronState.editLine = j ? line : null;
  const body = `
    <div class="form-field">
      <label>用途（写成任务上方的 # 注释）</label>
      <input type="text" id="cronEdTitle" value="${esc(j && j.has_comment ? j.title : '')}" placeholder="例如：库存巡检，每天 01:00" />
    </div>
    <div class="form-field">
      <label>调度表达式（分 时 日 月 周）</label>
      <input type="text" id="cronEdSchedule" value="${esc(j ? j.schedule : '')}" placeholder="例如：30 9 * * *" />
      <div class="hint">常用：<code>30 9 * * *</code> 每天 09:30；<code>*/30 * * * *</code> 每 30 分钟；<code>0 9 * * 1-5</code> 工作日 09:00；<code>@daily</code> 每天 0 点</div>
    </div>
    <div class="form-field">
      <label>命令（单行）</label>
      <textarea id="cronEdCommand" class="code-area" style="min-height:90px;" placeholder="/usr/bin/timeout 300s /path/to/run.sh >> /path/to/cron.log 2>&1">${esc(j ? j.command : '')}</textarea>
      <div class="hint">建议用 <code>/usr/bin/timeout</code> 包裹并 <code>&gt;&gt; xxx.log 2&gt;&amp;1</code> 记日志，方便这里查看最近运行。</div>
    </div>`;
  const foot = `
    <button onclick="closeModal('cronModal')">取消</button>
    <button class="primary" onclick="cronSubmitEdit()">预览改动</button>`;
  cronModal(j ? `编辑：${j.title}` : '新增定时任务', body, foot);
}

function cronSubmitEdit() {
  const title = document.getElementById('cronEdTitle').value.trim();
  const schedule = document.getElementById('cronEdSchedule').value.trim();
  const command = document.getElementById('cronEdCommand').value.replace(/\s*\n\s*/g, ' ').trim();
  if (!schedule || !command) {
    toast('调度和命令都不能为空');
    return;
  }
  const line = cronState.editLine;
  if (line === null) {
    cronPreviewOp({ op: 'add', schedule, command, title }, '新增定时任务');
  } else {
    const j = cronJob(line);
    cronPreviewOp({ op: 'update', line, schedule, command, title: title || null }, `编辑：${j ? j.title : ''}`);
  }
}

async function cronShowLog(line) {
  const j = cronJob(line);
  if (!j || !cronState.snap) return;
  try {
    const r = await api(`/api/cron/log?line=${line}&base_hash=${encodeURIComponent(cronState.snap.hash)}&lines=200`);
    const parts = [`<div class="hint">命令：<code>${esc(r.command)}</code></div>`];
    if (!(r.logs || []).length) parts.push('<div class="hint">这条任务没有把输出写进日志文件，无法查看历史运行。</div>');
    (r.logs || []).forEach(l => {
      parts.push(`<div class="cron-log-head">${esc(l.path)} ${l.exists ? `<span class="hint">更新于 ${esc(l.mtime)}</span>` : '<span class="hint">（不存在）</span>'}</div>`);
      if (l.exists) parts.push(`<pre class="doc-view cron-log">${esc((l.lines || []).join('\n')) || '（空）'}</pre>`);
    });
    if (r.manual_run) {
      const m = r.manual_run;
      const st = m.running ? '执行中' : `已结束，退出码 ${m.exit_code}`;
      parts.push(`<div class="cron-log-head">最近一次手动执行（${esc(m.started_at)}，${esc(st)}）</div>`);
      parts.push(`<pre class="doc-view cron-log">${esc((m.lines || []).join('\n'))}</pre>`);
    }
    const foot = `<button onclick="cronShowLog(${line})">刷新</button><button onclick="closeModal('cronModal')">关闭</button>`;
    cronModal(`日志：${j.title}`, parts.join(''), foot);
    document.querySelectorAll('#cronModalBody pre.cron-log').forEach(p => { p.scrollTop = p.scrollHeight; });
  } catch (e) {
    cronHandleError(e, '读取日志失败');
  }
}

async function cronRunNow(line) {
  const j = cronJob(line);
  if (!j || !cronState.snap) return;
  const warn = [
    `确定现在立即执行「${j.title}」吗？`,
    '',
    `命令：${j.command}`,
  ];
  if (j.paused) warn.push('', '注意：这条任务当前是暂停状态，立即执行不会恢复它的定时。');
  if ((j.side_effects || []).length) warn.push('', `副作用提醒：${j.side_effects.join('；')}`);
  warn.push('', '会在后台独立运行（重启 mt 不会中断），输出见「日志」。');
  if (!confirm(warn.join('\n'))) return;
  try {
    const r = await api('/api/cron/run', {
      method: 'POST',
      body: JSON.stringify({ base_hash: cronState.snap.hash, line }),
    });
    toast(`已启动（pid ${r.pid}），点「日志」查看输出`);
    loadCronPage();
  } catch (e) {
    cronHandleError(e, '启动失败');
  }
}

function cronShowRaw() {
  const s = cronState.snap;
  if (!s) return;
  cronModal('crontab 原文（只读）', `<pre class="doc-view cron-log">${esc(s.text)}</pre>`);
}

// ---------------------------------------------------------------------------
// 单条任务 AI：描述需求 → 分析给建议（只读）→ 编辑计划 → 确认执行并自测 → diff / 一键回滚
// ---------------------------------------------------------------------------

const CRON_AI_STATUS = {
  running: ['执行中', 'run'],
  succeeded: ['已完成', 'ok'],
  failed: ['有问题', 'err'],
  rolled_back: ['已回滚', 'off'],
  interrupted: ['已中断（mt 重启）', 'err'],
};

function cronEngineLabel(e) {
  if (!e) return '';
  return [e.engine, e.model, e.effort && `强度 ${e.effort}`].filter(Boolean).join(' / ');
}

async function cronAiRefreshInfo() {
  try {
    const info = await api('/api/cron/ai');
    cronState.ai.info = info;
    const running = (info.jobs || []).find(j => j.status === 'running');
    if (running && !cronState.ai.poll) {
      cronState.ai.jobId = running.id;
      cronAiStartPoll();
    }
    renderCronPage();
  } catch (_) { /* AI 信息拿不到不影响列表 */ }
}

function cronAiBannerHtml() {
  const job = cronState.ai.job;
  if (!job || job.status !== 'running') return '';
  return `<div class="cron-ai-banner">🤖 AI 正在处理「${esc(job.title)}」… <button class="mini-btn" onclick="cronAiShowJob()">查看进度</button></div>`;
}

function cronAiTargetHtml(line) {
  if (line === null) return '<div class="cron-ai-target"><b>新增定时任务</b></div>';
  const j = cronJob(line);
  if (!j) return '';
  return `<div class="cron-ai-target"><b>${esc(j.title)}</b> <span class="hint">${esc(j.schedule_text)} · ${j.paused ? '已暂停' : '生效'}</span>
    <code class="cron-cmd">${esc(j.command)}</code></div>`;
}

function cronAiOpen(line) {
  const ai = cronState.ai;
  if (ai.job && ai.job.status === 'running') {
    toast('已有 AI 执行任务在跑，先看进度');
    cronAiShowJob();
    return;
  }
  if (ai.line !== line || ai.view === 'job') {
    Object.assign(ai, { line, request: '', plan: '', files: [], warnings: [], analyzeEngine: null });
  }
  cronAiRenderAsk();
}

function cronAiRenderAsk() {
  const ai = cronState.ai;
  ai.view = 'ask';
  const engines = ai.info ? `分析：${esc(cronEngineLabel(ai.info.analyze))}；执行：${esc(cronEngineLabel(ai.info.exec))}` : '';
  const manual = ai.line === null
    ? '<div class="hint">也可以 <a href="javascript:void(0)" onclick="cronOpenEdit(null)">手动填写调度和命令</a>。</div>'
    : '';
  const body = `
    ${cronAiTargetHtml(ai.line)}
    <div class="form-field">
      <label>想怎么改？</label>
      <textarea id="cronAiReq" rows="4" placeholder="例如：改成每天 10 点跑；失败时也推一条消息；换成用 agy 跑">${esc(ai.request)}</textarea>
      <div class="hint">第一步只读分析、不改任何东西（${engines}）。</div>
      ${manual}
    </div>`;
  const foot = `
    <button onclick="closeModal('cronModal')">取消</button>
    <button class="primary" onclick="cronAiAnalyze()">分析给建议</button>`;
  cronModal('🤖 AI 改定时任务', body, foot);
  setTimeout(() => document.getElementById('cronAiReq')?.focus(), 30);
}

async function cronAiAnalyze() {
  const ai = cronState.ai;
  const req = (document.getElementById('cronAiReq')?.value || ai.request || '').trim();
  if (!req) { toast('先写一句你想怎么改'); return; }
  ai.request = req;
  ai.view = 'analyzing';
  cronModal('🤖 AI 改定时任务', `${cronAiTargetHtml(ai.line)}
    <div class="cron-ai-wait">AI 分析中（只读，通常 1～3 分钟）…</div>
    <div class="hint">需求：${esc(req)}</div>`, '<button onclick="closeModal(\'cronModal\')">后台等待</button>');
  try {
    const r = await api('/api/cron/ai/analyze', {
      method: 'POST',
      body: JSON.stringify({ base_hash: cronState.snap.hash, line: ai.line, request: req }),
    });
    Object.assign(ai, { plan: r.plan || '', files: r.files || [], warnings: r.warnings || [], analyzeEngine: r.engine });
    cronAiRenderPlan();
  } catch (e) {
    cronHandleError(e, 'AI 分析失败');
    cronAiRenderAsk();
  }
}

function cronAiRenderPlan() {
  const ai = cronState.ai;
  ai.view = 'plan';
  const warns = (ai.warnings || []).map(w => `<div class="cron-warn">⚠ ${esc(w)}</div>`).join('');
  const body = `
    ${cronAiTargetHtml(ai.line)}
    <div class="hint">需求：${esc(ai.request)}</div>
    <div class="form-field" style="margin-top:8px;">
      <label>AI 建议的执行计划（可直接修改，执行 AI 会照这个做）</label>
      <textarea id="cronAiPlan" class="code-area" style="min-height:300px;">${esc(ai.plan)}</textarea>
    </div>
    <div class="form-field">
      <label>允许 AI 修改的文件（每行一个，必须是已存在的文件；crontab 这一行默认可改）</label>
      <textarea id="cronAiFiles" class="code-area" style="min-height:70px;" placeholder="不需要改脚本就留空">${esc((ai.files || []).join('\n'))}</textarea>
      <div class="hint">执行前自动备份 crontab 和这些文件，完成后给 diff，可一键回滚。自测只做无副作用检查（语法检查、读代码和日志），需要真跑的会写在报告里由你点「立即执行」。</div>
    </div>
    ${warns}`;
  const foot = `
    <button onclick="cronAiSavePlanDraft(); cronAiRenderAsk()">返回改需求</button>
    <button onclick="cronAiSavePlanDraft(); cronAiAnalyze()">重新分析</button>
    <button class="primary" onclick="cronAiExecute()">确认执行并自测</button>`;
  cronModal('🤖 AI 执行计划（可编辑）', body, foot);
}

function cronAiSavePlanDraft() {
  const ai = cronState.ai;
  const plan = document.getElementById('cronAiPlan');
  const files = document.getElementById('cronAiFiles');
  if (plan) ai.plan = plan.value;
  if (files) ai.files = files.value.split('\n').map(x => x.trim()).filter(Boolean);
}

async function cronAiExecute() {
  cronAiSavePlanDraft();
  const ai = cronState.ai;
  if (!ai.plan.trim()) { toast('执行计划不能为空'); return; }
  const target = ai.line === null ? '新增一条任务' : `「${cronJob(ai.line)?.title || ''}」`;
  const fileText = ai.files.length ? ai.files.join('\n') : '（不改脚本）';
  const engine = ai.info ? cronEngineLabel(ai.info.exec) : '';
  if (!confirm(`确认让 AI（${engine}）按计划修改${target}？\n\n可改范围：crontab 这一行 +\n${fileText}\n\n执行前会自动备份，完成后可一键回滚。`)) return;
  try {
    const job = await api('/api/cron/ai/execute', {
      method: 'POST',
      body: JSON.stringify({ base_hash: cronState.snap.hash, line: ai.line, request: ai.request, plan: ai.plan, files: ai.files }),
    });
    ai.jobId = job.id;
    ai.job = job;
    cronAiShowJob();
    cronAiStartPoll();
    renderCronPage();
  } catch (e) {
    cronHandleError(e, '启动执行失败');
  }
}

function cronAiStartPoll() {
  const ai = cronState.ai;
  if (ai.poll) clearInterval(ai.poll);
  const tick = async () => {
    if (!ai.jobId) return;
    try {
      const job = await api(`/api/cron/ai/jobs/${encodeURIComponent(ai.jobId)}`);
      const wasRunning = ai.job && ai.job.status === 'running';
      ai.job = job;
      if (ai.view === 'job' && document.getElementById('cronModal').classList.contains('open')) cronAiRenderJob();
      if (job.status !== 'running') {
        clearInterval(ai.poll);
        ai.poll = null;
        if (wasRunning) {
          toast(`AI 执行${(CRON_AI_STATUS[job.status] || [job.status])[0]}：${job.title}`);
          loadCronPage();
        }
      }
      renderCronPage();
    } catch (_) { /* 下一轮再试 */ }
  };
  ai.poll = setInterval(tick, 2000);
  tick();
}

function cronAiShowJob() {
  if (!cronState.ai.job) return;
  cronAiRenderJob();
}

function cronAiRenderJob() {
  const ai = cronState.ai;
  const job = ai.job;
  if (!job) return;
  ai.view = 'job';
  const [stText, stCls] = CRON_AI_STATUS[job.status] || [job.status, ''];
  const parts = [
    `<div class="row" style="gap:8px;margin-bottom:8px;"><span class="cron-badge ${stCls}">${esc(stText)}</span>
      <b>${esc(job.title)}</b><span class="hint">开始 ${esc(job.created_at)}${job.finished_at ? ` · 结束 ${esc(job.finished_at)}` : ''} · ${esc(cronEngineLabel(job.engine))}</span></div>`,
  ];
  if (job.error) parts.push(`<div class="cron-error">${esc(job.error)}</div>`);
  if (job.status !== 'running') {
    if (job.report) parts.push(`<div class="cron-explain">${renderMarkdown(job.report)}</div>`);
    const c = job.crontab || {};
    parts.push('<div class="cron-log-head">crontab</div>');
    if (c.error) parts.push(`<div class="cron-error">✖ ${esc(c.error)}</div>`);
    (c.warnings || []).forEach(w => parts.push(`<div class="cron-warn">⚠ ${esc(w)}</div>`));
    if (c.changed) {
      parts.push(`<div class="hint">${c.applied ? '✅ 已校验并安装' : '未安装'}</div>`);
      parts.push(renderCronDiff(c.diff));
    } else {
      parts.push('<div class="hint">没有改动</div>');
    }
    (job.file_diffs || []).forEach(f => {
      parts.push(`<div class="cron-log-head">${esc(f.path)}</div>`);
      parts.push(f.changed ? renderCronDiff(f.diff) : '<div class="hint">没有改动</div>');
    });
    (job.extra_changes || []).forEach(x => parts.push(`<div class="cron-warn">⚠ ${esc(x)}（计划外，回滚不会处理）</div>`));
    if (job.rollback) {
      parts.push(`<div class="cron-warn">已于 ${esc(job.rollback.at)} 回滚：文件 ${esc((job.rollback.files || []).length)} 个${job.rollback.crontab ? '，crontab 已恢复' : ''}</div>`);
    }
  }
  const logs = (job.log_lines || []).join('\n');
  parts.push(`<details class="details-box" ${job.status === 'running' ? 'open' : ''}><summary>执行过程（${(job.log_lines || []).length} 条）</summary>
    <pre class="doc-view cron-log" id="cronAiLog">${esc(logs) || '（等待 AI 输出…）'}</pre></details>`);
  if (job.status !== 'running') {
    parts.push(`<details class="details-box"><summary>执行计划</summary><pre class="doc-view cron-log">${esc(job.plan)}</pre></details>`);
  }

  const changed = (job.crontab && job.crontab.applied) || (job.file_diffs || []).some(f => f.changed);
  let foot = '<button onclick="closeModal(\'cronModal\')">关闭</button>';
  if (job.status === 'running') {
    foot = '<button onclick="closeModal(\'cronModal\')">后台运行，先关闭</button>';
  } else if (job.status !== 'rolled_back' && changed) {
    foot = `<button class="danger" onclick="cronAiRollback()">回滚本次改动</button>${foot}`;
  }
  cronModal(job.status === 'running' ? '🤖 AI 执行中…' : '🤖 AI 执行结果', parts.join(''), foot);
  const pre = document.getElementById('cronAiLog');
  if (pre) pre.scrollTop = pre.scrollHeight;
}

async function cronAiRollback() {
  const job = cronState.ai.job;
  if (!job) return;
  if (!confirm(`确认回滚「${job.title}」这次 AI 改动？\n会把脚本恢复到执行前的备份；crontab 若已安装也恢复到执行前（期间别处对 crontab 的改动会被覆盖）。`)) return;
  try {
    cronState.ai.job = await api(`/api/cron/ai/jobs/${encodeURIComponent(job.id)}/rollback`, { method: 'POST' });
    cronAiRenderJob();
    toast('已回滚');
    loadCronPage();
  } catch (e) {
    cronHandleError(e, '回滚失败');
  }
}
