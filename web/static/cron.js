// 定时任务工作台（当前用户 crontab）。依赖 app.js 的 api / esc / toast / openModal / closeModal。
// 原则：日常查看 0 AI 额度；所有写入先看 diff，确认后才写（后端会先备份）。

const cronState = {
  snap: null,
  loading: false,
  aiBusy: false,
  aiText: '',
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
  const jobs = s.jobs || [];
  const active = jobs.filter(j => !j.paused).length;
  const ai = s.ai || {};
  const aiLabel = [ai.engine, ai.model, ai.effort && `强度 ${ai.effort}`].filter(Boolean).join(' / ');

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
          <button class="mini-btn primary" onclick="cronOpenEdit(null)">+ 新增任务</button>
        </div>
      </div>
      <div class="cron-ai">
        <textarea id="cronAiInput" rows="2" placeholder="用一句话描述想怎么改，例如：把链家监控改到每天 10 点；暂停内购清仓监控；哪些任务会推消息？"
          oninput="cronState.aiText=this.value">${esc(cronState.aiText)}</textarea>
        <div class="cron-ai-side">
          <button class="primary" id="cronAiBtn" onclick="cronAiSuggest()" ${cronState.aiBusy ? 'disabled' : ''}>${cronState.aiBusy ? 'AI 思考中…' : '🤖 AI 生成建议'}</button>
          <div class="hint">${esc(aiLabel)} · 只读 · 点按钮才消耗额度，确认 diff 后才写入</div>
        </div>
      </div>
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

async function cronAiSuggest() {
  const input = document.getElementById('cronAiInput');
  const prompt = (input ? input.value : cronState.aiText).trim();
  cronState.aiText = prompt;
  if (!prompt) {
    toast('先写一句你想怎么改');
    return;
  }
  if (!cronState.snap || cronState.aiBusy) return;
  cronState.aiBusy = true;
  renderCronPage();
  try {
    const pv = await api('/api/cron/ai-suggest', {
      method: 'POST',
      body: JSON.stringify({ base_hash: cronState.snap.hash, prompt }),
    });
    cronShowPreview('🤖 AI 改动建议（确认后才写入）', pv, pv.explanation || '');
  } catch (e) {
    cronHandleError(e, 'AI 建议失败');
  } finally {
    cronState.aiBusy = false;
    renderCronPage();
  }
}
