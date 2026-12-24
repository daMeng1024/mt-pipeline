// ODC 工单页：上线工单和手工工单放在一张清单里，按“需处理 / 待提单 / 进行中 / 已完成”分组。
// 交付时确认生产 SQL 执行方式的面板也在这里（gateSqlBox）。
// 依赖 app.js 的 api / esc / toast / switchMainPage 和 release.js 的 jumpToWorkbenchTask。

const odcState = { view: null, draft: null, check: null, syncing: false, showDone: false };

const SQL_RUN_TEXT = { AUTO: '审核通过后立即执行', TIMER: '审核通过后晚上定时执行', MANUAL: '审核通过后手动执行' };

const ODC_GROUP_HINT = {
  attention: '工单失败、取消、过期、提单受阻，等你手动执行，或过了计划时间还没执行',
  waiting: '已登记 SQL，等 Master MR 全部合并后自动提单',
  active: '后台每 5 分钟查询一次，状态变化发到「个人工作消息处理」',
  done: '含手工在 ODC 提交的工单',
};

function _odcSetView(view) {
  odcState.view = view;
  const badge = document.getElementById('odcBadge');
  if (badge) {
    badge.textContent = view.attention;
    badge.style.display = view.attention ? '' : 'none';
  }
  if (state.mainPage === 'odc') renderOdcPage();
}

// 只读本机记录，不请求 ODC。用于导航角标和打开页面后的定时刷新。
async function refreshOdcBadge() {
  if (document.hidden || odcState.draft) return;
  _odcSetView(await api('/api/odc/tickets'));
}

async function loadOdcPage() {
  const el = document.getElementById('odcPage');
  if (!el) return;
  try {
    if (!odcState.view) {
      el.innerHTML = '<div class="flowmap-shell"><div class="hint">正在读取工单…</div></div>';
      _odcSetView(await api('/api/odc/tickets'));
    } else {
      renderOdcPage();
    }
    await syncOdcTickets();
  } catch (e) {
    el.innerHTML = `<div class="flowmap-shell"><div class="cron-error">读取工单失败：${esc(e.message)}</div></div>`;
  }
}

async function syncOdcTickets() {
  if (odcState.syncing) return;
  odcState.syncing = true;
  renderOdcPage();
  try {
    odcState.view = await api('/api/odc/tickets?sync=true');
  } finally {
    odcState.syncing = false;
    _odcSetView(odcState.view);
  }
}

async function checkOdcStatus() {
  try {
    odcState.check = await api('/api/master-release/odc-check', { method: 'POST' });
    renderOdcPage();
  } catch (e) {
    alert('ODC 自检失败：' + e.message);
  }
}

async function previewResubmit(key) {
  try {
    odcState.draft = await api('/api/odc/tickets/preview', { method: 'POST', body: JSON.stringify({ key }) });
    renderOdcPage();
    document.getElementById('odcDraft')?.scrollIntoView({ block: 'nearest' });
  } catch (e) {
    alert('核对失败：' + e.message);
  }
}

function closeOdcDraft() {
  odcState.draft = null;
  renderOdcPage();
}

async function confirmResubmit() {
  const d = odcState.draft;
  const strategy = document.getElementById('odcStrategy')?.value || '';
  if (!d || !confirm(`#${d.zid} ${d.title}\n\n${d.summary}。\n\n确认继续？`)) return;
  try {
    const view = await api('/api/odc/tickets/resubmit', {
      method: 'POST', body: JSON.stringify({ key: d.key, fingerprint: d.fingerprint, strategy }),
    });
    odcState.draft = null;
    _odcSetView(view);
    if (view.error) alert('已按最新 SQL 登记，但还没完成：' + view.error);
    else toast('已处理，后续状态会自动更新');
    loadTasks().catch(() => {});
  } catch (e) {
    alert('没有提单：' + e.message);
  }
}

async function recheckOdcRow(taskId) {
  try {
    const res = await api(`/api/tasks/${Number(taskId)}/release-followup`, {
      method: 'POST', body: JSON.stringify({ action: 'refresh' }),
    });
    toast(res.error || '已重新核验工单和生产 SQL');
    _odcSetView(await api('/api/odc/tickets'));
  } catch (e) {
    alert('核验失败：' + e.message);
  }
}

function _odcTicketLink(t) {
  const name = `ODC #${esc(t.id)}`;
  return t.url ? `<a href="${esc(t.url)}" target="_blank" rel="noopener">${name} ↗</a>` : name;
}

function _odcTimeText(strategy, scheduled) {
  if (strategy === 'TIMER') return `定时 ${scheduled ? scheduled.slice(5, 16) : '22:00'}`;
  return SQL_RUN_TEXT[strategy] || '';
}

function _odcRowHtml(r) {
  const tone = r.group === 'attention' ? 'err' : { ok: 'ok', err: 'err' }[r.tickets[0]?.tone] || 'run';
  const several = r.tickets.length > 1;
  const tickets = r.tickets.map(t => `<div>${_odcTicketLink(t)}
    <span class="hint">${esc([t.envs, several ? t.label : '', t.note].filter(Boolean).join(' · '))}</span></div>`).join('');
  const replaced = r.replaced.length
    ? `<div class="hint">已替换 ${r.replaced.map(t => `${_odcTicketLink(t)} ${esc(t.label)}`).join('、')}</div>` : '';
  const sql = [r.sql_types.join('、'), r.sql_count ? `${r.sql_count} 条` : '', _odcTimeText(r.strategy, r.scheduled)];
  const buttons = [
    r.can_resubmit ? `<button class="mini-btn ${r.group === 'attention' ? 'primary' : ''}" data-key="${esc(r.key)}"
      onclick="previewResubmit(this.dataset.key)">${r.group === 'attention' ? '重新提单' : '改执行方式 / SQL'}</button>` : '',
    r.source !== 'ODC' && r.task_id && (r.pending || r.group === 'attention')
      ? `<button class="mini-btn" onclick="recheckOdcRow(${Number(r.task_id)})">重新核验</button>` : '',
  ].join('');
  const zid = r.zid ? `<b>#${esc(r.zid)}</b>` : '';
  return `<tr>
    <td><span class="cron-badge ${tone}">${esc(r.label)}</span><div class="hint">${esc((r.at || '').slice(5, 16))}</div></td>
    <td>${r.task_id && zid ? `<a href="javascript:void(0)" onclick="jumpToWorkbenchTask(${Number(r.task_id)})">${zid}</a>` : zid}
      ${esc(r.title)} ${r.source === 'ODC' ? '<span class="cron-badge off">手工工单</span>' : ''}</td>
    <td>${tickets || '<span class="hint">还没有工单</span>'}${replaced}</td>
    <td title="${esc(r.sql_rows.join('\n'))}">${esc(sql.filter(Boolean).join(' · '))}</td>
    <td>${esc(r.hint)}
      ${r.ddl ? '<div class="odc-ddl">含加字段或建表，要在当晚统一更新前执行完，否则新代码会报缺字段</div>' : ''}
      ${r.error ? `<div class="hint" style="color:var(--danger)">${esc(r.error)}</div>` : ''}</td>
    <td class="cron-ops">${buttons}</td></tr>`;
}

function _odcGroupHtml(g) {
  const body = g.rows.length ? `<div class="cron-table-wrap"><table class="cron-table odc-table">
      <thead><tr><th style="width:130px">状态</th><th>任务</th><th style="width:210px">工单</th>
        <th style="width:180px">SQL</th><th>下一步</th><th style="width:170px">操作</th></tr></thead>
      <tbody>${g.rows.map(_odcRowHtml).join('')}</tbody></table></div>`
    : `<div class="hint">${g.key === 'attention' ? '没有需要处理的工单' : '暂无'}</div>`;
  const title = `<span>${esc(g.label)}（${g.rows.length}）</span><span class="hint">${esc(ODC_GROUP_HINT[g.key] || '')}</span>`;
  if (g.key !== 'done') return `<div class="section-card"><h4>${title}</h4>${body}</div>`;
  return `<details class="section-card" ${odcState.showDone ? 'open' : ''} ontoggle="odcState.showDone=this.open">
    <summary>${title}</summary>${body}</details>`;
}

function _odcDraftHtml() {
  const d = odcState.draft;
  if (!d) return '';
  const list = (items, cls) => items.map(x => `<div class="${cls}">${esc(x)}</div>`).join('');
  const blocked = d.blockers.length > 0;
  return `<div class="section-card" id="odcDraft" style="border-color:${blocked ? 'var(--danger)' : 'var(--primary)'}">
    <h4><span>按最新 SQL 重新提单 · #${esc(d.zid)} ${esc(d.title)}</span>
      <button class="mini-btn" onclick="closeOdcDraft()">收起</button></h4>
    ${list(d.blockers.map(x => '不能提单：' + x), 'err-banner')}
    ${list(d.warnings, 'odc-ddl')}
    <div style="margin:8px 0">${blocked ? '' : `<b>${esc(d.summary)}</b>`}
      ${d.changed ? '<span class="cron-badge run">SQL 与上次登记的不同</span>' : ''}</div>
    <div class="cron-table-wrap"><table class="cron-table"><thead><tr><th>SQL</th><th>来源</th><th>生产现状</th><th>执行时间判断</th></tr></thead>
      <tbody>${d.items.map(i => `<tr><td>${esc(i.type)} <code>${esc(i.table)}</code></td><td class="hint">${esc(i.source)}</td>
        <td>${i.envs.map(e => `<div><b>${esc(e.env)}</b> <span class="cron-badge ${e.done ? 'ok' : 'run'}">${e.done ? '已生效' : '待执行'}</span>
          <span class="hint">${esc(e.note === '待执行' ? '' : e.note)}</span></div>`).join('')}</td>
        <td class="hint">${esc(i.risk)}</td></tr>`).join('') || '<tr><td colspan="4" class="hint">没有 SQL</td></tr>'}</tbody></table></div>
    ${d.sql.map(x => `<details><summary>查看要在${esc(x.env)}执行的 SQL</summary><pre class="doc-view">${esc(x.text)}</pre></details>`).join('')}
    ${blocked ? '' : `<div class="row" style="gap:8px;margin-top:10px;align-items:center">
      ${d.new_ticket ? `<select id="odcStrategy" style="width:auto">
        <option value="">不改（${esc(_odcTimeText(d.strategy, d.scheduled))}）</option>
        ${Object.entries(SQL_RUN_TEXT).map(([k, text]) => `<option value="${k}">${text}</option>`).join('')}</select>` : ''}
      <button class="primary mini-btn" onclick="confirmResubmit()">确认${d.new_ticket ? '提单' : ''}</button>
      <span class="hint">确认时会再核对一遍，SQL 或生产状态有变化就不提交</span></div>`}
  </div>`;
}

function _odcCheckHtml() {
  const c = odcState.check;
  if (!c) return '';
  const targets = c.targets || [];
  if (!c.ok) {
    const why = c.error || targets.filter(t => !t.ok).map(t => `${t.env_label}：${t.error}`).join('；');
    return `<div class="err-banner">ODC 自检未通过：${esc(why || '请检查 config.yaml 中的 odc 配置')}</div>`;
  }
  return `<div class="hint" style="margin-bottom:10px">ODC 自检通过 · 账号 ${esc(c.account_name)} · ${targets
    .map(t => `${esc(t.env_label)} #${esc(t.database_id)} ${esc(t.datasource_name || t.database_name)}`).join(' · ')}</div>`;
}

function renderOdcPage() {
  const el = document.getElementById('odcPage');
  const v = odcState.view;
  if (!el || !v) return;
  const synced = odcState.syncing ? '正在同步 ODC…' : v.synced_at ? `ODC 同步于 ${v.synced_at.slice(5, 19)}` : '尚未同步 ODC';
  el.innerHTML = `<div class="flowmap-shell">
    <div class="flowmap-toolbar">
      <div class="row" style="gap:8px"><b>ODC 工单</b>
        ${v.attention ? `<span class="cron-badge err">需处理 ${Number(v.attention)}</span>` : '<span class="cron-badge ok">没有待处理</span>'}
        <span class="hint">${esc(synced)}</span></div>
      <div class="row" style="gap:8px;flex-wrap:wrap">
        <button class="mini-btn" ${odcState.syncing ? 'disabled' : ''} onclick="syncOdcTickets()">同步 ODC 状态</button>
        <button class="mini-btn" onclick="checkOdcStatus()">自检连通</button>
        ${v.web_url ? `<a class="mini-btn" href="${esc(v.web_url)}" target="_blank" rel="noopener" style="text-decoration:none">打开 ODC ↗</a>` : ''}
      </div>
    </div>
    ${v.configured ? '' : '<div class="err-banner">ODC 未启用或没有配置账号，不能自动提单</div>'}
    ${v.sync_error ? `<div class="err-banner">${esc(v.sync_error)}</div>` : ''}
    ${_odcCheckHtml()}${_odcDraftHtml()}${v.groups.map(_odcGroupHtml).join('')}
  </div>`;
}

// 上线台账和任务页只放一行工单状态，处理入口统一在本页。
function odcTicketLine(rel) {
  const live = rel.live_tickets || rel.followup?.tickets || [];
  const submitted = (rel.odc_tickets || []).flatMap(t =>
    (t.flow_instance_ids || []).map((id, i) => ({ id, url: t.ticket_urls?.[i], label: '已提交' })));
  const tickets = live.length ? live : submitted.length ? submitted : rel.followup ? [] : rel.existing_odc_flows || [];
  const stage = {
    waiting: '合并后自动提单', submitting: '提单结果待核实', verified: '生产已生效，无需提单',
  }[rel.odc_stage];
  if (!tickets.length && !stage) return '';
  const text = tickets.length
    ? tickets.map(t => `${_odcTicketLink(t)} ${esc(t.label || t.status || '')}`).join('、') : esc(stage);
  return `<span>${text} <a href="javascript:void(0)" onclick="switchMainPage('odc')">查看工单页</a></span>`;
}

// ---------- 交付时确认生产 SQL 的执行方式 ----------

// 备注草稿变了才重新核对。结果和选择放在内存里，任务页重绘时不丢。
const gateSql = { key: '', view: null, error: '', choice: '', ready: null, picked: null };

function pickGateSql(choice) {
  gateSql.choice = choice;
  gateSql.picked = { task: Number(gateSql.key.split('|')[0]), sql: gateSql.view.key, choice };
}

// 只改备注文字时保留人工选择。SQL 也变了就取更谨慎的，和上线时的规则一致。
function _gateSqlDefault(taskId, view) {
  const p = gateSql.picked;
  if (!p || p.task !== Number(taskId)) return view.strategy;
  const order = ['AUTO', 'TIMER', 'MANUAL'];
  return p.sql === view.key || order.indexOf(p.choice) > order.indexOf(view.strategy) ? p.choice : view.strategy;
}

function loadGateSql(taskId, note) {
  const key = `${Number(taskId)}|${note || ''}`;
  if (gateSql.key === key) return gateSql.ready;
  Object.assign(gateSql, { key, view: null, error: '', choice: '' });
  const done = patch => {
    if (gateSql.key !== key) return;
    Object.assign(gateSql, patch);
    const el = document.getElementById('gateSql');
    if (el) el.innerHTML = _gateSqlHtml();
  };
  gateSql.ready = api('/api/odc/delivery-sql', {
    method: 'POST', background: true, body: JSON.stringify({ task_id: Number(taskId), note: note || '' }),
  }).then(view => done({ view, choice: _gateSqlDefault(taskId, view) }), e => done({ error: e.message }));
  return gateSql.ready;
}

function gateSqlBox(taskId, note) {
  loadGateSql(taskId, note);
  return `<div id="gateSql">${_gateSqlHtml()}</div>`;
}

function _gateSqlHtml() {
  const v = gateSql.view;
  if (gateSql.error) {
    return `<div class="odc-ddl">生产 SQL 没核对成功：${esc(gateSql.error)}。交付后按默认规则执行，合并前可在「ODC 工单」页改</div>`;
  }
  if (!v) return '<div class="hint">正在核对本单的生产 SQL…</div>';
  if (!v.count) return v.items.length ? '<div class="hint">本单 SQL 在生产已全部生效，不用提工单</div>' : '';
  const names = { AUTO: '立即执行', TIMER: `晚上 ${v.night} 执行`, MANUAL: '手动执行' };
  const order = { BREAKING: 0, HIGH: 1, LOW: 2 };
  const todo = v.items.filter(i => i.envs.some(e => !e.done)).sort((a, b) => order[a.level] - order[b.level]);
  return `<div class="form-field"><label>生产 SQL 审核通过后怎么执行（${Number(v.count)} 条，Master 全部合并后自动提工单）</label>
    <div class="row" style="gap:18px">${Object.entries(names).map(([k, name]) => `<label class="check-row" style="margin:0">
      <input type="radio" name="gateSqlRun" value="${k}" ${gateSql.choice === k ? 'checked' : ''} onchange="pickGateSql(this.value)" />
      ${esc(name)}${v.suggested === k ? '（建议）' : ''}</label>`).join('')}</div>
    ${todo.slice(0, 12).map(i => `<div class="${i.level === 'LOW' ? 'hint' : 'odc-ddl'}">
      <code>${esc(i.type === 'OTHER' ? 'SQL' : i.type)} ${esc(i.table)}</code> ${esc(i.risk)}</div>`).join('')}
    ${todo.length > 12 ? `<div class="hint">另有 ${todo.length - 12} 条</div>` : ''}
    ${v.warnings.map(w => `<div class="odc-ddl">${esc(w)}</div>`).join('')}</div>`;
}

// 批准交付时取当前选择。备注刚改过就等核对完，再在确认框里写明执行方式。
async function gateSqlChoice(taskId, note) {
  if (gateSql.key !== `${Number(taskId)}|${note || ''}` || !(gateSql.view || gateSql.error)) toast('正在核对生产 SQL，请稍候');
  await loadGateSql(taskId, note);
  const v = gateSql.view;
  if (!v) return { strategy: '', tip: '\n\n生产 SQL 没核对成功，将按默认规则执行。' };
  return v.count ? { strategy: gateSql.choice, tip: `\n\n生产 SQL ${v.count} 条，${SQL_RUN_TEXT[gateSql.choice]}。` } : { strategy: '', tip: '' };
}
