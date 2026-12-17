// Master 上线 & ODC 工单自动化工作台（0 AI 额度常驻监听 + 手动预检/执行 + 双向跳转）。
// 依赖 app.js 的 api / esc / toast / renderMarkdown / switchMainPage / selectTask。

const releaseState = {
  overview: null,
  loading: false,
  runningAction: false,
  inputRef: '',
  strategyOverride: '',
  lastReport: null,   // 最近一次预检/执行返回结果
  odcCheck: null,     // 最近一次 ODC 连通自检结果
};

async function loadReleasePage(silent = false) {
  const el = document.getElementById('releasePage');
  if (!el) return;
  if (!releaseState.overview && !silent) {
    el.innerHTML = '<div class="flowmap-shell"><div class="hint">正在读取 Master 上线与 ODC 工单状态…</div></div>';
  }
  releaseState.loading = true;
  try {
    releaseState.overview = await api('/api/master-release/overview');
  } catch (e) {
    el.innerHTML = `<div class="flowmap-shell"><div class="cron-error">读取 Master 上线状态失败：${esc(e.message)}</div></div>`;
    return;
  } finally {
    releaseState.loading = false;
  }
  renderReleasePage();
}

async function openMasterReleaseForTask(zentaoId, autoDryRun = true) {
  releaseState.inputRef = String(zentaoId || '').trim();
  releaseState.strategyOverride = '';
  switchMainPage('release');
  await loadReleasePage(true);
  if (autoDryRun && releaseState.inputRef) {
    await runReleaseByInput(true, releaseState.inputRef);
  }
}

async function jumpToWorkbenchTask(taskId) {
  const tid = Number(taskId);
  if (!tid) return;
  switchMainPage('workbench');
  if (typeof selectTask === 'function') {
    await selectTask(tid);
  }
}

async function pollReleaseGroupNow() {
  try {
    const res = await api('/api/master-release/poll', { method: 'POST' });
    toast(res.handled ? `从通知群捕捉并处理了 ${res.handled} 条提 master 消息` : '已拉取通知群最新消息（暂无新 @你的 提 master 通知）');
    await loadReleasePage(true);
  } catch (e) {
    alert('拉取通知群消息失败：' + e.message);
  }
}

async function checkOdcStatus() {
  try {
    toast('正在只读校验 ODC 登录与生产库匹配…');
    releaseState.odcCheck = await api('/api/master-release/odc-check', { method: 'POST' });
    toast(releaseState.odcCheck.ok ? 'ODC 登录与亿品/梦旋生产库匹配通过' : 'ODC 自检未完全就绪，请看提示条');
    renderReleasePage();
  } catch (e) {
    alert('ODC 自检失败：' + e.message);
  }
}

async function runReleaseByInput(dryRun, explicitRef = '') {
  const inEl = document.getElementById('relZentaoInput');
  const selEl = document.getElementById('relStrategySelect');
  if (inEl && !explicitRef) releaseState.inputRef = inEl.value.trim();
  if (explicitRef) releaseState.inputRef = String(explicitRef).trim();
  if (selEl) releaseState.strategyOverride = selEl.value;

  const ref = releaseState.inputRef;
  if (!ref) {
    alert('请先输入禅道单号或链接（例如 18813 或 bug-20329）');
    return;
  }
  if (!dryRun) {
    const stratTip = releaseState.strategyOverride === 'AUTO'
      ? '【强制立即执行 SQL】'
      : releaseState.strategyOverride === 'TIMER'
        ? '【强制晚上 22:00 定时执行 SQL】'
        : '【自动按语法与生产表行数判定立即/22:00 定时】';
    if (!confirm(`确认对 #${ref} 执行 Master 上线自动化？\n\n• 冲突处理：如有冲突先自动尝试合入最新 master\n• ODC 工单：${stratTip}\n• GitLab MR：去掉 Draft 并按项目规则指派组长 wupy`)) {
      return;
    }
  }

  releaseState.runningAction = true;
  renderReleasePage();
  try {
    const res = await api(`/api/master-release/${encodeURIComponent(ref)}`, {
      method: 'POST',
      body: JSON.stringify({
        dry_run: Boolean(dryRun),
        strategy_override: releaseState.strategyOverride || '',
        notify_control_group: !dryRun,
      }),
    });
    releaseState.lastReport = res;
    toast(res.ok ? (dryRun ? `#${res.zentao_id} 预检完成` : `#${res.zentao_id} Master 上线执行完成`) : `#${res.zentao_id} 需人工介入，请看报告`);
    await loadReleasePage(true);
  } catch (e) {
    alert((dryRun ? '预检失败：' : '执行失败：') + e.message);
  } finally {
    releaseState.runningAction = false;
    renderReleasePage();
  }
}

function _renderStrategyBadge(strat, schedStr, sqlCount) {
  if (!sqlCount || strat === 'NONE') {
    return '<span class="cron-badge off">无生产 SQL</span>';
  }
  if (strat === 'ALREADY_EXECUTED') {
    return `<span class="cron-badge on">✓ 生产已执行 (${Number(sqlCount)}条)</span>`;
  }
  if (strat === 'AUTO') {
    return `<span class="cron-badge on">⚡ 立即执行 (${Number(sqlCount)}条)</span>`;
  }
  return `<span class="cron-badge" style="background:#fef3c7;color:#92400e;border:1px solid #fcd34d;">🕙 定时 ${esc(schedStr || '22:00')} (${Number(sqlCount)}条)</span>`;
}

function _renderOdcCheckBanner() {
  const chk = releaseState.odcCheck;
  if (!chk) return '';
  if (!chk.ok) {
    const tgtErrs = (chk.targets || []).filter(t => !t.ok).map(t => `${t.env_label}: ${t.error}`).join('；');
    return `
      <div class="err-banner" style="margin-bottom:12px;">
        <strong>⚠️ ODC 只读自检未通过：</strong>${esc(chk.error || tgtErrs || '请检查 config.yaml 中 odc 配置')}
      </div>`;
  }
  const tgtDesc = (chk.targets || [])
    .map(t => `${esc(t.env_label)} → <code>#${esc(t.database_id)} ${esc(t.datasource_name || t.database_name)}</code>`)
    .join(' · ');
  return `
    <div style="margin-bottom:12px;padding:8px 12px;background:#ecfdf5;border:1px solid #86efac;border-radius:8px;font-size:13px;color:#065f46;">
      ✅ <strong>ODC 自检通过</strong>：账号 <code>${esc(chk.account_name)}</code>（org=#${esc(chk.organization_id ?? '-')}） · ${tgtDesc}
    </div>`;
}

function _renderLastReportCard(taskIndex) {
  const rep = releaseState.lastReport;
  if (!rep) return '';
  const linkedTask = taskIndex[String(rep.zentao_id || '')];
  const borderCol = rep.ok ? '#16a34a' : '#d97706';
  const bgCol = rep.ok ? '#f0fdf4' : '#fffbeb';
  const allMrsMerged = (rep.mrs || []).length > 0 && (rep.mrs || []).every(m => m.already_merged);
  const noPendingSql = !rep.sql_count || rep.execution_strategy === 'NONE' || rep.execution_strategy === 'ALREADY_EXECUTED';
  const alreadyAllDone = rep.ok && allMrsMerged && noPendingSql;
  return `
    <div class="section-card" style="margin-bottom:14px;border-color:${borderCol};background:${bgCol};">
      <h4 style="margin-bottom:8px;">
        <span>${rep.dry_run ? '🔎 最近一次预检报告' : '🚀 最近一次正式执行结果'} · <code>#${esc(rep.zentao_id)}</code></span>
        <div class="row" style="gap:6px;">
          ${linkedTask ? `<button class="mini-btn" onclick="jumpToWorkbenchTask(${Number(linkedTask.id)})">📋 跳回工作台 #${esc(rep.zentao_id)}</button>` : ''}
          ${rep.dry_run
            ? (alreadyAllDone
              ? '<span class="cron-badge on">✓ 代码与生产 SQL 均已上线完结</span>'
              : `<button class="mini-btn primary" onclick="runReleaseByInput(false, '${esc(rep.zentao_id)}')">🚀 按此结果正式执行</button>`)
            : ''}
          <button class="mini-btn" onclick="releaseState.lastReport=null;renderReleasePage();">收起</button>
        </div>
      </h4>
      <div class="md-body" style="background:#fff;padding:10px 14px;border-radius:6px;border:1px solid #e2e8f0;">
        ${renderMarkdown(rep.markdown || '')}
      </div>
    </div>`;
}

function renderReleasePage() {
  const el = document.getElementById('releasePage');
  const ov = releaseState.overview;
  if (!el || !ov) return;

  const poller = ov.poller || {};
  const odc = ov.odc || {};
  const taskIndex = ov.task_index || {};
  const candidates = ov.delivered_tasks || [];
  const history = ov.history || [];

  const pollerBadge = poller.enabled
    ? `<span class="cron-badge on">监听开启 (${Number(poller.poll_interval_sec || 30)}s)</span>`
    : '<span class="cron-badge off">监听未启用</span>';
  const odcBadge = odc.configured
    ? `<span class="cron-badge on">ODC 已配凭据 (${esc(odc.ticket_mode)})</span>`
    : '<span class="cron-badge off">ODC 未配账号</span>';

  const candRows = candidates.map(t => `
    <tr>
      <td>
        ${t.promoted
          ? '<span class="cron-badge on">已转正 Master</span>'
          : '<span class="cron-badge" style="background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe;">待提 Master</span>'}
      </td>
      <td>
        <div>
          <a href="javascript:void(0)" onclick="jumpToWorkbenchTask(${Number(t.id)})" title="点击跳转回任务工作台详情"><b>#${esc(t.zentao_id)}</b></a>
          <span style="margin-left:6px;">${esc(t.title)}</span>
        </div>
        <div class="hint">
          项目：<code>${esc(t.project)}</code>
          ${t.branch_name ? ` · 分支：<code>${esc(t.branch_name)}</code>` : ''}
          ${t.zentao_url ? ` · <a href="${esc(t.zentao_url)}" target="_blank" rel="noopener">禅道详情 ↗</a>` : ''}
        </div>
      </td>
      <td class="hint">${esc(t.updated_at || '-')}</td>
      <td class="cron-ops">
        <button class="mini-btn" onclick="jumpToWorkbenchTask(${Number(t.id)})">📋 工作台</button>
        <button class="mini-btn" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(true, '${esc(t.zentao_id)}')">🔎 预检</button>
        <button class="mini-btn primary" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(false, '${esc(t.zentao_id)}')">🚀 提 Master & SQL</button>
      </td>
    </tr>
  `).join('');

  const histRows = history.map(h => {
    const linked = taskIndex[String(h.zentao_id || '')];
    const mrLinks = (h.mrs || []).map(m =>
      `<a href="${esc(m.web_url)}" target="_blank" rel="noopener">${esc(m.project_path.split('/').pop())}!${esc(m.mr_iid)} (${esc(m.already_merged ? 'merged' : (m.assignee_username || '-'))}) ↗</a>` +
      (m.conflict_resolved ? ' <span class="cron-badge on" title="自动合入最新 master 解除了冲突">已解冲突</span>' : '')
    ).join('<br>');

    const odcLinks = (h.odc_tickets || []).map(tk => {
      const ids = tk.flow_instance_ids || [];
      const urls = tk.ticket_urls || [];
      const pairs = ids.map((fid, i) =>
        urls[i]
          ? `<a href="${esc(urls[i])}" target="_blank" rel="noopener">ODC #${esc(fid)} ↗</a>`
          : `ODC #${esc(fid)}`
      ).join(' / ');
      return `<div>${pairs} <span class="hint">${esc(tk.database_summary || '')}</span></div>`;
    }).join('');

    const todosHtml = (h.non_sql_todos || []).length
      ? `<div style="margin-top:4px;color:#b45309;font-size:12px;">🔔 非SQL待办：${(h.non_sql_todos || []).map(x => esc(x)).join('；')}</div>`
      : '';
    const errHtml = h.blocked_reason
      ? `<div style="margin-top:4px;color:#dc2626;font-size:12px;">⚠️ ${esc(h.blocked_reason)}</div>`
      : '';

    return `
      <tr>
        <td>
          <span class="cron-badge ${h.ok ? 'on' : 'off'}" style="${h.ok ? '' : 'background:#fef2f2;color:#dc2626;border:1px solid #fecaca;'}">
            ${h.ok ? '已完成' : '需介入'}
          </span>
          <div class="hint" style="margin-top:4px;">${esc(h.at || '')}</div>
        </td>
        <td>
          <div>
            ${linked
              ? `<a href="javascript:void(0)" onclick="jumpToWorkbenchTask(${Number(linked.id)})" title="点击跳回任务工作台"><b>#${esc(h.zentao_id)}</b></a>`
              : `<b>#${esc(h.zentao_id)}</b>`}
            <span style="margin-left:6px;">${esc(h.title || '')}</span>
            ${h.zentao_url ? `<a href="${esc(h.zentao_url)}" target="_blank" rel="noopener" style="margin-left:6px;font-size:12px;">禅道 ↗</a>` : ''}
          </div>
          <div class="hint">来源：${esc(h.trigger_source || '-')}</div>
          ${errHtml}
          ${todosHtml}
        </td>
        <td>
          ${_renderStrategyBadge(h.execution_strategy, h.scheduled_time_str, h.sql_count)}
          <div style="margin-top:4px;font-size:13px;">${odcLinks || '<span class="hint">—</span>'}</div>
        </td>
        <td style="font-size:13px;">${mrLinks || '<span class="hint">—</span>'}</td>
        <td class="cron-ops">
          ${linked ? `<button class="mini-btn" onclick="jumpToWorkbenchTask(${Number(linked.id)})">📋 工作台</button>` : ''}
          <button class="mini-btn" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(true, '${esc(h.zentao_id)}')">🔎 预检</button>
          <button class="mini-btn" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(false, '${esc(h.zentao_id)}')">🔄 重跑</button>
        </td>
      </tr>`;
  }).join('');

  el.innerHTML = `
    <div class="flowmap-shell">
      <div class="flowmap-toolbar">
        <div class="row" style="gap:8px;flex-wrap:wrap;">
          <b>🚀 Master 上线 &amp; ODC 工单工作台</b>
          ${pollerBadge}
          ${odcBadge}
          <span class="hint">监听群：${esc(poller.notify_group_name || '订单组代码提交通知群')} · 上次轮询：${esc(poller.last_polled_at || '等待首轮')} · 累计自动处理 ${Number(poller.handled_count || 0)} 单</span>
        </div>
        <div class="row" style="gap:8px;flex-wrap:wrap;">
          <button class="mini-btn" onclick="pollReleaseGroupNow()">🔄 立即拉取通知群</button>
          <button class="mini-btn" onclick="checkOdcStatus()">🔌 自检 ODC 连通</button>
          ${odc.web_task_url ? `<a class="mini-btn" href="${esc(odc.web_task_url)}" target="_blank" rel="noopener" style="text-decoration:none;">↗ 打开 ODC 工单台</a>` : ''}
          <button class="mini-btn" onclick="loadReleasePage()">刷新</button>
        </div>
      </div>

      ${poller.last_error ? `<div class="err-banner" style="margin-bottom:12px;">通知群轮询异常：${esc(poller.last_error)}</div>` : ''}
      ${_renderOdcCheckBanner()}

      <div class="section-card" style="margin-bottom:14px;">
        <h4 style="margin-bottom:8px;">
          <span>⚡ 按禅道单号预检 / 提交上线（兼容流水台任务与外部手工 <code>/mr</code> 任务）</span>
          <span class="hint">规则：小表(&lt;${Number(poller.small_table_max_rows || 100000).toLocaleString()}行)安全加列/配置表 INSERT → 立即执行；大表/改存量数据 → ${esc(poller.schedule_time || '22:00')} 定时</span>
        </h4>
        <div class="row" style="gap:10px;flex-wrap:wrap;align-items:center;">
          <input
            type="text"
            id="relZentaoInput"
            value="${esc(releaseState.inputRef)}"
            oninput="releaseState.inputRef=this.value.trim()"
            onkeydown="if(event.key==='Enter'){runReleaseByInput(true);}"
            placeholder="输入禅道单号或链接（如 18813、bug-20329 或 task-view-18813.html）"
            style="flex:1;min-width:260px;"
          />
          <select id="relStrategySelect" onchange="releaseState.strategyOverride=this.value" style="width:auto;min-width:230px;">
            <option value="" ${releaseState.strategyOverride === '' ? 'selected' : ''}>🤖 自动判定 SQL 执行时间（立即 vs 22:00）</option>
            <option value="AUTO" ${releaseState.strategyOverride === 'AUTO' ? 'selected' : ''}>⚡ 强制立即执行 (AUTO)</option>
            <option value="TIMER" ${releaseState.strategyOverride === 'TIMER' ? 'selected' : ''}>🕙 强制晚上 22:00 定时 (TIMER)</option>
          </select>
          <button class="secondary" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(true)">
            ${releaseState.runningAction ? '处理中…' : '🔎 只读预检'}
          </button>
          <button class="primary" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(false)">
            ${releaseState.runningAction ? '执行中…' : '🚀 提 ODC 工单 & 转正 Master MR'}
          </button>
        </div>
      </div>

      ${_renderLastReportCard(taskIndex)}

      <div class="section-card" style="margin-bottom:14px;">
        <h4 style="margin-bottom:8px;">
          <span>📦 流水台已交付（DELIVERED）任务快捷上线池</span>
          <span class="hint">共 ${candidates.length} 条 · 点击单号可一键跳回「📋 任务工作台」</span>
        </h4>
        <div class="cron-table-wrap">
          <table class="cron-table">
            <thead><tr><th style="width:120px;">状态</th><th>任务 / 分支 / 禅道跳转</th><th style="width:160px;">最近更新</th><th style="width:270px;">操作</th></tr></thead>
            <tbody>${candRows || '<tr><td colspan="4" class="hint">当前没有处于「已交付」状态的流水台任务（外部手工提的 MR 可直接在上方输入单号操作）</td></tr>'}</tbody>
          </table>
        </div>
      </div>

      <div class="section-card">
        <h4 style="margin-bottom:8px;">
          <span>📜 Master 上线与 ODC 工单执行台账（自动监听 + 手动执行）</span>
          <span class="hint">最近 ${history.length} 条 · 同单重试按 SQL 指纹自动防重复提 ODC 工单</span>
        </h4>
        <div class="cron-table-wrap">
          <table class="cron-table">
            <thead><tr><th style="width:150px;">结果 / 时间</th><th>任务 / 触发来源 / 提醒</th><th style="width:230px;">SQL 策略 &amp; ODC 工单跳转</th><th style="width:210px;">GitLab Master MR 跳转</th><th style="width:210px;">操作</th></tr></thead>
            <tbody>${histRows || '<tr><td colspan="5" class="hint">暂无正式上线执行记录（测试在「订单组代码提交通知群」@你提 master 或在上方手动执行后会自动记录在此）</td></tr>'}</tbody>
          </table>
        </div>
      </div>
    </div>`;
}
