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
    if (typeof switchTab === 'function' && state.selectedDetail?.task?.status === 'DELIVERED') {
      switchTab('release');
    }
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
      ? '【审核通过后立即执行 SQL】'
      : releaseState.strategyOverride === 'TIMER'
        ? '【强制晚上 22:00 定时执行 SQL】'
        : '【自动按语法与生产表行数判定立即/22:00 定时】';
    if (!confirm(`确认对 #${ref} 执行 Master 上线自动化？\n\n• 冲突处理：如有冲突先自动尝试合入最新 master\n• GitLab MR 去掉 Draft 并按项目规则指派组长 wupy\n• 全部合并后通知个人群，再按需提交 ODC 工单 ${stratTip}`)) {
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

function _renderOdcStage(rel) {
  const tickets = rel.live_tickets || rel.followup?.tickets || [];
  if (tickets.length) {
    return tickets.map(t => {
      const progress = t.terminal == null ? '' : t.terminal ? '已停止监控' : '每 5 分钟查询';
      const details = [t.label || t.status, progress, t.check_error, t.notice && '状态通知' + t.notice].filter(Boolean);
      return `<span class="hint">ODC #${esc(t.id)} · ${esc(details.join(' · '))}</span>`;
    }).join('<br>');
  }
  const label = {
    waiting: '待全部合并并通知后提单', submitting: '提交结果待核实，勿重复提单',
    submitted: 'ODC 已提单', existing: '已有关联工单', verified: '核验已生效，无需提单',
  }[rel.odc_stage];
  return label ? `<span class="hint">${esc(label)}</span>` : '';
}

function _renderStrategyBadge(strat, schedStr, sqlCount) {
  if (!sqlCount || strat === 'NONE') {
    return '<span class="cron-badge off">无生产 SQL</span>';
  }
  if (strat === 'ALREADY_EXECUTED') {
    return `<span class="cron-badge on">✓ 生产已执行 (${Number(sqlCount)}条)</span>`;
  }
  if (strat === 'AUTO') {
    return `<span class="cron-badge on">⚡ 审核通过后立即执行 (${Number(sqlCount)}条)</span>`;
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

  const candRows = candidates.map(t => {
    const badgeCls = typeof taskStatusBadgeClass === 'function'
      ? taskStatusBadgeClass({ status: 'DELIVERED', release_phase: t.release_phase })
      : (t.promoted ? 'st-DELIVERED-promoted' : 'st-DELIVERED-pending');
    const badgeText = t.release_label || (t.promoted ? '已提Master' : '已交付·待测');
    return `
    <tr>
      <td>
        <span class="status-badge ${badgeCls}">${esc(badgeText)}</span>
      </td>
      <td>
        <div>
          <a href="javascript:void(0)" onclick="jumpToWorkbenchTask(${Number(t.id)})" title="点击跳转回任务工作台 11.上线 节点"><b>#${esc(t.zentao_id)}</b></a>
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
        <button class="mini-btn" onclick="jumpToWorkbenchTask(${Number(t.id)})">📋 11.上线</button>
        <button class="mini-btn" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(true, '${esc(t.zentao_id)}')">🔎 预检</button>
        <button class="mini-btn primary" ${releaseState.runningAction ? 'disabled' : ''} onclick="runReleaseByInput(false, '${esc(t.zentao_id)}')">🚀 提 Master & SQL</button>
      </td>
    </tr>
  `;
  }).join('');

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
          ${h.job_name ? `<div class="hint">已配置定时任务 · ${esc(h.job_name)}</div>` : ''}
          ${errHtml}
          ${todosHtml}
        </td>
        <td>
          ${_renderStrategyBadge(h.pending_sql_count === 0 ? 'ALREADY_EXECUTED' : h.execution_strategy, h.scheduled_time_str, h.batch_rows || h.sql_count)}
          ${_renderOdcStage(h)}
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
            ${releaseState.runningAction ? '执行中…' : '🚀 转正 Master MR，合并后按需提单'}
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

function renderTaskReleaseStageHtml(t, d) {
  const art = d?.artifacts || {};
  const mrRel = d?.master_release || null;
  const mw = d?.mr_watch || null;
  const mwMrs = mw?.mrs || [];
  const mwPending = (mw?.pending_comments || []).length;

  if (t.status !== 'DELIVERED') {
    const curStage = typeof defaultStageForTask === 'function' ? defaultStageForTask(t) : 'deliver';
    return `
      <div class="section-card">
        <h4 style="margin-bottom:8px;">🚀 11. 生产上线与 ODC 工单控制台</h4>
        <div class="empty-state" style="padding:28px 16px;">
          <div class="empty-title">尚未到达 11.上线 阶段</div>
          <div style="margin-bottom:12px;">
            请先在「9.交付」完成代码提交与建 MR 送测。测试测完在「订单组代码提交通知群」@你提 master 时，本阶段会自动核验生产库 SQL 并将 Master MR 去 Draft 指派组长。全部合并后通知个人群并按需提 ODC 工单。
          </div>
          <button class="primary mini-btn" onclick="switchTab('${esc(curStage)}')">返回当前阶段 →</button>
        </div>
      </div>
    `;
  }

  const phase = t.release_phase || 'pending_test';
  const badgeCls = typeof taskStatusBadgeClass === 'function' ? taskStatusBadgeClass(t) : 'st-DELIVERED';
  const badgeLbl = typeof taskStatusLabel === 'function' ? taskStatusLabel(t) : (t.release_label || '已交付');

  // GitLab MR 汇总（同时展示 dev 与 master MR 方便确认测试分支是否已合入）
  const devMrs = mwMrs.filter(m => m.target === 'dev');
  const relMrs = (mrRel?.mrs && mrRel.mrs.length)
    ? mrRel.mrs.map(m => ({
        iid: m.mr_iid,
        project_path: m.project_path,
        target: 'master',
        state: m.already_merged ? 'merged' : 'opened',
        web_url: m.web_url,
        assignee: m.assignee_username || '',
        conflict_resolved: Boolean(m.conflict_resolved),
      }))
    : mwMrs.filter(m => m.target === 'master').map(m => ({
        iid: m.iid,
        project_path: m.project_path,
        target: 'master',
        state: m.state || 'opened',
        web_url: m.web_url,
        assignee: '',
        conflict_resolved: false,
      }));

  const mrSummaryHtml = (devMrs.length || relMrs.length) ? `
    <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;font-size:13px;">
      ${devMrs.map(m => `
        <span>测试分支：<a href="${esc(m.web_url)}" target="_blank" rel="noopener">${esc(m.project_path || mw?.project_path || '')}!${esc(m.iid)} (dev · ${esc(m.state)}) ↗</a></span>
      `).join('')}
      ${relMrs.map(m => `
        <span>生产分支：<a href="${esc(m.web_url)}" target="_blank" rel="noopener"><b>${esc(m.project_path || mw?.project_path || '')}!${esc(m.iid)} (master · ${esc(m.state)}${m.assignee && m.state !== 'merged' ? ' → ' + esc(m.assignee) : ''})</b> ↗</a>
        ${m.conflict_resolved ? '<span class="cron-badge on" style="margin-left:4px;">已自动解冲突</span>' : ''}</span>
      `).join('')}
    </div>
  ` : '<span class="hint">暂未记录关联 MR，点击「🔎 只读预检」将自动从 GitLab 检索本任务对应的 Master MR。</span>';

  // 生产 SQL 与 ODC 工单汇总
  let sqlSummaryHtml = '<span class="hint">尚未执行生产 SQL 核验 —— 点击右上角「🔎 只读预检」实时比对亿品/梦旋生产库表结构与 ODC 历史工单。</span>';
  if (mrRel) {
    const batchRows = Number(mrRel.followup?.batch_rows || 0);
    const totalSql = Number(mrRel.sql_count || 0);
    const pendingSql = Number(mrRel.pending_sql_count ?? totalSql);
    const execDoneCnt = Math.max(0, totalSql - pendingSql);
    const stratBadge = totalSql === 0
      ? '<span class="cron-badge off">无生产 SQL</span>'
      : (pendingSql === 0
          ? `<span class="cron-badge on">✓ 全部已在生产执行 (${batchRows || execDoneCnt}/${batchRows || totalSql})</span>`
          : _renderStrategyBadge(mrRel.execution_strategy, mrRel.scheduled_time_str, batchRows || pendingSql));

    const newTicketLinks = (mrRel.odc_tickets || []).map(tk => {
      const ids = tk.flow_instance_ids || [];
      const urls = tk.ticket_urls || [];
      const links = ids.map((fid, i) => {
        const live = mrRel.followup?.tickets?.find(x => String(x.id) === String(fid));
        const url = live?.url || urls[i];
        return url ? `<a href="${esc(url)}" target="_blank" rel="noopener">ODC #${esc(fid)} ↗</a>` : `ODC #${esc(fid)}`;
      }).join(' / ');
      return `<span>上线工单：${links} <span class="hint">(${esc(tk.database_summary || '')})</span></span>`;
    }).join(' · ');

    const existFlows = (mrRel.existing_odc_flows || []).map(f => {
      const fid = f.id || '';
      const st = mrRel.followup?.tickets?.find(t => String(t.id) === String(fid))?.label || f.status || '-';
      const url = f.url || f.web_url || '';
      const envLbl = f.env_label || '';
      return url
        ? `<a href="${esc(url)}" target="_blank" rel="noopener">ODC #${esc(fid)}</a> <span class="hint">${esc(envLbl)} [${esc(st)}]</span>`
        : `ODC #${esc(fid)} <span class="hint">${esc(envLbl)} [${esc(st)}]</span>`;
    }).join(' · ');

    sqlSummaryHtml = `
      <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;font-size:13px;">
        ${stratBadge}
        ${_renderOdcStage(mrRel)}
        ${batchRows ? `<span class="hint">定稿 ${batchRows} 条 · 整批核验</span>` : totalSql > 0 ? `<span class="hint">共 ${totalSql} 条生产 SQL · 已生效 ${execDoneCnt} 条${pendingSql ? ' · 待核实 ' + pendingSql + ' 条' : ''}</span>` : ''}
        ${newTicketLinks ? `<span>${newTicketLinks}</span>` : ''}
        ${existFlows ? `<span>关联 ODC 工单：${existFlows}</span>` : ''}
      </div>
    `;
  }

  const reviewWarnHtml = mwPending > 0 ? `
    <div style="margin-bottom:10px;padding:8px 12px;background:#fffbeb;border:1px solid #fde68a;border-radius:7px;color:#92400e;font-size:13px;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
      <span>⚠️ 当前还有 <strong>${mwPending}</strong> 条已开启审查的 GitLab 评审评论未处理完，建议先在「9.交付」闭环后再转正 Master MR。</span>
      <button class="mini-btn" onclick="switchTab('deliver')">去 9.交付 查看评论 →</button>
    </div>
  ` : '';

  const blockedHtml = (mrRel && !mrRel.ok && mrRel.blocked_reason) ? `
    <div style="margin-bottom:10px;padding:8px 12px;background:#fef2f2;border:1px solid #fecaca;border-radius:7px;color:#b91c1c;font-size:13px;">
      <strong>🛑 上线阻断需介入：</strong>${esc(mrRel.blocked_reason)}
    </div>
  ` : '';

  const todos = mrRel?.non_sql_todos || [];
  const todosHtml = todos.length ? `
    <div style="margin-top:10px;padding:8px 12px;background:#fffbeb;border:1px solid #fde68a;border-radius:7px;color:#92400e;font-size:13px;">
      <strong>🔔 仍需人工确认的非 SQL 上线事项（Nacos / 配置 / 授权 / 定时任务）：</strong>
      <ul style="margin:4px 0 0 18px;padding:0;">
        ${todos.map(item => `<li>${esc(item)}</li>`).join('')}
      </ul>
    </div>
  ` : '';

  const releaseSlotBtn = (phase === 'merged' && t.repo_slot && !t.is_running)
    ? `<button class="mini-btn" style="border-color:#16a34a;color:#15803d;" onclick="releaseSlot('${esc(t.repo_slot)}')" title="Master MR 已合并上线，可安全释放独立仓库槽位">🔓 释放仓库锁 (${esc(t.repo_slot)})</button>`
    : '';

  const mode = acceptanceMode(t);
  const needsAcceptance = mode === 'required' && d.acceptance_confirmation?.status !== 'sent';
  const acceptanceNotice = mode === 'required'
    ? needsAcceptance
      ? `<div class="gate-jump-bar"><span>本人必测 · ${d.acceptance_passed ? '等待确认报告并回读禅道备注' : '本次交付尚未通过验收'}，手动和自动上线均已拦截。仍可只读预检。</span>
         <button class="mini-btn" onclick="switchTab('acceptance')">前往验收</button></div>`
      : '<div class="hint">本人必测 · 报告已确认，禅道备注已回读</div>'
    : mode === 'unknown' ? '<div class="hint">测试人待确认 · 可从「更多」选测，不阻断上线。</div>'
      : mode === 'loading' ? '<div class="hint">正在核对测试人…</div>' : '';

  const execBtnHtml = phase === 'merged'
    ? `<button class="mini-btn" ${t.is_running || needsAcceptance ? 'disabled' : ''} onclick="triggerMasterRelease(${t.id}, false)" title="重新核验已登记的上线记录">↻ 重新执行上线核验</button>`
    : `<button class="primary mini-btn" ${t.is_running || needsAcceptance ? 'disabled' : ''} onclick="triggerMasterRelease(${t.id}, false)">转正 MR，合并后按需提单</button>`;

  const reportDocUrl = `/api/tasks/${t.id}/docs/master_release`;
  const reportCardHtml = art.master_release_md ? `
    <div class="section-card">
      <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:6px;">
        <h4 style="margin:0;">
          上线核验与执行报告
          ${mrRel?.dry_run ? '<span class="cron-badge off" style="margin-left:6px;">最近为只读预检</span>' : '<span class="cron-badge on" style="margin-left:6px;">正式执行记录</span>'}
        </h4>
        <div class="row" style="gap:8px;align-items:center;">
          ${mrRel?.updated_at ? `<span class="hint">更新于 ${esc(mrRel.updated_at)}</span>` : ''}
          <a class="mini-btn" href="${esc(reportDocUrl)}" target="_blank" rel="noopener" style="text-decoration:none;">全屏阅读页 ↗</a>
        </div>
      </div>
      <div class="md-body">${renderMarkdown(art.master_release_md)}</div>
    </div>
  ` : '';

  return `
    <div class="section-card" style="border-color:${phase === 'blocked' ? '#dc2626' : (phase === 'merged' ? '#16a34a' : (phase === 'promoted' ? '#0f766e' : '#cbd5e1'))};">
      <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:10px;flex-wrap:wrap;gap:8px;">
        <div class="row" style="gap:8px;align-items:center;flex-wrap:wrap;">
          <h4 style="margin:0;">生产上线与 ODC 工单</h4>
          <span class="status-badge ${badgeCls}">${esc(badgeLbl)}</span>
        </div>
        <div class="row" style="gap:6px;flex-wrap:wrap;align-items:center;">
          <select id="relTaskStrategySelect-${t.id}" class="mini-select" style="width:auto;min-width:205px;" title="SQL 执行策略：默认按生产表行数(<100,000)自动判定立即执行或晚上 22:00 定时执行">
            <option value="">SQL 自动判定（立即 / 22:00）</option>
            <option value="AUTO">强制立即执行 (AUTO)</option>
            <option value="TIMER">强制 22:00 定时 (TIMER)</option>
          </select>
          <button class="mini-btn" ${t.is_running ? 'disabled' : ''} onclick="triggerMasterRelease(${t.id}, true)">只读预检</button>
          ${execBtnHtml}
          ${releaseSlotBtn}
          <button class="mini-btn" onclick="openMasterReleaseForTask('${esc(t.zentao_id)}', false)" title="查看通知群监听状态、全局上线台账与外部手工单号">全局上线台 ↗</button>
        </div>
      </div>

      <div class="hint" style="margin-bottom:10px;">
        测试在「订单组代码提交通知群」<code>@你</code> 提 master 后，自动核验 SQL、转正 MR。全部 Master MR 合并后由傻妞1号通知「个人工作消息处理」，再按需提 ODC 工单，默认勾选生成回滚备份 SQL。每 5 分钟核验工单，仅在状态变化时通知，结束后停止查询。新增定时任务先暂停，合并和配置完成后的次日 09:00 核验通过才开启，EP、MX 均开启后另发一条。
      </div>

      ${acceptanceNotice}
      ${reviewWarnHtml}
      ${blockedHtml}

      <div style="display:grid;gap:8px;padding:10px 12px;background:#f8fafc;border:1px solid var(--border);border-radius:8px;">
        <div><strong>1. GitLab 分支与 Master MR：</strong>${mrSummaryHtml}</div>
        <div><strong>2. 生产 SQL 核验与 ODC 工单：</strong>${sqlSummaryHtml}</div>
      </div>

      ${releaseFollowupHtml(t, mrRel)}
      ${todosHtml}
      <div id="masterReleaseResultBox-${t.id}" style="display:none;margin-top:10px;padding:10px 12px;background:#f8fafc;border:1px solid #cbd5e1;border-radius:8px;"></div>
    </div>
    ${reportCardHtml}
  `;
}
