// 上线后单独核验与操作，不重新提 ODC、修改 MR 或手动触发业务执行。
function releaseFollowupHtml(t, rel) {
  if (!rel?.ok || rel.dry_run) return '';
  const id = Number(t.id);
  const state = rel.followup || {};
  const spec = state.spec || {};
  const rows = Object.entries(state.jobs || {});
  const disabled = t.is_running ? 'disabled' : '';
  const btn = (action, label) =>
    `<button class="mini-btn" ${disabled} onclick="runReleaseFollowup(${id}, '${action}', this)">${esc(label)}</button>`;
  const buttons = [btn('refresh', '刷新上线状态')];
  const ready = state.configured && rows.length === 2;
  const blocked = state.tickets?.some(t => t.failed ?? (t.terminal && t.status !== 'EXECUTION_SUCCEEDED'));
  if (ready && !blocked && rows.some(([, j]) => !j.running)) buttons.push(btn('start', '一键开启 EP / MX'));
  if (ready && rows.some(([, j]) => j.running)) buttons.push(btn('pause', '暂停 EP / MX'));
  if (state.auto_at) buttons.push(btn('cancel', '取消自动开启'));
  if (state.merged && state.can_reply && !state.reply) {
    buttons.push(btn('reply', '通知个人工作消息处理'));
  }
  const task = spec.handler ? `
    <div><strong>定时任务 · ${esc(spec.name || '名称待确认')}</strong>
      <span class="hint">${esc(spec.executor)} / ${esc(spec.handler)}</span></div>
    <div>${spec.route === 'SHARDING_BROADCAST' ? '分片广播' : '一致性 HASH'} · 每天 ${esc(spec.time || '时间待确认')}（北京时间） · 错过不补跑</div>
    ${rows.map(([env, j]) => `<div><b>${esc(env.toUpperCase())} #${esc(j.id)}</b>
      <span class="cron-badge ${j.running ? 'on' : 'off'}">${j.running ? '已开启' : '已暂停'}</span>
      ${j.running && j.next ? '下次执行 ' + esc(j.next) : ''}
      ${j.first ? '首次运行' + esc(j.first) : ''}</div>`).join('')}
    ${blocked ? '<div>ODC 工单未成功，定时任务保持暂停</div>' : state.auto_at ? `<div>计划于 <b>${esc(state.auto_at.slice(0, 16))}</b> 核验通过后开启，不立即执行</div>` : ''}
    ${state.cancelled ? '<div>已取消自动开启</div>' : ''}
    ${!ready ? `<div class="row" style="gap:8px;flex-wrap:wrap">
      <label>任务名称 <input id="jobName-${id}" maxlength="80" value="${esc(spec.name || '')}" placeholder="[模块]业务名称"></label>
      <label>每日执行时间 <input id="jobTime-${id}" type="time" value="${esc(spec.time || '')}"></label>
      <input id="jobRoute-${id}" type="hidden" value="${esc(spec.route)}">
      ${btn('configure', '确认并配置 EP / MX（暂停）')}</div>` : ''}` : '';
  return `<div style="display:grid;gap:7px;margin-top:10px;font-size:13px">
    ${task}
    ${spec.blocked ? `<div style="color:#92400e">${esc(spec.blocked)}</div>` : ''}
    ${state.reply ? `<div>上线通知 · ${esc(state.reply)}${state.reply_confirmed_at ? '（群消息时间 ' + esc(state.reply_confirmed_at) + '）' : ''}</div>` : ''}
    ${state.start_reply ? `<div>定时任务开启通知 · ${esc(state.start_reply)}${state.start_reply_confirmed_at ? '（群消息时间 ' + esc(state.start_reply_confirmed_at) + '）' : ''}</div>` : ''}
    ${state.error ? `<div style="color:var(--danger)">${esc(state.error)}</div>` : ''}
    <div class="row" style="gap:6px;flex-wrap:wrap">${buttons.join('')}
      <span class="hint">仅复核本次上线，不重复提单或操作 MR</span></div>
  </div>`;
}

async function runReleaseFollowup(id, action, button) {
  const req = {action};
  if (action === 'configure') {
    req.name = document.getElementById('jobName-' + id).value.trim();
    req.daily = document.getElementById('jobTime-' + id).value;
    req.route = document.getElementById('jobRoute-' + id).value;
    if (!req.name || !req.daily) return alert('请先填写任务名称和每天的执行时间。');
    if (!confirm(`确认 EP 和 MX 每天 ${req.daily} 执行「${req.name}」？\n先建为暂停。全部 Master MR 合并且配置完成后的次日 09:00 核验通过后开启。合并和两边开启后分别通知「个人工作消息处理」。`)) return;
  } else if (action === 'start') {
    if (!confirm('请确认 EP 和 MX 均已部署此处理器。确认后仍会核验 Master、SQL、工单和执行器，开启后按计划运行，不立即触发。')) return;
    req.deployed = true;
  } else if (action === 'pause' && !confirm('暂停两边任务并取消自动开启？')) return;
  else if (action === 'cancel' && !confirm('取消次日自动开启，保留现有任务配置？')) return;
  else if (action === 'reply' && !confirm('核实全部 Master MR 合并后，由傻妞1号发送上线通知到「个人工作消息处理」？')) return;
  button.disabled = true;
  const label = button.textContent;
  button.textContent = '处理中…';
  try {
    const result = await api(`/api/tasks/${id}/release-followup`, {method: 'POST', body: JSON.stringify(req)});
    toast(result.error || '上线状态已更新');
    await Promise.all([reloadSelectedDetail(true), loadTasks()]);
  } catch (e) {
    alert(e.message);
  } finally {
    button.disabled = false;
    button.textContent = label;
  }
}
