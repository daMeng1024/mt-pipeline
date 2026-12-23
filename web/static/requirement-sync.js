// 方案草稿只在用户明确点击时保存。切换到需求解读时仅检查版本。
function requirementSyncPayload() {
  const {task, artifacts} = state.selectedDetail;
  const normalize = text => (text || '').replace(/\r\n/g, '\n').replace(/^> 更新时间：[^\n]*\n\n?/m, '').trim();
  const edited = task.status === 'WAIT_PLAN_APPROVAL' && state.planDraftText !== null
    && normalize(state.planDraftText) !== normalize(artifacts.plan_md);
  return {plan_hash: artifacts.requirement_sync?.plan_hash, plan_content: edited ? state.planDraftText : null};
}

async function showRequirementSyncState() {
  const btn = document.getElementById('syncRequirement');
  const label = document.getElementById('requirementSyncHint');
  if (!btn || !label) return;
  const {task, artifacts} = state.selectedDetail;
  const info = artifacts.requirement_sync;
  if (!info || !artifacts.plan_md) {
    label.textContent = '生成方案后可检查变更';
    return;
  }
  if (task.is_running) {
    label.textContent = '任务执行中，完成后可查看同步状态';
    return;
  }
  if (state.reqEditMode || (state.reqDraftText !== null && state.reqDraftText !== artifacts.requirement_md)) {
    label.textContent = '请先保存需求解读或退出编辑';
    return;
  }
  const payload = requirementSyncPayload();
  let pending = info.pending;
  if (payload.plan_content !== null) {
    label.textContent = '正在检查方案草稿…';
    try {
      const check = await api(`/api/tasks/${task.id}/requirement-sync`, {
        method: 'POST', background: true, body: JSON.stringify({...payload, check_only: true}),
      });
      if (!btn.isConnected) return;
      pending = check.pending;
    } catch (err) {
      label.textContent = err.message;
      return;
    }
  }
  if (!pending) {
    label.textContent = '暂无待同步的方案变更';
    return;
  }
  btn.disabled = false;
  btn.classList.add('primary');
  if (payload.plan_content !== null) {
    btn.textContent = '保存方案并同步解读和流程图';
    label.textContent = '方案草稿有变更，保存后仍需审批';
  } else {
    label.textContent = info.failed ? '上次同步失败，已保留原文，可重试' : '方案变更待同步';
  }
}

async function syncRequirementFromPlan(taskId) {
  const payload = requirementSyncPayload();
  try {
    await api(`/api/tasks/${taskId}/requirement-sync`, {
      method: 'POST', body: JSON.stringify(payload),
    });
    if (state.selectedTaskId !== taskId) return;
    if (payload.plan_content !== null) {
      state.planDraftText = null;
      state.planEditMode = false;
    }
    state.reqDraftText = null;
    state.userPinnedTab = true;
    toast('正在按最新方案同步需求解读和流程图');
    await reloadSelectedDetail(true);
  } catch (err) {
    alert('同步未启动：' + err.message);
  }
}

async function loadRequirementHistory(panel, taskId) {
  if (!panel.open) return;
  const list = panel.querySelector('div');
  list.textContent = '正在读取变更记录…';
  try {
    const {history} = await api(`/api/tasks/${taskId}/requirement-sync/history`);
    list.innerHTML = history.map(item => {
      const heading = `<span class="muted-sm">${esc(item.time)}</span> · ${esc(item.message)}`;
      const text = [item.instructions, item.diff].filter(Boolean).join('\n');
      return text
        ? `<details><summary>${heading}</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere;max-height:360px;overflow:auto">${esc(text)}</pre></details>`
        : `<div>${heading}</div>`;
    }).join('') || '暂无变更记录';
  } catch (err) {
    list.textContent = err.message;
  }
}
