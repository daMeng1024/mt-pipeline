function openAcceptance(taskId) {
  const detail = state.selectedDetail;
  if (detail?.task?.id !== taskId || detail.task.status !== 'DELIVERED' || detail.task.is_running) return;
  const engine = detail.budget?.stage_budgets?.selftest?.engine || '自测引擎';
  const dialog = document.getElementById('acceptanceModal');
  dialog.dataset.taskId = String(taskId);
  document.getElementById('acceptanceTitle').textContent = `#${detail.task.zentao_id} · 测试环境验收`;
  document.getElementById('acceptanceEngine').textContent = engine;
  document.getElementById('acceptanceNote').value = '';
  document.getElementById('acceptanceScan').checked = false;
  openModal('acceptanceModal');
}

async function submitAcceptance() {
  const taskId = Number(document.getElementById('acceptanceModal').dataset.taskId);
  const button = document.getElementById('acceptanceSubmit');
  if (button.disabled || taskId !== state.selectedDetail?.task?.id) return;
  button.disabled = true;
  try {
    await api(`/api/tasks/${taskId}/acceptance`, {
      method: 'POST',
      body: JSON.stringify({
        deployed: true,
        note: document.getElementById('acceptanceNote').value.trim(),
        allow_scan: document.getElementById('acceptanceScan').checked,
      }),
    });
    closeModal('acceptanceModal');
    toast('正在启动测试环境验收，进度和报告见「9.交付」');
    if (state.selectedDetail?.task?.id === taskId) {
      switchTab('deliver');
      await reloadSelectedDetail(true);
    }
  } catch (error) {
    toast('验收请求异常，查看执行记录后再试。' + error.message);
  } finally {
    button.disabled = false;
  }
}

function acceptanceCard(task, report, run, history) {
  if (task.status !== 'DELIVERED') return '';
  const current = report && run && report.startsWith(`# 测试环境验收 · 第 ${run.id} 次执行\n`);
  const shot = `acceptance-${run?.id}.png`;
  return `<div class="section-card">
    <div class="row" style="justify-content:space-between;margin-bottom:8px;">
      <h4 style="margin:0;">公共测试环境验收</h4>
      <button class="primary mini-btn" onclick="openAcceptance(${task.id})" ${task.is_running ? 'disabled' : ''}>${run ? '重新验收' : '开始验收'}</button>
    </div>
    <div class="muted-sm">部署后按需启动。AI 在桌面浏览器逐项验收，完成后保留窗口供你复核。不会自动上线。</div>
    ${run ? history : ''}
    ${report ? `<details class="details-box" ${current ? 'open' : ''}>
      <summary>${current ? '本轮验收报告' : '历史验收报告（非本轮结果）'}</summary>
      <div class="details-inner md-body">${renderMarkdown(report)}
      ${current && report.includes(shot) ? `<a target="_blank" rel="noopener" href="/api/tasks/${task.id}/evidence/file?path=${esc(shot)}">查看验收截图 ↗</a>` : ''}
      </div></details>` : ''}
  </div>`;
}
