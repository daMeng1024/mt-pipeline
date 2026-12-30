// 判定仍由后端负责。直接读打卡明细，旧任务也能同时看到失败与阻塞，无需重跑。
function renderSelftestIssues(task, progress) {
  const gate = task.selftest_gate;
  if (!['blocked', 'fail'].includes(gate?.status) || task.selftest_mode === 'manual_local'
      || ['SELFTESTING', 'WAIT_MANUAL_SELFTEST'].includes(task.status)
      || !Array.isArray(progress?.items)) return '';

  const items = progress.items;
  const group = (status, label) => {
    const rows = items.filter(it => it.status === status);
    if (!rows.length) return '';
    return `<details open class="selftest-issue-group ${status}">
      <summary>${label} ${rows.length} 项</summary>
      ${rows.map(it => `<button type="button" class="selftest-issue" data-checkpoint="${esc(it.id)}"
          onclick="jumpToSelftestCheckpoint(this.dataset.checkpoint)">
        <code>${esc(it.id)}</code>
        <strong>${esc(it.scenario || it.title || '未命名检查点')}</strong>
        <span>${esc(it.note || '未记录原因，请核对自测报告')}</span>
        <span class="issue-link">定位 ↓</span>
      </button>`).join('')}
    </details>`;
  };
  const groups = group('fail', '失败') + group('blocked', '阻塞');
  if (!groups) return '';

  // 保留原始判定中的跨轮复测、缺失检查点等信息，不把所有未完成项都标成阻塞。
  const stats = progress.summary;
  return `<div class="selftest-issues">
    <strong>自测未通过</strong>
    ${stats?.counts ? ` · 通过 ${esc(stats.counts.pass)}/${esc(stats.total)}，失败 ${esc(stats.counts.fail)}，跳过 ${esc(stats.counts.skip)}，未完成 ${esc(stats.total - stats.done)}` : ''}
    ${groups}
    <details class="selftest-verdict"><summary>查看完整判定</summary>${esc(gate.detail)}</details>
  </div>`;
}

// 跨阶段查看时先切回自测。在自测页内直接定位，避免重新渲染丢失未提交的输入。
function jumpToSelftestCheckpoint(id) {
  if (normalizeStageTab(state.activeTab) !== 'selftest') switchTab('selftest');
  const row = document.getElementById('selftest-checkpoint-' + id);
  if (!row) return toast('检查点已变化，请刷新任务详情');
  row.focus({preventScroll: true});
  row.scrollIntoView({block: 'center'});
}
