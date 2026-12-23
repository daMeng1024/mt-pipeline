// 仅在打开已交付任务或手动刷新时查表，SSE 详情更新不重复请求。
let acceptancePolicy = null;
function acceptanceMode(task) {
  if (task.status !== 'DELIVERED' || task.release_phase === 'merged') return 'inactive';
  return acceptancePolicy?.taskId === task.id ? acceptancePolicy.mode : 'loading';
}

async function loadAcceptancePolicy(task) {
  if (acceptanceMode(task) === 'inactive') {
    acceptancePolicy = null;
    return;
  }
  if (acceptancePolicy?.taskId === task.id) return;
  const request = {taskId: task.id, mode: 'loading'};
  acceptancePolicy = request;
  try {
    const data = await api(`/api/tasks/${task.id}/acceptance/policy`, {cache: 'no-store'});
    request.mode = ['required', 'optional', 'unknown'].includes(data.mode) ? data.mode : 'inactive';
  } catch {
    request.mode = 'unknown';
  }
  if (acceptancePolicy !== request || state.selectedTaskId !== task.id) return;
  const strategyId = `relTaskStrategySelect-${task.id}`;
  const strategy = document.getElementById(strategyId)?.value;
  renderDetail();
  const selector = document.getElementById(strategyId);
  if (selector && strategy !== undefined) selector.value = strategy;
  if (state.mainPage === 'flowmap') renderFlowmapPage();
}

function acceptanceLabel(mode) {
  return ({required: '本人必测', optional: '选测', unknown: '测试人待确认 · 选测', loading: '正在核对测试人', inactive: '历史记录'})[mode] || '';
}

function openAcceptance(taskId) {
  const detail = state.selectedDetail;
  if (detail?.task?.id !== taskId || acceptanceMode(detail.task) === 'inactive' || detail.task.is_running) return;
  if (!state.health?.features?.acceptance_preview) {
    toast('验收画面接口尚未加载，请在控制台重启后刷新页面');
    return;
  }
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
    toast('正在启动测试环境验收，进度和报告见「10.验收」');
    if (state.selectedDetail?.task?.id === taskId) {
      switchTab('acceptance');
      await reloadSelectedDetail(true);
    }
  } catch (error) {
    toast('验收请求异常，查看执行记录后再试。' + error.message);
  } finally {
    button.disabled = false;
  }
}

function acceptanceCard(detail, run, history) {
  const {task, artifacts: art = {}, live_progress: live, acceptance_confirmation: review} = detail;
  const mode = acceptanceMode(task);
  const report = art.acceptance_md || '';
  const current = run && report.startsWith(`# 测试环境验收 · 第 ${run.id} 次执行\n`);
  const shot = `acceptance-${run?.id}.png`;
  const running = task.is_running && run?.status === 'RUNNING';
  const ready = mode !== 'inactive' && mode !== 'loading';
  const showShot = !running && art.evidence_files?.includes(shot);
  return `<section class="section-card acceptance-card">
    <div class="row acceptance-head">
      <div>
        <h4>公共测试环境验收 <span class="status-badge ${mode === 'required' ? 'st-WAIT_PLAN_APPROVAL' : 'st-QUEUED'}">${esc(acceptanceLabel(mode))}</span></h4>
        <div class="muted-sm">${mode === 'loading' ? '正在核对测试负责人…' : !ready ? '当前任务无需验收。'
          : running ? '正在测试环境中逐项核对，请在下方查看实时画面。'
          : review?.status === 'sent' ? '本轮已确认，重新验收需要再次确认报告。' : mode === 'required'
          ? '验收通过后需要你确认报告。确认后写入禅道并执行上线流程。'
          : '确认部署后可手动启动。验收不会自动触发上线。'}</div>
      </div>
      ${running
        ? `<button class="danger mini-btn" onclick="stopTask(${task.id})">中止验收</button>`
        : `<button class="${review?.status === 'sent' ? '' : 'primary'} mini-btn" onclick="openAcceptance(${task.id})" ${!ready || task.is_running ? 'disabled' : ''}>${run ? '重新验收' : '开始验收'}</button>`}
    </div>
    ${running ? `<div class="acceptance-live">
      <span class="pulse-dot"></span><strong id="acceptanceFeed">连接画面中</strong>
      <span id="liveTimerText">${fmtElapsed(live?.elapsed_sec || 0)}</span>
      <span id="liveSummaryText">${esc(live?.summary || run.summary || '正在启动浏览器')}</span>
    </div>
    <div class="acceptance-frame" id="acceptanceFrame" data-url="/api/tasks/${task.id}/acceptance/${run.id}/preview">
      <span class="muted-sm"><i class="busy-ring"></i> 正在等待测试环境页面…</span>
      <img alt="AI 正在操作的测试环境页面" hidden>
    </div>` : ''}
    ${current && mode === 'required' && review ? confirmationPanel(detail, run) : ''}
    ${run ? history : ''}
    <div class="${showShot && current ? 'acceptance-result' : ''}">
    ${showShot ? `<figure class="acceptance-frame"><figcaption>本轮结束画面 · #${run.id} · 点击放大</figcaption>
      <img src="/api/tasks/${task.id}/evidence/file?path=${esc(shot)}" alt="本轮验收截图" onclick="openImageLightbox(this.src, this.alt)">
    </figure>` : ''}
    ${report ? `<details class="details-box" ${current && !running ? 'open' : ''}>
      <summary>${current ? '本轮验收报告' : '历史验收报告（非本轮结果）'}</summary>
      <div class="details-inner md-body">${renderMarkdown(report)}</div></details>` : ''}
    </div>
  </section>`;
}

function confirmationPanel(detail, run) {
  const { task, acceptance_confirmation: review, step_runs: runs } = detail;
  const record = runs.find(r => r.stage === 'acceptance_confirm' && r.id > run.id);
  const result = record ? `<span class="muted-sm">${esc(record.summary || '正在处理确认请求')}</span>` : '';
  if (review.status === 'sent') {
    return `<div class="gate-jump-bar ${record?.status === 'FAILED' ? '' : 'note-verified'}"><span>报告已确认 · ${result || '禅道备注已回读'}</span>
      <button class="mini-btn" onclick="switchTab('release')">查看上线记录</button></div>`;
  }
  const retry = review.status === 'unverified';
  return `<div class="gate-jump-bar"><span>${retry ? '禅道备注待核对，不会重复发送。' : '验收已通过，等待你确认本轮报告。'} ${result}</span>
    <button class="primary mini-btn" onclick="openAcceptanceConfirmation()" ${task.is_running ? 'disabled' : ''}>
      ${retry ? '回读备注并继续上线' : '确认报告并上线'}</button></div>`;
}

function openAcceptanceConfirmation() {
  const {task, acceptance_confirmation: review} = state.selectedDetail;
  if (!review || review.status === 'sent' || task.is_running || acceptanceMode(task) !== 'required') return;
  const modal = document.getElementById('acceptanceConfirmation');
  modal.dataset.taskId = task.id;
  modal.dataset.runId = review.run_id;
  modal.dataset.digest = review.report_hash;
  document.getElementById('confirmationTitle').textContent = `#${task.zentao_id} · 确认第 ${review.run_id} 次验收报告`;
  const preview = document.getElementById('confirmationNote');
  const file = review.attachment;
  modal.dataset.attachmentHash = file?.sha256 || '';
  if (review.note_html) {
    preview.innerHTML = DOMPurify.sanitize(review.note_html, {ALLOWED_TAGS: ['p', 'strong', 'ul', 'li'], ALLOWED_ATTR: []});
  } else {
    preview.innerHTML = `<pre>${esc(review.note)}</pre>`;
  }
  const attachment = document.getElementById('confirmationAttachment');
  attachment.open = false;
  attachment.hidden = !file;
  document.getElementById('confirmationFile').textContent = file
    ? `附件预览 · ${file.name}${file.redacted ? '（已隐藏敏感行）' : ''}` : '';
  document.getElementById('confirmationMarkdown').textContent = file?.content || '';
  const retry = review.status === 'unverified';
  document.getElementById('confirmationAction').textContent = retry
    ? (file ? '只回读已有备注并核对附件，不重复上传或发送。' : '仅核对禅道已有备注，匹配成功后继续上线。')
    : '确认后将以下摘要和 Markdown 附件写入禅道。请核对附件内容，截图不上传。';
  document.getElementById('confirmAndRelease').textContent = retry ? '回读并继续上线' : '确认写入禅道并上线';
  openModal('acceptanceConfirmation');
}

async function submitAcceptanceConfirmation() {
  const {taskId, runId, digest, attachmentHash} = document.getElementById('acceptanceConfirmation').dataset;
  const button = document.getElementById('confirmAndRelease');
  const detail = state.selectedDetail;
  if (button.disabled) return;
  if (Number(taskId) !== state.selectedTaskId || detail?.acceptance_confirmation?.report_hash !== digest ||
      (detail.acceptance_confirmation.attachment?.sha256 || '') !== attachmentHash) {
    closeModal('acceptanceConfirmation');
    return toast('任务或报告已变化，请重新核对');
  }
  button.disabled = true;
  try {
    await api(`/api/tasks/${taskId}/acceptance/confirm`, {
      method: 'POST', body: JSON.stringify({confirmed: true, run_id: Number(runId), report_hash: digest, attachment_hash: attachmentHash || null}),
    });
    toast('确认请求已提交，正在复核测试人和报告');
  } catch (e) {
    toast('请核对当前执行状态。' + e.message);
  } finally {
    closeModal('acceptanceConfirmation');
    button.disabled = false;
    if (Number(taskId) === state.selectedTaskId) await reloadSelectedDetail(true);
  }
}


// 详情重绘时保留同一轮画面。切换任务、节点或离开工作台后停止取帧。
let acceptanceFeed = null;
function syncAcceptanceFeed() {
  const frame = document.getElementById('acceptanceFrame');
  const url = frame?.dataset.url;
  if (acceptanceFeed && url === acceptanceFeed.url) {
    if (frame !== acceptanceFeed.frame) frame.replaceWith(acceptanceFeed.frame);
    return;
  }
  if (acceptanceFeed) {
    clearTimeout(acceptanceFeed.timer);
    acceptanceFeed.controller.abort();
    if (acceptanceFeed.src) URL.revokeObjectURL(acceptanceFeed.src);
    acceptanceFeed = null;
  }
  if (!url) return;
  const feed = { url, frame, missing: 0, controller: new AbortController() };
  acceptanceFeed = feed;
  const image = frame.querySelector('img');
  async function refresh() {
    if (acceptanceFeed !== feed || !frame.isConnected) return;
    const status = document.getElementById('acceptanceFeed');
    if (!document.hidden && state.mainPage === 'workbench') {
      try {
        const response = await fetch(url, {cache: 'no-store', signal: feed.controller.signal});
        if (acceptanceFeed !== feed) return;
        if (response.status === 404 && ++feed.missing === 3) {
          // SSE 在结束时断开，也能切换到最终报告。
          feed.missing = 0;
          await reloadSelectedDetail(true);
        }
        if (!response.ok) throw new Error();
        feed.missing = 0;
        if (response.status === 204) {
          image.hidden = true;
          frame.querySelector('span').hidden = false;
          status.textContent = '连接画面中';
        } else {
          const blob = await response.blob();
          if (acceptanceFeed !== feed) return;
          if (feed.src) URL.revokeObjectURL(feed.src);
          image.src = feed.src = URL.createObjectURL(blob);
          image.hidden = false;
          frame.querySelector('span').hidden = true;
          status.textContent = '实时画面';
          const summary = document.getElementById('liveSummaryText');
          if (summary.textContent === '正在连接测试环境') summary.textContent = '正在验收测试环境页面';
        }
      } catch {
        if (acceptanceFeed === feed) status.textContent = '画面暂不可用，正在重连';
      }
    }
    if (acceptanceFeed === feed) feed.timer = setTimeout(refresh, 1000);
  }
  refresh();
}
