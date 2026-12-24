// 仅前台提交占用模态层。后台任务返回受理结果后，用户可以继续查看进度及中止任务。
const submitDialog = document.getElementById('submitDialog');
submitDialog.addEventListener('cancel', event => event.preventDefault());

function submissionLabel(url, body) {
  if (url.endsWith('/acceptance/confirm')) return '正在提交验收报告确认';
  if (url.endsWith('/acceptance')) return '正在启动测试环境验收';
  if (url === '/api/odc/tickets/preview') return '正在核对最新 SQL 和生产现状';
  if (url === '/api/odc/tickets/resubmit') return '正在登记并提交 ODC 工单';
  if (url.endsWith('/master-release') || /^\/api\/master-release\/[^/]+$/.test(url)) {
    if (url.endsWith('/odc-check')) return '正在核对 ODC 状态';
    if (url.endsWith('/poll')) return '正在同步上线通知';
    return JSON.parse(body || '{}').dry_run ? '正在执行上线预检' : '正在处理上线请求';
  }
  if (url === '/api/tasks' || url.endsWith('/enqueue')) return '正在创建任务';
  if (url.endsWith('/approve-plan')) return '正在提交方案审批';
  if (url.endsWith('/approve-mr')) return '正在提交交付审批';
  if (url.endsWith('/stop')) return '正在中止任务';
  if (url.endsWith('/retry')) return '正在重新启动阶段';
  if (url.endsWith('/send')) return '正在发送消息';
  if (url.endsWith('/poll')) return '正在同步最新状态';
  if (url.endsWith('/attachments')) return '正在上传附件';
  return '正在提交操作';
}

async function withSubmission(url, options, send) {
  if (submitDialog.open) throw new Error('已有操作正在提交，请等待处理完成');
  document.getElementById('submitTitle').textContent = submissionLabel(url, options.body);
  const elapsed = document.getElementById('submitElapsed');
  elapsed.textContent = '请稍候，收到响应后将自动解锁';
  const started = Date.now();
  submitDialog.showModal();
  const timer = setInterval(() => {
    elapsed.textContent = '已等待 ' + Math.floor((Date.now() - started) / 1000) + ' 秒，请勿刷新或重复提交';
  }, 1000);
  try {
    return await send();
  } catch (error) {
    if (error.name === 'TimeoutError') {
      throw new Error('等待响应超时，操作可能仍在执行。请先刷新核对结果，避免重复提交。');
    }
    throw error;
  } finally {
    clearInterval(timer);
    submitDialog.close();
  }
}

async function refreshButton(button, refresh) {
  if (button.disabled) return;
  button.disabled = true;
  button.setAttribute('aria-busy', 'true');
  try {
    await refresh();
  } catch (error) {
    toast('刷新失败，请重试。' + error.message);
  } finally {
    button.removeAttribute('aria-busy');
    button.disabled = false;
  }
}

function taskRepoLabel(task, repos) {
  const extra = task.extra_context || {};
  // 释放后仍保留历史绑定，未占用仓库时只展示目标项目。
  if (!task.repo_slot || task.status === 'CANCELLED') {
    const projects = extra.target_projects?.length ? extra.target_projects : [task.project];
    return projects.join(' + ');
  }
  const slots = new Set([task.repo_slot]);
  for (const {repo_slot: slot} of extra.bound_repos || []) {
    if (!slot) continue;
    if (extra.released_repo_slots?.includes(slot) &&
        !repos.some(r => r.name === slot && r.lock_task_id === task.id)) continue;
    slots.add(slot);
  }
  return [...slots].join(' + ');
}

function showTaskQueue(show) {
  const grid = document.getElementById('workbenchGrid');
  grid.classList.toggle('queue-open', show);
  if (matchMedia('(max-width: 900px)').matches && grid.getBoundingClientRect().top < 0) {
    grid.scrollIntoView({block: 'start'});
  }
  document.getElementById('queueToggle').textContent = show ? '返回详情' : '任务队列';
  document.getElementById('queueToggle').setAttribute('aria-expanded', String(show));
}

function showDetailLoading() {
  document.getElementById('detailHeaderTitle').textContent = '正在读取任务';
  document.getElementById('detailHeaderActions').replaceChildren();
  const body = document.getElementById('detailBody');
  body.setAttribute('aria-busy', 'true');
  body.replaceChildren(document.getElementById('detailSkeleton').content.cloneNode(true));
  syncAcceptanceFeed();
}

function showDetailError() {
  document.getElementById('detailHeaderTitle').textContent = '任务详情加载失败';
  document.getElementById('detailBody').innerHTML =
    '<div class="empty-state" role="alert"><p>暂时无法读取任务，请检查控制台连接。</p>' +
    '<button type="button" onclick="selectTask(state.selectedTaskId)">重新加载</button></div>';
}
