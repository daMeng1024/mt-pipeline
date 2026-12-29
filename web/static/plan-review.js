// 方案复核：展示另外两家挑出的问题和核实结论，拿不准的由用户判断。
const PLAN_REVIEW_RESULTS = [
  ['ask_user', '待你判断', 'warn'],
  ['adopted', '已改进方案', 'ok'],
  ['rejected', '核实后不成立', ''],
];

function planReviewIsStale(review, art) {
  if (review?.spec_version && review.spec_version !== state.selectedDetail?.task?.extra_context?.openspec?.version) return true;
  const now = art.requirement_sync?.plan_hash;
  return Boolean(review?.plan_hash && now && review.plan_hash !== now);
}

function planReviewItemHtml(t, item, author, canAnswer) {
  const row = (name, text) => text ? `<div style="margin-top:3px;"><b>${name}：</b>${esc(text)}</div>` : '';
  return `
    <div style="padding:8px 0;border-top:1px solid var(--border);font-size:12.5px;white-space:pre-wrap;overflow-wrap:anywhere;"><div><code>${esc(item.id)}</code> <span class="muted-sm">${esc(item.level)}</span> <b>${esc(item.title)}</b></div>${
      row('依据', item.evidence)}${row('会出问题的场景', item.scenario)}${row('复核建议', item.suggestion)}${
      row(t.extra_context?.openspec ? '处理方式' : `${esc(author)} 的核实结论`, item.reason)}${canAnswer ? `<div class="row" style="gap:6px;margin-top:6px;">
        <button class="mini-btn" onclick="answerPlanReview('${esc(item.id)}', true)">问题成立，改方案</button>
        <button class="mini-btn" onclick="answerPlanReview('${esc(item.id)}', false)">不成立，不用改</button>
      </div>` : ''}</div>`;
}

function renderPlanReview(t, d) {
  const art = d.artifacts || {};
  const review = art.plan_review;
  const names = d.plan_reviewers || [];
  const atGate = t.status === 'WAIT_PLAN_APPROVAL' && !t.is_running;
  if (!review && !(atGate && names.length)) return '';
  const reviewHint = t.extra_context?.openspec ? '只读复核，采纳后请点「更新方案」' : '只读挑问题，核实后直接改进方案';
  const button = atGate && names.length
    ? `<button class="mini-btn" onclick="startPlanReview(${t.id})" title="由 ${esc(names.join('、'))} ${reviewHint}">${review ? '再复核一次' : '复核方案'}</button>`
    : '';
  if (!review) {
    return renderPlanReviewCard(t, {badge: '<span class="muted-sm">尚未复核</span>', button, open: false, page: false,
      body: `<div class="hint">点「复核方案」，由 ${esc(names.join('、'))} ${reviewHint}。</div>`});
  }

  const stale = planReviewIsStale(review, art);
  const items = review.items || [];
  const of = key => items.filter(i => i.result === key);
  const okCount = review.reviewers.filter(r => r.status === 'ok').length;
  const pending = of('ask_user').length;
  let badge = PLAN_REVIEW_RESULTS.filter(([key]) => of(key).length)
    .map(([key, label, cls]) => `<span class="ov-pill ${cls}">${label} ${of(key).length}</span>`).join(' ');
  if (!okCount) badge = '<span class="ov-pill err">没跑成，方案未复核</span>';
  else if (!items.length) badge = '<span class="ov-pill ok">没有挑出问题</span>';
  if (okCount && okCount < review.reviewers.length) badge += ' <span class="ov-pill warn">只有一家完成</span>';
  if (stale) badge += ' <span class="ov-pill warn">复核后方案又改过</span>';

  const who = review.reviewers.map(r => `<div>${esc(r.label)}（${esc(r.engine)}${r.model ? ' / ' + esc(r.model) : ''}）：${
    r.status === 'ok' ? `提出 ${Number(r.count)} 条` : `没跑成，${esc(r.error)}`}</div>`).join('');
  const groups = PLAN_REVIEW_RESULTS.filter(([key]) => of(key).length).map(([key, label]) => `
    <details class="details-box" style="margin-top:8px;" ${key === 'ask_user' && !stale ? 'open' : ''}>
      <summary style="font-size:12.5px;">${label}（${of(key).length}）</summary>
      <div class="details-inner" style="padding:0 10px 8px;">
        ${of(key).map(i => planReviewItemHtml(t, i, review.author, key === 'ask_user' && atGate && !stale)).join('')}
      </div>
    </details>`).join('');
  return renderPlanReviewCard(t, {
    badge, button, open: atGate && !stale && (pending > 0 || !okCount),
    body: `
      ${stale ? '<div class="hint">以下是上次复核的记录，方案在那之后又改过。改动较大时可以再复核一次。</div>' : ''}
      <div class="muted-sm">${who}<div>复核时间：${esc(review.created_at)}</div></div>
      ${review.revise_error ? `<div class="hint" style="color:#b45309;">${esc(review.author)} 改稿没完成：${esc(review.revise_error)}。方案保持复核前的内容。</div>` : ''}
      ${groups}`,
  });
}

function renderPlanReviewCard(t, {badge, button, open, body, page = true}) {
  const isOpen = isSectionOpen(t.id, 'plan_review', open);
  return `
    <div class="section-card ${isOpen ? '' : 'is-collapsed'}">
      <h4 class="collapsible-head" onclick="toggleSection(${t.id}, 'plan_review', ${open ? 'true' : 'false'})">
        <span class="collapsible-title-wrap">
          <span class="collapse-arrow">${isOpen ? '▾' : '▸'}</span><span>方案复核</span>${badge}
        </span>
        <span class="row" style="gap:6px;flex-shrink:0;" onclick="event.stopPropagation()">${button}
          ${page ? `<a class="mini-btn" href="/api/tasks/${t.id}/docs/plan_review" target="_blank" style="text-decoration:none;">阅读页 ↗</a>` : ''}
        </span>
      </h4>
      ${isOpen ? body : ''}
    </div>`;
}

// 批准按钮旁的提醒，只提示不拦截。
function planReviewGateHint(d) {
  const art = d.artifacts || {};
  const review = art.plan_review;
  if (!review) return '';
  if (planReviewIsStale(review, art)) return '复核之后方案又改过，改动较大时可以在上方再复核一次';
  const pending = (review.items || []).filter(i => i.result === 'ask_user').length;
  return pending ? `方案复核还有 ${pending} 条待你判断` : '';
}

function answerPlanReview(itemId, agreed) {
  const item = (state.selectedDetail.artifacts.plan_review?.items || []).find(i => i.id === itemId);
  if (!item) return;
  const head = `方案复核 ${item.id}「${item.title}」：`;
  // 改稿失败时原会话没见过这条意见，把依据一起带上。
  const flat = text => String(text || '').replace(/\s+/g, ' ').trim().slice(0, 600);
  const line = head + (agreed
    ? `问题成立，请改进方案。依据：${flat(item.evidence)}${item.suggestion ? `；复核建议：${flat(item.suggestion)}` : ''}`
    : '不成立，方案不用改。');
  // 改主意时替换原来那行，不重复追加。
  const kept = getComposerDraft('planChat').split('\n').filter(l => !l.startsWith(head)).join('\n').trim();
  setComposerDraft('planChat', kept ? `${kept}\n${line}` : line);
  renderDetail();
  document.getElementById('planChatInput')?.focus();
  toast(state.selectedDetail.task.extra_context?.openspec ? '已填入回复框，选完后点「更新方案」' : '已填入下方回复框，全部选完后点「发送并续聊修订方案」');
}

async function startPlanReview(taskId) {
  const {artifacts} = state.selectedDetail;
  const edited = state.planDraftText !== null && state.planDraftText !== artifacts.plan_md;
  try {
    await api(`/api/tasks/${taskId}/review-plan`, {
      method: 'POST', body: JSON.stringify({spec_version: state.selectedDetail.task.extra_context?.openspec?.version, plan_content: edited ? state.planDraftText : null}),
    });
    state.planDraftText = null;
    state.planEditMode = false;
    toast(edited ? '已保存方案并开始复核' : '已开始复核方案');
    setTimeout(() => {
      if (state.selectedTaskId === taskId) reloadSelectedDetail(true).catch(() => {});
      loadTasks().catch(() => {});
    }, 250);
  } catch (e) {
    alert('复核没有开始：' + e.message);
  }
}
