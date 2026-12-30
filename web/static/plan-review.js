// 复核卡片只展开真正的决策，技术风险独立提示，原始意见保留在明细。
const PLAN_REVIEW_RESULTS = [
  ['ask_user', '待你判断'],
  ['unverified', '技术待核实'],
  ['adopted', '已改进方案'],
  ['rejected', '未采纳'],
  ['duplicate', '已合并'],
  ['original', '旧版原始意见'],
];

function planReviewItems(review) {
  // 旧版 OpenSpec 一律写 ask_user，没有经过作者裁决。只纠正展示，不覆盖历史记录。
  return (review.items || []).map(i => i.result === 'ask_user' && !i.question
    ? {...i, result: 'original'} : i);
}

function planReviewIsStale(review, art) {
  if (review?.spec_version && review.spec_version !== state.selectedDetail?.task?.extra_context?.openspec?.version) return true;
  const now = art.requirement_sync?.plan_hash;
  return Boolean(review?.plan_hash && now && review.plan_hash !== now);
}

function planReviewItemHtml(item, author, canAnswer) {
  const row = (name, text) => text ? `<div style="margin-top:3px;"><b>${name}：</b>${esc(text)}</div>` : '';
  const original = `<div><code>${esc(item.id)}</code> <span class="muted-sm">${esc(item.level)}</span> <b>${esc(item.title)}</b></div>${
    row('依据', item.evidence)}${row('会出问题的场景', item.scenario)}${row('复核建议', item.suggestion)}`;
  const conclusion = row(`${esc(author)} 的核实结论`, item.reason);
  const content = item.question
    ? `<b>${esc(item.question)}</b>${conclusion}<details><summary>查看原始意见</summary>${original}</details>`
    : original + row('合并至', item.duplicate_of) + conclusion;
  return `
    <div style="padding:8px 0;border-top:1px solid var(--border);font-size:12.5px;white-space:pre-wrap;overflow-wrap:anywhere;">${content}${canAnswer ? `<div class="row" style="gap:6px;margin-top:6px;">
        <button class="mini-btn" onclick="answerPlanReview('${esc(item.id)}')">回复这个问题</button>
      </div>` : ''}</div>`;
}

function renderPlanReview(t, d) {
  const art = d.artifacts || {};
  const review = art.plan_review;
  const names = d.plan_reviewers || [];
  const atGate = t.status === 'WAIT_PLAN_APPROVAL' && !t.is_running;
  if (!review && !(atGate && names.length)) return '';
  const reviewHint = '只读检查，方案作者统一核实并修订。只有实际采纳才会更新方案';
  const button = atGate && names.length
    ? `<button class="mini-btn" onclick="startPlanReview(${t.id})" title="由 ${esc(names.join('、'))} ${reviewHint}">${review ? '再复核一次' : '复核方案'}</button>`
    : '';
  if (!review) {
    return renderPlanReviewCard(t, {badge: '<span class="muted-sm">尚未复核</span>', button, open: false, page: false,
      body: `<div class="hint">点「复核方案」，由 ${esc(names.join('、'))} ${reviewHint}。</div>`});
  }

  const stale = planReviewIsStale(review, art);
  const items = planReviewItems(review);
  const of = key => items.filter(i => i.result === key);
  const okCount = review.reviewers.filter(r => r.status === 'ok').length;
  const pending = of('ask_user').length;
  let badge = `<span class="ov-pill ${pending ? 'warn' : ''}">待你判断 ${pending} 项</span>`;
  if (!okCount) badge = '<span class="ov-pill err">没跑成，方案未复核</span>';
  else if (!items.length) badge = '<span class="ov-pill ok">没有挑出问题</span>';
  else if (review.revise_error) badge = '<span class="ov-pill warn">裁决未完成，保留原稿</span>';
  else if (of('original').length) badge = '<span class="ov-pill warn">旧版意见未分类，可再复核一次</span>';
  else if (of('unverified').length) badge += ` <span class="ov-pill warn">技术待核实 ${of('unverified').length} 项</span>`;
  if (okCount && okCount < review.reviewers.length) badge += ' <span class="ov-pill warn">只有一家完成</span>';
  if (stale) badge = '<span class="ov-pill warn">方案已变更，以下为旧记录</span>';

  const who = review.reviewers.map(r => `<div>${esc(r.label)}（${esc(r.engine)}${r.model ? ' / ' + esc(r.model) : ''}）：${
    r.status === 'ok' ? `提出 ${Number(r.count)} 条` : `没跑成，${esc(r.error)}`}</div>`).join('');
  const groups = PLAN_REVIEW_RESULTS.filter(([key]) => of(key).length).map(([key, label]) => `
    <details class="details-box" style="margin-top:8px;" ${key === 'ask_user' && !stale ? 'open' : ''}>
      <summary style="font-size:12.5px;">${label}（${of(key).length}）</summary>
      <div class="details-inner" style="padding:0 10px 8px;">
        ${of(key).map(i => planReviewItemHtml(i, review.author, key === 'ask_user' && atGate && !stale)).join('')}
      </div>
    </details>`).join('');
  return renderPlanReviewCard(t, {
    badge, button, summary: stale ? '' : review.summary, open: atGate && !stale && (pending > 0 || !okCount),
    body: `
      ${stale ? '<div class="hint">以下是上次复核的记录，方案在那之后又改过。改动较大时可以再复核一次。</div>' : ''}
      <div class="muted-sm">${who}<div>复核时间：${esc(review.created_at)}</div></div>
      ${review.revise_error ? `<div class="hint" style="color:#b45309;">${esc(review.author)} 改稿没完成：${esc(review.revise_error)}。方案保持复核前的内容。</div>` : ''}
      ${groups}`,
  });
}

function renderPlanReviewCard(t, {badge, button, open, body, summary, page = true}) {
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
      ${summary ? `<div style="margin-top:6px;white-space:pre-wrap;overflow-wrap:anywhere;">${esc(summary)}</div>` : ''}
      ${isOpen ? body : ''}
    </div>`;
}

// 两层方案只展开给人拍板的正文，附录默认收起。旧方案没有附录标题，原样展示。
function renderPlan(md) {
  const at = String(md || '').search(/^## 附录（实现与核实细节）[ \t]*$/m);
  if (at < 0) return renderMarkdown(md);
  return `${renderMarkdown(md.slice(0, at))}
    <details class="plan-appendix"><summary>附录：实现与核实细节（给编码和复核用）</summary>${renderMarkdown(md.slice(at))}</details>`;
}

// 批准按钮旁的提醒，只提示不拦截。
function planReviewGateHint(d) {
  const art = d.artifacts || {};
  const review = art.plan_review;
  if (!review) return '';
  if (planReviewIsStale(review, art)) return '复核之后方案又改过，改动较大时可以在上方再复核一次';
  if (review.revise_error) return '复核裁决未完成，当前仍为原稿';
  const items = planReviewItems(review);
  if (items.some(i => i.result === 'original')) return '旧版复核意见未分类，可点「再复核一次」';
  const pending = items.filter(i => i.result === 'ask_user').length;
  const risks = items.filter(i => i.result === 'unverified').length;
  return [pending && `${pending} 项待你判断`, risks && `${risks} 项技术风险待核实`].filter(Boolean).join(' · ');
}

function answerPlanReview(itemId) {
  const item = (state.selectedDetail.artifacts.plan_review?.items || []).find(i => i.id === itemId);
  if (!item?.question) return;
  const head = `方案复核 ${item.id}「${item.question.replace(/\s+/g, ' ')}」我的决定：`;
  const draft = getComposerDraft('planChat');
  if (!draft.includes(head)) setComposerDraft('planChat', draft ? `${draft}\n${head}` : head);
  renderDetail();
  document.getElementById('planChatInput')?.focus();
  toast('已填入问题，请补充你的决定后更新方案');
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
