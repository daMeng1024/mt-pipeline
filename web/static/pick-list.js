/* 逐条勾选：改哪几条审查意见、复测哪些场景都由人工决定。 */
const pickLists = {};

function pickListHtml(id, items, { title, checked = () => false, open = true } = {}) {
  if (!items?.length) return '';
  const key = JSON.stringify(items);
  // 详情刷新会重绘页面，内容没变时保留已勾选的项。
  if (pickLists[id]?.key !== key) {
    pickLists[id] = { key, items, picked: new Set(items.map((_, i) => i).filter(i => checked(items[i]))) };
  }
  const { picked } = pickLists[id];
  return `
    <details class="form-field pick-list" ${open ? 'open' : ''}>
      <summary>${esc(title)}（共 ${items.length} 条）</summary>
      ${items.map((text, i) => `
        <label class="check-row">
          <input type="checkbox" ${picked.has(i) ? 'checked' : ''} onchange="setPick('${esc(id)}', ${i}, this.checked)" />
          <span>${esc(text)}</span>
        </label>`).join('')}
    </details>`;
}

function setPick(id, index, on) {
  const { picked } = pickLists[id];
  if (on) picked.add(index); else picked.delete(index);
}

function pickedIndexes(id) {
  return [...(pickLists[id]?.picked || [])].sort((a, b) => a - b);
}

function resetPickList(id) {
  delete pickLists[id];
}

/** 只保存用户主动改过的选择。核实回填、SSE 重绘时其余场景随最新建议更新。 */
function mrRetestPlan(comments, cases, failedIds = [], revisions = []) {
  const known = cases.map(c => c.id);
  const reasons = new Map(known.map(id => [id, []]));
  const required = new Set(['1.1', ...failedIds, ...revisions]);
  const uncertain = [];
  if (comments.length) {
    reasons.get('1.1')?.push('主流程');
    failedIds.forEach(id => reasons.get(id)?.push('上次失败'));
    revisions.forEach(id => reasons.get(id)?.push('验收已修订'));
    for (const c of comments) {
      const ids = c.triage?.retest;
      if (!Array.isArray(ids) || ids.some(i => !reasons.has(i))) uncertain.push(c);
      if (Array.isArray(ids)) {
        for (const id of new Set(ids)) reasons.get(id)?.push('评论 #' + c.note_id);
      }
    }
  }
  return { known, reasons, required, uncertain, ids: known.filter(i => reasons.get(i).length) };
}

function suggestedRetestIds(comments, cases, failedIds = []) {
  return mrRetestPlan(comments, cases, failedIds).ids;
}

function mrRetestSelection(id, plan) {
  const previous = pickLists[id];
  const overrides = previous?.overrides || new Map();
  const picked = plan.known.filter(i => plan.required.has(i) || (overrides.get(i) ?? plan.ids.includes(i)));
  return pickLists[id] = { ...plan, overrides, picked, open: previous?.open || false };
}

// 没有手动修改时省略 retest_ids，由后端在消费评论时读取最新核实结果。
function mrRetestPayload(id) {
  const entry = pickLists[id];
  return entry?.overrides.size ? entry.picked : undefined;
}

function mrRetestTitle(entry) {
  const mode = entry.overrides.size ? '人工调整' : entry.uncertain.length ? '已知范围' : 'AI 推荐';
  return `本轮复测 · ${mode} ${entry.picked.length}/${entry.known.length} 项`;
}

function changeMrRetest(id, action, index, on) {
  const entry = pickLists[id];
  if (action === 'reset') entry.overrides.clear();
  if (action === 'all') entry.known.forEach(i => entry.overrides.set(i, true));
  if (action === 'set') entry.overrides.set(entry.known[index], on);
  const next = mrRetestSelection(id, entry);
  const box = document.getElementById(id);
  box.querySelector('summary').textContent = mrRetestTitle(next);
  box.querySelectorAll('input').forEach((input, i) => { input.checked = next.picked.includes(next.known[i]); });
}

function mrRetestPicker(id, cases, comments, extra, running, pendingRevisions = []) {
  if (!cases.length || !comments.length) return '';
  const plan = mrRetestPlan(comments, cases, extra.selftest_gate?.failed_ids, extra.revision_required);
  for (const key of pendingRevisions) {
    plan.required.add(key);
    plan.reasons.get(key)?.push('随修复补测');
  }
  const entry = mrRetestSelection(id, plan);
  const pending = plan.uncertain.filter(c => !c.triage && !c.triage_attempted);
  const missing = plan.uncertain.filter(c => !c.triage && c.triage_attempted);
  const hints = [];
  if (pending.length) hints.push(pending.length + ' 条评论待核实');
  if (missing.length) hints.push(running ? '正在核实' : '部分评论未返回结论，可手动重试核实');
  if (plan.uncertain.length) {
    hints.push('影响未明确的评论 ' + plan.uncertain.map(c => '#' + c.note_id).join('、') + '，涉及业务改动时完整回归');
  } else {
    hints.push('已核实 ' + comments.length + ' 条评论，修复后按实际改动补测，高风险或范围不明时完整回归');
  }
  return `<div class="hint">${esc(hints.join('。'))}</div>
    <details class="form-field pick-list" id="${id}" ${entry.open ? 'open' : ''}
      ontoggle="if(pickLists['${id}']) pickLists['${id}'].open=this.open">
      <summary>${esc(mrRetestTitle(entry))}</summary>
      <div class="row">
        <button type="button" class="mini-btn" onclick="changeMrRetest('${id}','reset')">恢复 AI 推荐</button>
        <button type="button" class="mini-btn" onclick="changeMrRetest('${id}','all')">完整回归</button>
      </div>
      ${cases.map((c, i) => `<label class="check-row">
        <input type="checkbox" ${entry.picked.includes(c.id) ? 'checked' : ''} ${plan.required.has(c.id) ? 'disabled' : ''}
          onchange="changeMrRetest('${id}','set',${i},this.checked)" />
        <span>${esc(c.id)} ${esc(c.scenario)} ${esc(c.title)}
          <small class="muted-sm">${esc(plan.reasons.get(c.id).join('、'))}</small></span></label>`).join('')}
    </details>`;
}

/** 全选时不加限定语，避免把报告里未被识别成条目的问题排除掉。 */
function pickedIssueText(id) {
  const items = pickLists[id]?.items || [];
  const picked = pickedIndexes(id);
  if (!picked.length || picked.length === items.length) return '';
  return '本轮只处理以下审查意见，其余意见不改：\n' + picked.map((i, n) => `${n + 1}. ${items[i]}`).join('\n');
}
