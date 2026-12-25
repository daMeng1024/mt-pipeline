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

/** 与后端 suggest_retest 同一规则：有一条意见说不清要复测什么，就不预选。 */
function suggestedRetestIds(comments, cases, failedIds = []) {
  const known = cases.map(c => c.id);
  const lists = comments.map(c => c.triage?.retest);
  if (!lists.length || !lists.every(ids => Array.isArray(ids) && ids.every(i => known.includes(i)))) return [];
  const picked = new Set(['1.1', ...failedIds, ...lists.flat()]);
  return known.filter(i => picked.has(i));
}

/** 全选时不加限定语，避免把报告里未被识别成条目的问题排除掉。 */
function pickedIssueText(id) {
  const items = pickLists[id]?.items || [];
  const picked = pickedIndexes(id);
  if (!picked.length || picked.length === items.length) return '';
  return '本轮只处理以下审查意见，其余意见不改：\n' + picked.map((i, n) => `${n + 1}. ${items[i]}`).join('\n');
}
