/* 只有人工勾选的修改随返工请求提交。勾选的评论或旧预期变动后，不能沿用之前的确认。 */
const revisionDrafts = new Map();

function revisionEditor(t, scope, comments = []) {
  const cases = t.extra_context?.validation_cases || [];
  if (!cases.length) return '';
  const pending = scope === 'pending';
  const suggestions = pending ? t.extra_context.pending_case_changes :
    comments.flatMap(c => (c.triage?.case_changes || []).map(s => ({ ...s, note: c.note_id })));
  const rows = [];
  for (const c of cases) {
    const refs = suggestions.filter(s => s.id === c.id);
    if (pending && !refs.length) continue;
    const conflict = refs.some(s => s.before !== c.title || s.title !== refs[0].title);
    const key = JSON.stringify([t.id, scope, c.id, c.title, refs, comments.map(n => n.note_id)]);
    const draft = revisionDrafts.get(key) || (!conflict && refs[0]) || {};
    const open = refs.length || draft.checked || (scope === 'resume' && t.selftest_gate.failed_ids?.includes(c.id));
    const html = `<details class="revision-row" ${open ? 'open' : ''} data-id="${esc(c.id)}"
        data-before="${esc(c.title)}" data-key="${esc(key)}" oninput="rememberRevision(this)">
      <summary>${esc(c.id)} · ${esc(c.scenario)} ${refs.length ? ' · 有修订建议' : ''}</summary>
      <div>原预期　${esc(c.title)}</div>
      ${refs.map(s => `<div class="muted-sm">${s.note ? '评论 #' + esc(s.note) : '编码建议'}　${esc(s.title)}（${esc(s.reason)}）</div>`).join('')}
      ${conflict ? '<strong>建议冲突或已过期，请手动核对并填写。</strong>' : ''}
      <input class="new-title" maxlength="1500" placeholder="新预期" value="${esc(draft.title || '')}">
      <input class="change-reason" maxlength="600" placeholder="修订原因" value="${esc(draft.reason || '')}">
      ${pending ? '' : `<label><input type="checkbox" ${draft.checked ? 'checked' : ''}> 本次确认修订 ${esc(c.id)}，强制复测</label>`}
    </details>`;
    rows.push({ open: Boolean(open), html });
  }
  return `<details id="revisions-${scope}" class="revision-list" ${suggestions.length || scope === 'resume' ? 'open' : ''}>
    <summary>${pending ? '编码发现验收冲突，请核对新旧预期' : '修订验收标准'}${suggestions.length ? ' · ' + suggestions.length + ' 条建议' : ''}</summary>
    <p>${pending ? '确认后继续构建与验证。' : '只修改勾选项，未勾选沿用原预期。'}修订会同步需求解读和方案，不能直接算通过。</p>
    <div style="max-height:340px;overflow:auto">${rows.sort((a,b) => b.open - a.open).map(r => r.html).join('')}</div>
    ${['pending', 'resume'].includes(scope) ? `<div class="row" style="margin-top:8px">
      ${pending && t.selftest_mode === 'unit_only' ? '<select id="caseMode"><option value="">请选择修订后的验证方式</option><option value="auto_local">自动本地联调</option><option value="manual_local">人工本地自测</option></select>' : ''}
      <button class="primary" onclick="decideCases(${t.id}, '${scope}')">${pending ? '确认修订并继续构建' : '确认修订并补测'}</button>
      ${pending ? `<button onclick="decideCases(${t.id}, 'pending', true)">保留原标准继续验证</button>` : ''}
    </div>` : ''}
  </details>`;
}

function rememberRevision(row) {
  const draft = {
    title: row.querySelector('.new-title').value.trim(),
    reason: row.querySelector('.change-reason').value.trim(),
    checked: row.querySelector('input[type=checkbox]')?.checked ?? true,
  };
  revisionDrafts.set(row.dataset.key, draft);
  return draft;
}

function selectedRevisions(scope) {
  const changes = [];
  for (const row of document.querySelectorAll(`#revisions-${scope} .revision-row`)) {
    const { checked, title, reason } = rememberRevision(row);
    if (!checked) continue;
    const { id, before } = row.dataset;
    if (!title || !reason || title === before) throw Error(`请填写 ${id} 的新预期和修订原因`);
    changes.push({ id, before, title, reason });
  }
  return changes;
}

async function decideCases(taskId, scope, keepOriginal = false) {
  try {
    const changes = keepOriginal ? [] : selectedRevisions(scope);
    if (!keepOriginal && !changes.length) throw Error('请先填写并勾选要修订的验收项');
    await api(`/api/tasks/${taskId}/case-decision`, {
      method: 'POST', body: JSON.stringify({ changes, keep_original: keepOriginal,
        selftest_mode: document.getElementById('caseMode')?.value || undefined }),
    });
    state.userPinnedTab = false;
    toast(scope === 'resume' ? '已提交补测' : '已确认验收口径，继续构建验证');
    await reloadSelectedDetail(true);
    await loadTasks();
  } catch (e) { alert('验收修订失败：' + e.message); }
}

function prepStatus(art, run) {
  if (art.selftest_data_invalid) return '清单无效，已排除，交由自测补齐';
  if (run?.status === 'FAILED') return art.selftest_data_md
    ? '更新失败，沿用上次有效清单，需核验并补齐差异' : '准备失败，暂无可用清单';
  if (run?.status === 'RUNNING') return '准备中';
  return art.selftest_data_md ? '已有清单' : '暂无可用清单';
}
