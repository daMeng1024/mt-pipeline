"""用 Node 内置模块验证工作台交互与任务卡片，不访问控制台或外部系统。"""

import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(not shutil.which("node"), reason="需要 Node.js")
def test_submission_guard():
    script = Path(__file__).resolve().parents[1] / "web/static/workbench.js"
    test = r"""
const assert = require('node:assert/strict');
const dialog = {
  open: false,
  addEventListener(type, listener) { this[type] = listener; },
  showModal() { this.open = true; },
  close() { this.open = false; }
};
global.document = {getElementById: id => id === 'submitDialog' ? dialog : {}};
require('node:vm').runInThisContext(require('node:fs').readFileSync(process.argv[1], 'utf8'));
(async () => {
  let complete;
  const pending = withSubmission('/api/tasks', {}, () => new Promise(resolve => { complete = resolve; }));
  assert.equal(dialog.open, true);
  const cancel = new Event('cancel', {cancelable: true});
  dialog.cancel(cancel);
  assert.equal(cancel.defaultPrevented, true);
  await assert.rejects(withSubmission('/api/tasks', {}, () => assert.fail()), /已有操作/);
  complete(202);
  assert.equal(await pending, 202);
  assert.equal(dialog.open, false);
  for (const error of [new Error('offline'), new DOMException('timeout', 'TimeoutError')]) {
    await assert.rejects(withSubmission('/api/tasks', {}, () => Promise.reject(error)), /offline|超时/);
    assert.equal(dialog.open, false);
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
    subprocess.run(["node", "-e", test, str(script)], check=True, timeout=10)


@pytest.mark.skipif(not shutil.which("node"), reason="需要 Node.js")
def test_task_card_repo_label():
    script = Path(__file__).resolve().parents[1] / "web/static/workbench.js"
    test = r"""
const assert = require('node:assert/strict');
global.document = {getElementById: () => ({addEventListener() {}})};
require('node:vm').runInThisContext(require('node:fs').readFileSync(process.argv[1], 'utf8'));
const task = {id: 9, project: 'trade_cloud'};
assert.equal(taskRepoLabel(task, []), 'trade_cloud');
task.repo_slot = 'trade_cloud2';
assert.equal(taskRepoLabel(task, []), 'trade_cloud2');
task.extra_context = {
  target_projects: ['trade_cloud', 'trade-web'],
  bound_repos: [{repo_slot: 'trade_cloud2'}, {repo_slot: 'trade-web'}],
};
assert.equal(taskRepoLabel(task, []), 'trade_cloud2 + trade-web');
task.extra_context.released_repo_slots = ['trade-web'];
assert.equal(taskRepoLabel(task, []), 'trade_cloud2');
assert.equal(taskRepoLabel(task, [{name: 'trade-web', lock_task_id: 9}]), 'trade_cloud2 + trade-web');
task.repo_slot = null;
assert.equal(taskRepoLabel(task, []), 'trade_cloud + trade-web');
assert.equal(taskRepoLabel({project: 'trade_cloud', status: 'CANCELLED', repo_slot: 'trade_cloud3'}, []), 'trade_cloud');
"""
    subprocess.run(["node", "-e", test, str(script)], check=True, timeout=10)
