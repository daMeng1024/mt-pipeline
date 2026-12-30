"""用本地 Node 验证历史自测明细展示和跨阶段定位，不触发真实任务。"""

import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(not shutil.which("node"), reason="需要 Node.js")
def test_selftest_issues_and_checkpoint_navigation():
    script = Path(__file__).resolve().parents[1] / "web/static/selftest-issues.js"
    test = r"""
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const app = fs.readFileSync('web/static/app.js', 'utf8');
vm.runInThisContext(app.slice(app.indexOf('function esc('), app.indexOf('function renderMarkdown(')));
vm.runInThisContext(fs.readFileSync(process.argv[1], 'utf8'));
const task = {selftest_gate: {status:'blocked', detail:'旧判定仅列出 1.1'}};
const progress = {items:[
  {id:'1.1', status:'blocked', scenario:'插件接管', note:'缺 Windows 环境'},
  {id:'1.2', status:'pass', title:'正常'},
  {id:'1.3', status:'todo', title:'未执行'},
  {id:'3.1', status:'fail', scenario:'FTP 回执', note:'<超时>'},
  {id:'3.2', status:'fail', title:'更新失败'},
], summary:{total:5, done:3, counts:{pass:1, fail:2, skip:0}}};
const html = renderSelftestIssues(task, progress);
assert.match(html, /失败 2 项.*3\.1.*FTP 回执.*&lt;超时&gt;.*3\.2.*更新失败.*阻塞 1 项.*1\.1.*插件接管.*缺 Windows 环境/s);
assert.match(html, /未完成 2/);
assert.match(html, /旧判定仅列出 1.1/);
assert.doesNotMatch(html, /正常|未执行|<超时>/);
assert.equal(renderSelftestIssues(task, null), '');
assert.equal(renderSelftestIssues({...task, status:'SELFTESTING'}, progress), '');
assert.equal(renderSelftestIssues({...task, selftest_mode:'manual_local'}, progress), '');
for (const status of ['pending','pass','warn']) {
  assert.equal(renderSelftestIssues({selftest_gate:{status}}, progress), '');
}
const onlyFail = renderSelftestIssues({selftest_gate:{status:'fail'}}, {items:[progress.items[3]]});
assert.match(onlyFail, /失败 1 项/);
assert.doesNotMatch(onlyFail, /阻塞/);

global.state = {activeTab:'review'};
global.normalizeStageTab = tab => tab;
const seen = [];
global.switchTab = tab => {state.activeTab = tab; seen.push(tab);};
global.document = {getElementById(id) {
  assert.equal(state.activeTab, 'selftest');
  return {focus() {seen.push(id);}, scrollIntoView(opts) {seen.push(opts.block);}};
}};
jumpToSelftestCheckpoint('3.1');
jumpToSelftestCheckpoint('1.1');
assert.deepEqual(seen, ['selftest', 'selftest-checkpoint-3.1', 'center', 'selftest-checkpoint-1.1', 'center']);
"""
    subprocess.run(["node", "-e", test, str(script)], check=True, timeout=10)
