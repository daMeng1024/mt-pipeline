// Playwright 的 initPage 在浏览器所在进程执行，登录信息不经过命令行、AI 或任务日志。
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const origin = 'https://test.epean.cn';
const initialized = new WeakSet();

exports.default = async ({ page }) => {
  const context = page.context();
  if (initialized.has(context)) return;
  initialized.add(context);
  let scanRemaining = process.env.MT_ACCEPT_SCAN === '1';
  await context.route('**/*', route => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin !== origin) return route.abort();
    // 扫单可能改变配货状态。未授权时拦截，授权也只允许一次，禁止结束包装。
    if (/\/winitMatchChannel\/finishOrder(?:\.html)?$/i.test(url.pathname)) return route.abort();
    if (/\/winitMatchChannel\/scanOrder(?:\.html)?$/i.test(url.pathname)) {
      if (!scanRemaining) return route.abort();
      scanRemaining = false;
    }
    return route.continue();
  });
  const { username, password } = JSON.parse(fs.readFileSync('/mnt/d/agent/config/lms-login.json', 'utf8')).test;
  if (!username || !password) throw new Error('未配置 LMS 测试登录');
  const machineCode = randomUUID().replaceAll('-', '');
  const api = context.request;
  await api.get(origin + '/lms/login.html', { maxRedirects: 0 });
  const response = await api.post(origin + '/login', {
    form: { username, password, machineCode },
    headers: { 'X-Requested-With': 'XMLHttpRequest', machineCode },
    maxRedirects: 0,
  });
  if (!response.ok() || !(await response.json()).success) throw new Error('LMS 测试环境登录失败');
};
