// 与 AI 共用一个页面。只覆盖最新一帧，避免保留操作过程中的业务数据。
const fs = require('node:fs');

exports.default = async ({ page }) => {
  const file = process.env.MT_ACCEPT_PREVIEW;
  if (!file || page.context().pages()[0] !== page) return;
  const visible = () => {
    const url = new URL(page.url());
    return url.origin === 'https://test.epean.cn' &&
      url.pathname.startsWith('/lms/') && !url.pathname.endsWith('/login.html');
  };
  let timer;
  async function capture() {
    if (page.isClosed()) return;
    try {
      if (visible()) {
        const frame = await page.screenshot({ type: 'jpeg', quality: 72, timeout: 3500 });
        if (visible()) {
          fs.writeFileSync(file + '.tmp', frame, { mode: 0o600 });
          fs.renameSync(file + '.tmp', file);
        }
      } else {
        fs.rmSync(file, { force: true });
      }
    } catch (err) {
      // 关闭后临时目录会被回收。页面跳转期间偶发的截屏失败等下一帧再试。
      if (err.code === 'ENOENT') return;
    }
    if (!page.isClosed()) timer = setTimeout(capture, 900);
  }
  page.once('close', () => clearTimeout(timer));
  timer = setTimeout(capture, 500);
};
