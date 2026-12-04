'use strict';
(() => {
  const box = document.createElement('section');
  box.className = 'controls';
  box.innerHTML = '<div style="width:100%"><strong id="progress-all"></strong><progress id="progress-all-bar" max="100" value="0" style="width:100%"></progress><div id="progress-current"></div><progress id="progress-current-bar" max="100" value="0" style="width:100%"></progress><small id="progress-updated"></small></div>';
  document.getElementById('status').before(box);
  async function refresh() {
    try {
      const r = await fetch('./api/accessibility-averages/progress.json', {cache:'no-store'});
      if (!r.ok) throw Error(r.status);
      const p = await r.json();
      document.getElementById('progress-all').textContent = `Готовые остановки (кластеры): ${p.publishedOrigins} / ${p.totalOrigins} (${p.publishedPercent.toFixed(2)}%)`;
      document.getElementById('progress-all-bar').value = p.publishedPercent;
      document.getElementById('progress-current').textContent = p.origin
        ? `${p.originLabel}: ${p.completedSlices} / ${p.totalSlices} срезов (${p.currentPercent.toFixed(2)}%). Завершено дней: ${p.completedDays} / ${p.totalDays}. ${p.status === 'rendering' ? 'Публикация карты еще не завершена: идет рендер.' : 'Фаза: ' + p.status}`
        : `Фаза: ${p.status}`;
      document.getElementById('progress-current-bar').value = p.currentPercent;
      const stale = Date.now() - Date.parse(p.updatedAt) > 300000;
      document.getElementById('progress-updated').textContent = `Последний прогресс: ${new Date(p.updatedAt).toLocaleString('ru-RU', {hour12:false})}. ${stale ? 'Более 5 минут без обновления.' : ''} Обновление каждые 30 секунд. Процент текущей остановки относится к расчету, не к публикации PNG.`;
    } catch (e) { document.getElementById('progress-updated').textContent = 'Не удалось обновить состояние расчета; повторим автоматически.'; }
  }
  refresh(); setInterval(refresh, 30000);
})();
