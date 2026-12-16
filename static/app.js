function copyText(text) {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(function () {
      flash('已复制: ' + text);
    }).catch(function () {
      fallbackCopy(text);
    });
  } else {
    fallbackCopy(text);
  }
}

function copyIpPort(ip, port) {
  copyText(ip + ':' + port);
}

function fallbackCopy(text) {
  var ta = document.createElement('textarea');
  ta.value = text;
  document.body.appendChild(ta);
  ta.select();
  try { document.execCommand('copy'); flash('已复制: ' + text); }
  catch (e) { flash('复制失败，请手动复制'); }
  document.body.removeChild(ta);
}

var flashTimer = null;
function flash(msg) {
  var el = document.getElementById('task-status');
  if (!el) return;
  el.textContent = msg;
  if (flashTimer) clearTimeout(flashTimer);
  flashTimer = setTimeout(function () { el.textContent = ''; }, 2500);
}

function doAction(name, confirmMsg) {
  if (confirmMsg && !window.confirm(confirmMsg)) return;
  var status = document.getElementById('task-status');
  if (status) status.textContent = '任务进行中…';
  var csrf = '';
  var meta = document.querySelector('meta[name="csrf-token"]');
  if (meta) csrf = meta.getAttribute('content');
  fetch('/action/' + name, {
    method: 'POST',
    headers: { 'X-CSRFToken': csrf },
  })
    .then(function (r) { return r.json(); })
    .then(function (d) {
      if (status) status.textContent = d.msg;
      if (d.ok) pollStatus();
    });
}

function pollStatus() {
  fetch('/status')
    .then(function (r) { return r.json(); })
    .then(function (s) {
      var status = document.getElementById('task-status');
      if (status) status.textContent = s.msg;
      if (s.running) {
        setTimeout(pollStatus, 2000);
      } else {
        setTimeout(function () { location.reload(); }, 1500);
      }
    });
}

function pollIfRunning() {
  fetch('/status')
    .then(function (r) { return r.json(); })
    .then(function (s) {
      if (s.running) pollStatus();
    });
}

function fmtVal(v) {
  if (v === null || v === undefined || v === '') return '-';
  return v;
}

function escHtml(v) {
  return String(fmtVal(v))
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

function exportData(format) {
  var scope = document.getElementById('export-scope');
  var value = scope ? scope.value : 'valid';
  window.location.href = '/export/' + encodeURIComponent(format) + '?scope=' + encodeURIComponent(value);
}

function toggleSecret(inputId, button) {
  var input = document.getElementById(inputId);
  if (!input) return;
  var showing = input.type === 'text';
  input.type = showing ? 'password' : 'text';
  if (button) button.textContent = showing ? '显示 API Key' : '隐藏 API Key';
}

function addRegionRow() {
  var body = document.getElementById('region-rows');
  if (!body) return;
  var row = document.createElement('tr');
  row.innerHTML =
    '<td><input type="text" name="province_kw[]" placeholder="广东" required></td>' +
    '<td><input type="text" name="multicast[]" placeholder="239.77.0.129:5146" required></td>' +
    '<td><label class="switch"><input type="checkbox" name="region_enabled[]" value="1" checked><span class="slider"></span></label></td>' +
    '<td><button type="button" class="btn btn-sm btn-danger" onclick="removeRegionRow(this)">删除</button></td>';
  body.appendChild(row);
  row.querySelector('input').focus();
}

function removeRegionRow(button) {
  var row = button && button.closest('tr');
  if (row) row.remove();
  ensureRegionRow();
}

function ensureRegionRow() {
  var body = document.getElementById('region-rows');
  if (body && !body.querySelector('tr')) addRegionRow();
}

function queryQuota() {
  var card = document.getElementById('quota-card');
  var body = document.getElementById('quota-body');
  card.style.display = 'block';
  body.textContent = '查询中…';
  fetch('/quota')
    .then(function (r) { return r.json(); })
    .then(function (d) {
      if (!d.ok) {
        body.innerHTML = '<span class="quota-err">' + escHtml(d.msg) + '</span>';
        return;
      }
      var q = d.quota || {};
      var html = '';
      html += '<div class="quota-row"><span>用户名</span><b>' + escHtml(q.username) + '</b></div>';
      if (q.member_type !== undefined)
        html += '<div class="quota-row"><span>会员类型</span><b>' + escHtml(q.member_type) + '</b></div>';
      html += '<div class="quota-row"><span>剩余积分（长效）</span><b class="hl">' + escHtml(q.credits) + '</b></div>';
      var qt = q.quota_total, qu = q.quota_used, qr = q.quota_remain;
      if (qt !== undefined || qr !== undefined) {
        html += '<div class="quota-row"><span>本月剩余查询额度</span><b class="hl">' + fmtVal(qr) +
                (qt !== undefined ? ' / 共 ' + fmtVal(qt) : '') +
                (qu !== undefined ? ' （已用 ' + fmtVal(qu) + '）' : '') + '</b></div>';
      }
      if (q.start_at || q.end_at)
        html += '<div class="quota-row"><span>会员有效期</span><b>' +
                escHtml(q.start_at) + ' ~ ' + escHtml(q.end_at) + '</b></div>';
      body.innerHTML = html;
    })
    .catch(function (e) {
      body.innerHTML = '<span class="quota-err">查询失败: ' + escHtml(e && e.message ? e.message : e) + '</span>';
    });
}

/* 表格列宽拖拽 + 播放地址默认显示 ip:port */
(function initResizableTable() {
  var table = document.querySelector('.grid');
  if (!table) return;
  var wrap = table.closest('.table-wrap');
  var headers = table.querySelectorAll('thead th');
  var handles = table.querySelectorAll('.resize-handle');
  var startX, startWidth, resizingTh;
  var MIN_W = 44;

  // 锁定初始列宽基准，确保 fixed 布局下宽度精确可控
  headers.forEach(function (th) {
    th.style.width = th.getBoundingClientRect().width + 'px';
  });

  function updateUrlCell(td) {
    if (!td.classList.contains('url')) return;
    // 宽度大于 260px 时显示完整 URL，否则显示 ip:port
    td.classList.toggle('wide', td.clientWidth > 260);
  }

  function updateAllUrlCells() {
    table.querySelectorAll('td.url').forEach(updateUrlCell);
  }

  function onMove(e) {
    if (!resizingTh) return;
    var dx = e.clientX - startX;
    var newW = Math.max(MIN_W, startWidth + dx);
    resizingTh.style.width = newW + 'px';
    resizingTh.style.minWidth = newW + 'px';
    updateAllUrlCells();
  }

  function onUp() {
    if (resizingTh) {
      resizingTh.querySelector('.resize-handle').classList.remove('resizing');
      resizingTh = null;
    }
    document.removeEventListener('mousemove', onMove);
    document.removeEventListener('mouseup', onUp);
  }

  handles.forEach(function (handle) {
    handle.addEventListener('mousedown', function (e) {
      e.preventDefault();
      e.stopPropagation();
      resizingTh = handle.parentElement;
      startX = e.clientX;
      startWidth = resizingTh.getBoundingClientRect().width;
      handle.classList.add('resizing');
      document.addEventListener('mousemove', onMove);
      document.addEventListener('mouseup', onUp);
    });
  });

  updateAllUrlCells();
  if (window.ResizeObserver) {
    var ro = new ResizeObserver(function () { updateAllUrlCells(); });
    table.querySelectorAll('td.url').forEach(function (td) { ro.observe(td); });
  }
})();


function importTask(id, btn) {
  if (!confirm('把这条播放地址导入到 IP扫描 的扫描任务？')) return;
  btn.disabled = true;
  var csrf = document.querySelector('meta[name="csrf-token"]').content;
  fetch('/import_task/' + id, {method: 'POST', headers: {'X-CSRFToken': csrf}})
    .then(function(r){ return r.json(); })
    .then(function(d){ flash(d.msg || (d.ok ? '已导入' : '导入失败')); })
    .catch(function(e){ flash('导入失败: ' + e.message); })
    .finally(function(){ btn.disabled = false; });
}

function toggleCheckAll(el) {
  document.querySelectorAll('.row-check').forEach(function(c){ c.checked = el.checked; });
}
function importTasksBatch() {
  var ids = Array.from(document.querySelectorAll('.row-check:checked')).map(function(c){ return parseInt(c.value, 10); });
  if (!ids.length) { flash('请先勾选要导入的地址'); return; }
  if (!confirm('把勾选的 ' + ids.length + ' 条播放地址批量导入到 IP扫描 的扫描任务？已存在的会自动跳过。')) return;
  var btn = document.getElementById('btn-import-batch');
  btn.disabled = true;
  var csrf = document.querySelector('meta[name="csrf-token"]').content;
  fetch('/import_tasks', {method: 'POST', headers: {'Content-Type': 'application/json', 'X-CSRFToken': csrf}, body: JSON.stringify({ids: ids})})
    .then(function(r){ return r.json(); })
    .then(function(d){
      flash(d.msg || '导入完成');
      if (d.ok) document.querySelectorAll('.row-check:checked').forEach(function(c){ c.checked = false; });
      var all = document.getElementById('check-all'); if (all) all.checked = false;
    })
    .catch(function(e){ flash('批量导入失败: ' + e.message); })
    .finally(function(){ btn.disabled = false; });
}
