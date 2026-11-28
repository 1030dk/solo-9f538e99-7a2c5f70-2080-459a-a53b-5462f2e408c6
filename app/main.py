"""FastAPI entry point.

Endpoints
---------
* ``GET  /``        minimal browser form to build and run a scenario;
* ``GET  /docs``    Swagger UI (auto-generated);
* ``POST /run``     execute a scenario, returns Server-Sent Events with
                    per-packet / per-group events and a final summary;
* ``GET  /health``  liveness probe.
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from starlette.background import BackgroundTask

from .config import TestRequest
from .runner import RunSession

app = FastAPI(
    title="RTP 返送丢包按时交付测试平台",
    version="1.0.0",
    description=(
        "真实 UDP 链路：发送端 -> 故障注入转发端 -> 接收端。"
        "两组各四包，支持 NACK 重传或 XOR 冗余，按组按序、150ms 截止交付，"
        "事件以 SSE 流式返回。"
    ),
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/run")
async def run(req: TestRequest) -> StreamingResponse:
    session = RunSession(req)
    # Sockets are bound and the UDP round starts now, so client-side SSE
    # backpressure can never delay the packet schedule or hold sockets
    # hostage after the run ends.
    await session.start()
    return StreamingResponse(
        session.stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        # Deterministic cleanup on response end / client disconnect, even
        # when the stream generator is suspended at a yield.
        background=BackgroundTask(session.ateardown),
    )


_FORM_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>RTP 返送丢包按时交付测试</title>
<style>
body { font-family: ui-monospace, Menlo, Consolas, monospace; margin: 2rem; }
table { border-collapse: collapse; margin: 1rem 0; }
th, td { border: 1px solid #888; padding: 4px 10px; text-align: center; }
input[type=number] { width: 7em; }
#out { white-space: pre-wrap; background: #111; color: #9f9; padding: 1rem;
       border-radius: 8px; max-height: 60vh; overflow: auto; font-size: 12px; }
button { padding: 6px 18px; }
</style>
</head>
<body>
<h2>RTP 返送丢包按时交付测试</h2>
<p>起始序号（65533 可触发 16 位回绕）：
  <input id="start_seq" type="number" min="0" max="65535" value="65533">
  修复方式：
  <select id="repair_mode"><option value="nack">nack 重传</option><option value="red">red 冗余</option></select>
</p>
<table id="faults">
<tr><th>组</th><th>包序(组内)</th><th>丢弃</th><th>额外延迟(ms)</th></tr>
</table>
<p><button onclick="runTest()">开始测试（SSE 流式）</button></p>
<div id="out">等待运行…</div>
<script>
const table = document.getElementById('faults');
for (let g = 0; g < 2; g++) {
  for (let i = 0; i < 4; i++) {
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${g}</td><td>${i}</td>
      <td><input type="checkbox" class="drop" data-g="${g}" data-i="${i}"></td>
      <td><input type="number" min="0" class="delay" value="0"></td>`;
    table.appendChild(tr);
  }
}
async function runTest() {
  const out = document.getElementById('out');
  out.textContent = '';
  const faults = [...document.querySelectorAll('#faults tr')].slice(1).map(tr => ({
    drop: tr.querySelector('.drop').checked,
    delay_ms: Number(tr.querySelector('.delay').value || 0),
  }));
  const body = {
    start_seq: Number(document.getElementById('start_seq').value),
    repair_mode: document.getElementById('repair_mode').value,
    faults,
  };
  const resp = await fetch('/run', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body),
  });
  const reader = resp.body.getReader();
  const dec = new TextDecoder();
  let buf = '';
  while (true) {
    const {value, done} = await reader.read();
    if (done) break;
    buf += dec.decode(value, {stream: true});
    const parts = buf.split('\\n\\n');
    buf = parts.pop();
    for (const p of parts) {
      const line = p.split('\\n').find(l => l.startsWith('data: '));
      if (!line) continue;
      out.textContent += JSON.stringify(JSON.parse(line.slice(6)), null, 1) + '\\n';
      out.scrollTop = out.scrollHeight;
    }
  }
}
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return _FORM_HTML
