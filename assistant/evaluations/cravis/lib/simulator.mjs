import { createServer } from 'node:http';

const HTML = `<!doctype html><html><body>
<aside><div data-role="user">Duplicate sidebar prompt must not count</div></aside>
<main data-testid="active-conversation" data-conversation-id="sim-conversation"><div data-role="user">Welcome</div></main>
<textarea aria-label="Prompt"></textarea><button type="submit">Send</button>
<div data-testid="quota">10 / 10</div><input type="file">
<aside data-testid="results-panel">Previous artifact (simulation)</aside>
<script>
globalThis.__cravisDriverSendActivations = 0;
const button = document.querySelector('button'); const input = document.querySelector('textarea');
button.addEventListener('click', () => {
  globalThis.__cravisDriverSendActivations++;
  const main = document.querySelector('main'); const user = document.createElement('div'); user.dataset.role='user'; user.textContent=input.value; main.append(user);
  document.querySelector('[data-testid=quota]').textContent='9 / 10'; button.textContent='Stop'; button.setAttribute('aria-busy','true');
  const answer=document.createElement('div'); answer.dataset.role='assistant'; answer.textContent='Working'; main.append(answer);
  setTimeout(()=>{
    answer.innerHTML='<p>Substantive simulated CRAVIS response with stable content. Synthetic heat index: 0.886.</p><details><summary>Processing Steps</summary><p>Read the synthetic index; filter the selected state; sort descending.</p></details>';
    document.querySelector('[data-testid=results-panel]').innerHTML=
      '<button type="button" role="tab" aria-selected="true" id="map-tab">Map</button><button type="button" role="tab" aria-selected="false" id="data-tab">Data</button>'+
      '<section id="map-view"><div class="map" data-testid="map"><span>Low 0 — High 1; synthetic district map</span><span data-testid="map-feature">Synthetic district</span><span id="tooltip" hidden>District 1: 0.886</span></div></section>'+
      '<section id="data-view" hidden><p>Heat Risk Value · 33 rows (synthetic)</p><table><thead><tr><th>District</th><th>Heat Risk Value</th></tr></thead><tbody></tbody></table><p id="page-label"></p><button type="button" aria-label="Go to next page" id="next-page">Next page</button>'+
      '<button type="button" aria-expanded="false" id="sql-toggle">Show SQL script</button><pre id="sql" hidden>SELECT district_name, heat_risk_value FROM synthetic.heat_index ORDER BY heat_risk_value DESC;</pre>'+
      '<a download="synthetic-heat.csv" href="/download.csv">Download data</a></section>';
    const panel=document.querySelector('[data-testid=results-panel]');
    let pageIndex=0;
    const render=()=>{
      const end=Math.min(33,(pageIndex+1)*10);
      panel.querySelector('tbody').innerHTML=Array.from({length:end-pageIndex*10},(_,j)=>'<tr><td>District '+(pageIndex*10+j+1)+'</td><td>'+((0.886-(pageIndex*10+j)*0.005).toFixed(1))+'</td></tr>').join('');
      panel.querySelector('#page-label').textContent=(pageIndex*10+1)+'–'+end+' of 33';
      panel.querySelector('#next-page').disabled=end===33;
    };
    panel.querySelector('#map-tab').onclick=()=>{ panel.querySelector('#map-view').hidden=false; panel.querySelector('#data-view').hidden=true; panel.querySelector('#map-tab').setAttribute('aria-selected','true'); panel.querySelector('#data-tab').setAttribute('aria-selected','false'); };
    panel.querySelector('#data-tab').onclick=()=>{ panel.querySelector('#map-view').hidden=true; panel.querySelector('#data-view').hidden=false; panel.querySelector('#map-tab').setAttribute('aria-selected','false'); panel.querySelector('#data-tab').setAttribute('aria-selected','true'); };
    panel.querySelector('#next-page').onclick=()=>{pageIndex++;render();};
    panel.querySelector('#sql-toggle').onclick=()=>{panel.querySelector('#sql').hidden=false;panel.querySelector('#sql-toggle').setAttribute('aria-expanded','true');};
    panel.querySelector('[data-testid=map-feature]').onmouseenter=()=>{panel.querySelector('#tooltip').hidden=false;};
    render();button.textContent='Send';button.removeAttribute('aria-busy');
  }, 100);
});
</script></body></html>`;

export async function startSimulator() {
  const server = createServer((request, response) => {
    if (request.url === '/favicon.ico') { response.writeHead(204); response.end(); return; }
    if (request.url === '/download.csv') {
      response.writeHead(200, { 'content-type': 'text/csv', 'content-disposition': 'attachment; filename="synthetic-heat.csv"' });
      response.end('district,value\n'+Array.from({length:33},(_,i)=>'District '+(i+1)+','+(0.886-i*0.005).toFixed(3)).join('\n')+'\n');return;
    }
    // `/fresh` serves a new chat with no earlier message, for probes that must start one.
    response.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    // `/fresh-stuck` is a new chat whose allowance text never changes after a send.
    const fresh = HTML.replace('<div data-role="user">Welcome</div>', '<p>New chat</p>');
    if (request.url.startsWith('/fresh-stuck')) { response.end(fresh.replace("document.querySelector('[data-testid=quota]').textContent='9 / 10'; ", '')); return; }
    // `/fresh-hidden` is a new chat that never displays the sent message (prompt-not-observed path).
    if (request.url.startsWith('/fresh-hidden')) { response.end(fresh.replace('main.append(user);', '')); return; }
    response.end(request.url.startsWith('/fresh') ? fresh : HTML);
  });
  await new Promise((resolve, reject) => { server.once('error', reject); server.listen(0, '127.0.0.1', resolve); });
  const address = server.address();
  return { origin: `http://127.0.0.1:${address.port}`, close: () => new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
    server.closeAllConnections?.();
  }) };
}
