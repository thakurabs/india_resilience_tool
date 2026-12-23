// CHG-1001 probe: per-mode label on/off thresholds (states, districts, blocks) on dev.resilience.org.in.
// Usage: node qa/harness/map-label-thresholds.mjs  -> qa/runs/2026-11-24_map-label-zoom/thresholds.json
// Reads the map through window.__debugMap. Never run two harness probes at once (refresh-token rotation).
import { withSession } from './lib/session.mjs';
import { writeFileSync, mkdirSync } from 'node:fs';
const OUT=new URL('../runs/2026-11-24_map-label-zoom/', import.meta.url).pathname; mkdirSync(OUT,{recursive:true});
const res={};
const SNAP=()=>{const m=window.__debugMap;const st=m.getStyle();const o={z:+m.getZoom().toFixed(2)};
  for(const l of st.layers.filter(l=>l.type==='symbol')){const vis=m.getLayoutProperty(l.id,'visibility')||'visible';let f=[];try{f=m.queryRenderedFeatures({layers:[l.id]})}catch(e){}
    o[l.id]={vis,min:l.minzoom,max:l.maxzoom,n:f.length,names:[...new Set(f.map(x=>{const p=x.properties;return p.block_name||p.DISTRICT||p.district_name||p.state_name||p.name}))].slice(0,40)}}
  o.srcCounts=Object.fromEntries(['zone_label_points','state_label_points','block_view_district_labels'].map(s=>[s,(st.sources[s].data&&st.sources[s].data.features||[]).length]));
  return o};
await withSession(async (page)=>{
  const go=async()=>{await page.goto('https://dev.resilience.org.in',{waitUntil:'networkidle',timeout:60000});await page.waitForTimeout(2500)};
  const at=async(c,z)=>{await page.evaluate(([c,z])=>window.__debugMap.jumpTo({center:c,zoom:z}),[c,z]);await page.evaluate(()=>new Promise(r=>{let d=0;const f=()=>{if(!d){d=1;r()}};window.__debugMap.once('idle',f);setTimeout(f,9000)}));await page.waitForTimeout(400);return page.evaluate(SNAP)};
  const zs=[3,3.25,4,5,5.25,5.5,5.75,6,7,7.25,7.5,8,9,10,10.25,11];
  // M1 national, nothing selected, centred on Karnataka
  await go(); res.M1_national=[]; for(const z of zs) res.M1_national.push(await at([76.4,14.8],z));
  // M2 District mode, Karnataka selected
  await page.mouse.click(175,137); await page.waitForTimeout(700);
  await page.getByRole('button',{name:/Select State/i}).click(); await page.waitForTimeout(600);
  await page.locator('li[role=option]').filter({hasText:/^Karnataka$/}).first().click(); await page.waitForTimeout(1200);
  await page.getByRole('button',{name:/State/i}).first().click({force:true}).catch(()=>{}); await page.waitForTimeout(3000);
  res.M2_district=[]; for(const z of zs) res.M2_district.push(await at([76.4,14.8],z));
  // M3 Block mode, state only (no district)
  await page.getByText('Block',{exact:true}).first().click(); await page.waitForTimeout(3000);
  res.M3_block_stateonly=[]; for(const z of zs) res.M3_block_stateonly.push(await at([76.4,14.8],z));
  // M4 Block mode, Mysuru + all blocks
  await page.getByRole('button',{name:/Select District/i}).click(); await page.waitForTimeout(600);
  await page.locator('li[role=option]').filter({hasText:/^Mysuru$/}).first().click(); await page.waitForTimeout(400);
  await page.getByRole('button',{name:/District/i}).first().click({force:true}).catch(()=>{}); await page.waitForTimeout(2500);
  await page.getByRole('button',{name:/Select Block/i}).click(); await page.waitForTimeout(800);
  await page.locator('li[role=option]').nth(0).click(); await page.waitForTimeout(600);
  await page.getByRole('button',{name:/Block/i}).first().click({force:true}).catch(()=>{}); await page.waitForTimeout(3500);
  res.M4_block_mysuru=[]; for(const z of zs) res.M4_block_mysuru.push(await at([76.52,12.2],z));
  for(const z of [5.5,7,8]){ await at([76.52,12.2],z); await page.screenshot({path:OUT+`thr_m4_z${z}.png`}); }
});
writeFileSync(OUT+'thresholds.json',JSON.stringify(res,null,1));
const short={'india-states-label':'STATE','district-label':'DIST/BLOCK','block-view-district-context-label':'CTX-DIST','coordinate-label':'COORD'};
for(const [k,rows] of Object.entries(res)){console.log('\n=== '+k+'  src:',JSON.stringify(rows[0].srcCounts));
  const l0=rows.find(r=>r.z>=6)||rows[0]; console.log('   layer config:',Object.keys(short).map(id=>`${short[id]} ${l0[id].vis} z${l0[id].min}-${l0[id].max??'inf'}`).join(' | '));
  for(const r of rows) console.log(String(r.z).padStart(6),Object.keys(short).map(id=>`${short[id]}=${r[id].n}`).join('  '), (r['district-label'].names.includes('Mysuru')||r['block-view-district-context-label'].names.includes('Mysuru'))?'[Mysuru named]':'');}
