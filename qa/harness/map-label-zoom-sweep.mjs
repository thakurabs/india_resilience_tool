// CHG-1001 probe: out-and-back zoom sweep measuring label coverage per level, plus a high-zoom pan grid.
// Usage: node qa/harness/map-label-zoom-sweep.mjs [fix]   (fix = add a polygon-sourced label layer in-page to test the candidate fix)
// Never run two harness probes at once (refresh-token rotation).
import { withSession } from './lib/session.mjs';
import { writeFileSync, mkdirSync } from 'node:fs';
const OUT=new URL('../runs/2026-11-24_map-label-zoom/', import.meta.url).pathname; mkdirSync(OUT,{recursive:true});
const FIX = process.argv[2]==='fix';          // true => measure candidate polygon-sourced label layer instead
const res={fix:FIX,scenarios:{}};

// ---------- in-page helpers (installed once per page) ----------
const INSTALL = () => {
  const nm = p => p.block_name||p.district_name||p.DISTRICT||p.D_N||p.state_name||p.STATE_UT||p.NAME||p.name||'';
  const m = window.__debugMap;
  window.__measure = (unitLayer, labelLayer, stateName) => {
    const el = m.getCanvas(); const W=el.clientWidth, H=el.clientHeight;
    const units = {};
    let feats=[]; try{ feats = m.queryRenderedFeatures({layers:[unitLayer]}) }catch(e){}
    for(const f of feats){
      if(stateName && String(f.properties.STATE_UT||f.properties.state_name||f.properties.STATE||'').toLowerCase()!==stateName) continue; const n = nm(f.properties); if(!n) continue;
      const g=f.geometry; if(!g) continue;
      const pts=[]; (function walk(c){ if(typeof c[0]==='number') pts.push(c); else c.forEach(walk)})(g.coordinates);
      let x0=1e9,y0=1e9,x1=-1e9,y1=-1e9;
      for(const [lng,lat] of pts){ const p=m.project([lng,lat]); x0=Math.min(x0,p.x);y0=Math.min(y0,p.y);x1=Math.max(x1,p.x);y1=Math.max(y1,p.y)}
      const u=units[n]||(units[n]={x0:1e9,y0:1e9,x1:-1e9,y1:-1e9});
      u.x0=Math.min(u.x0,x0);u.y0=Math.min(u.y0,y0);u.x1=Math.max(u.x1,x1);u.y1=Math.max(u.y1,y1);
    }
    let labels=[]; try{ labels=m.queryRenderedFeatures({layers:[labelLayer]}) }catch(e){}
    const lset=new Set(labels.map(f=>nm(f.properties)));
    let eligible=0, labelled=0, dead=0; const missing=[]; let anyFull=false, fullLabelled=false;
    for(const [n,u] of Object.entries(units)){
      const vx0=Math.max(0,u.x0),vy0=Math.max(0,u.y0),vx1=Math.min(W,u.x1),vy1=Math.min(H,u.y1);
      const w=vx1-vx0,h=vy1-vy0; if(w<=0||h<=0) continue;
      const frac=(w*h)/(W*H);
      if(w>=80&&h>=24){ eligible++; if(lset.has(n)) labelled++; else if(missing.length<4) missing.push(n+'('+Math.round(w)+'x'+Math.round(h)+')'); }
      if(frac>=0.5){ anyFull=true; if(lset.has(n)) fullLabelled=true; }
    }
    return {z:+m.getZoom().toFixed(2),units:Object.keys(units).length,eligible,labelled,cov:eligible?+(labelled/eligible).toFixed(2):null,labelsRendered:labels.length,blind:anyFull&&!fullLabelled,missing};
  };
  window.__idle = () => new Promise(r=>{let done=false;const f=()=>{if(!done){done=true;r()}};m.once('idle',f);setTimeout(f,9000)});
  window.__fitSelected = () => { const f=m.querySourceFeatures('selected_district_boundaries'); if(!f.length) return null; let a=1e9,b=1e9,c=-1e9,d=-1e9;
    for(const x of f)(function w(k){ if(typeof k[0]==='number'){a=Math.min(a,k[0]);b=Math.min(b,k[1]);c=Math.max(c,k[0]);d=Math.max(d,k[1])} else k.forEach(w)})(x.geometry.coordinates); return [a,b,c,d]; };
};

// candidate fix: polygon-sourced label layer, same text styling as the existing layer, no point source
const ADD_FIX = ({srcLayerFrom, fromLabel, newId, polySource, filterFromLayer, vectorLayer}) => {
  const m=window.__debugMap; const l=m.getStyle().layers.find(x=>x.id===fromLabel);
  const layer={id:newId,type:'symbol',source:polySource,minzoom:0,layout:{...l.layout,'symbol-placement':'point'},paint:{...l.paint}};
  if(vectorLayer) layer['source-layer']=vectorLayer;
  if(filterFromLayer && l.filter) layer.filter=l.filter;
  delete layer.layout.visibility; m.addLayer(layer);
  m.setLayoutProperty(fromLabel,'visibility','none');
};

async function sweep(page, name, {unitLayer,labelLayer,center,zooms,fix,stateName}) {
  const rows=[]; const m=(z)=>page.evaluate(([c,z])=>{window.__debugMap.jumpTo({center:c,zoom:z})},[center,z]);
  if(FIX) await page.evaluate(ADD_FIX,fix);
  await page.evaluate(l=>{window.__LAB=l},FIX?fix.newId:labelLayer);
  const lab = FIX ? fix.newId : labelLayer;
  for(const [leg,z] of zooms){
    await m(z); await page.evaluate(()=>window.__idle()); await page.waitForTimeout(500);
    const r=await page.evaluate(([u,l,sn])=>window.__measure(u,l,sn),[unitLayer,lab,stateName||null]); r.leg=leg; rows.push(r);
  }
  res.scenarios[name]={labelLayer:lab,rows};
  return rows;
}
const range=(a,b,s)=>{const o=[];if(a<=b)for(let z=a;z<=b+1e-9;z+=s)o.push(+z.toFixed(2));else for(let z=a;z>=b-1e-9;z-=s)o.push(+z.toFixed(2));return o};
const legs=(hi,lo,top)=>[...range(hi,lo,0.5).map(z=>['out',z]),...range(lo+0.5,top,0.5).map(z=>['in',z]),...range(top-0.5,hi,0.5).map(z=>['out2',z])];

await withSession(async (page) => {
  const go=async()=>{ await page.goto('https://dev.resilience.org.in',{waitUntil:'networkidle',timeout:60000}); await page.waitForTimeout(2500); await page.evaluate(INSTALL); };
  const closeDD=()=>page.getByRole('button',{name:/State/i}).first().click({force:true}).catch(()=>{});
  // ===== S1: NATIONAL / STATE labels =====
  await go();
  const stateVec = await page.evaluate(()=>window.__debugMap.getStyle().layers.find(l=>l.id==='india-states-fill')['source-layer']);
  await sweep(page,'S1_states_national',{unitLayer:'india-states-fill',labelLayer:'india-states-label',center:[82.8,23.8],zooms:legs(7,1,12),
    fix:{fromLabel:'india-states-label',newId:'fix-state-label',polySource:'india_tiles',vectorLayer:stateVec,filterFromLayer:false}});
  // ===== S2: DISTRICT mode, Karnataka =====
  await go();
  await page.mouse.click(175,137); await page.waitForTimeout(700);
  await page.getByRole('button',{name:/Select State/i}).click(); await page.waitForTimeout(600);
  await page.locator('li[role=option]').filter({hasText:/^Karnataka$/}).first().click(); await page.waitForTimeout(1200);
  await closeDD(); await page.waitForTimeout(3500);
  const dl = await page.evaluate(()=>{const m=window.__debugMap;return Object.fromEntries(m.getStyle().layers.filter(l=>l.type==='symbol').map(l=>{let n;try{n=m.queryRenderedFeatures({layers:[l.id]}).length}catch(e){n='err'}return [l.id,(m.getLayoutProperty(l.id,'visibility')||'visible')+' n='+n]}))});
  res.districtModeLayers=dl; console.log('district-mode layers',JSON.stringify(dl));
  await page.evaluate(()=>window.__debugMap.jumpTo({center:[76.4,14.8],zoom:6})); await page.waitForTimeout(2500);
  const dl2 = await page.evaluate(()=>{const m=window.__debugMap;return Object.fromEntries(m.getStyle().layers.filter(l=>l.type==='symbol').map(l=>{let n;try{n=m.queryRenderedFeatures({layers:[l.id]}).length}catch(e){n='err'}return [l.id,n]}))});
  console.log('district-mode @z6',JSON.stringify(dl2)); res.districtModeZ6=dl2;
  const dLabel = Object.entries(dl2).filter(([k])=>k!=='india-states-label').sort((a,b)=>b[1]-a[1])[0][0];
  await sweep(page,'S2_districts_karnataka',{unitLayer:'india-districts-choropleth',stateName:'karnataka',labelLayer:dLabel,center:[76.4,14.8],zooms:legs(9,1,16),
    fix:{fromLabel:dLabel,newId:'fix-district-label',polySource:'districts',filterFromLayer:true}});
  // ===== S3: BLOCK mode, Karnataka / Mysuru, all blocks =====
  await go();
  await page.mouse.click(175,137); await page.waitForTimeout(700);
  await page.getByRole('button',{name:/Select State/i}).click(); await page.waitForTimeout(600);
  await page.locator('li[role=option]').filter({hasText:/^Karnataka$/}).first().click(); await page.waitForTimeout(1200);
  await closeDD(); await page.waitForTimeout(500);
  await page.getByText('Block',{exact:true}).first().click(); await page.waitForTimeout(3000);
  await page.getByRole('button',{name:/Select District/i}).click(); await page.waitForTimeout(600);
  await page.locator('li[role=option]').filter({hasText:/^Mysuru$/}).first().click(); await page.waitForTimeout(400);
  await page.getByRole('button',{name:/District/i}).first().click({force:true}).catch(()=>{}); await page.waitForTimeout(2500);
  await page.getByRole('button',{name:/Select Block/i}).click(); await page.waitForTimeout(800);
  await page.locator('li[role=option]').nth(0).click(); await page.waitForTimeout(600);
  await page.getByRole('button',{name:/Block/i}).first().click({force:true}).catch(()=>{}); await page.waitForTimeout(3500);
  const bb=await page.evaluate(()=>window.__fitSelected()); res.mysuruBBox=bb; console.log('Mysuru bbox',bb);
  const ctr=[(bb[0]+bb[2])/2,(bb[1]+bb[3])/2];
  await sweep(page,'S3_blocks_mysuru',{unitLayer:'district-fill',labelLayer:'district-label',center:ctr,zooms:legs(10,1,16),
    fix:{fromLabel:'district-label',newId:'fix-block-label',polySource:'districts',filterFromLayer:true}});
  // ===== S3b: pan grid at high zoom over the Mysuru bbox =====
  const grid=[];
  for(const z of [10,11,12,13,14]){
    let blind=0,noLabel=0,total=0;
    for(const fx of [0.15,0.5,0.85]) for(const fy of [0.15,0.5,0.85]){
      const c=[bb[0]+(bb[2]-bb[0])*fx, bb[1]+(bb[3]-bb[1])*fy];
      await page.evaluate(([c,z])=>window.__debugMap.jumpTo({center:c,zoom:z}),[c,z]); await page.evaluate(()=>window.__idle()); await page.waitForTimeout(400);
      const r=await page.evaluate(()=>window.__measure('district-fill',window.__LAB||'district-label'));
      total++; if(r.labelsRendered===0) noLabel++; if(r.blind) blind++;
    }
    grid.push({z,total,viewsWithNoLabel:noLabel,viewsBlind:blind});
  }
  res.panGrid=grid; console.log('panGrid',JSON.stringify(grid));
});
writeFileSync(OUT+(FIX?'sweep_fix.json':'sweep_base.json'),JSON.stringify(res,null,1));
for(const [k,v] of Object.entries(res.scenarios)){ console.log('\n=== '+k+' label layer: '+v.labelLayer); for(const r of v.rows) console.log(r.leg.padEnd(4),String(r.z).padStart(5),'units',String(r.units).padStart(3),'elig',String(r.eligible).padStart(3),'lab',String(r.labelled).padStart(3),'cov',r.cov,'labels',r.labelsRendered,r.blind?'BLIND':'',r.missing.join(' ')); }
