"""Read-only what-if on v6 (tile-local, no cross-tile exchange). Args: outdir part nparts [tiles...]"""
import sys,time,json; sys.path.insert(0,".")
from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from rasterio.windows import from_bounds
from scipy import ndimage
from tools.coastal import national_run as nr, bathtub
from tools.coastal.national_sources import tile_bounds
out,part,n=Path(sys.argv[1]),int(sys.argv[2]),int(sys.argv[3]); only=sys.argv[4:]
spec=nr.read_spec(Path("examples/coastal/national_india.yml"))
lev=nr.used_points(pd.read_csv("scratch/coastal/national_india_20261123_v6/levels.csv")).reset_index(drop=True)
B=gpd.read_file(spec["admin_dir"]/"blocks_4326.geojson"); r=nr.region_bounds(spec); B=B.cx[r[0]:r[2],r[1]:r[3]].reset_index(drop=True)
lo=lev["level_egm2008_m__baseline__lower"].to_numpy(float); up=lev["level_egm2008_m__baseline__upper"].to_numpy(float)
# point 4: other Diamond Harbour gaps. Interp by latitude Paradip(20.3)->DH(22.2), east coast north of 20.3
def upv(g):
    k=np.where((lev.lon>84)&(lev.lon<91)&(lev.lat>20.3),np.clip((lev.lat-20.3)/(22.2-20.3),0,1),0); return up+k*(g-0.731)
def classes(m):
    t=m["transform"]; h,w=m["ground"].shape; c=np.zeros((h,w),"u1"); W,N=t.c,t.f; E,S=W+w*t.a,N+h*t.e
    for d in sorted((spec["sources_dir"]/"deltadtm").iterdir()):
        b=tile_bounds(d.name)
        if b[2]<=W or b[0]>=E or b[3]<=S or b[1]>=N: continue
        with rasterio.open(d/f"mask_{d.name}.tif") as s:
            q=from_bounds(*b,t).round_offsets().round_lengths(); R,C=int(q.row_off),int(q.col_off)
            r0,c0,r1,c1=max(R,0),max(C,0),min(R+int(q.height),h),min(C+int(q.width),w)
            if r1>r0 and c1>c0: c[r0:r1,c0:c1]=s.read(1,window=rasterio.windows.Window(c0-C,r0-R,c1-c0,r1-r0))
    return c
tiles=only or list(spec["tiles"])[part::n]
for T in tiles:
    f=out/f"{T}.json"
    if f.exists(): continue
    t0=time.time(); m=nr.load_mosaic(spec,T); g,con,oc=m["ground"],m["conduit"],m["ocean"]
    idx,area=nr.admin_raster(spec,m,B); keep=(idx>=0)&(nr.separate_mask(spec,m)==0)
    k=m["core"]; sl=(slice(int(k.row_off),int(k.row_off+k.height)),slice(int(k.col_off),int(k.col_off+k.width)))
    near=nr.nearest_point_index(m,lev); cw=nr.coarse_level_weights(m,lev,spec); cls=classes(m); res={}
    def run(pp,c):
        seed=np.where(near>=0,pp[np.clip(near,0,None)],np.nan); loc=nr.smooth_local_level(cw,pp)
        return loc,bathtub.land_depth(bathtub.local_level_flood(g,loc,c,seed),g,c)[sl]
    def km(d,thr=.1): return float(area[keep&np.isfinite(d)&(d>=thr)].sum()/1e6)
    still=con&~oc&(cls!=3)            # lakes (class 2) + water seen only by GEDTM30
    lab,nl=ndimage.label(still)
    dil=ndimage.grey_dilation(lab,size=3); ring=(dil>0)&~con&np.isfinite(g)
    for nm,pp in (("lower",lo),("upper",up)):
        loc,d=run(pp,con); res[nm]=km(d)
        s=pd.Series((g-loc)[ring]).groupby(dil[ring]).quantile(.10); per=np.zeros(nl+1,bool); per[s.index.to_numpy()[s.to_numpy()>0]]=True
        _,e=run(pp,con&~(per[lab]&still)); res[nm+"_p10"]=km(e)
        lost=np.isfinite(d)&(d>=.1)&~(np.isfinite(e)&(e>=.1))&keep
        if lost.any():
            L,k2=ndimage.label(lost); A=ndimage.sum(area/1e6*lost,L,range(1,k2+1)); i=int(np.argmax(A))+1; rr,cc=np.nonzero(L==i)
            tr=m["transform"]; res[nm+"_big"]=[round(float(A.max()),2),round(tr.c+(cc.mean()+sl[1].start)*tr.a,4),round(tr.f+(rr.mean()+sl[0].start)*tr.e,4)]
    res["s"]=round(time.time()-t0,1); f.write_text(json.dumps(res)); print(T,res,flush=True)
