"""What is the flooded land that only the GEDTM30 mask calls water? (run v8, lower estimate today)
Repeats national_run.tabulate_tile's selection, then crosses it with ESA WorldCover 2021 and JRC surface water occurrence."""
import sys,os; sys.path.insert(0,os.getcwd())
from pathlib import Path; from concurrent.futures import ProcessPoolExecutor
import numpy as np, pandas as pd, rasterio
from rasterio.warp import reproject,Resampling,transform_bounds
from scipy import ndimage
from tools.coastal import bathtub,national_run as nr
O=Path("scratch/coastal/mask_water_20261225"); GSW="D:/projects/irt_data/surface_water/gsw_occurrence_india.vrt"
WC="/vsicurl/https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/ESA_WorldCover_10m_2021_v200_{}_Map.tif"
KEY=("baseline","lower")
def worldcover(tr,shape,crs):
    out=np.zeros(shape,"u1"); w,n=tr.c,tr.f; e,s=w+shape[1]*tr.a,n+shape[0]*tr.e
    for la in range(int(s//3)*3,int(np.ceil(n)),3):
        for lo in range(int(w//3)*3,int(np.ceil(e)),3):
            try: src=rasterio.open(WC.format(f"N{la:02d}E{lo:03d}"),OVERVIEW_LEVEL=0)
            except rasterio.errors.RasterioIOError as x:
                if "404" in str(x) or "not exist" in str(x): continue
                raise
            with src:
                win=rasterio.windows.from_bounds(max(w,src.bounds.left),max(s,src.bounds.bottom),min(e,src.bounds.right),min(n,src.bounds.top),src.transform).round_offsets().round_lengths()
                if win.width<1 or win.height<1: continue
                a=src.read(1,window=win); q=np.zeros(shape,"u1")
                reproject(a,q,src_transform=src.window_transform(win),src_crs=src.crs,dst_transform=tr,dst_crs=crs,resampling=Resampling.nearest); out=np.where(q>0,q,out)
    return out
def one(T):
    spec=nr.read_spec(Path("examples/coastal/national_india.yml")); lev=nr.used_points(pd.read_csv(spec["work_dir"]/"levels.csv")).reset_index(drop=True)
    m=nr.load_mosaic(spec,T); blocks=nr.load_blocks(spec); idx,area=nr.admin_raster(spec,m,blocks); core=nr.core_slices(m); sep=nr.separate_mask(spec,m) if spec.get("separate_areas") else np.zeros(idx.shape,"u1")
    g=m["mask_only_ground"][core]; el=np.isfinite(g)&(idx>=0)&(sep==0)
    if not el.any(): return None
    labels,_=ndimage.label(m["conduit"])
    with rasterio.open(spec["work_dir"]/"depth"/"__".join(KEY)/f"{T}.tif") as s: d=s.read(1,masked=True).astype(float).filled(np.nan); tr,crs=s.transform,s.crs
    with rasterio.open(nr.surface_path(spec,KEY,T)) as s: wet=s.read(1)>=nr.SURF_MIN_VALID
    wet|=m["ocean"]; wet[core]|=d>0
    W=nr.level_weights(m,lev,spec); L=nr.local_level(W,lev["level_egm2008_m__baseline__lower"].to_numpy(float))[core]; Y=nr.local_level(W,lev["level_egm2008_m__yearly_high_water__rp1"].to_numpy(float))[core]
    q=el&bathtub.wet_open_water(labels,wet)[core]; q[q]=(L-g)[q]>=spec["depth_threshold_m"]
    if not q.any(): return None
    occ=np.full(q.shape,255,"u1")
    with rasterio.open(GSW) as s: reproject(rasterio.band(s,1),occ,dst_transform=tr,dst_crs=crs,dst_nodata=255,resampling=Resampling.nearest)
    wc=worldcover(tr,q.shape,crs)
    lab,_=ndimage.label(np.isfinite(m["mask_only_ground"][core]),np.ones((3,3))); size=np.bincount(lab.ravel(),weights=area.ravel())/1e6
    np.savez_compressed(O/"tiles"/f"{T}.npz",q=np.packbits(q),shape=q.shape,wc=np.where(q,wc,0),occ=np.where(q,occ,255),tr=np.array(tr)[:6])
    o=occ[q].astype(int); f=pd.DataFrame(dict(b=idx[q],wc=wc[q],occ=np.select([o==255,o==0,o<5,o<25,o<75],["nodata","0","1-4","5-24","25-74"],"75-100"),patch=np.select([size[lab[q]]<.01,size[lab[q]]<.1,size[lab[q]]<1,size[lab[q]]<10],["<0.01","0.01-0.1","0.1-1","1-10"],"10+"),below_yearly=(Y-g)[q]>=.1,ground=g[q],km2=area[q]/1e6))
    f["state"]=blocks.state_name.to_numpy()[f.b]; f["district"]=blocks.district_name.to_numpy()[f.b]; f["gk"]=f.ground*f.km2
    return f.groupby(["state","district","wc","occ","patch","below_yearly"])[["km2","gk"]].sum().reset_index().assign(tile=T)
if __name__=="__main__":
    os.environ.update(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",GDAL_HTTP_MAX_RETRY="4",GDAL_HTTP_RETRY_DELAY="2",GDAL_NUM_THREADS="2")
    spec=nr.read_spec(Path("examples/coastal/national_india.yml"))
    with ProcessPoolExecutor(8) as p: r=[x for x in p.map(one,spec["tiles"]) if x is not None]
    f=pd.concat(r); f.to_csv(O/"mask_water_classes.csv",index=False)
    f["wc"]=f.wc.map({0:"none",10:"tree",20:"shrub",30:"grass",40:"crop",50:"built",60:"bare",80:"water",90:"wetland",95:"mangrove"}).fillna("other"); print("total",round(f.km2.sum(),1),"tiles",len(r))
    print(f.pivot_table(index="wc",columns="occ",values="km2",aggfunc="sum",fill_value=0,margins=True).round(0).to_string())
    for c in("wc","occ","patch","below_yearly"): print(f.pivot_table(index="state",columns=c,values="km2",aggfunc="sum",fill_value=0).round(0).to_string())
    z=f.groupby(["state","district"]).km2.sum().nlargest(14).index; print(f.set_index(["state","district"]).loc[z].pivot_table(index=["state","district"],columns="wc",values="km2",aggfunc="sum",fill_value=0).round(0).to_string())
