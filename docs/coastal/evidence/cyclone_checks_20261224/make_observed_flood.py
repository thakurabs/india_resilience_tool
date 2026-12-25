"""Observed new water on v6's 30 m tile grid. 0 dry, 1 new water, 2 water before the storm, 255 not observed.
Args: event tile. Amphan: Zenodo 4390084. Yaas: Sentinel-1 RTC (Planetary Computer), same-orbit pairs."""
import sys,json,time,urllib.request; from pathlib import Path
import numpy as np, rasterio, rasterio.warp
from rasterio.warp import reproject,Resampling
from scipy import ndimage
ev,T=sys.argv[1:3]; t0=time.time(); B=Path("scratch/coastal")
with rasterio.open(B/f"national_india_20261123_v6/depth/baseline__lower/{T}.tif") as s: tr,crs,H,W=s.transform,s.crs,s.height,s.width
o=B/f"{ev}_20261224/obs/{T}.tif"
info={}
if ev=="amphan":
    new=np.zeros((H,W),"f4"); pre=np.zeros((H,W),"f4"); seen=np.zeros((H,W),"f4")
    for st in("OD","WB"):
        for nm,dst in(("inundation",new),("pre_binary",pre)):
            with rasterio.open(B/f"amphan_20261224/source/{st}_{nm}.tif") as s:
                b=rasterio.windows.from_bounds(tr.c,tr.f+H*tr.e,tr.c+W*tr.a,tr.f,s.transform).round_offsets().round_lengths()
                try: b=b.intersection(rasterio.windows.Window(0,0,s.width,s.height))
                except rasterio.errors.WindowError: continue
                a=s.read(1,window=b); q=np.zeros((H,W),"f4")
                reproject((a==1).astype("f4"),q,src_transform=s.window_transform(b),src_crs=s.crs,dst_transform=tr,dst_crs=crs,resampling=Resampling.average,init_dest_nodata=True)
                np.maximum(dst,np.nan_to_num(q),out=dst)
    out=np.where(new>=.5,1,np.where(pre>=.5,2,0)).astype("u1")
else:
    tok=json.load(urllib.request.urlopen("https://planetarycomputer.microsoft.com/api/sas/v1/token/sentinel-1-rtc",timeout=30))["token"]
    def scenes(day,orb):
        body=json.dumps(dict(collections=["sentinel-1-rtc"],bbox=[tr.c,tr.f+H*tr.e,tr.c+W*tr.a,tr.f],datetime=f"{day}T00:00:00Z/{day}T23:59:59Z",limit=20)).encode()
        r=json.load(urllib.request.urlopen(urllib.request.Request("https://planetarycomputer.microsoft.com/api/stac/v1/search",body,{"Content-Type":"application/json"}),timeout=40))
        return [f["assets"]["vh"]["href"] for f in r["features"] if f["properties"]["sat:relative_orbit"]==orb]
    def vh(day,orb):
        z=np.full((H,W),np.nan,"f4")
        for h in scenes(day,orb):
            with rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",GDAL_HTTP_MULTIPLEX="YES",GDAL_NUM_THREADS="4",CPL_VSIL_CURL_CHUNK_SIZE="4194304"), rasterio.open("/vsicurl/"+h+"?"+tok,OVERVIEW_LEVEL=0) as s:
                bb=rasterio.warp.transform_bounds(crs,s.crs,tr.c,tr.f+H*tr.e,tr.c+W*tr.a,tr.f); wn=rasterio.windows.from_bounds(*bb,s.transform).round_offsets().round_lengths()
                try: wn=wn.intersection(rasterio.windows.Window(0,0,s.width,s.height))
                except rasterio.errors.WindowError: continue
                x=s.read(1,window=wn); q=np.full((H,W),np.nan,"f4")
                reproject(x,q,src_transform=s.window_transform(wn),src_crs=s.crs,dst_transform=tr,dst_crs=crs,resampling=Resampling.average,src_nodata=s.nodata,dst_nodata=np.nan)
                q[q<=0]=np.nan; z=np.where(np.isfinite(z),z,q)
        ok=np.isfinite(z); w=ndimage.uniform_filter(ok.astype("f4"),3); m=ndimage.uniform_filter(np.where(ok,z,0),3)/np.maximum(w,1e-6)
        return np.where(ok,10*np.log10(np.maximum(m,1e-6)),np.nan)
    def otsu(x):
        h,e=np.histogram(x,256,(-32,-8)); c=(e[1:]+e[:-1])/2; p=h/h.sum(); w=np.cumsum(p); mu=np.cumsum(p*c); g=(mu[-1]*w-mu)**2/np.maximum(w*(1-w),1e-9); return float(c[np.argmax(g)])
    out=np.full((H,W),255,"u1")
    for pre_d,post_d,orb in (("2021-05-14","2021-05-26",12),("2021-05-17","2021-05-29",48)):
        a,b=vh(pre_d,orb),vh(post_d,orb); ok=np.isfinite(a)&np.isfinite(b)
        if ok.mean()<.02: continue
        th=float(np.clip(otsu(a[ok]),-23,-18)); info[post_d]=dict(cover=round(float(ok.mean()),3),threshold_db=round(th,2),otsu_post=round(otsu(b[ok]),2))
        q=np.where(a<th,2,np.where((b<th)&(a-b>=3),1,0)).astype("u1")
        n=B/f"yaas_20261224/obs_{post_d[5:]}"; n.mkdir(exist_ok=True)
        q=np.where(ok,q,255).astype("u1")
        with rasterio.open(n/f"{T}.tif","w",driver="GTiff",height=H,width=W,count=1,dtype="uint8",crs=crs,transform=tr,nodata=255,compress="deflate") as d: d.write(q,1)
        out=np.where(out==255,q,out)      # nearest image to landfall wins
with rasterio.open(o,"w",driver="GTiff",height=H,width=W,count=1,dtype="uint8",crs=crs,transform=tr,nodata=255,compress="deflate") as d: d.write(out,1)
print(ev,T,{int(k):int(v) for k,v in zip(*np.unique(out,return_counts=True))},info,round(time.time()-t0),"s",flush=True)
