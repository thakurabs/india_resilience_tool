"""Sentinel-2 pictures (dry season, after the monsoon) of the densest mask-only spot in six districts, from the saved cells."""
import sys,os,json,urllib.request; sys.path.insert(0,os.getcwd())
from pathlib import Path; from concurrent.futures import ThreadPoolExecutor
import numpy as np, rasterio, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
from rasterio.warp import reproject,Resampling,transform_bounds; from rasterio.transform import from_bounds
from scipy import ndimage
O=Path("scratch/coastal/mask_water_20261225"); os.environ.update(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",GDAL_HTTP_TIMEOUT="25")
P=[("Kachchh west","N23E068"),("Kachchh, Banni/Rann","N23E069"),("Porbandar","N21E069"),("Nagapattinam","N10E079"),("Puri (Chilika side)","N19E085"),("South 24 Parganas","N22E088"),("Alappuzha","N09E076"),("Krishna","N16E081")]
tok=json.load(urllib.request.urlopen("https://planetarycomputer.microsoft.com/api/sas/v1/token/sentinel-2-l2a",timeout=20))["token"]
def spot(T):
    z=np.load(O/"tiles"/f"{T}.npz"); sh=tuple(z["shape"]); q=np.unpackbits(z["q"])[:sh[0]*sh[1]].reshape(sh).astype("f4"); n=360
    f=ndimage.uniform_filter(q[::6,::6],n//6,mode="constant"); r,c=np.unravel_index(f.argmax(),f.shape); r=int(np.clip(r*6,n//2,sh[0]-n//2)); c=int(np.clip(c*6,n//2,sh[1]-n//2)); t=z["tr"]
    w,no=t[2]+(c-n//2)*t[0],t[5]+(r-n//2)*t[4]; return (w,no-n*t[0],w+n*t[0],no),q[r-n//2:r+n//2,c-n//2:c+n//2]
def pic(b,when):
    body=json.dumps(dict(collections=["sentinel-2-l2a"],bbox=b,datetime=when,limit=30,query={"eo:cloud_cover":{"lt":15}})).encode()
    r=json.load(urllib.request.urlopen(urllib.request.Request("https://planetarycomputer.microsoft.com/api/stac/v1/search",body,{"Content-Type":"application/json"}),timeout=30))["features"]
    cov=lambda f:max(0,min(b[2],f["bbox"][2])-max(b[0],f["bbox"][0]))*max(0,min(b[3],f["bbox"][3])-max(b[1],f["bbox"][1]))
    r.sort(key=lambda f:(-round(cov(f),4),f["properties"]["eo:cloud_cover"])); im=np.zeros((3,600,600),"u1"); d=[]
    for f in r[:3]:
        with rasterio.open("/vsicurl/"+f["assets"]["visual"]["href"]+"?"+tok) as s:
            wn=rasterio.windows.from_bounds(*transform_bounds("EPSG:4326",s.crs,*b),s.transform); wn=wn.intersection(rasterio.windows.Window(0,0,s.width,s.height)).round_offsets().round_lengths()
            h=(3,max(1,int(wn.height/2)),max(1,int(wn.width/2))); a=s.read(window=wn,out_shape=h); tr=s.window_transform(wn)*rasterio.Affine.scale(wn.width/h[2],wn.height/h[1]); q=np.zeros_like(im)
            reproject(a,q,src_transform=tr,src_crs=s.crs,dst_transform=from_bounds(*b,600,600),dst_crs="EPSG:4326",resampling=Resampling.bilinear,src_nodata=0)
        im=np.where(im.sum(0)>0,im,q); d.append(f["properties"]["datetime"][:10])
        if (im.sum(0)>0).mean()>.98: break
    return im.transpose(1,2,0),d[0]
S=[spot(t) for _,t in P]; jobs=[(b,w) for b,_ in S for w in("2021-02-15/2021-04-30","2021-10-05/2021-12-10")]
def safe(j):
    try: return pic(*j)
    except Exception as e: return None,repr(e)[:60]
with ThreadPoolExecutor(8) as ex: R=list(ex.map(safe,jobs))
fig,ax=plt.subplots(4,4,figsize=(16,17))
for i,((n,t),(b,q)) in enumerate(zip(P,S)):
    for k in(0,1):
        a=ax[i//2][(i%2)*2+k]; im,d=R[2*i+k]
        if im is not None: a.imshow(im,extent=(b[0],b[2],b[1],b[3]))
        a.contour(np.linspace(b[0],b[2],q.shape[1]),np.linspace(b[3],b[1],q.shape[0]),ndimage.uniform_filter(q,5),[.5],colors="#ffe14d",linewidths=.7); a.set_title(f"{n}, {d}, {100*q.mean():.0f}% of view",fontsize=9); a.tick_params(labelsize=6)
fig.tight_layout(); fig.savefig(O/"look.png",dpi=95); print([(n,[round(x,3) for x in b]) for (n,_),(b,_) in zip(P,S)])
