"""Where does the blended level use points that water could only come from by a long detour? 0.01 degree grid."""
import sys,time; sys.path.insert(0,"."); from pathlib import Path; from concurrent.futures import ThreadPoolExecutor
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from rasterio.features import rasterize; from rasterio.transform import from_origin
from scipy.sparse import csr_matrix; from scipy.sparse.csgraph import dijkstra; from scipy.spatial import cKDTree
from tools.coastal import national_run as nr
t0=time.time(); spec=nr.read_spec(Path("examples/coastal/national_india.yml")); V=spec["work_dir"]; p=nr.used_points(pd.read_csv(V/"levels.csv")); L=p["level_egm2008_m__baseline__lower"].to_numpy(float)
W,N_,E_,S=67,26,95,5; nx,ny=(E_-W)*100,(N_-S)*100; tr=from_origin(W,N_,.01,.01)
c=gpd.read_file(spec["outside_blocks"]["foreign_land"]).cx[W:E_,S:N_]; land=rasterize(((g,1) for g in c.geometry),out_shape=(ny,nx),transform=tr,dtype="uint8")>0
ok=~land; wet=np.zeros((ny,nx),"f4")
def one(T):
    with rasterio.open(V/f"depth/baseline__upper/{T}.tif") as s: d=s.read(1)
    b=d.reshape(100,36,100,36); return T,((b==-9999)|(b>0)).any((1,3)),(b>=.1).mean((1,3))
with ThreadPoolExecutor(8) as ex:
    for T,a,f in ex.map(one,spec["tiles"]):
        r=(N_-int(T[1:3])-1)*100; q=(int(T[4:7])-W)*100; ok[r:r+100,q:q+100]=a; wet[r:r+100,q:q+100]=f
ids=np.full(ok.shape,-1); ids[ok]=np.arange(ok.sum()); lat=N_-(np.arange(ny)+.5)*.01; lon=W+(np.arange(nx)+.5)*.01; ky=1.106; kx=(1.113*np.cos(np.radians(lat)))
I=[];J=[];C=[]
for dy,dx in((0,1),(1,0),(1,1),(1,-1)):
    a=ids[:ny-dy, max(0,-dx):nx-max(0,dx)]; b=ids[dy:, max(0,dx):nx+min(0,dx)]; w=np.broadcast_to(np.hypot(dy*ky,dx*kx[:ny-dy])[:,None],a.shape); m=(a>=0)&(b>=0); I.append(a[m]);J.append(b[m]);C.append(w[m])
G=csr_matrix((np.concatenate(C),(np.concatenate(I),np.concatenate(J))),shape=(ok.sum(),)*2); print("nodes",ok.sum(),round(time.time()-t0),"s",flush=True)
rr,cc=np.nonzero(ok); tree=cKDTree(np.c_[lon[cc]*.95,lat[rr]]); dd,src=tree.query(np.c_[p.lon*.95,p.lat]); print("points far from water",int((dd>.1).sum()))
q=wet[rr,cc]>.05; nodes=np.flatnonzero(q); clon,clat=lon[cc[q]],lat[rr[q]]; area=wet[rr,cc][q]*1.106*1.113*np.cos(np.radians(clat))
def path(i): return dijkstra(G,directed=False,indices=src[i],limit=600)[nodes].astype("f4")
with ThreadPoolExecutor(8) as ex: P=np.stack(list(ex.map(path,range(len(p)))),1)
print("paths",P.shape,round(time.time()-t0),"s",flush=True)
idx,w=nr.shepard_weights(clon,clat,p,spec["local_level_radii_deg"],spec["local_level_weak_weight"],spec["local_level_k"])
pd_=np.take_along_axis(P,idx,1); near=np.nanmin(np.where(np.isfinite(P),P,np.nan),1)
eu=np.hypot((p.lon.to_numpy()[idx]-clon[:,None])*111.3*np.cos(np.radians(clat))[:,None],(p.lat.to_numpy()[idx]-clat[:,None])*110.6)
good=pd_<=2*eu+25                                    # reachable without a long detour
best=np.argmin(np.where(np.isfinite(P),P,1e9),1); wg=w*good; s=wg.sum(1); alt=np.where(s>1e-6,(wg*L[idx]).sum(1)/np.maximum(s,1e-9),L[best]); now=(w*L[idx]).sum(1)
if "regions" in sys.argv:
    for R in spec["level_regions"]:
        u=np.flatnonzero(nr.bathtub._in_box(p.lon.to_numpy(),p.lat.to_numpy(),R["points_box"])); b=R["box"]; k=(clon>=b[0])&(clat>=b[1])&(clon<b[2])&(clat<b[3])
        ii,ww=nr.shepard_weights(clon[k],clat[k],p.iloc[u].reset_index(drop=True),spec["local_level_radii_deg"],spec["local_level_weak_weight"],spec["local_level_k"]); now[k]=(ww*L[u][ii]).sum(1)

D=now-alt; reach=np.isfinite(near)
print("unreached area",round(area[~reach].sum()),"| wet total",round(area.sum())); D[~reach]=0
print("area |diff|>0.1/0.3/0.5 m:",[round(area[abs(D)>t].sum()) for t in(.1,.3,.5)])
f=pd.DataFrame(dict(box=[f"{int(a*2)/2:.1f}N {int(b*2)/2:.1f}E" for a,b in zip(clat,clon)],a=area,D=D*area,big=area*(abs(D)>.3),leak=area*(w*~good).sum(1))).groupby("box").sum(); f["mean_diff_m"]=f.D/f.a; f["leak_share"]=f.leak/f.a
print(f[f.big>15].sort_values("big",ascending=False)[["a","big","mean_diff_m","leak_share"]].round(2).head(30).to_string()); np.savez_compressed(sys.argv[1],lon=clon,lat=clat,D=D,area=area,now=now,alt=alt); print(round(time.time()-t0),"s")
