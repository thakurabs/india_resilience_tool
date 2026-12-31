import pandas as pd, numpy as np, glob, os
from pathlib import Path
DATA="D:/projects/irt_data"
S="relative_sea_level_change_mm__"
p=pd.read_csv("scratch/coastal/national_india_20261123_v6/levels.csv"); print(len(p),p.excluded.value_counts().to_dict())
a=pd.concat([pd.read_parquet(f).assign(st=os.path.basename(f)[6:-8]) for f in glob.glob(DATA+"/processed_optimised/metrics/relative_sea_level_change_mm/masters/admin/district/*.parquet")])
c=[x for x in a if x.startswith(S)]; a=a.dropna(subset=c,how="all"); print(len(a),"coastal districts")
for x in c:
  if x.endswith("__median"): print(x[len(S):],a[x].min().round(0),a[x].max().round(0),"max|mean-median|",(a[x[:-6]+"mean"]-a[x]).abs().max().round(1))
a["key"]=a.st.str.lower()+"|"+a["district"].astype(str).str.lower()
c50=S+"ssp585__2040-2060__median"
j=p.merge(a[["key",c50]],left_on="slr_district",right_on="key",how="left",suffixes=("","_pub"))
print("v6 vs published max diff",(j[c50]-j[c50+"_pub"]).abs().max(),"unmatched",j[c50+"_pub"].isna().sum(), "dup",len(j)-len(p))
print((p.slr_district_dist_m/1000).describe(percentiles=[.5,.95]).round(1).to_dict())
print(p[p.slr_district_dist_m>100000][["lon","lat","state","slr_district","slr_district_dist_m"]].groupby("state").size().to_dict())
try: import h5py
except ImportError: h5py=None
from scipy.spatial import cKDTree
import matplotlib.tri as mtri
for s in ("ssp245","ssp585"):
  f=Path(DATA)/f"raw/sea_level_rise/ar6/medium_confidence/{s}/total_{s}_medium_confidence_values.nc"
  if not f.exists():
    if s=="ssp245": print("NO RAW FILE",s); continue
    f=Path("scratch/coastal/source_qualification_20261103/total_ssp585_medium_confidence_values.nc")
  h=h5py.File(f,"r"); v=h["sea_level_change"]; Q=h["quantiles"][:]; Y=h["years"][:]; L=h["locations"][:]
  la,lo=h["lat"][:].astype(float),h["lon"][:].astype(float); qi=int(np.abs(Q-.5).argmin())
  at={k:v.attrs[k] for k in v.attrs if k in("units","scale_factor","_FillValue")}; print(s,f.name,"q",Q[qi],at)
  fv=at.get("_FillValue"); box=(lo>64)&(lo<100)&(la>2)&(la<30)
  def get(q,y):
    r=v[q,int(np.where(Y==y)[0][0]),:].astype(float)
    if fv is not None: r[r==float(np.ravel(fv)[0])]=np.nan
    return r*float(np.ravel(at.get("scale_factor",1))[0])
  for y,per in ((2030,"2020-2040"),(2050,"2040-2060"),(2070,"2060-2080")):
    raw=get(qi,y); g=box&(L>1_000_000_000)&np.isfinite(raw); used=p[f"{S}{s}__{per}__median"].to_numpy()
    z=np.ma.filled(mtri.LinearTriInterpolator(mtri.Triangulation(lo[g],la[g]),raw[g])(p.lon.values,p.lat.values),np.nan)
    k=cKDTree(np.c_[lo[g],la[g]]).query(p[["lon","lat"]].values)[1]; z=np.where(np.isfinite(z),z,raw[g][k]); d=used-z
    print(s,y,"used-AR6grid mm: med %.1f p5 %.1f p95 %.1f max|d| %.1f; |d|>20: %d"%(np.median(d),*np.percentile(d,[5,95]),np.abs(d).max(),(np.abs(d)>20).sum()))
    if y==2050:
      w=np.argsort(-np.abs(d))[:6]; print(p.iloc[w][["lon","lat","state","slr_district"]].assign(used=used[w],ar6=z[w]).round(1).to_string())
      print(pd.Series(d).groupby(p.state).agg(["size","median","min","max"]).round(1))
      gi=box&(L<1_000_000_000)&np.isfinite(raw); dd,kk=cKDTree(np.c_[lo[gi],la[gi]]).query(p[["lon","lat"]].values); o=dd<.3
      print("AR6 at tide gauges vs used:"); print(pd.DataFrame(dict(id=L[gi][kk[o]],lon=p.lon[o],lat=p.lat[o],used=used[o],gauge=raw[gi][kk[o]],grid=z[o])).drop_duplicates("id").round(1).to_string())
      qs=[int(np.abs(Q-x).argmin()) for x in(.05,.17,.5,.83,.95)]; print("AR6 5/17/50/83/95, median over points",[float(np.median(get(q,y)[g][k])) for q in qs])
