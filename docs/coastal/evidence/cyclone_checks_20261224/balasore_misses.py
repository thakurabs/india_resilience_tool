"""Where and why v8's lower estimate misses observed new water in Balasore (Baleshwar), 0-10 km from the sea.
Writes misses_<event>_<tile>.npz (small windows for the map), balasore_patches.csv and balasore_summary.csv."""
import sys; sys.path.insert(0,"."); from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from scipy import ndimage
from tools.coastal import national_run as nr
O=Path("scratch/coastal/cyclone_checks_20261224/balasore"); O.mkdir(exist_ok=True)
spec=nr.read_spec(Path("examples/coastal/national_india.yml"))
V8=Path("scratch/coastal/national_india_20261225_v8"); V6=Path("scratch/coastal/national_india_20261123_v6")
lev=nr.used_points(pd.read_csv(V6/"levels.csv")).reset_index(drop=True)
B=gpd.read_file(spec["admin_dir"]/"blocks_4326.geojson").cx[84.5:90,19:23.5].reset_index(drop=True)
bal=B.index[B.district_name=="Baleshwar"].to_numpy()
EV={"amphan":"amphan_20261224/obs","yaas_0529":"yaas_20261224/obs_05-29"}
S=[];P=[];H=[]
for T in ("N21E086","N21E087"):
    m=nr.load_mosaic(spec,T); idx,area=nr.admin_raster(spec,m,B); k=m["core"]
    sl=(slice(int(k.row_off),int(k.row_off+k.height)),slice(int(k.col_off),int(k.col_off+k.width)))
    dist=(ndimage.distance_transform_edt(~m["ocean"],sampling=(m["dy"],float(np.mean(m["dx"]))))[sl]/1e3)
    g=m["ground"][sl]; land=~m["conduit"][sl]
    L=nr.smooth_local_level(nr.coarse_level_weights(m,lev,spec),lev["level_egm2008_m__baseline__lower"].to_numpy(float))[sl]
    F={}
    for n in("yearly_high_water__rp1","baseline__lower","baseline__upper"):
        with rasterio.open(V8/"depth"/n/f"{T}.tif") as s: d8=s.read(1); tr=s.transform
        with rasterio.open(V6/"depth"/n/f"{T}.tif") as s: d6=s.read(1)
        print(T,n,"v8 vs v6 cells differing in wet/dry:",int(((d8>=.1)!=(d6>=.1)).sum()),flush=True); F[n]=d8>=.1
    z=land&np.isin(idx,bal)&(dist<=10)
    for e,p in EV.items():
        with rasterio.open(f"scratch/coastal/{p}/{T}.tif") as s: o=s.read(1)
        q=z&(o<=1); ob=q&(o==1); miss=ob&~F["baseline__lower"]; dh=g-L
        a=area/1e6
        cat={"below_level_not_connected_or_shallow":miss&(dh<0),"0-1m_above":miss&(dh>=0)&(dh<1),"1-3m_above":miss&(dh>=1)&(dh<3),"3m+_above":miss&~(dh<3)}
        S.append(dict(event=e,tile=T,land=a[q].sum(),obs=a[ob].sum(),miss=a[miss].sum(),in_upper=a[miss&F["baseline__upper"]].sum(),lower_cover=a[q&F["baseline__lower"]].sum(),yearly_cover=a[q&F["yearly_high_water__rp1"]].sum(),yearly_hit=a[ob&F["yearly_high_water__rp1"]].sum(),miss_0_5km=a[miss&(dist<=5)].sum(),**{c:a[x].sum() for c,x in cat.items()}))
        for lo,hi in((-9,-1),(-1,0),(0,.5),(.5,1),(1,2),(2,3),(3,5),(5,8),(8,99)):
            w=q&(np.nan_to_num(dh,nan=50)>=lo)&(np.nan_to_num(dh,nan=50)<hi); H.append(dict(event=e,tile=T,lo=lo,hi=hi,land=a[w].sum(),obs=a[w&ob].sum()))
        lab,n=ndimage.label(miss,np.ones((3,3)))
        if n:
            ids=np.arange(1,n+1); ar=ndimage.sum(a,lab,ids); big=ids[np.argsort(-ar)[:400]]
            cy=ndimage.center_of_mass(miss,lab,big); med=ndimage.median(g,lab,big); mdh=ndimage.median(dh,lab,big); md=ndimage.median(dist,lab,big)
            near=ndimage.distance_transform_edt(~((o==2)|m["conduit"][sl]))*30/1e3; mn=ndimage.minimum(near,lab,big)
            for i,b in enumerate(big):
                x,y=tr*(cy[i][1],cy[i][0]); P.append(dict(event=e,tile=T,km2=ar[b-1],lon=x,lat=y,ground_m=med[i],above_level_m=mdh[i],sea_km=md[i],water_km=mn[i]))
        cls=np.where(~z,255,np.where(o==255,254,np.where(ob&F["yearly_high_water__rp1"],3,np.where(ob&F["baseline__lower"],4,np.where(ob&F["baseline__upper"],5,np.where(ob,6,np.where(o==2,2,np.where(F["baseline__lower"],1,0)))))))).astype("u1")
        np.savez_compressed(O/f"cls_{e}_{T}.npz",cls=cls,tr=np.array(tr)[:6])
pd.DataFrame(S).to_csv(O/"balasore_summary.csv",index=False); pd.DataFrame(P).to_csv(O/"balasore_patches.csv",index=False); pd.DataFrame(H).to_csv(O/"balasore_height.csv",index=False)
s=pd.DataFrame(S).groupby("event").sum(numeric_only=True); print(s.T.round(1).to_string())
h=pd.DataFrame(H).groupby(["event","lo","hi"]).sum(numeric_only=True); h["pct"]=100*h.obs/h.land; print(h.round(1).to_string())
p=pd.DataFrame(P); 
for e in EV: q=p[p.event==e].sort_values("km2",ascending=False); print(e,"patches",len(q),"biggest 400/tile sum",round(q.km2.sum(),1),"top15 sum",round(q.km2[:15].sum(),1)); print(q.head(15).round(2).to_string(index=False))
