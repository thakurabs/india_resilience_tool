"""Score v6 footprints against observed new water. Args: event outjson tiles..."""
import sys,json; sys.path.insert(0,"."); from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from scipy import ndimage
from tools.coastal import national_run as nr
ev,out,tiles=sys.argv[1],sys.argv[2],sys.argv[3:]
spec=nr.read_spec(Path("examples/coastal/national_india.yml")); V=Path("scratch/coastal/national_india_20261123_v6")
lev=nr.used_points(pd.read_csv(V/"levels.csv")).reset_index(drop=True)
B=gpd.read_file(spec["admin_dir"]/"blocks_4326.geojson").cx[84.5:90,19:23.5].reset_index(drop=True); D=B.state_name+"|"+B.district_name; IN=B.state_name.isin(["Odisha","West Bengal"]).to_numpy()
rows=[]; hist=[]
for T in tiles:
    m=nr.load_mosaic(spec,T); idx,area=nr.admin_raster(spec,m,B); k=m["core"]; sl=(slice(int(k.row_off),int(k.row_off+k.height)),slice(int(k.col_off),int(k.col_off+k.width)))
    dist=ndimage.distance_transform_edt(~m["ocean"],sampling=(m["dy"],float(np.mean(m["dx"]))))[sl]/1e3 if m["ocean"].any() else np.full(idx.shape,999.)
    con=m["conduit"]; g=m["ground"][sl]; land=~con[sl]
    L=nr.smooth_local_level(nr.coarse_level_weights(m,lev,spec),lev["level_egm2008_m__baseline__lower"].to_numpy(float))[sl]
    with rasterio.open(f"scratch/coastal/{ev}_20261224/{'obs' if len(ev.split('@'))==1 else ''}/{T}.tif") as s: o=s.read(1)
    F={}
    for n in("yearly_high_water__rp1","baseline__lower","baseline__upper"):
        with rasterio.open(V/"depth"/n/f"{T}.tif") as s: d=s.read(1); F[n]=(d>=.1)
    base=land&(idx>=0)&(o<=1); base[base]&=IN[idx[base]]
    for z,(a,b) in {"0-5":(0,5),"5-10":(5,10),"10-15":(10,15)}.items():
        q=base&(dist>a if a else dist>=0)&(dist<=b)
        if not q.any(): continue
        ii=idx[q]; ob=(o[q]==1); ar=area[q]/1e6
        t=pd.DataFrame(dict(d=D.to_numpy()[ii],land=ar,obs=ar*ob,**{f"map_{n}":ar*F[n][q] for n in F},**{f"hit_{n}":ar*(F[n][q]&ob) for n in F})).groupby("d").sum()
        t["zone"]=z; t["tile"]=T; rows.append(t.reset_index())
        x=np.clip(np.nan_to_num((g-L)[q],nan=50),-6,20); h=np.floor(x/.5).astype(int)
        hist.append(pd.DataFrame(dict(zone=z,bin=h*.5,land=ar,obs=ar*ob)).groupby(["zone","bin"]).sum().reset_index())
    print(T,flush=True)
pd.concat(rows).to_csv(out+"_rows.csv",index=False); pd.concat(hist).to_csv(out+"_hist.csv",index=False)
