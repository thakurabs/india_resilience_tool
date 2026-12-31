"""Terrain sensitivity on v8 settings (CHG-1259) against v8: areas and people, plus the satellite-water test at yearly high water.
Scoring as evidence/dem_test_20261124/gsw_test_runs.py: occurrence 5-95 % = tidally wet, 0 = never wet; India land, Rann excluded.
Each run is scored on its own land cells, as before. Tiles run in parallel."""
import os,sys; sys.path.insert(0,os.getcwd())
from pathlib import Path; from concurrent.futures import ProcessPoolExecutor
import numpy as np,pandas as pd,rasterio
from rasterio.warp import reproject,Resampling
from tools.coastal import national_run as nr
O=Path("scratch/coastal/terrain_sensitivity_v8_20261225"); GSW="D:/projects/irt_data/surface_water/gsw_occurrence_india.vrt"
R={"v8":Path("scratch/coastal/national_india_20261225_v8"),"terrain":Path("scratch/coastal/national_india_20261225_v8_terrain")}
TILES={"Kutch":["N22E068","N22E069","N22E070","N23E068","N23E069","N23E070"],"Gulf of Khambhat":["N21E072","N22E072"],"Mumbai":["N19E072"],"Odisha":["N20E086","N19E085"],"Andhra (Godavari-Krishna)":["N16E081","N16E082"],"West Bengal":["N21E088"],"Tamil Nadu (Cauvery)":["N10E079","N11E079"],"Kerala":["N09E076","N10E076"],"Goa-Karnataka":["N15E073","N14E074"],"Andamans":["N11E092","N12E092"]}
def one(j):
    reg,T=j; spec=nr.read_spec(Path("examples/coastal/national_india.yml")); m=nr.load_mosaic(spec,T); idx,area=nr.admin_raster(spec,m,nr.load_blocks(spec)); sep=nr.separate_mask(spec,m); a=area/1e6; occ=None; r=[]
    for n,w in R.items():
        with rasterio.open(w/f"depth/yearly_high_water__rp1/{T}.tif") as s:
            d=s.read(1); ld=d!=s.nodata
            if occ is None:
                occ=np.full(d.shape,np.nan,"f4")
                with rasterio.open(GSW) as g: reproject(rasterio.band(g,1),occ,dst_transform=s.transform,dst_crs=s.crs,dst_nodata=np.nan,resampling=Resampling.nearest)
                occ=np.nan_to_num(occ)
        l=ld&(idx>=0)&(sep==0); wet=l&(d>=.1); ti=l&(occ>=5)&(occ<95); ne=l&(occ==0)
        r.append(dict(region=reg,tile=T,run=n,model_km2=a[wet].sum(),obs_tidal_km2=a[ti].sum(),hit=a[wet&ti].sum(),miss=a[ti&~wet].sum(),false=a[wet&ne].sum()))
    return r
if __name__=="__main__":
    c={}; K=["yearly_high_water__rp1","baseline__lower","baseline__upper","ssp585_2050__lower","ssp585_2050__upper"]
    for n,w in R.items():
        d=pd.read_csv(w/"districts.csv"); st=[x for x in d if x in("state_name","state")][0]
        col=lambda k,p: f"flooded_{p}__{k}"
        g=d.groupby(st)[[col(k,p) for k in K for p in("km2","people")]].sum(); g.loc["India"]=g.sum(); c[n]=g
    b=c["v8"]; t=c["terrain"]; t.to_csv(O/"terrain_states.csv"); out=pd.concat({k:x.iloc[:,::2].round(0) for k,x in c.items()},axis=1); out.columns=[f"{a}:{x.split('__',1)[1]}" for a,x in out.columns]; print(out.to_string())
    print((100*(t/b-1)).iloc[:,::2].round(0).to_string()); print("people M",{n:(x.loc["India"].iloc[1::2]/1e6).round(1).to_dict() for n,x in c.items()})
    with ProcessPoolExecutor(12) as p: rows=[x for r in p.map(one,[(g,T) for g,v in TILES.items() for T in v]) for x in r]
    f=pd.DataFrame(rows); f.to_csv(O/"gsw_test_v8.csv",index=False); g=f.groupby(["region","run"])[["model_km2","obs_tidal_km2","hit","miss","false"]].sum(); g["CSI"]=g.hit/(g.hit+g.miss+g["false"]); print(g.round(2).to_string())
