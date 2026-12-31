"""Checks of the return-period run (CHG-1267): equality with run v8, ordering, state totals. Tiles are compared in parallel."""
import json
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import numpy as np, pandas as pd, rasterio
N,M=(Path("scratch/coastal")/x for x in("national_india_20261227_return_periods","national_india_20261225_v8"))
S=["baseline"]+[f"{s}_{y}" for s in("ssp245","ssp585") for y in(2030,2050,2070)]; R=[1,10,100,500]
SAME={f"{s}_rp100__lower":f"{s}__lower" for s in S}|{"baseline_rp1__lower":"yearly_high_water__rp1","ssp245_2050_rp1__lower":"annual_nodrop_ssp245_2050__comparison","ssp585_2050_rp1__lower":"annual_nodrop_ssp585_2050__comparison"}
def rd(w,k,t):
    with rasterio.open(w/"depth"/k/f"{t}.tif") as s: return s.read(1)
def one(t):
    out={k:0 for k in SAME}
    for k,o in SAME.items():
        a,b=rd(N,k,t),rd(M,o,t); out[k]=int((np.abs(a-b)>1e-3).sum())
    bad=0
    for s in("baseline","ssp585_2070"):
        d=[rd(N,f"{s}_rp{r}__lower",t) for r in R]; bad+=sum(int((x>y+1e-3).sum()) for x,y in zip(d,d[1:]))
    return out,bad
if __name__=="__main__":
    r=json.load(open(N/"run.json")); print("passes",[(p["pass"],p["tiles"],round(p["seconds"])) for p in r["passes"]])
    with ProcessPoolExecutor(16) as p: q=list(p.map(one,r["reflooded_tiles"]))
    print(len(q),"tiles; cells differing from v8 by more than 1 mm:",{k:sum(a[k] for a,_ in q) for k in SAME}); print("cells shallower at a longer return period:",sum(b for _,b in q))
    b,v=pd.read_csv(N/"blocks.csv"),pd.read_csv(M/"blocks.csv"); assert (b.block_key==v.block_key).all(); c=lambda s,p:f"flooded_{{}}__{s}_rp{p}__lower"
    print("block tables vs v8, max difference km2",max((b[f"flooded_km2__{k}"]-v[f"flooded_km2__{o}"]).abs().max() for k,o in SAME.items()),"people",max((b[f"flooded_people__{k}"]-v[f"flooded_people__{o}"]).abs().max() for k,o in SAME.items()))
    seq=[(c(s,x),c(s,y)) for s in S for x,y in zip(R,R[1:])]+[(c(a,p),c(z,p)) for p in R for q in("ssp245","ssp585") for a,z in(("baseline",f"{q}_2030"),(f"{q}_2030",f"{q}_2050"),(f"{q}_2050",f"{q}_2070"))]
    print("block ordering violations (return period, time):",sum(int((b[x.format("km2")]>b[y.format("km2")]+1e-6).sum()) for x,y in seq))
    for u,d in(("km2",1),("people",1e6)):
        for s in("baseline","ssp585_2050"):
            t=pd.DataFrame({p:b.groupby("state_name")[c(s,p).format(u)].sum()/d for p in R}); t.loc["INDIA"]=t.sum(); print(f"\n{s}, {u if d==1 else 'million people'}, lower estimate, by return period"); print(t.round(0 if d==1 else 2).to_string())
    print("\nIndia, all scenarios (km2 | million people)"); print(pd.DataFrame({p:{s:f"{b[c(s,p).format('km2')].sum():,.0f} | {b[c(s,p).format('people')].sum()/1e6:.1f}" for s in S} for p in R}).to_string())
