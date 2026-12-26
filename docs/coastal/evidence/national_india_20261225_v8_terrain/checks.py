"""Checks of the v8 terrain sensitivity run: ordering, copied states against the v6 sensitivity run, passes, Gujarat districts."""
import json,pandas as pd
from pathlib import Path
N,O,M=(Path("scratch/coastal")/x for x in("national_india_20261225_v8_terrain","national_india_20261124_v6_terrain","national_india_20261225_v8"))
r=json.load(open(N/"run.json")); print("passes",[(p["pass"],p["tiles"],p["seconds"]) for p in r["passes"]],"reflooded",len(r["reflooded_tiles"]))
b,a,m=(pd.read_csv(x/"districts.csv") for x in(N,O,M)); f=lambda k:f"flooded_km2__{k}"; bad=0
P=[("yearly_high_water__rp1","baseline__lower"),("baseline__lower","baseline__upper")]
for s in("ssp245","ssp585"):
    for u in("lower","upper"): P+=[(f"baseline__{u}",f"{s}_2030__{u}"),(f"{s}_2030__{u}",f"{s}_2050__{u}"),(f"{s}_2050__{u}",f"{s}_2070__{u}")]
    P+=[(f"{s}_{y}__lower",f"{s}_{y}__upper") for y in(2030,2050,2070)]
for x,y in P: bad+=int((b[f(x)]>b[f(y)]+1e-6).sum())
print("district ordering violations",bad)
k=["state_name","district_name"]; j=b.merge(a,on=k,suffixes=("","_o")); q=j.state_name.isin(["Gujarat","Dadra, Nagar Haveli, Daman & Diu","Maharashtra"])
c=f("baseline__lower"); print("districts",len(b),len(a),len(j)); g=j[~q]; print("other states: new/old lower-today area ratio min,max",(g[c]/g[c+"_o"])[g[c+"_o"]>1].agg(["min","max"]).round(4).tolist(),"(old areas in EPSG:7755, new in 6933)")
print("same ratio in v8 / v6 main runs"); z=pd.read_csv("scratch/coastal/national_india_20261123_v6/districts.csv"); h=m.merge(z,on=k,suffixes=("","_o")); h=h[~h.state_name.isin(["Gujarat","Dadra, Nagar Haveli, Daman & Diu","Maharashtra"])]; print((h[c]/h[c+"_o"])[h[c+"_o"]>1].agg(["min","max"]).round(4).tolist())
print("Rann separate km2",{x:round(b[f"separate_flooded_km2__rann_of_kutch__{x}"].sum()) for x in("yearly_high_water__rp1","baseline__lower","baseline__upper")})
g=b.merge(m,on=k,suffixes=("_t","_8")); g=g[g.state_name=="Gujarat"]; g["d"]=g[c+"_t"]-g[c+"_8"]; print(g.reindex(g.d.abs().sort_values(ascending=False).index)[["district_name",c+"_8",c+"_t","d"]].head(8).round(0).to_string(index=False))
