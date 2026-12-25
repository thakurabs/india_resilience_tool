import sys; sys.path.insert(0,"."); from pathlib import Path
import json,numpy as np,pandas as pd,rasterio
V6,V7=Path("scratch/coastal/national_india_20261123_v6"),Path("scratch/coastal/national_india_20261224_v7")
r=json.load(open(V7/"run.json")); print("passes",r["passes"]); re=set(r["reflooded_tiles"]); print(len(re),"reflooded")
a,b=pd.read_csv(V6/"blocks.csv"),pd.read_csv(V7/"blocks.csv"); p=pd.read_csv("scratch/coastal/national_india_20261123_v6_people/blocks.csv")
assert (a.block_key==b.block_key).all(); R=[c[13:] for c in a if c.startswith("flooded_km2__")]
G=b.state_name.isin(["Gujarat","Dadra, Nagar Haveli, Daman & Diu","Maharashtra"])
print("other states: max |area diff| km2",max((a[f"flooded_km2__{x}"]-b[f"flooded_km2__{x}"])[~G].abs().max() for x in R),"max |people diff|",max((p[f"flooded_people__{x}"]-b[f"flooded_people__{x}"])[~G].abs().max() for x in R))
o=["ssp245","ssp585"]; bad=0
for x,y in [("yearly_high_water__rp1","baseline__lower"),("baseline__lower","baseline__upper")]+[(f"{s}_{q}__{u}",f"{s}_{w}__{u}") for s in o for u in("lower","upper") for q,w in((2030,2050),(2050,2070))]+[("baseline__"+u,f"{s}_2030__{u}") for s in o for u in("lower","upper")]+[(f"{s}_{q}__lower",f"{s}_{q}__upper") for s in o for q in(2030,2050,2070)]: bad+=int((b[f"flooded_km2__{x}"]>b[f"flooded_km2__{y}"]+1e-6).sum())
print("ordering violations",bad,"max share",max(b[f"flooded_share__{x}"].max() for x in R))
S=pd.DataFrame({f"{v}_{k}":t.groupby("state_name")[f"flooded_km2__{x}"].sum() for v,t in(("v6",a),("v7",b)) for k,x in(("year","yearly_high_water__rp1"),("low","baseline__lower"),("up","baseline__upper"),("low50","ssp585_2050__lower"),("up50","ssp585_2050__upper"))}); S.loc["INDIA"]=S.sum(); print(S.round(0).astype(int).to_string())
print(pd.DataFrame({x:dict(v6=a[f"flooded_km2__{x}"].sum(),v7=b[f"flooded_km2__{x}"].sum(),ppl_v6=p[f"flooded_people__{x}"].sum()/1e6,ppl_v7=b[f"flooded_people__{x}"].sum()/1e6,outside=b[f"outside_blocks_flooded_km2__{x}"].sum(),outside_ppl=b[f"outside_blocks_flooded_people__{x}"].sum()/1e6,maskwater=b[f"mask_water_below_level_km2__{x}"].sum()) for x in R}).T.round(2).to_string())
print(b.groupby("state_name")[["outside_blocks_flooded_km2__baseline__lower","mask_water_below_level_km2__baseline__lower"]].sum().round(0).to_string())
d=0
for x in R[:3]:
    with rasterio.open(V6/f"depth/{x}/N17E073.tif") as s,rasterio.open(V7/f"depth/{x}/N17E073.tif") as t: d+=int((s.read(1)!=t.read(1)).sum())
print("ring tile N17E073 cells differing",d)
# tile-edge continuity in the re-flooded area: deep wet next to dry across edges vs interior
e=[0,0];c=[0,0]
for T in re:
    n=f"N{int(T[1:3]):02d}E{int(T[4:7])+1:03d}"
    if n not in r["spec"]["tiles"]: continue
    A=rasterio.open(V7/f"depth/baseline__lower/{T}.tif").read(1); Bq=rasterio.open(V7/f"depth/baseline__lower/{n}.tif").read(1)
    for i,(u,v) in enumerate(((A[:,-1],Bq[:,0]),(A[:,1799],A[:,1800]))):
        q=(u>-1)&(v>-1); w=q&((u>.5)|(v>.5)); e[i]+=int(w.sum()); c[i]+=int((w&((u==0)|(v==0))).sum())
print("deep-wet next to dry: edges %.2f%% interior %.2f%%"%(100*c[0]/e[0],100*c[1]/e[1]))
