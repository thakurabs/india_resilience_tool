"""COAST-RP levels at the Indian points for all ten return periods (CHG-1267).
Adds the missing return periods to national_phase0_20261106/coast_rp_india.csv from the verified global table; the values already there must match."""
import numpy as np, pandas as pd
from pathlib import Path
H=Path("docs/coastal/evidence"); R=["1","2","5","10","25","50","100","250","500","1000"]
a=pd.read_csv(H/"national_phase0_20261106/coast_rp_india.csv"); g=pd.read_csv("scratch/coastal/pilot_completion_20261103/coast_rp_global_normalized.csv")
m=a[["coast_rp_index"]].merge(g,on="coast_rp_index",how="left",validate="one_to_one")
for c in ["lon","lat"]+[r for r in R if r in a]: assert np.allclose(a[c],m[c],atol=1e-9),c
assert m[R].notna().all().all() and (m[R].diff(axis=1).iloc[:,1:]>=-1e-9).all().all()
o=pd.concat([a[[c for c in ("coast_rp_index","lon","lat","station")]],m[R],a[[c for c in a if c not in R+["coast_rp_index","lon","lat","station"]]]],axis=1)
o.to_csv(H/"national_india_20261227_return_periods/coast_rp_india_all_rp.csv",index=False,lineterminator="\n"); print(len(o),list(o))
