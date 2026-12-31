"""Map of new water in Balasore after Amphan and Yaas against the v8 lower and upper estimates."""
from pathlib import Path
import numpy as np, geopandas as gpd, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt; from matplotlib.colors import to_rgb; from matplotlib.patches import Patch
O=Path("scratch/coastal/cyclone_checks_20261224/balasore"); F=4
import sys; sys.path.insert(0,"."); from tools.coastal import national_run as nr
B=gpd.read_file(nr.read_spec(Path("examples/coastal/national_india.yml"))["admin_dir"]/"blocks_4326.geojson"); B=B[B.district_name=="Baleshwar"]
C={0:"#f1f0ec",1:"#cfdcea",2:"#a9a8a3",3:"#257de0",4:"#257de0",5:"#00b894",6:"#f47230",254:"#ffffff",255:"#ffffff"}
fig,ax=plt.subplots(1,2,figsize=(15,8.6),facecolor="white")
for a,(e,t) in zip(ax,(("amphan","Amphan, May 2020"),("yaas_0529","Yaas, image of 29 May 2021"))):
    for T in("N21E086","N21E087"):
        z=np.load(O/f"cls_{e}_{T}.npz"); c=z["cls"]; tr=z["tr"]; h,w=c.shape; h2,w2=h//F,w//F; x=c[:h2*F,:w2*F].reshape(h2,F,w2,F).swapaxes(1,2).reshape(h2,w2,-1)
        out=np.full((h2,w2),255,"u1")
        for k in(254,0,1,2,3,4,5,6):
            n=(x==k).sum(2); out[(n>=(3 if k in(3,4,5,6) else 8))]=k
        rgb=np.ones((h2,w2,3))
        for k,v in C.items(): rgb[out==k]=to_rgb(v)
        a.imshow(rgb,extent=(tr[2],tr[2]+w2*F*tr[0],tr[5]+h2*F*tr[4],tr[5]),interpolation="nearest")
    B.boundary.plot(ax=a,color="#8a8984",lw=.5); a.set_xlim(86.6,87.5); a.set_ylim(21.1,21.85); a.set_aspect(1/np.cos(np.radians(21.5))); a.set_title(t,loc="left",fontsize=13,color="#0b0b0b")
    a.plot(86.93,21.49,"k^",ms=6); a.annotate("Balasore town (approx.)",(86.93,21.49),xytext=(6,6),textcoords="offset points",fontsize=9)
    a.tick_params(labelsize=8,colors="#52514e"); [s.set_visible(False) for s in a.spines.values()]
fig.legend(handles=[Patch(color=C[3],label="New water, inside the lower estimate"),Patch(color=C[5],label="New water, reached only by the upper estimate"),Patch(color=C[6],label="New water, outside both"),Patch(color=C[1],label="Lower estimate, no new water seen"),Patch(color=C[2],label="Wet before the storm"),Patch(color=C[0],label="Dry in both")],loc="lower center",ncol=3,frameon=False,fontsize=10)
fig.suptitle("Balasore district, within 10 km of the sea: new water after two cyclones against run v8",x=.06,ha="left",fontsize=14)
fig.subplots_adjust(left=.05,right=.98,top=.9,bottom=.13,wspace=.08); fig.savefig(O/"balasore_misses.png",dpi=120)
