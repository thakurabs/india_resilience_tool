import csv,glob,sys
from collections import defaultdict
p=sys.argv[1]; F=["yearly_high_water__rp1","baseline__lower","baseline__upper"]
Z=defaultdict(lambda:defaultdict(float)); Q=defaultdict(lambda:defaultdict(float))
for f in glob.glob(p+"_N*_rows.csv"):
    for r in csv.DictReader(open(f)):
        for k in r:
            if k in("land","obs") or k[:4] in("map_","hit_"): Z[r["zone"]][k]+=float(r[k]); Q[r["d"]][k]+=float(r[k]) if r["zone"]!="10-15" else 0
def line(n,z):
    if z["obs"]<1: return
    print(f"{n:34s} land {z['land']:7.0f} obs {z['obs']:6.0f} | "+" | ".join(f"{x.split('__')[-1]:5s} hit {100*z['hit_'+x]/z['obs']:3.0f}% of obs, covers {100*z['map_'+x]/z['land']:3.0f}% land" for x in F))
for z in("0-5","5-10","10-15"): line(z+" km",Z[z])
print("0-10 km by district"); [line(d,z) for d,z in sorted(Q.items(),key=lambda x:-x[1]["obs"])]
H=defaultdict(lambda:[0,0])
for f in glob.glob(p+"_N*_hist.csv"):
    for r in csv.DictReader(open(f)):
        if r["zone"]!="10-15": h=H[float(r["bin"])]; h[0]+=float(r["land"]); h[1]+=float(r["obs"])
print("0-10 km: ground minus lower level (m): % of land observed wet, obs km2"); print("  ".join(f"{b:+.1f}:{100*o/l:.0f}%({o:.0f})" for b,(l,o) in sorted(H.items()) if l>20 and b<8))
