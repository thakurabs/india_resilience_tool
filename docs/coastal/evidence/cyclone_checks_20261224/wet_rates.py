"""Share of land newly wet inside and outside each estimate, 0-10 km from the sea. Args: scores folder."""
import csv,glob,sys
S=sys.argv[1].rstrip("/")+"/"; w=csv.writer(sys.stdout,lineterminator="\n")
w.writerow("storm area estimate land_km2 new_water_km2 land_covered_pct new_water_inside_pct wet_rate_inside_pct wet_rate_outside_pct".split())
for p,e in(("a","Amphan"),("obs_05-29","Yaas 29 May")):
    t={}
    for f in sorted(glob.glob(S+p+"_N*_rows.csv")):
        for r in csv.DictReader(open(f)):
            if r["zone"]=="10-15": continue
            for g in("All","Balasore" if "Baleshwar" in r["d"] else "All except Balasore"):
                q=t.setdefault(g,{})
                for k in r:
                    if k in("land","obs") or k[:4] in("map_","hit_"): q[k]=q.get(k,0)+float(r[k])
    for g,q in t.items():
        for n,l in(("yearly_high_water__rp1","yearly high water"),("baseline__lower","lower"),("baseline__upper","upper")):
            m,h=q["map_"+n],q["hit_"+n]
            w.writerow([e,g,l,round(q["land"]),round(q["obs"]),*(round(100*x,1) for x in(m/q["land"],h/q["obs"],h/m,(q["obs"]-h)/(q["land"]-m)))])
