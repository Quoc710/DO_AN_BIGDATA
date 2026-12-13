import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":7,"axes.spines.top":False,"axes.spines.right":False,
  "axes.edgecolor":"#8a8a8a","axes.labelcolor":"#333333","xtick.color":"#555555","ytick.color":"#555555",
  "axes.grid":True,"grid.color":"#e6e6e6","grid.linewidth":0.6,"axes.axisbelow":True})
# p50 phia client, 30 lan (v2/ket-qua/muc1)
Q={"ilike":[198.11,4397.99,700.14,93.06,0.44],"tsv":[132.19,4652.97,None,None,None],"es":[2.32,1.77,2.48,4.49,9.76]}
T={"en":{"qs":["Q1 term search","Q2 phrase search","Q3 count by level","Q4 count by service\n(1 day)","Q5 latest 100 errors"],
 "qx":"Median, client side (ms, log scale)","qn":{"ilike":"PostgreSQL, ILIKE + trigram","tsv":"PostgreSQL, tsvector","es":"Elasticsearch"}},
 "vi":{"qs":["Q1 tìm từ","Q2 tìm cụm từ","Q3 đếm theo level","Q4 đếm theo service\n(1 ngày)","Q5 100 log lỗi mới nhất"],
 "qx":"Trung vị phía client (ms, thang log)","qn":{"ilike":"PostgreSQL, ILIKE + trigram","tsv":"PostgreSQL, tsvector","es":"Elasticsearch"}}}
def lab(v,L):
    s=f"{v:,.2f}".rstrip("0").rstrip(".") if v<1 else (f"{v:,.0f}" if v>=10 else f"{v:.1f}")
    return s.replace(",","X").replace(".",",").replace("X",".") if L=="vi" else s
for L in ["en","vi"]:
    t=T[L]
    fig,ax=plt.subplots(figsize=(3.3,3.0),dpi=300)
    y=np.arange(5)[::-1]; h=0.24
    cols={"ilike":"#257de0","tsv":"#f47230","es":"#00b894"}
    for i,k in enumerate(["ilike","tsv","es"]):
        for yy,v in zip(y+(1-i)*h,Q[k]):
            if v is None: continue
            ax.barh(yy,v,height=h-0.03,color=cols[k],label=t["qn"][k] if yy==(y+(1-i)*h)[0] else None)
            ax.text(v*1.15,yy,lab(v,L),va="center",fontsize=5.5,color="#333333")
    ax.set_xscale("log"); ax.set_xlim(0.1,40000)
    ax.set_yticks(y); ax.set_yticklabels(t["qs"],fontsize=6); ax.set_xlabel(t["qx"]); ax.grid(axis="y",visible=False)
    ax.legend(frameon=False,fontsize=6,loc="upper center",bbox_to_anchor=(0.4,-0.17),ncol=1)
    fig.tight_layout(); import os; os.makedirs(f"fig2/{L}",exist_ok=True); fig.savefig(f"fig2/{L}/f5_query.png"); plt.close(fig)
print("ok")
