import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import numpy as np

plt.rcParams.update({"font.family":"DejaVu Sans","font.size":7,"axes.spines.top":False,"axes.spines.right":False,
  "axes.edgecolor":"#8a8a8a","axes.labelcolor":"#333333","xtick.color":"#555555","ytick.color":"#555555",
  "axes.grid":True,"grid.color":"#e6e6e6","grid.linewidth":0.6,"axes.axisbelow":True})
C={"A1":"#257de0","A2":"#f47230","B":"#00b894"}
MK={"A1":"o","A2":"s","B":"^"}
X=[1000,2000,3000,3500,4000,5000,6000,7000,8000]
thr={"A1":([1000,2000,3000,3426,3999,4629,4776,4740,4784],[0,0,0,201,4,430,210,147,93]),
     "A2":([1000,2000,2999,3500,4000,5000,5938,6346,6280],[0,0,1,0,0,3,47,128,170]),
     "B": ([1000,2000,3000,3499,4000,4985,5807,6286,6136],[0,0,0,2,0,5,54,190,159])}
loss={"A1":([0,0,0,2.04,0.02,7.42,20.40,32.28,40.20],[0,0,0,5.57,0.03,8.58,3.50,2.11,1.15]),
      "A2":([0,0,0.02,0,0,0.01,1.05,9.32,21.51],[0,0,0.04,0,0,0.04,0.71,1.82,2.10]),
      "B": ([0,0,0,0.02,0,0.29,3.22,10.19,23.30],[0,0,0,0.05,0,0.10,0.90,2.71,1.99])}
p50={"A1":([1.0,0.9,0.9,15,1.1,82,83,84,84],[0.2,0.1,0.1,38,0.1,10,1,1,1]),
     "A2":([1.0,0.9,1.0,1.1,1.4,6.4,19,24,26],[0.2,0.1,0.0,0.1,0.2,0.8,1,1,3]),
     "B": ([661,683,738,753,747,813,815,833,821],[26,8,28,24,12,18,11,17,12])}
Q={"noidx":[4358,4443,1701,1294,1483],"idx":[200,4399,1800,97,0.12],"es":[1,1,2,16,11]}

T={"en":{
 "names":{"A1":"A1: PostgreSQL, row by row","A2":"A2: PostgreSQL, batched","B":"B: Kafka + Spark + Elasticsearch"},
 "xl":"Offered load (logs/s)","thr":"Throughput (logs/s)","ideal":"ideal (= offered)","loss":"Shortfall (% of offered logs)","p50":"Median latency p50 (ms, log scale)",
 "qs":["Q1 term search","Q2 phrase search","Q3 count by level","Q4 count by service\n(1 day)","Q5 latest 100 errors"],
 "qx":"Median query time (ms, log scale)","qn":{"noidx":"PostgreSQL, no index","idx":"PostgreSQL, with index","es":"Elasticsearch (took)"},
 "arch":{"gen":"Load generator\n(open loop,\n400 threads)","app":"Spring Boot\nreceiver\n(1.5 CPU)","pg":"PostgreSQL 16\n(1 CPU)","kafka":"Kafka 3.8\n2 partitions","spark":"Spark Structured\nStreaming\n(micro-batch 1 s)","es":"Elasticsearch 8.13\n(stored_ts set by\ningest pipeline)",
 "a1":"A1: /logs, one INSERT per log","a2":"A2: /logs-batch, up to 100 rows per INSERT","b":"B: /logs-kafka, 202 after Kafka ack (acks=all)","ts":"stored_ts set by PostgreSQL"}},
 "vi":{
 "names":{"A1":"A1: PostgreSQL, ghi từng dòng","A2":"A2: PostgreSQL, ghi theo lô","B":"B: Kafka + Spark + Elasticsearch"},
 "xl":"Tải đặt (log/s)","thr":"Throughput (log/s)","ideal":"lý tưởng (= tải đặt)","loss":"Tỉ lệ hụt (% số log đặt gửi)","p50":"Độ trễ trung vị p50 (ms, thang log)",
 "qs":["Q1 tìm từ","Q2 tìm cụm từ","Q3 đếm theo level","Q4 đếm theo service\n(1 ngày)","Q5 100 log lỗi mới nhất"],
 "qx":"Thời gian truy vấn trung vị (ms, thang log)","qn":{"noidx":"PostgreSQL, không chỉ mục","idx":"PostgreSQL, có chỉ mục","es":"Elasticsearch (took)"},
 "arch":{"gen":"Bộ bắn tải\n(open-loop,\n400 luồng)","app":"App nhận\nSpring Boot\n(1,5 CPU)","pg":"PostgreSQL 16\n(1 CPU)","kafka":"Kafka 3.8\n2 partition","spark":"Spark Structured\nStreaming\n(micro-batch 1 s)","es":"Elasticsearch 8.13\n(stored_ts do\ningest pipeline gán)",
 "a1":"A1: /logs, mỗi log một INSERT","a2":"A2: /logs-batch, tối đa 100 dòng mỗi INSERT","b":"B: /logs-kafka, trả 202 sau khi Kafka xác nhận (acks=all)","ts":"stored_ts do PostgreSQL gán"}}}

def fmt(ax):
    TK=[1000,2000,3000,4000,5000,6000,7000,8000]; ax.set_xticks(TK); ax.set_xticklabels([f"{x:,}".replace(",","." if L=="vi" else ",") for x in TK],fontsize=6)
    ax.set_xlabel(t["xl"])

def lines(data,ylabel,fn,log=False,ideal=False,ylim=None,legend_loc="upper left",short=False):
    fig,ax=plt.subplots(figsize=(3.3,2.4),dpi=300)
    if ideal: ax.plot(X,X,ls="--",color="#9a9a9a",lw=1,label=t["ideal"])
    for k in ["A1","A2","B"]:
        y,e=data[k]
        ax.errorbar(X,y,yerr=e,color=C[k],marker=MK[k],ms=3.2,lw=1.3,capsize=2.5,elinewidth=1,label=(k if short else t["names"][k]),markeredgecolor="white",markeredgewidth=0.8)
    if log: ax.set_yscale("log")
    if ylim: ax.set_ylim(*ylim)
    ax.set_ylabel(ylabel); fmt(ax)
    ax.legend(frameon=False,fontsize=5.6,loc=legend_loc)
    fig.tight_layout(); fig.savefig(fn); plt.close(fig)

def arch(fn):
    a=t["arch"]
    fig,ax=plt.subplots(figsize=(3.3,3.5),dpi=300); ax.set_xlim(0,10); ax.set_ylim(0,12.4); ax.axis("off"); ax.grid(False)
    def box(x,y,w,h,txt,fc,ec,fs=5.8):
        ax.add_patch(FancyBboxPatch((x,y),w,h,boxstyle="round,pad=0.02,rounding_size=0.15",fc=fc,ec=ec,lw=0.9))
        ax.text(x+w/2,y+h/2,txt,ha="center",va="center",fontsize=fs,color="#222222")
    def arr(x1,y1,x2,y2):
        ax.add_patch(FancyArrowPatch((x1,y1),(x2,y2),arrowstyle="-|>",mutation_scale=7,color="#5b6770",lw=0.9))
    box(0.1,9.4,3.5,2.6,a["gen"],"#eef3fb",C["A1"])
    box(0.1,4.6,3.5,2.8,a["app"],"#eef3fb",C["A1"])
    arr(1.85,9.4,1.85,7.4)
    box(5.2,9.0,4.7,3.0,a["pg"],"#fdf0e8",C["A2"])
    arr(3.6,6.6,5.2,10.2); ax.text(3.7,8.9,"A1, A2",fontsize=5.8,color="#333333",rotation=0)
    box(5.2,5.9,4.7,2.0,a["kafka"],"#e8f7f3",C["B"])
    box(5.2,3.3,4.7,2.0,a["spark"],"#e8f7f3",C["B"])
    box(5.2,0.1,4.7,2.7,a["es"],"#e8f7f3",C["B"])
    arr(3.6,5.4,5.2,6.9); ax.text(3.9,6.7,"B",fontsize=5.8,color="#333333")
    arr(7.55,5.9,7.55,5.3); arr(7.55,3.3,7.55,2.8)
    fig.tight_layout(pad=0.2); fig.savefig(fn); plt.close(fig)

def query(fn):
    fig,ax=plt.subplots(figsize=(3.3,3.0),dpi=300)
    y=np.arange(5)[::-1]; h=0.24
    cols={"noidx":"#257de0","idx":"#f47230","es":"#00b894"}
    for i,k in enumerate(["noidx","idx","es"]):
        ax.barh(y+(1-i)*h,Q[k],height=h-0.03,color=cols[k],label=t["qn"][k])
        for yy,v in zip(y+(1-i)*h,Q[k]):
            ax.text(v*1.15,yy,(f"{v:,.2f}".rstrip("0").rstrip(".") if v<1 else f"{v:,.0f}" if v>=10 else f"{v:g}").replace(",","X").replace(".",",").replace("X","." ) if L=="vi" else (f"{v:,.2f}".rstrip("0").rstrip(".") if v<1 else f"{v:,.0f}" if v>=10 else f"{v:g}"),va="center",fontsize=5.5,color="#333333")
    ax.set_xscale("log"); ax.set_xlim(0.05,40000)
    ax.set_yticks(y); ax.set_yticklabels(t["qs"],fontsize=6); ax.set_xlabel(t["qx"]); ax.grid(axis="y",visible=False)
    ax.legend(frameon=False,fontsize=6,loc="upper center",bbox_to_anchor=(0.4,-0.17),ncol=1)
    fig.tight_layout(); fig.savefig(fn); plt.close(fig)

for L in ["en","vi"]:
    t=T[L]; d=f"fig/{L}/"; import os; os.makedirs(d,exist_ok=True)
    lines(thr,t["thr"],d+"f2_thr.png",ideal=True,legend_loc="upper left")
    lines(loss,t["loss"],d+"f3_loss.png",ylim=(-1,48),legend_loc="upper left")
    lines(p50,t["p50"],d+"f4_p50.png",log=True,legend_loc="center left",ylim=(0.5,2000),short=True)
print("ok")
