import concurrent.futures as cf, urllib.request, urllib.error, json, time, sys
key=[l.strip() for l in open("keys.txt",encoding="utf-8") if l.strip().startswith("sk-")][0]
H={"User-Agent":"codex_cli_rs/0.47.0","originator":"codex_cli_rs","Content-Type":"application/json","Authorization":f"Bearer {key}"}
def one(i):
    body=json.dumps({"model":"gpt-6.1-sol","input":f"hi {i}","max_output_tokens":16,"store":False}).encode()
    r=urllib.request.Request("https://api.xingchiapi.com/v1/responses",data=body,headers=H)
    try:
        with urllib.request.urlopen(r,timeout=90) as resp: return resp.status
    except urllib.error.HTTPError as e: return e.code
    except Exception as e: return type(e).__name__
for N in [10,15,20,30,40]:
    t=time.time()
    with cf.ThreadPoolExecutor(max_workers=N) as ex:
        res=list(ex.map(one, range(N)))
    from collections import Counter
    c=Counter(res)
    print(f"N={N:3d} -> {dict(c)}  ({time.time()-t:.1f}s)",flush=True)
    time.sleep(3)
