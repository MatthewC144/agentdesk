"""Check a running local observability stack and validate all provisioned panel expressions."""
import base64
import json
import os
import time
import urllib.parse
import urllib.request
from lab import require


def get(service, path):
    grafana = service == "grafana"
    port = int(os.getenv("AD_GRAFANA_PORT",13040) if grafana else os.getenv("AD_PROM_PORT",19090))
    req = urllib.request.Request(f"http://127.0.0.1:{port}"+path)
    if grafana:
        auth = base64.b64encode(("admin:"+os.environ['AD_GRAFANA_PASSWORD']).encode()).decode()
        req.add_header("Authorization","Basic "+auth)
    with urllib.request.urlopen(req,timeout=4) as f:
        return json.load(f)


def main():
    for _ in range(40):
        try:
            targets = get("prom","/api/v1/targets")["data"]["activeTargets"]
            dashboard = get("grafana","/api/dashboards/uid/ad-local")["dashboard"]
            if any(t["labels"].get("job")=="agentdesk" and t["health"]=="up" for t in targets):
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("Check Grafana credentials and Prometheus target reachability")
    panels = dashboard["panels"]
    require(len(panels)==8,"expected eight panels")
    for p in panels:
        q = urllib.parse.urlencode({"query":p['targets'][0]['expr']})
        require(get("prom","/api/v1/query?"+q)["status"]=="success",p["title"])
    print(json.dumps(dict(target="up",dashboard=dashboard["title"],panels=len(panels),queries="valid")))


if __name__=="__main__":
    main()
