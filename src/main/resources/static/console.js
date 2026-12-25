"use strict";
const el = id => document.getElementById(id);
const set = (id, text) => { el(id).textContent = text };
const paths = {
  x:"M6 6l12 12M18 6L6 18",menu:"M3 5h18M3 12h18M3 19h18",
  activity:"M2 12h5l3-9 5 18 3-9h4",server:"M3 3h18v7H3zM3 14h18v7H3zM7 6.5h1M7 17.5h1",
  restore:"M3 4v6h6M3.6 9a9 9 0 1 1 .6 8M12 7v5l3 2",
  arrow:"M4 12h16m-6-6 6 6-6 6",search:"M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0Zm-2 5 6 6",
  play:"M9 7l8 5-8 5zM22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0Z",pause:"M8 5v14m8-14v14",
  lock:"M5 10h14v11H5zM8 10V7a4 4 0 0 1 8 0v3m-4 4v3",grid:"M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  chevron:"M9 5l7 7-7 7",refresh:"M20 4v6h-6M4 20v-6h6M20 10a8 8 0 0 0-15-2M4 14a8 8 0 0 0 15 2",
  copy:"M9 9h11v12H9zM15 6V3H4v12h2",shield:"M12 2 4 5v6q0 7 8 11 8-4 8-11V5zM8.5 11.5l2.5 2.5 4.5-5",
  history:"M3 4v6h6M3.6 9a9 9 0 1 1 .6 8M8.5 12l2.5 2.5 4.5-5",
  layers:"M12 2 2 7l10 5 10-5zM2 12l10 5 10-5M2 17l10 5 10-5",
  coins:"M17 6c0 5-14 5-14 0s14-5 14 0ZM3 6v5c0 2 3 3 6 3M3 11v5q0 3 6 3M17 6v2m5 8a5.5 5.5 0 1 1-11 0 5.5 5.5 0 1 1 11 0Z",
  download:"M12 3v12m-5-5 5 5 5-5M4 16v5h16v-5",external:"M14 3h7v7m0-7L10 14m0-9H4v15h15v-6",
  database:"M21 6c0 5-18 5-18 0s18-5 18 0ZM3 6v12c0 5 18 5 18 0V6M3 12c0 5 18 5 18 0",
  run:"M3 7l9-5 9 5v10l-9 5-9-5zM3 7l9 5 9-5M12 12v10",ok:"M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0ZM8 12l3 3 5-6",
  fail:"M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0ZM9 9l6 6m0-6-6 6",
  warn:"M12 3 2 21h20zM12 10v4m0 3v.1",wait:"M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0ZM12 7v5l4 2"
};
function icon(key) {
  const svg=document.createElementNS("http://www.w3.org/2000/svg","svg");
  svg.setAttribute("viewBox","0 0 24 24");
  svg.setAttribute("aria-hidden","true");
  const path=document.createElementNS(svg.namespaceURI,"path");
  path.setAttribute("d",paths[key]);
  svg.append(path);
  return svg;
}
document.querySelectorAll("[data-icon]").forEach(n=>n.prepend(icon(n.dataset.icon)));
const node=(tag,text="",css="")=>{
  const n=document.createElement(tag);
  n.textContent=text;
  n.className=css;
  return n;
};
const fmt=n=>Number(n).toLocaleString("en-US");
const runPattern=/^[a-zA-Z0-9_-]{1,64}$/;
const tone=status=>status==="SUCCEEDED"?"good":status==="FAILED"?"bad":"warn";
const badge=(label,kind="")=>node("span",label,"badge "+kind);
function row(cells) {
  const tr=node("tr");
  for(const value of cells) tr.insertCell().append(value);
  return tr;
}
const offline=window.agentDeskArchive;
const sample=!!offline || new URLSearchParams(location.search).has("sample");
let data=offline?.data;
async function get(path) {
  if(sample) {
    if(!Object.hasOwn(data,path)) throw new Error("Sample run not found");
    return data[path];
  }
  const res=await fetch(path,{cache:"no-store",signal:AbortSignal.timeout(8000)});
  if(!res.ok) throw new Error(res.status===404?"Run not found": [401,403].includes(res.status)?
    "Access denied. Check your permissions":res.status===429?"Stream capacity reached":"Request failed ("+res.status+")");
  return res.json();
}
let selected="",source,ids=[],epoch=0,last=0,pending=false;
let snapshotCursor=-1,request=0,snapTimer,current;
const attempts=new Map();
let frames=[],heldAt=null,scope=null,showing=[],traceMode="all";
let mapping=null,planDigest=null,planRequest=0;
let toastTimer;
function toast(text) {
  clearTimeout(toastTimer);
  el("toast").hidden=false;
  set("toast",text);
  toastTimer=setTimeout(()=>el("toast").hidden=true,3000);
}
async function copyText(text) {
  try { await navigator.clipboard.writeText(text); toast("Copied to clipboard") }
  catch { window.prompt("Copy this text",text) }
}
el("copy").onclick=()=>copyText(selected);
el("command").onclick=()=>copyText("./agentdesk walkthrough");
const narrow=matchMedia("(max-width: 840px)");
function drawer(open,restore=true) {
  el("sidebar").inert=narrow.matches && !open;
  el("workspace").inert=open;
  document.body.classList.toggle("menuOpen",open);
  el("scrim").hidden=!open;
  el("menu").setAttribute("aria-expanded",String(open));
  if(open) el("search").focus();
  else if(restore && narrow.matches) el("menu").focus();
}
el("menu").onclick=()=>drawer(true);
el("closeMenu").onclick=el("scrim").onclick=()=>drawer(false);
narrow.addEventListener("change",()=>drawer(false,false));
document.querySelector(".skip").onclick=e=>{ e.preventDefault(); el("content").focus() };
el("sidebar").inert=narrow.matches;
document.addEventListener("keydown",e=>{
  if(e.key==="Escape" && !el("scrim").hidden) drawer(false);
  if(e.key==="/" && !e.ctrlKey && !e.metaKey && !["INPUT","SELECT"].includes(e.target.tagName)){
    e.preventDefault();
    if(narrow.matches) drawer(true);
    el("search").focus();
  }
});
function switchView(next) {
  el("list").classList.toggle("muted", next!=="monitor");
  for(const button of el("views").children){
    const active=next===button.dataset.view;
    el(button.dataset.view).hidden=!active;
    if(active) {
      button.setAttribute("aria-current","page");
      set("currentView",button.textContent);
    } else button.removeAttribute("aria-current");
  }
  if(!el("scrim").hidden) drawer(false);
  document.title=el("currentView").textContent+" · AgentDesk";
  window.scrollTo(0,0);
}
for(const button of el("views").children) button.onclick=()=>switchView(button.dataset.view);
function chooseButton(id) {
  const button=node("button");
  button.title=id;
  button.append(icon("run"),node("span",id));
  button.onclick=()=>{ switchView("monitor");select(id) };
  return button;
}
function registry() {
  const filter=el("search").value.toLowerCase();
  const choices=selected && current && !ids.includes(selected)?[selected,...ids]:ids;
  const matches=choices.filter(id=>id.toLowerCase().includes(filter));
  const active=document.activeElement?.closest("#list button")?.title;
  el("list").replaceChildren(...matches.map(id=>{
    const b=chooseButton(id);
    if(id===selected) b.setAttribute("aria-current","true");
    return b;
  }));
  if(active) Array.from(el("list").children).find(b=>b.title===active)?.focus({preventScroll:true});
  set("size",ids.length===50?"50+":ids.length);
  set("limit",filter && !matches.length ? "No listed match. Enter the exact ID to open it." :
    ids.length===50?"First 50 IDs · Open any exact ID":ids.length?"":"No runs listed");
}
el("search").oninput=registry;
el("find").onsubmit=e=>{
  e.preventDefault();
  switchView("monitor");
  select(el("search").value);
};
function report(text,kind) {
  el("check").hidden=false;
  el("check").className="message "+kind;
  set("check",text);
}
function streamError(text) {
  el("streamAlert").hidden=false;
  el("streamAlert").firstElementChild.textContent=text;
  el("stream").className="paused";
}
function streamLive() {
  el("streamAlert").hidden=true;
  el("stream").className="live";
  set("stream","Live");
}
let inFlight=false;
async function refresh() {
  if(inFlight) return;
  inFlight=true;
  try {
    const [ops,audit,transport]=await Promise.all([get("/ops/overview"),get("/ops/audit").catch(()=>null),get("/stream-stats").catch(()=>null)]);
    el("notice").hidden=true;
    set("status",sample?"Sample data":"Service online");
    el("status").className=sample?"recorded":"connected";
    set("clock",sample?"Read-only preview":"Updated "+new Date().toLocaleTimeString("en-GB"));
    set("admit",fmt(ops.writes.admittedWrites));
    set("busy",ops.writes.admissionRejections+" rejected · "+ops.writes.lockTimeouts+" lock timeouts");
    set("pool",ops.connections+" / "+ops.poolLimit);
    set("waiting",ops.waiting+" waiting · "+ops.subscribers+" SSE clients");
    set("heap",Math.round(ops.heapBytes/1048576)+" MiB");
    set("heapMax",Math.round(ops.heapMax/1048576)+" MiB limit");
    for(const [id,used,limit] of [["heapMeter",ops.heapBytes,ops.heapMax],["poolMeter",ops.connections,ops.poolLimit]]){
      el(id).max=limit;
      el(id).value=used;
    }
    set("count",!audit?"—":audit.enabled?fmt(audit.checked):"Off");
    set("worker",!audit?"Scan status unavailable":audit.enabled?audit.invalid+" invalid · "+audit.errors+" errors":"Enable with AD_AUDIT=true");
    const stats=transport?[["Mode",transport.mode],["Listener",["poll","shared"].includes(transport.mode)?"Not required":transport.ready?"Subscribed":"Disconnected"],
      ["Active streams",transport.active+" / 32"],["Page reads",fmt(transport.queries)],["Empty reads",fmt(transport.empty)],["Dropped hints",fmt(transport.dropped)]]:[["Status","Unavailable"]];
    el("transport").replaceChildren(...stats.map(([k,v])=>{
      const box=node("div");
      box.append(node("dt",k),node("dd",v));
      return box;
    }));
    const entries=audit?.latest||[];
    const auditKey=JSON.stringify([!!audit,entries]);
    if(el("audits").dataset.value!==auditKey){
      el("audits").dataset.value=auditKey;
      el("audits").replaceChildren(...entries.map(entry=>{
        const btn=chooseButton(entry.runId);
        btn.append(node("small",entry.checkedAt+" · Cursor "+(entry.cursor??"?")),badge(entry.status,entry.status==="VALID"?"good":"bad"));
        return btn;
      }));
      if(!entries.length) el("audits").append(node("small",audit?"No recorded scans":"Scan history unavailable"));
    }
    if(ids.join()!==ops.runIds.join() || !ids.length){ ids=ops.runIds; registry() }
    if(!selected && ids.length) select(sample?"research-pipeline-07":ids[0]);
    else if(!selected) {
      set("emptyTitle","No runs yet");
      set("emptyText","Open a sample to inspect a retry, or send your first run to this service.");
      el("emptyActions").hidden=false;
    }
  } catch {
    set("status","Unavailable");
    el("status").className="offline";
    el("notice").hidden=false;
    set("notice","Service metrics unavailable. Last readings may be stale. Retrying every 5 seconds.");
    if(!selected) {
      set("emptyTitle","Cannot load runs");
      set("emptyText","Check the local service and refresh. You can still explore a recorded sample.");
      el("emptyActions").hidden=false;
    }
  } finally { inFlight=false }
}
async function select(id) {
  if(!runPattern.test(id)) return;
  const version=++epoch;
  const changed=selected!==id;
  selected=id;
  el("search").value="";
  source?.close();
  source=null;
  clearTimeout(snapTimer); snapTimer=null;
  current=null;
  if(location.hash!=="#"+id) history.replaceState(null,"","#"+id);
  registry();
  const chosen=el("list").querySelector("[aria-current]");
  if(chosen) el("list").scrollTop=chosen.offsetTop-60;
  el("empty").hidden=true;
  el("detail").hidden=false;
  el("check").hidden=true;
  el("verify").disabled=true;
  el("streamAlert").hidden=el("sync").hidden=el("summary").hidden=true;
  el("loadPlan").hidden=true;
  el("mapFile").value="";
  el("toIssues").hidden=true;
  set("verdict","Reading snapshot…");
  set("tasks","");
  set("cursor","Snapshot");
  set("attempts","");
  attempts.clear();
  snapshotCursor=-1;
  mapping=planDigest=null;
  describeCoverage("Unknown","No verified mapping");
  frames=[]; last=0;
  heldAt=null;
  scope=null; el("kind").value="";
  if(changed) changeMode("all");
  draw();
  set("run",id);
  el("stream").className="";
  set("stream","Connecting…");
  if(!await snapshot(version) || version!==epoch){
    if(version===epoch){
      set("stream","Unavailable");
      set("verdict","Snapshot unavailable");
    }
    return;
  }
  if(!ids.includes(id)) registry();
  el("verify").disabled=false;
  loadMapping(version);
  if(sample){
    for(const event of data["/runs/"+id+"/stream"]) addFrame(++last,event);
    set("stream","Recorded");
    draw();
    return;
  }
  source = new EventSource("/runs/"+id+"/stream?seconds=30");
  source.onopen=()=>{if(version===epoch)streamLive()};
  source.onerror=()=>{
    if(version!==epoch) return;
    const stopped=source.readyState===EventSource.CLOSED;
    set("stream",stopped?"Paused":"Reconnecting");
    streamError("Stream "+(stopped?"paused":"reconnecting")+" · Last event #"+last+". Reconnect to read from the start.");
  };
  source.addEventListener("agent",message=>{
    if(version!==epoch) return;
    const cursor=Number(message.lastEventId);
    if(cursor<=last) return;
    if(cursor!==last+1) {
      source.close();
      set("stream","Gap detected");
      streamError("Missing events after #"+last+". Reconnect to reload the journal.");
      return;
    }
    try {
      const event=JSON.parse(message.data);
      if(typeof event.taskId!=="string" || typeof event.kind!=="string" ||
        !Number.isSafeInteger(event.attempt) || event.attempt<1 ||
        !Number.isSafeInteger(event.seq) || event.seq<1) throw new Error();
      addFrame(cursor,event);
    } catch {
      source.close();
      set("stream","Invalid event");
      streamError("Could not read event #"+cursor+". Reconnect to replay the journal.");
      return;
    }
    last=cursor;
    if(!pending){pending=true;requestAnimationFrame(draw)}
    if(last>snapshotCursor) scheduleSnapshot(version);
  });
}
el("verify").onclick=async()=>{
  const version=epoch;
  el("verify").disabled=true;
  report(sample?"Reading recorded verification…":"Checking journal…","neutral");
  try {
    const state=await get("/runs/"+selected+"/verify");
    if(version!==epoch) return;
    report((sample?"Recorded check · ":"")+(state.valid?"Journal and projection agree at cursor "+state.committedCursor+". Check backup coverage separately.":
      state.journalValid?"Projection mismatch. Preserve the database before rebuilding.":"Journal invalid. Preserve evidence and stop writes."),state.valid?"good":"bad");
  } catch(err){if(version===epoch)report("Verification unknown. "+err.message+". Retry to check again.","bad")}
  finally {if(version===epoch)el("verify").disabled=false}
};
el("reconnect").onclick=()=>select(selected);
el("refresh").onclick=()=>{if(selected)select(selected);refresh()};
window.addEventListener("hashchange",()=>{
  if(runPattern.test(location.hash.slice(1))){switchView("monitor");select(location.hash.slice(1))}
});
function scheduleSnapshot(version, delay=180) {
  if(snapTimer) return;
  snapTimer=setTimeout(()=>{
    snapTimer=null;
    snapshot(version);
  },delay);
}
async function snapshot(version) {
  // Multiple GETs for one selection can finish out of order, including errors.
  const ticket=++request;
  try {
    const state=await get("/runs/"+selected);
    if(version!==epoch || ticket!==request) return false;
    if(state.cursor<snapshotCursor || state.runId!==selected) throw new Error("Inconsistent snapshot");
    current=state; snapshotCursor=state.cursor;
    set("cursor","Snapshot · Cursor "+snapshotCursor);
    set("history",state.complete ? "Complete" : "Incomplete");
    el("history").className=state.complete ? "ok" : "caution";
    const missing=state.minimumEventsToComplete-state.cursor;
    set("gaps",state.capacityExceeded ? "Run capacity exceeded" : state.complete ?
      "No gaps through cursor "+snapshotCursor : "Missing at least "+missing+" event"+(missing===1?"":"s"));
    set("usage",fmt(state.observedTokens));
    set("unknown",state.hasUnknownUsage ? "Some usage unknown" : "No explicit unknowns");
    el("unknown").className=state.hasUnknownUsage ? "caution" : "";
    el("tasks").replaceChildren(...state.tasks.map(t=>
      row([t.taskId, badge((t.latestAttempt ? "#"+t.latestAttempt+" · " : "")+t.status,tone(t.status)),
        t.complete ? "Complete" : "Incomplete",t.observedTokens])));
    el("summary").hidden=false;
    el("sync").hidden=true;
    progress();
    if(snapshotCursor<last) scheduleSnapshot(version);
    return true;
  } catch(err) {
    if(version!==epoch || ticket!==request) return false;
    if(snapshotCursor<0) report(err.message+". Check the run ID or select another run.","bad");
    else {
      el("sync").hidden=false;
      set("sync","Snapshot update failed. Retrying…");
      scheduleSnapshot(version,1500);
    }
    return false;
  }
}

function addFrame(cursor,event) {
  frames.push([cursor,event]);
  const {taskId,attempt,seq}=event;
  if(!attempts.has(taskId)) attempts.set(taskId,{items:[]});
  const items=attempts.get(taskId).items;
  while(items.length<attempt) {
    const index=items.length+1;
    const detail=node("details");
    detail.dataset.task=taskId;
    detail.dataset.attempt=index;
    const summary=node("summary","","traceGrid");
    const list=node("ol");
    const inspect=node("button","Inspect events","textBtn");
    inspect.append(icon("arrow"));
    inspect.onclick=()=>{
      scope={taskId,index};
      heldAt=null;
      el("kind").value="";
      drawEvents();
      el("journal").scrollIntoView({block:"start"});
      el("clear").focus({preventScroll:true});
    };
    const body=node("div","","sequence");
    body.append(list,inspect);
    detail.append(summary,body);
    el("attempts").append(detail);
    items.push({taskId,index,detail,summary,list,slots:[],dirty:true});
  }
  const item=items[attempt-1];
  item.slots[seq]={cursor,event};
  item.dirty=true;
}

function renderAttempt(item) {
  const {taskId,index,summary,list,slots}=item;
  const end=slots.at(-1)?.event.kind;
  const terminal=end==="FAILED" || end==="SUCCEEDED";
  const status=terminal?end:slots[1]?"RUNNING":slots.length?"UNKNOWN":"UNSEEN";
  let usage=null,unknown=false;
  const gaps=[], marks=[];
  list.replaceChildren();
  for(let seq=1;seq<=Math.max(1,slots.length-1);seq++) {
    const entry=slots[seq];
    if(!entry){
      gaps.push(seq);
      list.append(node("li","Missing sequence "+seq,"caution"));
      continue;
    }
    const {cursor,event:e}=entry;
    marks.push(cursor);
    if(e.kind==="USAGE_UNKNOWN") unknown=true;
    else if(e.kind.startsWith("USAGE")) usage=(usage??0)+e.tokens;
    list.append(node("li","Seq "+seq+" · "+e.kind+(e.kind==="USAGE"?" · "+fmt(e.tokens)+" tokens":"")+" · Cursor "+cursor));
  }
  item.issue=end==="FAILED"||gaps.length>0||unknown||(!terminal && !slots[1]);
  item.failed=end==="FAILED";
  item.dirty=false;
  const label=node("span","","taskName");
  label.append(icon("chevron"),node("b",taskId),node("span","#"+index));
  const outcome=badge(status,tone(status));
  outcome.prepend(icon(status==="FAILED"?"fail":status==="SUCCEEDED"?"ok":"wait"));
  const distribution=node("span","","distribution");
  const tokens=node("span",unknown?"Unknown":usage===null?"—":fmt(usage),unknown?"caution":"");
  tokens.title=unknown?"Usage unknown":usage===null?"No usage receipt":fmt(usage)+" observed tokens";
  const detail=node("span",tokens.title,"sr");
  tokens.replaceChildren(node("span",tokens.textContent));
  tokens.firstChild.setAttribute("aria-hidden","true");
  const notes=node("span",gaps.length?"Missing seq "+gaps.slice(0,4).join(", ")+(gaps.length>4?"…":""):terminal?"Complete":"No terminal",gaps.length?"gap":"sr");
  const state=node("span","","state");
  state.append(outcome,notes);
  if(marks.length){
    const from=Math.min(...marks),to=Math.max(...marks);
    const bar=node("span","","bar "+tone(status));
    bar.style.setProperty("--from",from-1);
    bar.style.setProperty("--span",to-from);
    distribution.title="Journal cursors "+marks.join(", ");
    for(const pos of marks) {
      const point=node("i");
      point.style.left=(100*(pos-from)/Math.max(to-from,1))+"%";
      bar.append(point);
    }
    distribution.append(bar);
  } else distribution.append(node("small","No events"));
  tokens.append(detail);
  summary.replaceChildren(label,state,distribution,tokens);
}

function outcome() {
  if(!current) return;
  const tasks=current.tasks;
  const failed=tasks.filter(t=>t.status==="FAILED"),passed=tasks.filter(t=>t.status==="SUCCEEDED");
  const text=failed.length===1?failed[0].taskId+" failed on attempt #"+failed[0].latestAttempt:
    failed.length?failed.length+" tasks failed":passed.length===tasks.length?
    (tasks.length===1?"Latest attempt succeeded":"All "+tasks.length+" tasks succeeded"):
    passed.length+" of "+tasks.length+" tasks succeeded";
  const verdict=el("verdict");
  verdict.className=failed.length?"failure":passed.length===tasks.length?"success":"";
  verdict.replaceChildren(icon(failed.length?"fail":passed.length===tasks.length?"ok":"wait"),node("span",text));
  const all=Array.from(attempts.values()).flatMap(v=>v.items);
  const issues=all.filter(item=>item.issue);
  const historical=all.filter(item=>item.failed && item.index<attempts.get(item.taskId).items.length);
  set("attemptCount",all.length);
  set("issueCount",issues.length);
  el("toIssues").hidden=!issues.length;
  set("toIssues",historical.length && historical.length===issues.length?historical.length+" earlier failure"+(historical.length===1?"":"s"):issues.length+" to inspect");
  for(const item of all) item.detail.hidden=traceMode==="issues" && !item.issue;
  el("noAttempts").hidden=!!(traceMode==="issues"?issues.length:all.length);
  set("noAttempts",!all.length?"Waiting for the first receipt.":"No failed attempts, gaps or unknown usage receipts.");
}
function changeMode(mode) {
  traceMode=mode;
  for(const key of ["all","issues","byTask"]) el(key).setAttribute("aria-pressed",String(mode===key));
  el("taskBody").hidden=mode!=="byTask";
  el("traceBody").hidden=mode==="byTask";
  outcome();
}
for(const key of ["all","issues","byTask"]) el(key).onclick=()=>changeMode(key);
el("toIssues").onclick=()=>{
  changeMode("issues");
  const first=el("attempts").querySelector("details:not([hidden])");
  if(first) { first.open=true;first.querySelector("summary").focus() }
};
function progress() {
  if(mapping) updateCoverage();
  set("progress",snapshotCursor<0?"":last<snapshotCursor?"Replaying "+last+" / "+snapshotCursor:
    last?(sample?"Recorded":"Stream")+" · Cursor "+last:"No receipts yet");
  outcome();
  if(last>snapshotCursor && snapshotCursor>=0 && el("sync").hidden)
    set("cursor","Snapshot · Cursor "+snapshotCursor+" · Updating…");
}

function draw(){
  pending=false;
  for(const group of attempts.values()) for(const item of group.items) if(item.dirty) renderAttempt(item);
  el("attempts").style.setProperty("--length",Math.max(1,last-1));
  const count=Math.min(5,last);
  el("axis").replaceChildren(...Array.from({length:count},(_,i)=>{
    const n=1+Math.round((last-1)*i/Math.max(count-1,1));
    const label=node("span","#"+n);
    label.style.left=100*(n-1)/Math.max(last-1,1)+"%";
    return label;
  }));
  drawEvents();
  progress();
}
function drawEvents(){
  const kind=el("kind").value;
  const until=heldAt??last;
  const filtered=!!(kind||scope);
  const candidates=filtered?frames.slice(0,until).filter(([,e])=>
    (!scope || (e.taskId===scope.taskId && e.attempt===scope.index)) &&
    (!kind || (kind==="USAGE"?e.kind.startsWith("USAGE"):e.kind===kind))):frames.slice(Math.max(0,until-100),until);
  showing=candidates.slice(-100).reverse();
  el("filterBar").hidden=!filtered;
  set("scope",[scope?scope.taskId+" · Attempt #"+scope.index:"",kind?el("kind").selectedOptions[0].textContent:""].filter(Boolean).join(" / "));
  el("held").hidden=heldAt===null;
  set("held","Journal paused at #"+until+" · "+(last-until)+" new events. Trace continues updating.");
  const paused=heldAt!==null;
  el("hold").setAttribute("aria-pressed",String(paused));
  el("hold").replaceChildren(icon(paused?"play":"pause"),paused?"Resume":"Pause");
  el("events").replaceChildren(...showing.map(([cursor,e])=>{
    const status=e.kind==="USAGE_UNKNOWN"?"warn":e.kind==="USAGE" || e.kind==="USAGE_ZERO"?"usage":e.kind==="START"?"start":tone(e.kind);
    const value=e.kind==="USAGE_UNKNOWN"?"Unknown":e.kind.startsWith("USAGE")?fmt(e.tokens):"—";
    return row([cursor,e.taskId,"#"+e.attempt,e.seq,badge(e.kind,status),value]);
  }));
  el("noEvents").hidden=!!showing.length;
  set("noEvents",filtered?"No matching events. Clear the filters to see all events.":"No events received yet.");
  const total=filtered?candidates.length:until;
  set("window",showing.length+" of "+total+(filtered?" matching":"")+(total===1?" event":" events")+" · Newest first");
  el("download").disabled=!showing.length;
}
el("kind").onchange=drawEvents;
el("clear").onclick=()=>{
  scope=null;el("kind").value="";
  drawEvents();el("kind").focus();
};
el("hold").onclick=()=>{heldAt=heldAt===null?last:null;drawEvents()};
el("download").onclick=()=>{
  const file={runId:selected,source:sample?"sample":"local",through:heldAt??last,events:showing.map(([cursor,event])=>({cursor,...event}))};
  const a=node("a");
  a.href=URL.createObjectURL(new Blob([JSON.stringify(file,null,2)],{type:"application/json"}));
  a.download=selected+"-events.json";
  a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),30000);
};
async function showRecording() {
  try {
    const raw=offline?.restore ?? await (await fetch("/restore.jsonl",{signal:AbortSignal.timeout(8000)})).text();
    if(offline) el("rawRecord").href="data:application/jsonl;charset=utf-8,"+encodeURIComponent(raw);
    const rows=raw.trim().split(/\r?\n/).map(line=>JSON.parse(line));
    const before=rows.find(r=>r.test==="stale");
    const after=rows.find(r=>r.test==="repaired");
    if(before.valid || !after.valid || before.sealId!==after.sealId) throw new Error();
    el("record").replaceChildren(node("strong",before.confirmedMissingCount+" → "+after.confirmedMissingCount),
      " confirmed events missing before and after repair. Offline example, independent of the selected run.");
    set("evidence",after.coverage+" · "+after.eventCount+" events. Missing from the stale backup");
    el("missing").replaceChildren(...before.missing.map(m=>node("li",m.eventId)));
    el("drill").hidden=false;
    function step(record) {
      const total=record.eventCount, count=record.confirmedMissingCount;
      set("recoveryOutcome",(total-count)+" of "+total+" confirmed events present · "+count+" missing");
      el("before").setAttribute("aria-pressed",String(record===before));
      el("after").setAttribute("aria-pressed",String(record===after));
      el("blocks").replaceChildren(...Array.from({length:total},(_,i)=>{
        const present=i<total-count;
        const block=node("span","",present?"present":"absent");
        block.append(icon(present?"ok":"x"),String(i+1));
        return block;
      }));
    }
    el("before").onclick=()=>step(before);
    el("after").onclick=()=>step(after);
    step(before);
  } catch {
    set("record","Recording unavailable.");
  }
}

function describeCoverage(value,note,css="") {
  set("coverage",value);
  set("coverageNote",note);
  el("coverage").className=css;
}

async function loadMapping(version,file=null) {
  const ticket=++planRequest;
  const current=()=>version===epoch && ticket===planRequest;
  try {
    if(!file) {
      const tree=await get("/runs/"+selected+"/plan");
      if(!current() || !tree.sourceDigest) return;
      planDigest=tree.sourceDigest;
      el("loadPlan").hidden=false;
    }
    if(file && file.size>512*1024) throw new Error();
    const bytes=file ? await file.arrayBuffer() : offline ? new TextEncoder().encode(offline.plan) :
      await (await fetch("/retry.canonical.json",{signal:AbortSignal.timeout(5000)})).arrayBuffer();
    const digest=Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",bytes)),
      n=>n.toString(16).padStart(2,"0")).join("");
    if(!current()) return;
    if(digest!==planDigest) {
      if(file) throw new Error();
      describeCoverage("Unknown","Use a canonical SDK plan");
      return;
    }
    const plan=JSON.parse(new TextDecoder().decode(bytes));
    if(!Array.isArray(plan.spans) || !plan.spans.length || plan.spans.length>512) throw new Error();
    mapping=plan.spans;
    updateCoverage();
  } catch {
    if(!current()) return;
    mapping=null;
    describeCoverage("Unknown",file?"Plan mismatch or invalid file":"Plan unavailable","caution");
  }
}
el("loadPlan").onclick=()=>el("mapFile").click();
el("mapFile").onchange=()=>{
  const file=el("mapFile").files[0];
  if(file) loadMapping(epoch,file);
  el("mapFile").value="";
};

function updateCoverage() {
  if(last!==snapshotCursor) return describeCoverage("Syncing","Waiting for matching cursors");
  let finished=0,matched=0,firstMissing;
  for(const span of mapping) {
    const slots=attempts.get(span.taskId)?.items[span.attempt-1]?.slots || [];
    const terminal=span.type==="generation" ? 3 : 2;
    let valid=true;
    for(let n=1;n<=terminal;n++) {
      const event=slots[n]?.event;
      if(!event) {valid=false; continue}
      const kinds=n===1 ? ["START"] : n===terminal ? ["SUCCEEDED","FAILED"] :
        ["USAGE","USAGE_ZERO","USAGE_UNKNOWN"];
      if(event.eventId===span.spanId+"-"+n && kinds.includes(event.kind)) matched++;
      else valid=false;
    }
    if(valid) finished++;
    else firstMissing??=span.taskId+" #"+span.attempt;
  }
  if(matched!==last) return describeCoverage("Unknown","Event mapping mismatch","caution");
  const note=firstMissing ? "Incomplete · "+firstMissing : "Mapped spans only";
  describeCoverage(finished+" / "+mapping.length,note,firstMissing?"caution":"");
}

async function init(){
  showRecording();
  if(sample){
    if(!data) data=await (await fetch("/sample.json")).json();
    el("prometheus").hidden=el("hold").hidden=el("refresh").hidden=true;
    set("serviceInfo","Recorded in a disposable test service · Sample data");
    el("verify").replaceChildren(icon("shield"),"Recorded check");
    el("example").hidden=!!offline;
    el("example").href="/";
    el("example").replaceChildren(icon("arrow"),"Back to live service");
  }
  const initial=location.hash.slice(1);
  if(runPattern.test(initial)) select(initial);
  refresh();
  if(!sample) setInterval(refresh,5000);
}
init().catch(()=>{set("emptyTitle","Sample unavailable");set("emptyText","Reload to try again.")});
