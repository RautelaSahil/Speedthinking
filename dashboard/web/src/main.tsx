import {useEffect,useState} from 'react'
import {createRoot} from 'react-dom/client'
import {Activity,ArrowRight,ArrowUpRight,Bell,ChevronRight,CircleAlert,ExternalLink,Inbox,Play,RotateCw,ShieldCheck,X} from 'lucide-react'
import '@fontsource/ibm-plex-sans/latin-400.css'
import '@fontsource/ibm-plex-sans/latin-500.css'
import '@fontsource/ibm-plex-sans/latin-600.css'
import '@fontsource/ibm-plex-mono/latin-400.css'
import '@fontsource/ibm-plex-mono/latin-500.css'
import {api,pending,useNotification,usePoll} from './model'
import type {Info,Meta,Page,Run,Summary,Workspace} from './model'
import {Evidence,Timeline} from './Trace'
import './style.css'

import {Home} from './Home'
const stamp=(s:string)=>s?new Date(s).toLocaleString('en-GB',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit',second:'2-digit'}):'Unknown date'
function Failure({text}:{text:string}){return <div className="warning" role="alert"><CircleAlert size={17}/>{text}</div>}

function CallSummary({report}:{report:NonNullable<Run['result']>['report']}){
    const labels:Record<string,string>={db:'SQL',clock:'clock',auth:'auth',cache:'cache',http_out:'HTTP',rand:'random'}
    const calls=report.trace.filter(c=>c.seq!==null)
    const kinds=[...new Set(calls.map(c=>c.kind))]
    return <div className="callSummary">
        {!report.truncated&&calls.length===report.consumed_events&&calls.length>0&&
            <strong>{calls.length} recorded calls used = {kinds.map(k=>calls.filter(c=>c.kind===k).length+' '+(labels[k]??k)).join(' + ')}</strong>}
        <div>Unused counts recorded calls the code skipped. Socket and SQLite attempts count blocked attempts to open real connections.</div>
    </div>
}

function Compare({runs,start,disabled,meta}:{runs:Run[];start:(id:string)=>void;disabled:boolean;meta:Meta}){
    const {names,checks,candidates:ids}=meta
    const pair=ids.map(id=>runs.find(r=>r.build===id&&r.result))
    const [a,b]=pair.map(r=>r?.result)
    if(a&&b&&(a.archive_sha256!==b.archive_sha256||a.assertion_sha256!==b.assertion_sha256))
        return <Failure text="These builds used different inputs. Re-run both candidates with the current policy."/>
    const fields=Array.from(new Set(pair.flatMap(r=>r?.result?.report.checks.map(c=>c.name)??[])))
    return <section className="panel compare">
        <div className="compareRow"><strong>Trigger verification</strong>{ids.map(id=><div key={id}>
            <button disabled={disabled} className="secondary" onClick={()=>start(id)}><Play size={13}/> Verify {names[id]}</button>
            <div className="mono">{meta.builds[id].slice(0,10)}</div></div>)}</div>
        <div className="compareRow"><span>HTTP response</span>{pair.map((r,i)=><code key={i}>{r?.result?.report.observed_status??'—'}</code>)}</div>
        {fields.map(name=><div className="compareRow" key={name}><span>{checks[name]??name.replaceAll('_',' ')}</span>
            {pair.map((r,i)=>{const c=r?.result?.report.checks.find(x=>x.name===name)
            return <span key={i}>{c?<b className={c.passed?'green':'red'}>{c.passed?'✓ Passed':'× Failed'}</b>:'—'}</span>})}</div>)}
        <div className="compareRow"><strong>Verdict</strong>{pair.map((r,i)=><div key={i}>
            <b className={r?.result?.report.verdict==='Resolved'?'green':'amber'}>{r?.result?.report.verdict??'Awaiting run'}</b>
            <div className="tiny">{r?.result?.report.code?.replaceAll('_',' ')}</div></div>)}</div>
        <div className="note">
            {a?.report.observed_status===409&&b?.report.observed_status===409&&
                a.report.checks.some(c=>c.name==='stale_key_invalidated'&&!c.passed)&&
                b.report.checks.some(c=>c.name==='stale_key_invalidated'&&c.passed)&&
                <div><strong>Both fixes return 409. Only B requests removal of the stale stock count.</strong> A leaves the next shopper at risk of seeing unavailable stock.</div>}
            Both builds run against the same recorded checkout. Proposed writes are checked without changing production data.</div>
    </section>
}

function Inspector({info,meta}:{info:Info;meta:Meta}){
    const {names,checks}=meta
    const base='incidents/'+info.incident
    const trigger=info.requests.find(s=>s.phase==='incident')!
    const [step,pick]=useState(trigger)
    const tabs=info.original?['Recording','Run results','Compare fixes']:['Recording']
    const [tab,select]=useState(!info.original?0:location.hash==='#compare'?2:location.hash==='#runs'?1:0)
    useEffect(()=>{window.history.replaceState(null,'',['#recording','#runs','#compare'][tab])},[tab])
    const [scope,setScope]=useState(info.interval_error||info.requests.length===1?'trigger':'interval')
    const [busy,setBusy]=useState(false)
    const [error,setError]=useState('')
    const [latest,setLatest]=useState<Run>()
    const [inspectRun,setRun]=useState('')
    const history=usePoll<Run[]>(base+'/runs')
    const all=(history.data??[]).filter(r=>r.digest===info.digest)
    const waiting=latest??all.find(pending)
    const waitingId=waiting?.id
    const retry=history.retry
    useEffect(()=>{
        if(!waitingId)return
        const ctrl=new AbortController()
        let timer:number
        async function poll(){
            try{
                const row=await api<Run>('runs/'+waitingId,{signal:ctrl.signal})
                if(ctrl.signal.aborted)return
                if(pending(row)){setLatest(row);timer=window.setTimeout(poll,900)}
                else {setLatest(undefined);setRun(row.id);retry();if(row.error)setError(row.error)}
            }catch(e){if(!ctrl.signal.aborted){setLatest(undefined);setError((e as Error).message);retry()}}
        }
        poll()
        return ()=>{ctrl.abort();clearTimeout(timer)}
    },[waitingId])
    const disabled=busy||!!waiting
    async function start(build:string){
        if(disabled)return
        const verify=build!==info.original
        setError('');setBusy(true);pick(trigger);select(verify?2:1)
        try{
            const row=await api<Run>(base+'/runs',{method:'POST',headers:{'Content-Type':'application/json','X-ST-Session':meta.session},
                body:JSON.stringify({build,scope:verify?'trigger':scope,digest:info.digest,source:meta.builds[build],
                assertion:verify&&info.profile?meta.assertions[info.profile]:null})})
            setLatest(row);setRun(row.id)
        }catch(e){setError((e as Error).message)}
        finally{setBusy(false)}
    }
    const run=all.find(r=>r.id===inspectRun)??all.find(r=>r.result?.report.mode==='repro')??all[0]
    const result=run?.result
    const report=result?.report
    const variants=all.filter(r=>r.result?.source_sha256===meta.builds[r.build]&&r.result?.assertion_sha256===meta.assertions[info.profile??''])
    const requests=tab===1&&report?.scope==='trigger'?[trigger]:info.requests
    const viewed=requests.includes(step)?step:trigger
    const count=info.requests.reduce((sum,r)=>sum+r.count,0)
    return <article>
        <div className="heading">
            <div><div className="kicker red"><CircleAlert size={15}/> Incident &nbsp; / &nbsp; {info.incident}</div>
            <h1>{info.exception}</h1>
            <div className="mono">{trigger.method} {trigger.path} {info.source&&<> · {info.source} L{info.line}</>}</div></div>
            {info.original&&meta.builds[info.original]?<div className="controls">
                <select aria-label="Replay scope" value={scope} onChange={e=>setScope(e.target.value)} disabled={disabled}>
                    {!info.interval_error&&info.requests.length>1&&<option value="interval">All {info.requests.length} requests</option>}
                    <option value="trigger">Trigger only</option>
                </select>
                <button className="primary" disabled={disabled} onClick={()=>start(info.original!)}><Play size={15} fill="currentColor"/> Replay incident</button>
            </div>:<span className="mono">Inspection only · No registered build</span>}
        </div>
        <nav>{tabs.map((s,i)=>
            <button key={s} aria-pressed={tab===i} onClick={()=>select(i)}>{s}{i===1&&all.length>0&&<small>{all.length}</small>}</button>)}</nav>
        {(error||history.error)&&<Failure text={error||history.error!}/>}
        {info.interval_error&&<Failure text={'Only the trigger is available · '+info.interval_error}/>}
        {disabled&&<div className="notice" role="status"><RotateCw size={16}/> {waiting?(names[waiting.build]??waiting.build)+' · '+(waiting.state==='queued'?'Queued':'Running in Finch'):'Submitting run…'}</div>}
        {tab===2&&(info.profile?<Compare runs={variants} start={start} disabled={disabled} meta={meta}/>:<Failure text="No compatible verification policy for this recording. Strict replay is available."/>)}
        {tab===1&&<>
            {all.length>0&&<div className="runbar"><label>Run history <select onChange={e=>{setRun(e.target.value);pick(trigger)}} value={run?.id}>
                {all.map(r=><option key={r.id} value={r.id}>{stamp(r.created)} · {names[r.build]??r.build} · {r.result?.report.verdict??r.state}</option>)}</select></label>
                {info.profile&&<button className="link" onClick={()=>select(2)}>Compare fixes <ArrowRight size={15}/></button>}</div>}
            {run?.error&&<Failure text={run.error}/>}
            {!all.length&&!disabled&&<p>No runs yet. Replay this recording to see the outcome.</p>}
            {result&&report&&!disabled&&<>
                <div className="panel report">
                    <div className="result"><h2 className={['Matched','Resolved'].includes(report.verdict)?'green':'amber'}>{report.verdict}</h2>
                    <div>{report.verdict==='Matched'?info.exception+' reproduced':report.verdict==='Resolved'?'All declared checks passed':report.code?.replaceAll('_',' ')}</div>
                    <span className="mono">{names[run.build]??run.build} · {report.scope} · {(result.elapsed_ms/1000).toFixed(2)}s</span></div>
                    <div><strong>{report.consumed_events}</strong>Calls consumed</div>
                    <div><strong>{report.unconsumed_events}</strong>Unused</div>
                    <div><strong>{report.connect_attempts}</strong>Socket attempts</div>
                    <div><strong>{report.db_attempts}</strong>SQLite attempts</div>
                </div>
                <CallSummary report={report}/>
                {report.reason&&<Failure text={report.reason+(report.divergences.length?' · '+report.divergences[0].req+' at call '+(report.divergences[0].cursor+1):'')}/>}
                <details><summary>{run.storage??'Local store'} · {report.isolation} · Execution evidence</summary>
                <code>Run {result.run_id}<br/>Archive {result.archive_sha256}<br/>Build {result.source_sha256}<br/>
                Expected signature {info.signature} · Observed {report.signature_observed??'—'}<br/>
                Observed line {report.observed_line??'—'} · Location {report.location_verified?'verified':'unverified'}</code>
                {report.checks.map(c=><div key={c.name}>{c.passed?'✓':'×'} {checks[c.name]??c.name}</div>)}
                {report.truncated&&<p>Trace display truncated.</p>}</details>
            </>}
        </>}
        {(tab===0||tab===1&&report&&!disabled)&&<>
            <div className="sectiontitle"><h2>{tab?'Replay coverage':'Execution timeline'}</h2><span>{tab?report?.requests.length:info.requests.length} requests &nbsp;·&nbsp; {tab?report?.consumed_events:count} calls</span></div>
            <Timeline requests={requests} selected={viewed} onPick={pick}/>
            <Evidence step={viewed} report={tab===1?report:undefined}/>
        </>}
        <footer><span><ShieldCheck size={16}/> {info.coverage.faithful?'Capture complete':info.coverage.history_short?'Partial history · recorded requests only':'Incomplete capture'} · Redaction applied</span>
        <details><summary>{info.storage} · SHA-256 &nbsp; {info.digest.slice(0,12)}…</summary><code>{info.digest}</code></details></footer>
    </article>
}

function Opened({row,meta}:{row:Summary;meta:Meta}){
    const data=usePoll<Info>('incidents/'+row.incident)
    if(data.error)return <Failure text={data.error}/>
    if(!data.data)return <p>Reading recording…</p>
    if(row.digest!==data.data.digest)return <Failure text="Recording changed. Refresh the inbox."/>
    return <Inspector info={data.data} meta={meta}/>
}

function App(){
    const [home,setHome]=useState(!location.hash||location.hash==='#home')
    useEffect(()=>{
        const sync=()=>setHome(!location.hash||location.hash==='#home')
        window.addEventListener('hashchange',sync)
        return ()=>window.removeEventListener('hashchange',sync)
    },[])
    const workspace=usePoll<Workspace>('workspace',1000)
    const page=usePoll<Page>('incidents',2000)
    const meta=usePoll<Meta>('builds')
    const {notice,clear}=useNotification(page.data)
    const [selected,setSelected]=useState<Summary>()
    const [past,older]=useState<Page>()
    const [error,setError]=useState('')
    const rows=[...(page.data?.items??[]),...(past?.items??[])]
    const cursor=past?past.cursor:page.data?.cursor
    const current=rows.find(r=>r.incident===selected?.incident)??selected??rows[0]
    useEffect(()=>{if(!home&&!selected&&page.data?.items.length)setSelected(page.data.items[0])},[home,page.data,selected])
    function choose(r:Summary){
        if(home)location.hash='recording'
        else if(r.incident!==current?.incident)window.history.replaceState(null,'','#recording')
        setSelected(r)
        if(r.incident===notice?.incident)clear()
    }
    async function more(){
        try{const next=await api<Page>('incidents?cursor='+encodeURIComponent(cursor!))
            older({items:[...(past?.items??[]),...next.items],cursor:next.cursor});setError('')}
        catch{setError('Could not load older incidents')}
    }
    const config=workspace.error?undefined:workspace.data
    const capturing=config?.services.some(s=>s.checks.Recorder==='Capturing')
    const alerts=<>
        {(error||page.error||meta.error||page.data?.warning)&&<Failure text={error||page.error||meta.error||page.data!.warning!}/>}
        {capturing?<div className="notice" role="status"><Bell size={16}/><strong>Incident detected — capturing</strong>
            Replay will be available after publication.</div>:notice&&<div className="notice" role="status"><Bell size={16}/> New incident · {notice.exception}
            <button className="link" onClick={()=>choose(notice)}>Open <ArrowUpRight size={14}/></button><button onClick={clear} aria-label="Dismiss notification"><X size={16}/></button></div>}
    </>
    return <>
        <header><a href="#home" className="brand"><svg width="26" height="25" viewBox="0 0 26 25" aria-hidden="true"><path d="M2 8v9M7 3v19M12 6v13M17 1v23M22 9v7" stroke="#8dbdff" strokeWidth="3"/></svg>Speedthinking</a>
        <a className="section" aria-current={home?'page':undefined} href="#home">Workspace</a>
        <a className="section" aria-current={!home?'page':undefined} href="#recording">Incidents</a>
        <div className="destinations">{config?.services.filter(s=>s.name!=='Delivery service').map(s=><a key={s.url} href={s.url} target="_blank" rel="noreferrer">{s.name} <ExternalLink size={14}/></a>)}</div>
        </header>
        {home?<main className="home">{alerts}
            {workspace.error&&<Failure text="Workspace updates stopped. Retrying the local connection…"/>}
            <Home config={workspace.data} updated={workspace.updated} failed={!!workspace.error}
                page={page.data} readFailed={!!page.error} readAt={page.updated} choose={choose} stamp={stamp}/>
        </main>:<div className="workspace"><aside>
        <div className="inboxtop"><strong><Inbox size={18}/> Incidents</strong><button onClick={()=>{older(undefined);page.retry()}} aria-label="Refresh inbox"><RotateCw size={16}/></button></div>
        <div className="watch"><i className={page.error||!page.data?'offline':''}/>{page.error?'Store unavailable':page.data?'Watching '+page.data.source:'Connecting…'}</div>
        {rows.filter((r,i)=>rows.findIndex(v=>v.incident===r.incident)===i).map(row=>
            <button key={row.incident} className="incident" aria-pressed={row.incident===current?.incident} onClick={()=>choose(row)}>
                <div className="between"><span className="mono">{row.incident}</span><ChevronRight size={15}/></div>
                <strong>{row.exception||'Incomplete recording'}</strong>
                <span className="mono">{row.route}</span>
                <div className="when">{stamp(row.created)}{row.repeats>0&&' · '+row.repeats+' repeat'}</div>
            </button>)}
        {cursor&&<button className="older" onClick={more}>Older incidents ↓</button>}</aside>
        <main>{alerts}
        {current&&meta.data?(current.digest?<Opened key={current.incident+current.digest} row={current} meta={meta.data}/>:<Failure text={'Recording unavailable · '+current.reason}/>):
        <section className="empty"><Activity size={46} strokeWidth={1.5}/><h1>{page.data?'Waiting for the first incident':'Opening inbox…'}</h1>
        <p>Failures appear after the recorder finishes capturing the surrounding requests.</p></section>}
        </main></div>}
    </>
}
createRoot(document.getElementById('root')!).render(<App/>)
