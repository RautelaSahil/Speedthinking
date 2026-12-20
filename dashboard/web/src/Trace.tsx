import {useEffect,useRef} from 'react'
import {Database, Layers3, Clock3, Globe2, Shuffle, Fingerprint, ArrowDownRight, CornerDownRight} from 'lucide-react'
import type {Step,Report} from './model'

const kinds:Record<string,[string,typeof Database]>={
    auth:['Auth',Fingerprint],clock:['Clock',Clock3],db:['SQLite',Database],
    http_out:['HTTP',Globe2],rand:['Random',Shuffle],cache:['Cache',Layers3]
}
function Dots({n,max}:{n:number;max:number}){
    return <div className="squares" aria-hidden>{Array.from({length:Math.min(12,max)},(_,i)=>
        <i key={i} className={i<Math.round(n/max*Math.min(12,max))?'solid':''}/>)}</div>
}

export function Timeline({requests,selected,onPick}:{requests:Step[];selected:Step;onPick:(r:Step)=>void}){
    const focus=useRef<HTMLButtonElement>(null)
    useEffect(()=>{focus.current?.scrollIntoView({block:'nearest',inline:'nearest'})},[selected])
    return <section className="timeline" aria-label="Recorded requests">
        {requests.map((r,i)=>{
            const active=selected.req===r.req
            const phase=r.phase==='incident'?'Trigger':r.phase==='pre'?'Before':'After'
            return <button key={r.req} aria-pressed={active} ref={active?focus:null} onClick={()=>onPick(r)}
                className={'step '+(r.exception?'fault':'')}>
                <span className="stephead"><span>{String(i+1).padStart(2,'0')} · {phase}</span>{r.exception&&<b>!</b>}</span>
                <span className="ticks" aria-hidden>{r.calls.slice(0,20).map(c=><i key={c.seq}/>)}
                {r.count>20&&<small>+{r.count-20}</small>}</span>
                <strong>{i>0&&requests[i-1].path===r.path&&requests[i-1].exception?'Retry':r.name}</strong>
                <span className="tiny"><em>{r.status}</em> · {r.count} calls</span>
            </button>
        })}
    </section>
}

export function Evidence({step,report}:{step:Step;report?:Report}){
    const calls=step.calls
    const trace=report?.trace.filter(t=>t.req===step.req)
    const used=new Set(trace?.map(t=>t.seq))
    const outcome=report?.requests.find(r=>r.req===step.req)
    return <div className="evidence">
        <section className="panel">
        <div className="panelhead">Request evidence<span className="mono">{step.req}</span></div>
        <div className="facts">
        <div className="path"><b>{step.method}</b> {step.path}</div>
        {step.caption&&<p>{step.caption}</p>}
        {step.facts?.map(f=><div className="stockrow" key={f.label}>
            <span>{f.label}</span>
            {f.scale&&typeof f.value==='number'&&<Dots n={f.value} max={f.scale}/>}
            {typeof f.value==='string'&&!f.danger?<code>{f.value}</code>:<b className={f.danger?'red':''}>{f.value}</b>}
        </div>)??<div className="stockrow">Recorded status<b>{step.status}</b></div>}
        <div className={'outcome '+(step.exception?'danger':'')}><ArrowDownRight size={17}/>
        <span>{step.outcome??step.exception??'Request completed'}</span></div>
        {outcome&&<p>Replay · {outcome.verdict} {outcome.comparison_coverage==='status_only'?'(status only)':''}</p>}
        </div></section>
        <section className="panel">
        <div className="panelhead">Dependency calls<span className="mono">{report?'Replay coverage':'Recorded order'}</span></div>
        <div className="ops">{calls.map(c=>{
            const [name,Icon]=kinds[c.kind]
            const unmatched=report&&!used.has(c.seq)
            return <div key={c.seq} className={'op '+(c.op==='rollback'?'rollback':'')}>
                <Icon size={15}/><span>{name}</span><span>{c.label}</span><code>{c.display??(c.label==='Dependency error'?'Error':'OK')}</code>
                {report&&<small>{!outcome?'Skipped':unmatched?(report.truncated?'Unknown':'Unused'):'Used'}</small>}
            </div>
        })}
        {step.count>calls.length&&<p>Showing the first {calls.length} calls</p>}
        {trace?.filter(t=>t.seq===null).map((t,i)=><div className="op" key={i}><CornerDownRight size={16}/>{t.kind}<span>{t.op.replace('proposed_','')}</span><code>Proposed</code></div>)}
        </div></section>
    </div>
}
