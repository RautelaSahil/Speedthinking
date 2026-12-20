import {useEffect,useState} from 'react'
import {ArrowRight,ArrowUpRight,Box,ChevronRight,CircleAlert,HardDrive,Radio,Server} from 'lucide-react'
import type {Page,Summary,Workspace} from './model'
import {ActivityPanel,clock} from './Activity'

function Status({value}:{value:string}){
    const good=['Online','Capturing','Ready','Readable','Normal','Connected'].includes(value)
    const warn=['Warming up','Missing ETA','Slow response','Unverified','Degraded','Stale'].includes(value)
    return <span className={'signal '+(good?'green':warn?'amber':'')}>{value}</span>
}

export function Home({config,page,choose,stamp,updated,failed,readFailed,readAt}:{
    config?:Workspace;page?:Page;choose:(entry:Summary)=>void;stamp:(s:string)=>string
    updated?:number;failed:boolean;readFailed:boolean;readAt?:number
}){
    const [now,tick]=useState(Date.now)
    useEffect(()=>{
        const timer=setInterval(()=>tick(Date.now()),250)
        return ()=>clearInterval(timer)
    },[])
    const stale=failed||!!updated&&now-updated>4500
    const services=config?.services??[]
    const shop=services.find(s=>s.recorder)||services[0]
    const uploads=shop?.uploads
    const cloud=config?.source==='Amazon S3'
    const unreadable=readFailed||!!readAt&&now-readAt>19000
    const rows=config?.activity??[]
    const quote=rows.find(r=>r.event==='request'&&r.eta&&r.instance===shop?.recorder?.instance)
    const write=rows.find(r=>r.event==='archive_saved'&&r.instance===shop?.recorder?.instance)
    const storage=stale?'Stale':unreadable?'Read failed':config?.storage??'Checking'
    return <>
        <div className="between homeTitle">
            <div><h1>Workspace</h1><p>{config?.name??'Checking services…'}{config&&(cloud?'  /  AWS · Mumbai':'  /  Local environment')} · Local time <code>{clock(now/1000)}</code></p></div>
            <a className="primary" href="#recording">Open incidents <ArrowRight size={17}/></a>
        </div>
        <div className="systems">
            <ActivityPanel rows={rows} shop={shop} stale={stale} page={page} choose={choose}
                now={now} observed={(config?.observed||0)*1000}/>
            <div className="connections">
                {!!services.length&&<section className="panel">
                    {services.map((service,i)=>{
                        const Icon=i===0?Server:Radio
                        const rec=service.recorder
                        const checks=service.checks
                        return <div key={service.url} className="service">
                            <div className="between">
                                <Icon size={17}/>{service.name==='Delivery service'?<strong>Background quote API</strong>:<a href={service.url} target="_blank" rel="noreferrer">{service.name} <ArrowUpRight size={14}/></a>}
                                <Status value={stale?'Stale':service.status}/>
                            </div>
                            {!stale&&<div className="metrics">{Object.entries(checks).map(([label,value])=>
                                <span key={label}>{label} <b className={['Ready','Normal'].includes(value)?'green':value==='Capturing'?'blue':'amber'}>
                                    {label==='Recorder'&&value==='Ready'?'Ready · idle':value}</b></span>)}</div>}
                            <div className="subline">Last seen {service.seen?clock(service.seen):'—'}
                                {!stale&&rec&&(' · '+(rec.last_recorded?'Last request '+clock(rec.last_recorded):'No requests yet'))}
                                {!stale&&shop?.recorder&&checks['Quote mode']&&(' · '+(quote?'Last shop ETA '+quote.eta+' at '+clock(quote.at):'No shop quote observed'))}</div>
                            {!stale&&!!rec?.diagnostics_dropped&&<div className="amber">{rec.diagnostics_dropped} diagnostic events lost</div>}
                            {!stale&&checks.Storage==='Mismatch'&&<div className="amber">Different stores. Restart both services with the same settings.</div>}
                            {!stale&&checks.Delivery==='Mismatch'&&<div className="amber">Delivery target differs. Check ST_DELIVERY_URL.</div>}
                        </div>
                    })}
                </section>}
                <section className="panel">
                    <div className="infra"><HardDrive size={17}/>{config?.source??'Storage'} <Status value={storage==='Connected'?'Readable':storage}/></div>
                    {config&&<div className="storageInfo">
                        <code>{config.destination}</code>
                        <div>Last read {cloud?(config.synced?clock(config.synced):'—'):readAt?clock(readAt/1000):'—'}</div>
                        {!stale&&shop?.checks.Storage!=='Mismatch'&&shop?.recorder&&(
                            cloud&&uploads?<><div>{uploads.confirmed_at?'Upload confirmed '+clock(uploads.confirmed_at)+' · '+uploads.incident:'No confirmed upload this session'}</div>
                                <div className={uploads.failed||uploads.degraded?'amber':''}>{uploads.published} confirmed · {uploads.pending} pending · {uploads.failed} failed</div>
                                {(uploads.failed>0||uploads.degraded)&&<strong className="amber">Check the shop log and local outbox.</strong>}</>:
                            !cloud?<div>{write?'Last write '+clock(write.at)+' · '+write.incident:'No archive saved this session'}</div>:null)}
                    </div>}
                    <div className="infra"><Box size={17}/>Finch image <Status value={stale?'Stale':config?.finch??'Checking'}/></div>
                    {config&&!services.length&&<p>Archive inspection only. No application is registered.</p>}
                </section>
            </div>
        </div>
        <div className="between recent"><h2>Recent incidents</h2>
            {page&&<div className="watch"><i className={unreadable||stale?'offline':''}/>{unreadable?'Historical results · read failed':stale?'Last known results':'Watching '+page.source}</div>}</div>
        <section className="panel recents">
            {page?.items.slice(0,4).map(row=>
                <button key={row.incident} onClick={()=>choose(row)}>
                    <CircleAlert className="red" size={17}/><strong>{row.exception||'Incomplete recording'}</strong>
                    <code>{row.route}</code><code>{row.incident}</code>
                    <span>{stamp(row.created)}</span><ChevronRight size={16}/>
                </button>)}
            {page&&!page.items.length&&!unreadable&&!stale&&<p>No published incidents yet. New recordings will appear here automatically.</p>}
        </section>
    </>
}
