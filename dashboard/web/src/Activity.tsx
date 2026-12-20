import {useState} from 'react'
import {Activity,ArrowUpRight,Clock3} from 'lucide-react'
import type {ActivityRow as Row,Page,Summary,Service} from './model'

export const clock=(n:number|string)=>new Date(typeof n==='number'?n*1000:n).toLocaleTimeString('en-GB')
const names:Record<string,string>={
    ok:'Normal',null_eta:'Missing ETA',slow:'Slow response',
    authentication_rejected:'Session rejected · reload the shop',out_of_stock_before_quote:'Out of stock before delivery',
    invalid_input:'Invalid input',missing_eta:'Missing ETA',shutdown:'Shop stopped',post_count:'Request limit',post_bytes:'Size limit',
    timer_error:'Timer error',configuration:'Check AWS settings',connection:'Connection failed',timeout:'Timed out',
    api_auth:'API access denied',s3_auth:'S3 access denied',conflict:'Incident ID conflict',http_error:'HTTP error',
    invalid_response:'Invalid response',disk:'Disk error',invalid_archive:'Invalid archive',retention:'Memory limit',
    auth:'Auth',clock:'Clock',db:'SQL',cache:'Cache',http_out:'HTTP',rand:'Random'
}
const failures:Record<string,string>={
    upload_failed:'Upload failed',outbox_unavailable:'Outbox unavailable',http_failed:'Cloud request failed',
    admission_dropped:'Recorder at capacity',finalization_failed:'Request finalization failed',
    post_dropped:'Post-window request lost',trigger_rejected:'Trigger rejected',recorder_error:'Recorder error',
    history_dropped:'Request missing from history',queue_full:'Archive queue full',submit_errors:'Worker unavailable',
    oversize_packages:'Archive too large',quota_rejections:'Spool full',write_errors:'Archive write failed',
    assembly_errors:'Archive assembly failed',abandoned:'Shutdown interrupted publication',inbox_failed:'Inbox unavailable'
}
function describe(r:Row){
    const reason=r.reason?names[r.reason]||r.reason:''
    const mode=names[r.mode||'']
    if(failures[r.event])return [failures[r.event],reason||[r.target?.toUpperCase(),r.status].filter(Boolean).join(' '),'bad']
    switch(r.event){
        case 'request':return [r.route||'Request',
            [r.status,r.failure,reason,r.eta==='present'?'ETA received':r.eta==='unavailable'?'Quote unavailable':'',r.ms+' ms',
                r.dropped?r.dropped+' dropped events':''].filter(Boolean).join(' · '),(r.status||0)>=400||r.failure?'bad':'']
        case 'delivery_mode':return ['Delivery mode changed',mode,r.mode==='ok'?'':'caution']
        case 'quote':return [r.source==='preview'?'Preview quote':'Client quote',mode,r.mode==='ok'?'':'caution']
        case 'triggered':return ['Incident triggered','Capture window opened','bad']
        case 'window_closed':return ['Capture window closed',[r.post+' later request'+(r.post===1?'':'s'),r.reason==='deadline'?'':reason].filter(Boolean).join(' · '),'']
        case 'failure_merged':return ['Failure included','Joined '+r.trigger,'caution']
        case 'suppressed':return ['Repeat suppressed',r.reason==='pending'?'Publication in progress':
            'Cooldown until '+clock((Date.parse(r.at)+(r.remaining_ms||0))/1000),'caution']
        case 'archive_saved':return ['Archive saved',r.size?.toLocaleString()+' bytes · '+r.req,'good']
        case 'checking_archive':return ['Checking archive','','']
        case 'register':return ['Requesting upload ticket','','']
        case 's3_transfer':return ['Uploading to S3','','']
        case 'complete':return ['Requesting publication','','']
        case 'checking_receipt':return ['Checking receipt','','']
        case 'upload_retry':return ['Retry '+r.attempt+' in '+r.delay_ms+' ms',reason,'caution']
        case 'upload_confirmed':return ['Upload confirmed','Receipt verified','good']
        case 'inbox_latest':return ['Latest in inbox','','good']
        case 'inbox_recovered':return ['Inbox reachable','','good']
        case 'replay_started':return ['Replay job started','','']
        case 'replay_finished':return ['Replay result',r.verdict||'Job failed',['Matched','Resolved'].includes(r.verdict||'')?'good':'bad']
        default:return [r.event,'','']
    }
}
function EventLine({row,page,choose}:{row:Row;page?:Page;choose:(entry:Summary)=>void}){
    const [title,detail,tone]=describe(row)
    const entry=row.incident&&page?.items.find(i=>i.incident===row.incident&&i.digest)
    const source=row.service==='delivery'?'Delivery':row.service==='dashboard'?'Dashboard':
        row.event==='request'?'Shop':row.event==='archive_saved'||row.event==='window_closed'||row.event==='triggered'?'Recorder':
        row.incident||row.target?'Upload':'Recorder'
    const calls=row.calls?.split(',').map(c=>names[c])
    return <li className={'event '+tone}>
        <time dateTime={row.at} title={new Date(row.at).toLocaleString()}>{clock(row.at)}</time>
        <span className={'origin '+row.service}>{source}</span>
        <div><strong>{title}</strong> <span>{detail}</span>
            {calls&&<div className="calls">{calls.join(' → ')}</div>}</div>
        {entry?<button className="eventLink" onClick={()=>choose(entry)}>{entry.incident}<ArrowUpRight size={13}/></button>
        :<code>{row.req||row.incident}</code>}
    </li>
}

export function ActivityPanel({rows,shop,stale,page,choose,now,observed}:{
    rows:Row[];shop?:Service;stale:boolean;page?:Page;choose:(entry:Summary)=>void;now:number;observed:number
}){
    const [filter,select]=useState('All')
    const filtered=rows.filter(r=>filter==='All'||(filter==='Requests'?r.event==='request':!!describe(r)[2]?.match(/bad|caution/)))
    const active=!stale&&shop?.checks.Recorder==='Capturing'
    const remaining=Math.max(0,Math.ceil(((shop?.recorder?.remaining_ms||0)+observed-now)/1000))
    const live=!stale&&!!shop?.recorder&&shop.checks.Recorder!=='Unavailable'
    return <section className="panel activity">
        <div className="panelhead"><h2><Activity size={18}/>System activity</h2>
            <div className="filters">{['All','Requests','Issues'].map(f=>
                <button key={f} aria-pressed={filter===f} onClick={()=>select(f)}>{f}</button>)}</div>
        </div>
        {active?<div className="capture"><Clock3 size={17}/>Capturing subsequent requests
            <strong>{remaining?remaining+' s left':'Waiting for confirmation'}</strong></div>:
            <div className="feedInfo"><span>{stale?'Historical events · updates stopped':!shop?'Dashboard events':
                live?'Newest first · local time':'Shop history · recorder unavailable'}</span>
                {live&&<span>{shop?.recorder?.recorded} recorded this session</span>}</div>}
        <ol aria-label="Recent activity" tabIndex={0} key={filter}>
            {filtered.map(r=><EventLine key={r.service+r.instance+'-'+r.seq} row={r} page={page} choose={choose}/>)}
            {!filtered.length&&<li className="quiet">{filter!=='All'?'No matching events in recent history.':
                live?'Waiting for the first request. Open Festival Shop to begin.':'No recent events.'}</li>}
        </ol>
    </section>
}
