import {useEffect, useRef, useState} from 'react'

export type Summary = {incident:string; created:string; exception:string; repeats:number; digest:string; route:string; status:string; reason?:string}
export type Page = {items:Summary[]; cursor:string|null; warning?:string;source?:string}
export type ActivityRow = {at:string;service:'shop'|'delivery'|'dashboard';instance:string;seq:number;event:string;
    req?:string;trigger?:string;incident?:string;status?:number;route?:string;calls?:string;ms?:number;failure?:string;
    reason?:string;eta?:string;source?:string;mode?:string;attempt?:number;delay_ms?:number;size?:number;post?:number;
    remaining_ms?:number;state?:string;verdict?:string;target?:string;dropped?:number}
export type Service = {name:string;url:string;status:string;seen?:number;checks:Record<string,string>;
    recorder?:{instance:string;recorded:number;last_recorded?:number;remaining_ms:number;diagnostics_dropped:number};
    uploads?:{pending:number;failed:number;published:number;degraded:boolean;confirmed_at?:number;incident?:string}}
export type Workspace = {name:string;services:Service[];finch:string;storage:string;source:string;synced?:string;
    activity:ActivityRow[];destination:string;observed:number}
export type Meta = {names:Record<string,string>;checks:Record<string,string>;candidates:string[];builds:Record<string,string>;assertions:Record<string,string>;session:string}
export type Call = {seq:number;kind:string;op:string;label:string;display?:string;data:Record<string,number|boolean|null>}
export type Step = {req:string;phase:string;path:string;method:string;name:string;caption?:string;outcome?:string;facts?:{label:string;value:number|string;danger?:boolean;scale?:number}[];status:number;exception?:string;calls:Call[];count:number}
export type Info = {incident:string;storage:string;digest:string;events:string;exception:string;signature:string;line:number;source:string;profile?:string;original:string|null;interval_error?:string;requests:Step[];coverage:Record<string,boolean>}
export type Trace = {seq:number|null;kind:string;op:string;req:string}
export type Report = {mode:string;scope:string;verdict:string;code:string|null;reason:string|null;isolation:string;checks:{name:string;passed:boolean}[];
    consumed_events:number;unconsumed_events:number;connect_attempts:number;db_attempts:number;observed_status:number|null;
    observed_exception:string|null;signature_observed:string|null;location_verified:boolean;observed_line:number|null;
    trace:Trace[];unused:number[];truncated:boolean;divergences:{req:string;cursor:number;reason:string}[];
    requests:{req:string;verdict:string;comparison_coverage:string}[]}
export type Run = {id:string;storage?:string;incident:string;build:string;scope:string;created:string;digest:string;state:string;error?:string;
    result?:{run_id:string;archive_sha256:string;source_sha256:string;assertion_sha256:string;elapsed_ms:number;report:Report}}
export const pending=(r:Run)=>r.state==='running'||r.state==='queued'
export async function api<T>(url:string,options?:RequestInit):Promise<T>{
    const response=await fetch('/api/'+url,options)
    if(!response.ok) throw Error((await response.json().catch(()=>({}))).detail||'Dashboard unavailable')
    return response.json()
}

export function usePoll<T>(path:string,interval=0){
    const [state,set]=useState<{path:string;data?:T;error?:string;updated?:number}>({path})
    const [refresh,bump]=useState(0)
    useEffect(()=>{
        const ctrl=new AbortController()
        let timer:number
        async function load(){
            try{
                const signal=path==='workspace'||path==='incidents'
                    ?AbortSignal.any([ctrl.signal,AbortSignal.timeout(path==='workspace'?3000:16000)]):ctrl.signal
                const data=await api<T>(path,{signal})
                if(!ctrl.signal.aborted)set({path,data,updated:Date.now()})
            }catch(e){
                if(!ctrl.signal.aborted)set(s=>({...(s.path===path?s:{}),path,error:(e as Error).message}))
            }
            if(interval&&!ctrl.signal.aborted)timer=window.setTimeout(load,interval)
        }
        load()
        return ()=>{ctrl.abort();clearTimeout(timer)}
    },[path,interval,refresh])
    return {...(state.path===path?state:{}),retry:()=>bump(x=>x+1)}
}

export function useNotification(page?:Page){
    const seen=useRef<Set<string>|null>(null)
    const [notice,set]=useState<Summary>()
    useEffect(()=>{
        if(!page)return
        const items=page.items.filter(item=>item.digest)
        const fresh=items.find(item=>!seen.current?.has(item.incident+item.digest))
        if(seen.current&&fresh)set(fresh)
        seen.current??=new Set()
        items.forEach(item=>seen.current!.add(item.incident+item.digest))
    },[page])
    return {notice,clear:()=>set(undefined)}
}
