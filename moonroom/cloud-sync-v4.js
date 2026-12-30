/* MoonRoom: the private Firestore account is authoritative; IndexedDB is an offline cache and unsent-edit queue. */
(() => {
  'use strict';
  const config = {apiKey:'AIzaSyA6AVkDNih1lr8YAEUTZ-GR7tpJAUgPIGE',authDomain:'moonroom-f107c.firebaseapp.com',projectId:'moonroom-f107c',appId:'1:742859789689:web:61bf62f3e433660803cba8',messagingSenderId:'742859789689'};
  const sdk='https://www.gstatic.com/firebasejs/12.18.0/';
  const flag='moonroom.cloud.enabled.v1';
  let auth,fs,F,A,user,off,base,cloudCal,loaded=false,started=false,waiting=false,running=false,pending=false,failed=false,applying=false,ready=false,timer,seen='',msg='Google 로그인 확인 중…',gate,offlineView=false,retryTimer,loginBusy=false,calendarLockBusy=false,calendarWrapped=false;
  const clone=v=>v===undefined?undefined:JSON.parse(JSON.stringify(v));
  const isObj=v=>v!==null&&typeof v==='object'&&!Array.isArray(v);
  const canon=v=>v===undefined?'undefined':Array.isArray(v)?'['+v.map(canon).join(',')+']':isObj(v)?'{'+Object.keys(v).filter(k=>v[k]!==undefined).sort().map(k=>JSON.stringify(k)+':'+canon(v[k])).join(',')+'}':JSON.stringify(v);
  const same=(a,b)=>canon(a)===canon(b);
  const digest=async s=>Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(s))),b=>b.toString(16).padStart(2,'0')).join('');
  const opted=()=>!!user;
  const stateKey=uid=>'cloudBase:'+uid;
  const backupKey=uid=>'cloudBackup:'+uid;
  const migrationKey=uid=>'cloudMigration:'+uid;
  const calendarBackupKey=uid=>'cloudCalendarDedupBackup:'+uid;
  function status(s){msg=s;document.querySelectorAll('[data-mr-cloud]').forEach(e=>e.textContent=s);const foot=document.getElementById('foot');if(foot)foot.textContent='달빛 방 · '+s;}
  function cal(){if(typeof gc!=='undefined'&&gc.calendar&&gc.enabled)return clone({calendar:gc.calendar,device:gc.device,map:gc.map||{},removed:gc.removed||{}});return clone(cloudCal)}
  function capture(){let {rev,...data}=db;data={...data,rows:data.rows.map(r=>{let {notified,...record}=r;return record})};return clone({data,prefs:pref,gcal:cal()})}
  function valid(s){return isObj(s)&&isObj(s.data)&&Array.isArray(s.data.rows)&&s.data.rows.every(r=>isObj(r)&&Number.isSafeInteger(r.id)&&typeof r.type==='string')&&new Set(s.data.rows.map(r=>r.id)).size===s.data.rows.length&&isObj(s.prefs)}
  function readKey(key){return new Promise((resolve,reject)=>{const q=conn.transaction('state').objectStore('state').get(key);q.onsuccess=()=>resolve(q.result);q.onerror=()=>reject(q.error)})}
  function writeKeys(entries){return new Promise((resolve,reject)=>{let tx=conn.transaction('state','readwrite'),o=tx.objectStore('state');for(const [k,v] of entries)o.put(v,k);tx.oncomplete=resolve;tx.onabort=()=>reject(tx.error||Error('기기 백업 실패'));tx.onerror=()=>reject(tx.error)})}
  function mergeScalar(b,l,r,path,conflicts,prefer){
    if(same(l,r))return clone(l);if(same(b,l))return clone(r);if(same(b,r))return clone(l);
    if(isObj(l)&&isObj(r)&&(isObj(b)||b===undefined)){
      const out={};for(const k of new Set([...Object.keys(b||{}),...Object.keys(l),...Object.keys(r)])){if(['__proto__','constructor','prototype'].includes(k))continue;const v=mergeScalar(b?.[k],l[k],r[k],path+'.'+k,conflicts,prefer);if(v!==undefined)out[k]=v}return out;
    }
    conflicts.push(path);return clone(prefer==='remote'?r:l);
  }
  // On a previously unconnected device, retain genuinely new local IDs, but
  // never manufacture a second record just because a cached copy differs.
  // The server wins on shared IDs and settings; the original device snapshot
  // is backed up before migration. Records with a common Google event ID are
  // consolidated below.
  function initial(l,r){
    if(!r)return clone(l);
    l=clone(l);r=clone(r);
    const remote=new Map(r.data.rows.map(x=>[x.id,x]));
    const fresh=l.data.rows.filter(x=>!remote.has(x.id));
    const data={...l.data,...r.data,rows:[...fresh,...r.data.rows]};
    if(l.data.folders||r.data.folders){data.folders={...l.data.folders,...r.data.folders};for(const [k,v] of Object.entries(l.data.folders||{}))if(Array.isArray(v)&&Array.isArray(r.data.folders?.[k]))data.folders[k]=[...new Set([...r.data.folders[k],...v])];}
    let gcal=r.gcal||l.gcal;
    if(l.gcal&&r.gcal&&l.gcal.calendar===r.gcal.calendar)gcal={...l.gcal,...r.gcal,map:{...l.gcal.map,...r.gcal.map},removed:{...l.gcal.removed,...r.gcal.removed}};
    return {data,prefs:{...l.prefs,...r.prefs},gcal};
  }
  function merge(b,l,r,prefer){
    if(!b||!r)return {value:initial(l,r),conflicts:[]};
    const conflicts=[];const lookup=s=>new Map(s.data.rows.map(x=>[x.id,x]));const bm=lookup(b),lm=lookup(l),rm=lookup(r);const out=new Map();
    for(const id of new Set([...lm.keys(),...rm.keys(),...bm.keys()])){const v=mergeScalar(bm.get(id),lm.get(id),rm.get(id),'기록 '+id,conflicts,prefer);if(v!==undefined)out.set(id,v)}
    const data=mergeScalar({...b.data,rows:undefined},{...l.data,rows:undefined},{...r.data,rows:undefined},'설정',conflicts,prefer);
    const order=[...l.data.rows.filter(x=>!rm.has(x.id)),...r.data.rows,...l.data.rows];data.rows=[];const done=new Set();for(const x of order)if(out.has(x.id)&&!done.has(x.id)){done.add(x.id);data.rows.push(out.get(x.id))}
    const prefs=mergeScalar(b.prefs,l.prefs,r.prefs,'화면 설정',conflicts,prefer);
    const gcal=mergeScalar(b.gcal,l.gcal,r.gcal,'캘린더 연결 정보',conflicts,prefer);
    return {value:{data,prefs,gcal},conflicts};
  }

  // Calendar identity is the calendar ID + Google event ID, not the device's row ID.
  // Never issue a Google DELETE when collapsing duplicate local representations.
  function dedupCalendar(value,local,remoteValue){
    const v=clone(value),g=v.gcal;
    if(!g?.calendar||!isObj(g.map))return {value:v,count:0};
    const rows=new Map(v.data.rows.map(r=>[r.id,r])),groups=new Map(),redirect=new Map();
    for(const [key,link] of Object.entries(g.map)){
      const id=Number(key);
      if(!Number.isSafeInteger(id)||String(id)!==key||typeof link?.id!=='string'||!link.id)continue;
      const row=rows.get(id);
      if(row&&row.type!=='일정')continue;
      if(!groups.has(link.id))groups.set(link.id,[]);
      groups.get(link.id).push({id,row,link});
    }
    let count=0;
    for(const [gid,group] of groups){
      const active=group.filter(x=>x.row&&!x.row.deleted&&!g.removed?.[x.id]);
      if(group.length<2||!active.length)continue;
      active.sort((a,b)=>a.id-b.id);
      const remoteIds=new Set(remoteValue?.gcal?.calendar===g.calendar?(remoteValue.data.rows||[]).filter(r=>!r.deleted&&remoteValue.gcal.map?.[r.id]?.id===gid).map(r=>r.id):[]);
      const keep=active.find(x=>remoteIds.has(x.id))?.id||active[0].id;
      // A locally edited schedule wins over a clean imported copy.
      const localRows=local?.gcal?.calendar===g.calendar?local.data.rows.filter(r=>r.type==='일정'&&!r.deleted&&local.gcal.map?.[r.id]?.id===gid):[];
      const withoutId=r=>{const {id,notified,...rest}=r;return rest};
      const isLocal=x=>localRows.some(r=>same(withoutId(r),withoutId(x.row)));
      const dirty=x=>{try{return typeof x.link.hash==='string'&&gHash(x.row)!==x.link.hash}catch{return false}};
      const ranked=[...active].sort((a,b)=>Number(dirty(b))-Number(dirty(a))||Number(remoteIds.has(b.id))-Number(remoteIds.has(a.id))||Number(isLocal(b))-Number(isLocal(a))||a.id-b.id);
      const winner=ranked[0],merged={...clone(winner.row),id:keep};
      const notes=[...new Set(ranked.map(x=>x.row.note).filter(x=>typeof x==='string'&&x.trim()))];
      if(notes.length)merged.note=notes.join('\n\n');
      const photos=[...new Set(ranked.flatMap(x=>Array.isArray(x.row.photos)?x.row.photos:[]))];
      if(photos.length)merged.photos=photos;
      // Preserve non-calendar detail where the winning record has no value.
      const protectedFields=new Set(['id','type','title','d','time','end','place','alarm','deleted','googleKey','note','photos']);
      for(const x of ranked)for(const [k,val] of Object.entries(x.row))if(!protectedFields.has(k)&&!['__proto__','constructor','prototype'].includes(k)&&(merged[k]===undefined||merged[k]===''||merged[k]===null))merged[k]=clone(val);
      rows.set(keep,merged);g.map[keep]=clone(winner.link);
      if(g.removed)delete g.removed[keep];
      for(const x of group){
        if(x.id===keep)continue;
        // Deleted or missing aliases are detached, not sent to Calendar as deletions.
        delete g.map[x.id];if(g.removed)delete g.removed[x.id];
        if(active.some(a=>a.id===x.id)){rows.delete(x.id);redirect.set(x.id,keep);}
        count++;
      }
    }
    if(count){v.data.rows=v.data.rows.filter(r=>rows.has(r.id)).map(r=>rows.get(r.id));for(const r of v.data.rows)for(const k of ['parent','group'])if(redirect.has(r[k]))r[k]=redirect.get(r[k]);if(redirect.has(v.data.star))v.data.star=redirect.get(v.data.star);}
    return {value:v,count};
  }

  const headRef=uid=>F.doc(fs,'users',uid,'sync','head');
  const chunkRef=(uid,id)=>F.doc(fs,'users',uid,'chunks',id);
  async function remote(uid){const snap=await F.getDocFromServer(headRef(uid));if(!snap.exists())return {version:null,value:null,parts:[]};const h=snap.data();if(h.schema!==1||typeof h.version!=='string'||!Array.isArray(h.parts)||!h.parts.length||h.parts.length>500||h.parts.some(x=>!/^[a-f0-9]{64}$/.test(x)))throw Error('클라우드 기록 형식을 확인해 줘.');
    if(base?.version===h.version&&valid(base.value))return {version:h.version,value:base.value,parts:h.parts};
    const parts=[];for(let i=0;i<h.parts.length;i+=12){const docs=await Promise.all(h.parts.slice(i,i+12).map(id=>F.getDocFromServer(chunkRef(uid,id))));for(const d of docs){if(!d.exists()||typeof d.data().body!=='string'||await digest(d.data().body)!==d.id)throw Error('클라우드 기록 일부를 읽지 못했어.');parts.push(d.data().body)}}
    const value=JSON.parse(parts.join(''));if(!valid(value))throw Error('클라우드 기록이 올바르지 않아.');return {version:h.version,value,parts:h.parts};
  }
  async function publish(uid,value,current){
    const text=JSON.stringify(value),chunks=[];for(let i=0;i<text.length;){let end=Math.min(text.length,i+150000);if(end<text.length&&/[\uD800-\uDBFF]/.test(text[end-1]))end--;const body=text.slice(i,end);chunks.push({id:await digest(body),body});i=end}
    if(chunks.length>500)throw Error('기록 크기가 동기화 한도를 넘었어. 기기 백업은 유지돼.');
    const already=new Set(current.parts),newChunks=[...new Map(chunks.filter(c=>!already.has(c.id)).map(c=>[c.id,c])).values()];
    for(let i=0;i<newChunks.length;i+=10){const batch=F.writeBatch(fs);for(const c of newChunks.slice(i,i+10))batch.set(chunkRef(uid,c.id),{body:c.body});await batch.commit()}
    const version=crypto.randomUUID();await F.runTransaction(fs,async tx=>{const h=await tx.get(headRef(uid));if((h.exists()?h.data().version:null)!==current.version)throw Error('MR_RETRY');tx.set(headRef(uid),{schema:1,version,parts:chunks.map(c=>c.id),updatedAt:F.serverTimestamp()})});return version;
  }
  function applyCal(v){cloudCal=clone(v);if(v&&gc.enabled&&gc.calendar===v.calendar){gc.map=clone(v.map||{});gc.removed=clone(v.removed||{});if(v.device)gc.device=v.device;gStore()}}
  // A separate startup dialog means no user gets an empty/stale local page
  // while online. After the first authenticated read, normal UI is unchanged.
  function gateUI(message,action){
    if(offlineView)return;
    if(!gate){
      gate=document.createElement('dialog');gate.id='mrAccountGate';
      gate.addEventListener('cancel',e=>{e.preventDefault();window.mrCloudOffline()});
      document.body.append(gate);
    }
    gate.innerHTML='<h2><span class=grow>달빛 방</span></h2><p data-mr-cloud>'+esc(message)+'</p>'+
      ((action==='login'||action==='account')?btn(action==='account'?'다른 Google 계정으로 로그인':'Google 계정으로 로그인','mrCloudLogin()','row on')+'<small>새 기기에서 처음 한 번만 같은 Google 계정으로 로그인해 줘. 이후에는 열기만 하면 자동으로 같은 기록을 불러와.</small>':
      action==='retry'?btn('다시 연결','mrCloudRetry()','row on')+btn('기기에 저장된 기록 보기','mrCloudOffline()','row')+'<small>서버와 연결되지 않아 기기 기록이 최신이 아닐 수 있어.</small>':'<small>공통 기록을 안전하게 확인하고 있어.</small>')+((action==='login'||action==='account')||!action?btn('기기에 저장된 기록 보기','mrCloudOffline()','row'):'');
    if(!gate.open)gate.showModal();
  }
  function closeGate(){if(gate?.open)gate.close()}
  function synced(){ready=true;offlineView=false;closeGate();status('자동 동기화 완료 · '+new Date().toTimeString().slice(0,5));}
  // Another tab can have advanced the shared IndexedDB revision. Refresh
  // before comparing with the server instead of retrying an obsolete revision.
  async function refreshLocal(uid){
    const [stored,persistedBase]=await Promise.all([readKey(1),readKey(stateKey(uid))]);if(busy||box.open)return false;
    if(persistedBase&&persistedBase.version!==base?.version){base=persistedBase;cloudCal=clone(base.value?.gcal)}
    if(stored&&(stored.rev||0)!==revision){db=stored;revision=stored.rev||0;if(trip&&!find(trip))trip=0;draw()}
    try{pref=JSON.parse(localStorage.moonWeather||'{}')}catch{}
    try{gc=JSON.parse(localStorage.getItem(gKey)||'{}')}catch{}
    return !busy&&!box.open;
  }
  function applyLocal(uid,value,version,old,remoteValue,rev){
    return new Promise((resolve,reject)=>{const tx=conn.transaction('state','readwrite'),o=tx.objectStore('state'),q=o.get(1);let next;
      q.onsuccess=()=>{if((q.result?.rev||0)!==rev||revision!==rev||busy||!same(capture(),old)){tx.abort();return}
        next={...clone(value.data),rev:rev+1};const previous=new Map(db.rows.map(r=>[r.id,r]));for(const r of next.rows){const before=previous.get(r.id);if(before&&before.d===r.d&&before.time===r.time&&before.alarm===r.alarm&&Object.hasOwn(before,'notified'))r.notified=before.notified}
        // Don't advance the device revision if there is nothing to apply.
        if(same(value,old)&&q.result){next=q.result}else{o.put(next,1)}
        o.put({version,value},stateKey(uid))};
      tx.oncomplete=()=>{applying=true;try{db=next;revision=next.rev||0;base={version,value};pref=clone(value.prefs);try{localStorage.moonWeather=JSON.stringify(pref)}catch{};if(Number.isInteger(pref.scene)&&scenes[pref.scene])choose(pref.scene,false);resetIdle();applyCal(value.gcal);if(trip&&!find(trip))trip=0;if(!box.open)draw();seen=canon(capture());resolve()}finally{applying=false}};tx.onabort=()=>reject(Error('MR_RETRY'));tx.onerror=()=>reject(tx.error||Error('기기 저장 실패'));
    })
  }
  function queue(force=false){if(!user||applying)return;if(!force&&seen===canon(capture()))return;pending=true;failed=false;clearTimeout(timer);timer=setTimeout(sync,force?0:80);status('자동 동기화 중…')}
  function errorMsg(e){if(e?.code==='permission-denied')return '소유자 Google 계정으로 로그인해 줘.';if(e?.code==='resource-exhausted')return '무료 사용 한도 도달 · 기기에 보관 중';if(e?.code==='unavailable'||!navigator.onLine)return '오프라인 · 기기에 보관 중';return '클라우드 연결 확인 필요 · 기기 기록은 유지돼.'}
  function fail(e){
    failed=true;waiting=false;status(errorMsg(e));
    if(!ready)gateUI(msg,e?.code==='permission-denied'?'account':'retry');
    clearTimeout(retryTimer);
    if(user&&navigator.onLine&&e?.code!=='permission-denied'&&e?.code!=='resource-exhausted')retryTimer=setTimeout(()=>queue(true),30000);
  }
  async function sync(){
    if(!user||running)return;
    if(!navigator.onLine){fail({code:'unavailable'});return}
    if(busy||gRunning||box.open){pending=true;timer=setTimeout(sync,300);return}
    const uid=user.uid;
    running=true;pending=false;failed=false;status('공통 기록 확인 중…');
    try{
      if(!(await refreshLocal(uid)))throw Error('MR_RETRY');
      const rev=revision,local=capture();if(!valid(local))throw Error('기기 기록 확인 필요');
      if(!base&&!(await readKey(migrationKey(uid))))await writeKeys([[migrationKey(uid),{local,savedAt:Date.now()}]]);
      const current=await remote(uid);if(!user||user.uid!==uid)return;
      if(current.version===null&&base?.version)throw Error('클라우드 초기화 감지');
      if(base?.version===current.version&&same(local,current.value)&&!dedupCalendar(local,local).count){seen=canon(local);synced();return}
      // Three-way merging preserves changes made on either device. When both
      // edited the same field, use the actual pending local edit, not a stale
      // cached copy. Both originals are stored before publication.
      const result=merge(base?.value,local,current.value,'local');
      const cleaned=dedupCalendar(result.value,local,current.value);result.value=cleaned.value;
      if(!valid(result.value))throw Error('병합 결과 확인 필요');
      if(revision!==rev||busy||box.open||gRunning||!same(capture(),local))throw Error('MR_RETRY');
      if(!same(local,result.value)||result.conflicts.length||cleaned.count)await writeKeys([[backupKey(uid),{local,remote:current.value,savedAt:Date.now(),conflicts:result.conflicts}]]);
      if(cleaned.count)await writeKeys([[calendarBackupKey(uid),{local,remote:current.value,savedAt:Date.now(),duplicates:cleaned.count}]]);
      const version=same(result.value,current.value)?current.version:await publish(uid,result.value,current);
      if(!user||user.uid!==uid)return;
      if(revision!==rev||busy||box.open||gRunning||!same(capture(),local))throw Error('MR_RETRY');
      await applyLocal(uid,result.value,version,local,current.value,rev);synced();
    }catch(e){if(e?.message==='MR_RETRY'){pending=true}else{fail(e);console.warn('MoonRoom cloud sync:',e?.code||e?.message)}}
    finally{running=false;waiting=false;if(pending&&!failed){clearTimeout(timer);timer=setTimeout(sync,180)}else if(ready&&!failed&&gReady())gQueue()}
  }
  // Serialize Google Calendar writes across connected devices. Verify the
  // account's head has not advanced before calling the original calendar code.
  // The lease is private under the same owner-only Firestore path and expires.
  function wrapCalendar(){
    if(calendarWrapped||typeof gSync!=='function')return;
    calendarWrapped=true;const original=gSync;
    gSync=async function(){
      if(calendarLockBusy||window.mrCloudBlocksCalendar()||!gReady()||busy||box.open)return;
      const uid=user?.uid,version=base?.version;if(!uid||!version)return;
      const lease=F.doc(fs,'users',uid,'sync','calendarLease'),token=crypto.randomUUID();
      calendarLockBusy=true;let acquired=false,heartbeat;
      try{
        acquired=await F.runTransaction(fs,async tx=>{
          const head=await tx.get(headRef(uid)),lock=await tx.get(lease);
          if(head.data()?.version!==version)return false;
          const now=Date.now();if(lock.exists()&&lock.data().until>now)return false;
          tx.set(lease,{token,until:now+180000});return true
        });
        if(!acquired||user?.uid!==uid||base?.version!==version||window.mrCloudBlocksCalendar())return;
        heartbeat=setInterval(()=>F.runTransaction(fs,async tx=>{const lock=await tx.get(lease);if(lock.data()?.token===token)tx.set(lease,{token,until:Date.now()+180000})}).catch(()=>{}),60000);
        await original();
      }catch(e){console.warn('MoonRoom Calendar lease:',e?.code||e?.message)}
      finally{clearInterval(heartbeat);if(acquired)try{await F.runTransaction(fs,async tx=>{const lock=await tx.get(lease);if(lock.data()?.token===token)tx.delete(lease)})}catch{}calendarLockBusy=false}
    }
  }
  async function session(u){
    if(off){off();off=null}user=u;base=undefined;cloudCal=undefined;seen='';ready=false;waiting=false;pending=false;
    clearTimeout(timer);clearTimeout(retryTimer);
    if(!u){status('Google 로그인 필요');if(navigator.onLine)gateUI(msg,'login');return}
    try{localStorage.setItem(flag,'1')}catch{}
    try{waiting=true;status('공통 기록 불러오는 중…');base=await readKey(stateKey(u.uid));cloudCal=base?.value?.gcal;
      off=F.onSnapshot(headRef(u.uid),{includeMetadataChanges:false},s=>{if(!s.metadata.fromCache&&s.data()?.version!==base?.version)queue(true)},e=>fail(e));queue(true)
    }catch(e){fail(e)}
  }
  async function boot(){
    if(started)return;started=true;waiting=true;
    status('공통 기록 불러오는 중…');
    wrapCalendar();
    try{const [app,a,f]=await Promise.all([import(sdk+'firebase-app.js'),import(sdk+'firebase-auth.js'),import(sdk+'firebase-firestore.js')]);A=a;F=f;let instance=app.initializeApp(config,'moonroom-sync');auth=A.getAuth(instance);fs=F.getFirestore(instance);loaded=true;
      try{await A.setPersistence(auth,A.browserLocalPersistence)}catch{}
      A.onAuthStateChanged(auth,session);
    }catch(e){started=false;failed=true;waiting=false;status('클라우드 연결 불가 · 기기에 보관 중');if(navigator.onLine)gateUI(msg,'retry')}
  }
  async function login(){
    if(loginBusy)return;
    if(!loaded){if(!started)boot();return toast('로그인 준비 중이야. 잠시 후 다시 시도해 줘.')}
    loginBusy=true;
    try{const provider=new A.GoogleAuthProvider();if(auth.currentUser)provider.setCustomParameters({prompt:'select_account'});await A.signInWithPopup(auth,provider)}
    catch(e){waiting=false;status('Google 로그인 미완료 · 기록은 유지돼.');gateUI(msg,'login');toast('Google 로그인 창을 확인해 줘.')}
    finally{loginBusy=false}
  }
  async function backup(){if(!user)return;const saved=await readKey(backupKey(user.uid)),original=await readKey(migrationKey(user.uid)),calendarDedup=await readKey(calendarBackupKey(user.uid));if(!saved&&!original&&!calendarDedup)return toast('아직 동기화 백업이 없어.');const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify({original,latest:saved,calendarDedup},null,2)],{type:'application/json'}));a.download='MoonRoom-sync-backup-'+today()+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000)}
  window.mrCloudBoot=boot;
  window.mrCloudChanged=()=>queue();
  // Calendar sync must wait until shared records and Google event mappings have
  // been pulled from the account. Never publish a stale device's calendar.
  window.mrCloudBlocksCalendar=()=>!ready||failed||waiting||running||pending;
  window.mrCloudCalendarReady=()=>{if(cloudCal&&gc.calendar===cloudCal.calendar){applying=true;try{applyCal(cloudCal)}finally{applying=false}}queue(true)};
  window.mrCloudButton=()=>btn('<span data-mr-cloud>'+esc(msg)+'</span>','mrCloudPanel()','soft')+btn('새로고침','location.reload()','row');
  window.mrCloudPanel=()=>modal('자동 동기화','<p data-mr-cloud>'+esc(msg)+'</p><small>같은 Google 계정으로 로그인하면 모바일·PC의 일정, 기록, 여행, 사진과 설정이 하나의 공통 데이터베이스에 자동으로 저장돼. 오프라인 기록은 다시 연결될 때 반영돼.</small>'+(user?btn('동기화 전 백업 받기','mrCloudBackup()','row'):'<p>새 기기에서는 처음 한 번만 Google 로그인해 줘.</p>'+btn('Google 계정으로 로그인','box.close();mrCloudLogin()','row on'))+'<small>기존 개인 쇼핑리스트 및 Google 캘린더 연결키는 별도로 유지돼. 달빛 방 전용 Firebase Spark 무료 요금제를 사용하고, 무료 한도에 도달하면 기기에 보관해.</small>');
  window.mrCloudLogin=login;window.mrCloudBackup=backup;
  window.mrCloudRetry=()=>{offlineView=false;closeGate();if(user){status('공통 기록 불러오는 중…');queue(true)}else if(!loaded){started=false;boot()}else gateUI('Google 로그인 필요','login')};
  window.mrCloudOffline=()=>{offlineView=true;closeGate();status(user?'기기에 보관 중 · 자동 동기화 대기':'기기 기록 보기 · Google 로그인 필요')};
  window.addEventListener('online',()=>{if(user)queue(true);else if(!loaded)boot();else gateUI('Google 로그인 필요','login')});
  document.addEventListener('visibilitychange',()=>{if(!document.hidden){if(user)queue(true);else if(navigator.onLine&&loaded)gateUI('Google 로그인 필요','login')}});
  window.addEventListener('storage',e=>{if(user&&(e.key===gKey||e.key==='moonWeather')&&!applying)queue(true)});
  // Pure merge helpers are exercised in the local test harness; not exposed to the page.
})();
