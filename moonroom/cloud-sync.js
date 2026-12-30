/* MoonRoom: automatic private Firestore sync after owner login; IndexedDB remains authoritative offline. */
(() => {
  'use strict';
  const config = {apiKey:'AIzaSyA6AVkDNih1lr8YAEUTZ-GR7tpJAUgPIGE',authDomain:'moonroom-f107c.firebaseapp.com',projectId:'moonroom-f107c',appId:'1:742859789689:web:61bf62f3e433660803cba8',messagingSenderId:'742859789689'};
  const sdk='https://www.gstatic.com/firebasejs/12.18.0/';
  const flag='moonroom.cloud.enabled.v1';
  let auth,fs,F,A,user,off,base,cloudCal,loaded=false,started=false,waiting=false,running=false,pending=false,failed=false,applying=false,conflict=null,timer,seen='',msg='Google 로그인 확인 중…',choice='',prompted=false,promptTimer;
  const clone=v=>v===undefined?undefined:JSON.parse(JSON.stringify(v));
  const isObj=v=>v!==null&&typeof v==='object'&&!Array.isArray(v);
  const canon=v=>v===undefined?'undefined':Array.isArray(v)?'['+v.map(canon).join(',')+']':isObj(v)?'{'+Object.keys(v).filter(k=>v[k]!==undefined).sort().map(k=>JSON.stringify(k)+':'+canon(v[k])).join(',')+'}':JSON.stringify(v);
  const same=(a,b)=>canon(a)===canon(b);
  const digest=async s=>Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(s))),b=>b.toString(16).padStart(2,'0')).join('');
  const opted=()=>localStorage.getItem(flag)==='1';
  const disabled=()=>localStorage.getItem(flag)==='0';
  const stateKey=uid=>'cloudBase:'+uid;
  const backupKey=uid=>'cloudBackup:'+uid;
  const migrationKey=uid=>'cloudMigration:'+uid;
  const calendarBackupKey=uid=>'cloudCalendarDedupBackup:'+uid;
  function status(s){msg=s;document.querySelectorAll('[data-mr-cloud]').forEach(e=>e.textContent=s)}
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
  function initial(l,r){
    if(!r)return clone(l);
    l=clone(l);r=clone(r);const remote=new Map(r.data.rows.map(x=>[x.id,x]));let max=[...l.data.rows,...r.data.rows].reduce((n,x)=>Math.max(n,x.id),Date.now());const remap=new Map();
    for(const x of l.data.rows)if(remote.has(x.id)&&!same(remote.get(x.id),x))remap.set(x.id,++max);
    // A colliding travel parent and its dependent records must remain linked.
    for(let changed=true;changed;){changed=false;for(const x of l.data.rows)if(remote.has(x.id)&&!remap.has(x.id)&&(remap.has(x.parent)||remap.has(x.group))){remap.set(x.id,++max);changed=true}}
    for(const x of l.data.rows){x.id=remap.get(x.id)||x.id;for(const k of ['parent','group'])if(remap.has(x[k]))x[k]=remap.get(x[k]);}
    if(remap.has(l.data.star))l.data.star=remap.get(l.data.star);
    if(l.gcal){for(const k of ['map','removed']){const next={};for(const [id,v] of Object.entries(l.gcal[k]||{}))next[remap.get(Number(id))||id]=v;l.gcal[k]=next}}
    const fresh=l.data.rows.filter(x=>!remote.has(x.id));
    const data={...r.data,...l.data,rows:[...fresh,...r.data.rows],name:l.data.name&&l.data.name!=='여행자'?l.data.name:r.data.name||l.data.name};
    if(!l.data.star&&r.data.star)data.star=r.data.star;
    if(l.data.folders||r.data.folders){data.folders={...r.data.folders};for(const [k,v] of Object.entries(l.data.folders||{}))data.folders[k]=Array.isArray(v)?[...new Set([...(Array.isArray(data.folders[k])?data.folders[k]:[]),...v])]:v;}
    let gcal=l.gcal||r.gcal;
    if(l.gcal&&r.gcal&&l.gcal.calendar===r.gcal.calendar)gcal={...r.gcal,map:{...r.gcal.map,...l.gcal.map},removed:{...r.gcal.removed,...l.gcal.removed}};
    return {data,prefs:{...r.prefs,...l.prefs},gcal};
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
  function dedupCalendar(value,local){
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
      const keep=active[0].id;
      // A locally edited schedule wins over a clean imported copy.
      const localRows=local?.gcal?.calendar===g.calendar?local.data.rows.filter(r=>r.type==='일정'&&!r.deleted&&local.gcal.map?.[r.id]?.id===gid):[];
      const withoutId=r=>{const {id,notified,...rest}=r;return rest};
      const isLocal=x=>localRows.some(r=>same(withoutId(r),withoutId(x.row)));
      const dirty=x=>{try{return typeof x.link.hash==='string'&&gHash(x.row)!==x.link.hash}catch{return false}};
      const ranked=[...active].sort((a,b)=>Number(dirty(b))-Number(dirty(a))||Number(isLocal(b))-Number(isLocal(a))||a.id-b.id);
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
  function applyLocal(uid,value,version,old,remoteValue,rev){
    return new Promise((resolve,reject)=>{const tx=conn.transaction('state','readwrite'),o=tx.objectStore('state'),q=o.get(1);let next;
      q.onsuccess=()=>{if((q.result?.rev||0)!==rev||revision!==rev||busy||!same(capture(),old)){tx.abort();return}next={...clone(value.data),rev:rev+1};const previous=new Map(db.rows.map(r=>[r.id,r]));for(const r of next.rows){const before=previous.get(r.id);if(before&&before.d===r.d&&before.time===r.time&&before.alarm===r.alarm&&Object.hasOwn(before,'notified'))r.notified=before.notified}o.put({local:old,remote:remoteValue,savedAt:Date.now()},backupKey(uid));o.put(next,1);o.put({version,value},stateKey(uid))};
      tx.oncomplete=()=>{applying=true;try{db=next;revision=next.rev;base={version,value};pref=clone(value.prefs);try{localStorage.moonWeather=JSON.stringify(pref)}catch{};if(Number.isInteger(pref.scene)&&scenes[pref.scene])choose(pref.scene,false);resetIdle();applyCal(value.gcal);if(trip&&!find(trip))trip=0;if(!box.open)draw();seen=canon(capture());resolve()}finally{applying=false}};tx.onabort=()=>reject(Error('MR_RETRY'));tx.onerror=()=>reject(tx.error||Error('기기 저장 실패'));
    })
  }
  function queue(force=false){if(!user||!opted()||applying||conflict&&!choice)return;if(!force&&seen===canon(capture()))return;pending=true;failed=false;clearTimeout(timer);timer=setTimeout(sync,750);status('기기 동기화 대기 중…')}
  function errorMsg(e){if(e?.code==='permission-denied')return '소유자 Google 계정 또는 권한을 확인해 줘.';if(e?.code==='resource-exhausted')return '무료 사용 한도 도달 · 기기에 계속 저장 중';if(e?.code==='unavailable'||!navigator.onLine)return '오프라인 · 기기에 저장 중';return '클라우드 동기화 보류 · 기기 기록은 유지돼.'}
  async function sync(){
    if(!user||!opted()||running||conflict&&!choice)return;if(busy||gRunning||box.open||!navigator.onLine){pending=true;if(!navigator.onLine){failed=true;status('오프라인 · 기기에 저장 중')}else timer=setTimeout(sync,1000);return;}
    const uid=user.uid,rev=revision,local=capture();if(!valid(local)){failed=true;pending=false;status('기기 기록 확인 필요 · 백업은 유지돼.');return}running=true;pending=false;failed=false;status('기기 동기화 중…');
    try{
      if(!base&&!(await readKey(migrationKey(uid))))await writeKeys([[migrationKey(uid),{local,savedAt:Date.now()}]]);
      const current=await remote(uid);if(!user||user.uid!==uid||!opted())return;
      if(current.version===null&&base?.version)throw Error('클라우드 초기화 감지');
      if(base?.version===current.version&&same(local,current.value)&&!dedupCalendar(local,local).count){seen=canon(local);status('기기 동기화 완료 · '+new Date().toTimeString().slice(0,5));return}
      const result=merge(base?.value,local,current.value,choice);
      if(result.conflicts.length&&!choice){await writeKeys([[backupKey(uid),{local,remote:current.value,savedAt:Date.now()}]]);conflict={count:result.conflicts.length,version:current.version};status('기기 간 수정 충돌 '+conflict.count+'건 · 설정에서 선택');return}
      if(conflict&&conflict.version!==current.version){conflict=null;choice='';throw Error('MR_RETRY')}
      const cleaned=dedupCalendar(result.value,local);result.value=cleaned.value;
      if(!valid(result.value))throw Error('병합 결과 확인 필요');
      if(revision!==rev||busy||box.open||gRunning||!same(capture(),local))throw Error('MR_RETRY');
      // Retain both originals before publishing and do not mutate live local state until a successful commit.
      await writeKeys([[backupKey(uid),{local,remote:current.value,savedAt:Date.now()}]]);
      if(cleaned.count)await writeKeys([[calendarBackupKey(uid),{local,remote:current.value,savedAt:Date.now(),duplicates:cleaned.count}]]);
      const version=same(result.value,current.value)?current.version:await publish(uid,result.value,current);
      if(!user||user.uid!==uid||!opted())return;
      if(revision!==rev||busy||box.open||gRunning||!same(capture(),local))throw Error('MR_RETRY');
      await applyLocal(uid,result.value,version,local,current.value,rev);conflict=null;choice='';status('기기 동기화 완료 · '+new Date().toTimeString().slice(0,5));
    }catch(e){if(e?.message==='MR_RETRY'){pending=true;timer=setTimeout(sync,1200)}else{failed=true;status(errorMsg(e));console.warn('MoonRoom cloud sync:',e?.code||e?.message)}}
    finally{running=false;waiting=false;if(pending&&!failed&&!conflict){clearTimeout(timer);timer=setTimeout(sync,1000)}else if(gReady())gQueue()}
  }
  function promptLogin(){if(!loaded||user||disabled()||prompted||!navigator.onLine)return;clearTimeout(promptTimer);if(box.open){promptTimer=setTimeout(promptLogin,500);return}prompted=true;window.mrCloudPanel()}
  async function session(u){if(off){off();off=null}user=u;base=undefined;cloudCal=undefined;seen='';conflict=null;choice='';waiting=false;if(!u){status(disabled()?'기기 동기화 꺼짐':'최초 Google 로그인 필요');promptLogin();if(gReady())gQueue();return}if(disabled()){status('기기 동기화 꺼짐');if(gReady())gQueue();return}localStorage.setItem(flag,'1');
    try{waiting=true;status('기기 동기화 준비 중…');base=await readKey(stateKey(u.uid));cloudCal=base?.value?.gcal;off=F.onSnapshot(headRef(u.uid),{includeMetadataChanges:false},s=>{if(!s.metadata.fromCache&&s.data()?.version!==base?.version)queue(true)},e=>{failed=true;waiting=false;status(errorMsg(e));if(gReady())gQueue()});queue(true)}catch(e){failed=true;waiting=false;status(errorMsg(e))}}
  async function boot(){if(started)return;started=true;waiting=opted();try{const [app,a,f]=await Promise.all([import(sdk+'firebase-app.js'),import(sdk+'firebase-auth.js'),import(sdk+'firebase-firestore.js')]);A=a;F=f;let instance=app.initializeApp(config,'moonroom-sync');auth=A.getAuth(instance);fs=F.getFirestore(instance);loaded=true;A.onAuthStateChanged(auth,session)}catch(e){waiting=false;failed=true;status('기기 동기화 연결 불가 · 기기 저장 유지');if(gReady())gQueue()}}
  async function login(){if(!loaded)return toast('동기화 준비 중이야. 잠시 후 다시 시도해 줘.');const previous=localStorage.getItem(flag);try{box.close();localStorage.setItem(flag,'1');const provider=new A.GoogleAuthProvider();provider.setCustomParameters({prompt:'select_account'});if(auth.currentUser)await session(auth.currentUser);else await A.signInWithPopup(auth,provider)}catch(e){if(previous==='0')localStorage.setItem(flag,'0');else if(previous===null)localStorage.removeItem(flag);else localStorage.setItem(flag,previous);waiting=false;status('Google 로그인 미완료 · 기기 기록은 그대로야.');toast('Google 로그인에 실패했어. 팝업을 허용하고 다시 시도해 줘.')}}
  async function logout(){if(running)return toast('동기화가 끝난 뒤 다시 시도해 줘.');if(!confirm('이 기기의 클라우드 연결만 해제할까? 기록은 삭제하지 않아.'))return;localStorage.setItem(flag,'0');clearTimeout(promptTimer);if(off){off();off=null}pending=false;waiting=false;clearTimeout(timer);await A.signOut(auth);box.close();status('기기 동기화 꺼짐');if(gReady())gQueue()}
  async function backup(){if(!user)return;const saved=await readKey(backupKey(user.uid)),original=await readKey(migrationKey(user.uid)),calendarDedup=await readKey(calendarBackupKey(user.uid));if(!saved&&!original&&!calendarDedup)return toast('아직 동기화 백업이 없어.');const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify({original,latest:saved,calendarDedup},null,2)],{type:'application/json'}));a.download='MoonRoom-sync-backup-'+today()+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000)}
  window.mrCloudBoot=boot;
  window.mrCloudChanged=()=>queue();
  window.mrCloudBlocksCalendar=()=>!!(opted()&&!failed&&!conflict&&(waiting||running||pending));
  window.mrCloudCalendarReady=()=>{if(cloudCal&&gc.calendar===cloudCal.calendar){applying=true;try{applyCal(cloudCal)}finally{applying=false}}queue()};
  window.mrCloudButton=()=>btn('<span data-mr-cloud>'+esc(msg)+'</span>','mrCloudPanel()','soft');
  window.mrCloudPanel=()=>modal(user&&opted()?'기기 동기화':'Google 계정 로그인','<p data-mr-cloud>'+esc(msg)+'</p><small>최초 한 번 같은 소유자 Google 계정으로 로그인하면 이 기기의 기존 기록을 백업한 뒤 자동 병합하고, 이후 PC와 모바일에서 자동으로 동기화해. Google 캘린더 비밀 연결키는 전송하지 않아. 달빛 방 전용 Firebase Spark 무료 프로젝트를 사용해.</small>'+(user&&opted()?btn('지금 동기화','box.close();mrCloudRetry()','row on')+btn('동기화 전 백업 받기','mrCloudBackup()','row')+(conflict?btn('충돌 기록 이 기기 우선 병합','mrCloudResolve(\'local\')','row')+btn('충돌 기록 클라우드 우선 병합','mrCloudResolve(\'remote\')','row'):'')+btn('이 기기 연결 해제','mrCloudLogout()','row'):btn('Google 계정으로 로그인','mrCloudLogin()','row on')+btn('나중에','box.close()','row'))+'<small>기존 개인 쇼핑리스트 연결은 별도로 유지돼. 무료 한도를 초과하면 클라우드 동기화만 중단돼.</small>');
  window.mrCloudLogin=login;window.mrCloudLogout=logout;window.mrCloudBackup=backup;window.mrCloudRetry=()=>{if(conflict)return toast('환경설정에서 충돌 해결 방법을 선택해 줘.');queue(true)};
  window.mrCloudResolve=p=>{if(!conflict||!confirm('충돌한 원본 두 버전은 백업한 뒤 선택한 기록을 우선 적용할까?'))return;choice=p;box.close();queue(true)};
  window.addEventListener('online',()=>{if(user)queue(true);else promptLogin()});document.addEventListener('visibilitychange',()=>{if(!document.hidden&&user&&!conflict)queue(true)});
  // Pure merge helpers are exercised in the local test harness; not exposed to the page.
})();
