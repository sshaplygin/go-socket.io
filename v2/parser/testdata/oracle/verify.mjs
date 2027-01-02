import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { Encoder, Decoder, protocol } from 'socket.io-parser';

assert.equal(protocol, 5);
const encoder = new Encoder();
const packets = [
 {type:0,nsp:'/'},
 {type:0,nsp:'/admin',data:{token:'秘密',nested:{roles:['reader']}}},
 {type:0,nsp:'/',data:{sid:'server-generated'}},
 {type:1,nsp:'/admin'},
 {type:2,nsp:'/',data:['message','Привет 🌍',null,42]},
 {type:2,nsp:'/unicode/世界',id:0,data:['join',{nested:[true,false]}]},
 {type:2,nsp:'/',data:[42,'numeric name']},
 {type:3,nsp:'/chat',id:9007199254740991,data:[]},
 {type:3,nsp:'/',id:8,data:[null,{receipt:1}]},
 {type:3,nsp:'/',id:9,data:[{code:'invalid_payload',message:'invalid'}]},
 {type:4,nsp:'/admin',data:{message:'denied',data:{code:403}}},
 {type:4,nsp:'/',data:'denied'},
 {type:2,nsp:'/bin',id:3,data:['file',Buffer.from([0,4,255]),{deep:[Buffer.alloc(0),Buffer.from('世界')]}]},
 {type:3,nsp:'/',id:5,data:[null,{result:Buffer.from([255,0])}]},
 {type:2,nsp:'/',data:['most',...Array(99).fill(0)]}, // 100 elements, the most that Node takes
];
function normalize(v) {
 if (Buffer.isBuffer(v)) return {$binary:v.toString('base64')};
 if (Array.isArray(v)) return v.map(normalize);
 if (v && typeof v === 'object') return Object.fromEntries(Object.entries(v).map(([k,x])=>[k,normalize(x)]));
 return v ?? null;
}
const requests = packets.map(p=>{const [envelope,...bins]=encoder.encode(p);return {envelope,attachments:bins.map(b=>b.toString('base64'))};});
const invalid = [
 {envelope:'7'}, {envelope:'0null'}, {envelope:'1{}'}, {envelope:'2[]'},
 {envelope:'2["connect"]'}, {envelope:'3{}'}, {envelope:'4[]'}, {envelope:'50-["x"]'},
 {envelope:'51-["x",{"_placeholder":true,"num":1}]',attachments:['AA==']},
 {envelope:'51-["x",{"_placeholder":true,"num":-1}]',attachments:['AA==']},
 {envelope:'2["x",'},
 {envelope:'2'}, {envelope:'3'}, {envelope:'4'},
 {envelope:'51-["x",{"_placeholder":true,"num":0.5}]',attachments:['AA==']},
];
const stricter = [
 {envelope:'51.0-["x",{"_placeholder":true,"num":0}]',attachments:['AA==']},
 {envelope:'39007199254740992[]'},
 {envelope:'0{bad'}, {envelope:'1garbage'}, // Node reads data that is not JSON as none
];
// Node refuses these by the limits of its parser, which Go does not have: 100 elements of an
// event or an acknowledgement, and, in a message with attachments, a value other than 0, null,
// false and "" inside more than 100 arrays and objects, the array of the message included.
// Node does not look inside a placeholder. why is the message of Node's error.
const placeholder='{"_placeholder":true,"num":0}';
const deep=(levels,leaf)=>'51-["x",'+placeholder+','+'['.repeat(levels-1)+leaf+']'.repeat(levels-1)+']';
const elements='invalid payload', depth='Maximum nesting depth exceeded';
const looser = [
 {envelope:'2'+JSON.stringify(['x',...Array(100).fill(0)]),why:elements},
 {envelope:'31'+JSON.stringify(Array(101).fill(0)),why:elements},
 {envelope:deep(102,''),attachments:['AA=='],limits:{MaxDepth:102},why:depth},
 {envelope:deep(101,'1'),attachments:['AA=='],limits:{MaxDepth:101},why:depth},
 {envelope:deep(101,placeholder),attachments:['AA=='],limits:{MaxDepth:102},why:depth}, // the placeholder is level 102
];
// Where that depth limit of Node ends: both take these with MaxDepth 101 in Go.
const deepest = [
 {envelope:deep(100,'1'),attachments:['AA=='],limits:{MaxDepth:101}},
 {envelope:deep(101,''),attachments:['AA=='],limits:{MaxDepth:101}},
 {envelope:deep(101,'0,null,false,""'),attachments:['AA=='],limits:{MaxDepth:101}},
 {envelope:deep(100,placeholder),attachments:['AA=='],limits:{MaxDepth:101}}, // the placeholder is level 101
];
const noComma = [{envelope:'0/admin'}, {envelope:'1/admin'}, {envelope:'0/'}, {envelope:'0/admin{"a":1}'}];
const limits = [
 {envelope:'2["é"]',limits:{MaxEventBytes:6}}, // 7 UTF-8 bytes
 {envelope:'51-["x"]',attachments:['AAE='],limits:{MaxEventBytes:9}},
 {envelope:'52-["x"]',attachments:['',''],limits:{MaxAttachments:1}},
 {envelope:'2["x",[]]',limits:{MaxDepth:1}},
 {envelope:'51-["x"]',attachments:[]},
 {envelope:'2["x"]',attachments:['']},
];
const goOrigins = [
 {packet:{type:0,namespace:'/go',data:{token:'go-origin'}},attachments:[],expected:{type:0,nsp:'/go',data:{token:'go-origin'}}},
 {packet:{type:2,namespace:'/',id:7,data:['go-event',{one:1},[2,3]]},attachments:[],expected:{type:2,nsp:'/',id:7,data:['go-event',{one:1},[2,3]]}},
 {packet:{type:3,namespace:'/go',id:42,data:[null,{_placeholder:true,num:0}]},attachments:['AP8='],expected:{type:3,nsp:'/go',id:42,data:[null,Buffer.from([0,255])]}},
];
const all=[...requests,...invalid,...stricter,...limits,...looser,...deepest,...noComma,...goOrigins];
const looserAt=requests.length+invalid.length+stricter.length+limits.length;
const proc=spawnSync('go',['run','./parser/testdata/oracle'],{cwd:fileURLToPath(new URL('../../..',import.meta.url)),input:JSON.stringify(all),encoding:'utf8',timeout:120000,maxBuffer:8<<20});
assert.equal(proc.status,0,proc.stderr || String(proc.error));
const results=JSON.parse(proc.stdout);assert.equal(results.length,all.length);
function decode(r) {
 const d=new Decoder({maxAttachments:64});let value;
 d.on('decoded',p=>{value=p;});
 try {d.add(r.envelope);for(const b of r.attachments??[])d.add(Buffer.from(b,'base64'));return value;} finally {d.destroy();}
}
for(let i=0;i<requests.length;i++) {
 const r=results[i];assert.equal(r.error,undefined,JSON.stringify(r));
 assert.equal(r.envelope,requests[i].envelope);assert.deepEqual(r.attachments,requests[i].attachments);
 assert.deepEqual(r.data,normalize(packets[i].data));
 const decoded=decode(r);assert.ok(decoded);assert.equal(decoded.type,packets[i].type);assert.equal(decoded.nsp,packets[i].nsp);assert.equal(decoded.id,packets[i].id);assert.deepEqual(normalize(decoded.data),normalize(packets[i].data));
}
for(let i=requests.length;i<looserAt;i++) assert.ok(results[i].error,JSON.stringify(all[i]));
for(const r of invalid) assert.throws(()=>decode(r),JSON.stringify(r));
// These are intentional policy differences, checked against the actual Node decoder.
for(const r of stricter) assert.ok(decode(r),JSON.stringify(r));
for (let i=0;i<looser.length;i++) {
 const r=results[looserAt+i];assert.equal(r.error,undefined,JSON.stringify(r));assert.equal(r.envelope,looser[i].envelope);assert.deepEqual(r.attachments,looser[i].attachments??[]);
 assert.throws(()=>decode(looser[i]),{message:looser[i].why},looser[i].envelope.slice(0,40));
}
for (let i=0;i<deepest.length;i++) {
 const r=results[looserAt+looser.length+i];assert.equal(r.error,undefined,JSON.stringify(r));assert.equal(r.envelope,deepest[i].envelope);assert.deepEqual(r.attachments,deepest[i].attachments);
 assert.ok(decode(deepest[i]),deepest[i].envelope.slice(-120));
}
// Go writes the comma that these leave out.
for (let i=0;i<noComma.length;i++) {
 const r=results[results.length-goOrigins.length-noComma.length+i];assert.equal(r.error,undefined);
 const {type,nsp}=decode(noComma[i]);assert.equal(r.envelope,encoder.encode({type,nsp})[0]);
}
for (let i=0;i<goOrigins.length;i++) {
 const r=results[results.length-goOrigins.length+i];assert.equal(r.error,undefined);
 const expected=goOrigins[i].expected;const decoded=decode(r);
 assert.equal(decoded.type,expected.type);assert.equal(decoded.nsp,expected.nsp);assert.equal(decoded.id,expected.id);
 assert.deepEqual(normalize(decoded.data),normalize(expected.data));
 const [envelope,...bins]=encoder.encode(expected);assert.equal(r.envelope,envelope);assert.deepEqual(r.attachments,bins.map(b=>b.toString('base64')));
}
console.log(`${goOrigins.length} Go-origin packets, ${requests.length} Node→Go→Node message groups, ${invalid.length} shared invalid cases, ${stricter.length} cases that only Go refuses, ${looser.length} that only Node refuses, ${deepest.length} at the depth limit of Node, ${limits.length} limit/count cases, ${noComma.length} namespaces without a comma: PASS`);
