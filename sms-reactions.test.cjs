const{test}=require('node:test'),assert=require('node:assert/strict');
const{isReaction,incoming,ignoreWebhook}=require('./sms-reactions');
const instruction='Please pull around back and stay to the RIGHT. Once stopped in the drop-off line, unchain your load and open the trailer for unloading.';
test('all standard handset reactions and removals ignore quoted visit/release text',()=>{
 for(const verb of ['Liked','Loved','Disliked','Laughed at','Emphasized','Questioned','Reacted 👍 to','Reacted ❤️ to','Removed a like from','Removed a heart from','Removed 👍 from'])for(const [open,close]of [['“','”'],['"','"'],['«','»']]){
  const text=verb+' '+open+instruction+close;
  assert.equal(isReaction(text),true,text);assert.equal(require('./driver-visit-flow').visitType(text),null,text);assert.equal(require('./release-attempts').releaseFromMessage(text),'',text);
 }
 for(const text of ['Liked “Pick up 1338438”','\u200eLiked “Drop off”\u200e','Liked an image','Loved a photo','Questioned “Both\ncoils”'])assert.equal(isReaction(text),true,text);
});
test('real messages, corrections and attached photos remain actionable',()=>{
 for(const text of ['Pick up','Drop off coils','Both','1338438','I liked the directions. Pick up 1338438','Liked Logistics pickup 1338438','Liked “Drop off” but I am picking up now','Liked','👍'])assert.equal(isReaction(text),false,text);
 assert.equal(require('./driver-visit-flow').visitType('Drop off coils'),'dropoff');assert.equal(require('./driver-visit-flow').visitType('Pick up'),'pickup');
});
test('webhook reaction returns empty TwiML before any conversation or bot mutation, including retries',()=>{
 let effects=0;for(let i=0;i<3;i++){const res={status(n){assert.equal(n,200);return this},type(t){assert.equal(t,'text/xml');return this},send(body){assert.equal(body,'<Response></Response>');return this}};
 ignoreWebhook({body:{Body:'Liked “'+instruction+'”',NumMedia:'0'}},res,()=>effects++);}
 assert.equal(effects,0);
 for(const body of [{Body:'Drop off coils'},{Body:'Liked “'+instruction+'”',NumMedia:'1'}])ignoreWebhook({body},{},()=>effects++);
 assert.equal(effects,2);
});
test('stored driver reactions are excluded but staff messages stay intact',()=>{
 assert.equal(incoming({direction:'driver_to_shipping',body:'Liked “Pick up 1338438”'}),true);
 assert.equal(incoming({direction:'driver_to_shipping',body:'translated',original_body:'Liked “Drop off”'}),true);
 assert.equal(incoming({direction:'shipping_to_driver',body:'Liked “Drop off”'}),false);
 assert.equal(incoming({direction:'driver_to_shipping',body:'Drop off'}),false);
});
