'use strict';
// Carriers can deliver a handset reaction as SMS text containing the entire
// original message. Never parse the quoted content as new driver instructions.
const quoted=String.raw`(?:"[\s\S]+"|“[\s\S]+”|«[\s\S]+»|„[\s\S]+“)`;
const target=String.raw`(?:${quoted}|(?:an?|the) (?:image|photo|video|audio message|attachment|message))`;
const action=String.raw`(?:Liked|Loved|Disliked|Laughed at|Emphasized|Questioned|Reacted\s+\S{1,16}\s+to|Removed\s+(?:(?:a|an|the)\s+)?(?:like|heart|love|dislike|laugh|emphasis|question mark|\S{1,16})\s+from)`;
const notice=new RegExp(String.raw`^${action}\s+${target}[.!]?$`,'iu');
function isReaction(text){return notice.test(String(text||'').replace(/[\u200e\u200f\u202a-\u202e\u2066-\u2069]/g,'').trim());}
function incoming(message){return message?.direction==='driver_to_shipping'&&(isReaction(message.original_body)||isReaction(message.body));}
function ignoreWebhook(req,res,next){
 // An actual MMS attachment must continue through the normal intake path.
 if(Number(req.body?.NumMedia||0)===0&&isReaction(req.body?.Body))return res.status(200).type('text/xml').send('<Response></Response>');
 return next();
}
module.exports={isReaction,incoming,ignoreWebhook};
