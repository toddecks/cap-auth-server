'use strict';

module.exports = function hrMagicLink({supabase, findUser, rolesFor, consumeAttempt, render, from, apiKey, send = fetch}) {
  return async (req, res) => {
    res.set('Cache-Control', 'no-store');
    const email = String(req.body?.email || '').trim().toLowerCase();
    if (email.length > 254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
      return res.status(400).json({error: 'Enter a valid email address.'});
    }
    if (!consumeAttempt(req, 'hr:' + email)) {
      return res.status(429).json({error: 'Wait 15 minutes before requesting another link.'});
    }
    const unavailable = () => res.status(503).json({error: 'HR email sign-in is temporarily unavailable.'});
    if (!from || !apiKey) return unavailable();
    const accepted = () => res.json({ok:true});
    try {
      const user = await findUser(supabase, email);
      if (!user?.id || Date.parse(user.banned_until) > Date.now()) return accepted();
      const roles = await rolesFor(user.id);
      if (!roles.some(role => ['employee','hr','hr_admin','admin'].includes(role))) return accepted();

      const {data,error} = await supabase.auth.admin.generateLink({type:'magiclink',email});
      if (error || data?.user?.id !== user.id || !data?.properties?.hashed_token) return unavailable();
      // Only HR handles this callback. Keep the single-use value out of HTTP request logs.
      const url = new URL('https://hr.coilsteelprocessing.com/login.html?v=20261215-hr1');
      url.hash = new URLSearchParams({type:'magiclink',hr_token_hash:data.properties.hashed_token}).toString();
      const html = render('hr_magic_link', {magic_link:url.href, recipient_email:email});
      if (!html) return unavailable();
      const response = await send('https://api.resend.com/emails', {
        method:'POST',
        headers:{Authorization:'Bearer '+apiKey,'Content-Type':'application/json'},
        body:JSON.stringify({from,to:[email],subject:'Sign in to the CSP Employee Hub',html})
      });
      if (!response.ok) return unavailable();
      return accepted();
    } catch {
      console.error('HR magic link request failed');
      return unavailable();
    }
  };
};
