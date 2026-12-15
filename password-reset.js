'use strict';

module.exports = function registerPasswordReset(app, {
  supabase, requireAdminAccess, findUser, consumeAttempt, render, from, apiKey, send = fetch
}) {
  function resetHandler(admin) {
    return async (req,res) => {
      res.set('Cache-Control','no-store');
      const email = String(req.body?.email || '').trim().toLowerCase();
      if (!admin && (email.length > 254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email))) {
        return res.status(400).json({error:'Enter a valid email address.'});
      }
      if (!consumeAttempt(req,'reset:'+(admin ? req.params.id : email))) {
        return res.status(429).json({error:'Wait 15 minutes before requesting another reset link.'});
      }
      const unavailable = () => res.status(503).json({error:'Unable to send a reset link. Please try again later.'});
      if (!from || !apiKey) return unavailable();
      try {
        let user;
        if (admin) {
          const result = await supabase.auth.admin.getUserById(req.params.id);
          if (result.error || !result.data?.user) return res.status(404).json({error:'Account unavailable.'});
          user = result.data.user;
        } else {
          user = await findUser(supabase,email);
        }
        if (!user?.email || Date.parse(user.banned_until)>Date.now()) {
          return admin ? res.status(404).json({error:'Account unavailable.'}) : res.json({success:true});
        }
        const {data,error} = await supabase.auth.admin.generateLink({type:'recovery',email:user.email});
        if (error || data?.user?.id !== user.id || !data?.properties?.hashed_token) return unavailable();
        const portal = req.body?.portal === 'hr' ? 'hr' : 'bi';
        const link = new URL('https://'+portal+'.coilsteelprocessing.com/reset-password.html?v=20261215-1');
        link.hash = new URLSearchParams({type:'recovery',token_hash:data.properties.hashed_token}).toString();
        const html = render('password_reset',{reset_link:link.href,recipient_email:user.email});
        if (!html) return unavailable();
        const result = await send('https://api.resend.com/emails',{
          method:'POST',headers:{Authorization:'Bearer '+apiKey,'Content-Type':'application/json'},
          body:JSON.stringify({from,to:[user.email],subject:'Reset your CSP password',html})
        });
        if (!result.ok) return unavailable();
        return res.json(admin ? {success:true,email:user.email} : {success:true});
      } catch {
        console.error('CSP password reset email failed');
        return unavailable();
      }
    };
  }
  app.post('/api/auth/password-reset',resetHandler(false));
  app.post('/api/users/:id/send-reset-email',requireAdminAccess,resetHandler(true));
};
