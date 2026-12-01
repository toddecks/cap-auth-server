// login.js
import { createClient } from "https://esm.sh/@supabase/supabase-js@2";

const SUPABASE_URL = "https://pxydsxadvmuffniluokk.supabase.co";
const SUPABASE_ANON_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InB4eWRzeGFkdm11ZmZuaWx1b2trIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NjUzNDc4NzIsImV4cCI6MjA4MDkyMzg3Mn0.pyR6evjkvXIItcBuf8qIXBYOtOZIZIaE_0NEVGShFrI";

const supabase = createClient(SUPABASE_URL, SUPABASE_ANON_KEY);

const getRedirectTarget = () => {
  const next = new URLSearchParams(window.location.search).get("next");
  if (!next || /^(https?:)?\/\//i.test(next)) return "index.html";
  return next.startsWith("/") ? next.slice(1) : next;
};

document.getElementById("loginForm").addEventListener("submit", async (e) => {
  e.preventDefault();

  const email = document.getElementById("email").value.trim();
  const password = document.getElementById("password").value.trim();

  // Validate
  if (!email || !password) {
    alert("Please enter both email and password.");
    return;
  }

  // Authenticate against Supabase Auth (passwords are hashed there)
  const { data: authData, error: authError } = await supabase.auth.signInWithPassword({
    email,
    password
  });

  const authUser = authData?.user || null;
  if (authError || !authUser) {
    console.log("Auth error:", authError);
    alert("Invalid email or password.");
    console.error("Login failed:", authError);
    return;
  }

  if (authUser.user_metadata?.force_password_change) {
    localStorage.setItem("cspForcedPasswordChange", "true");
    localStorage.setItem("cspForcedPasswordEmail", authUser.email?.toLowerCase() || email.toLowerCase());
    window.location.href = "change-password.html?forced=1";
    return;
  }

  // Fetch app user record
  const { data: user, error: userError } = await supabase
    .from("users")
    .select("*")
    .eq("id", authUser.id)
    .single();

  if (userError || !user) {
    console.error("User profile lookup failed:", userError);
    alert("Your account profile was not found. Contact your admin.");
    return;
  }

  console.log("✅ Logged in:", user.email);
  localStorage.setItem("cspUser", user.email.toLowerCase());
  console.log("Saved user to localStorage:", localStorage.getItem("cspUser"));

  // Fetch roles
  const { data: rolesData, error: rolesError } = await supabase
    .from("user_roles")
    .select("role_id, roles(name)")
    .eq("user_id", user.id);

  if (rolesError) {
    console.error("Role fetch failed:", rolesError);
    alert("Could not fetch user roles.");
    return;
  }

  const roleNames =
    rolesData?.map((r) => r.roles?.name).filter(Boolean) || [];

  if (roleNames.length === 0) {
    alert("No roles assigned. Contact your admin.");
    return;
  }

  console.log("User roles:", roleNames);

  try {
    const ipResponse = await fetch("https://api.ipify.org?format=json");
    const ipData = await ipResponse.json();
    const ipAddress = ipData.ip || null;
    const deviceInfo = navigator.userAgent;

    await supabase.from("user_activity").insert({
      user_email: user.email,
      ip_address: ipAddress,
      device_info: deviceInfo,
      activity_type: "login",
      created_at: new Date().toISOString()
    });
  } catch (activityError) {
    console.error("Failed to record user activity:", activityError);
  }

  // Save session info consistently for index.html
  localStorage.setItem("cspAuth", "true");
  localStorage.setItem("cspUser", user.email.toLowerCase());
  localStorage.setItem("cspUserEmail", user.email.toLowerCase());
  localStorage.setItem("supabaseUser", user.email.toLowerCase());
  localStorage.setItem("cspUserRoles", JSON.stringify(roleNames));

  console.log("✅ Stored user session:", {
    cspAuth: localStorage.getItem("cspAuth"),
    cspUser: localStorage.getItem("cspUser"),
    cspUserEmail: localStorage.getItem("cspUserEmail"),
    supabaseUser: localStorage.getItem("supabaseUser"),
    cspUserRoles: localStorage.getItem("cspUserRoles")
  });

  console.log("Roles saved. Redirecting user:", user.email);

  console.log("Final localStorage check:", {
    cspAuth: localStorage.getItem("cspAuth"),
    cspUser: localStorage.getItem("cspUser"),
    cspUserEmail: localStorage.getItem("cspUserEmail"),
    cspUserRoles: localStorage.getItem("cspUserRoles")
  });

  // Redirect to requested page, or dashboard by default.
  window.location.href = roleNames.includes("operating_monitor") && !roleNames.includes("admin") ? "monitor.html" : getRedirectTarget();
});
