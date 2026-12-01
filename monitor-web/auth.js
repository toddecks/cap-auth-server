import { createClient } from "https://esm.sh/@supabase/supabase-js@2";

const SUPABASE_URL = "https://pxydsxadvmuffniluokk.supabase.co";
const SUPABASE_ANON_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InB4eWRzeGFkdm11ZmZuaWx1b2trIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NjUzNDc4NzIsImV4cCI6MjA4MDkyMzg3Mn0.pyR6evjkvXIItcBuf8qIXBYOtOZIZIaE_0NEVGShFrI";

const supabase = createClient(SUPABASE_URL, SUPABASE_ANON_KEY, {
  auth: {
    autoRefreshToken: true,
    detectSessionInUrl: false,
    persistSession: true,
    flowType: "implicit"
  }
});

export const getSupabase = () => supabase;

export const getSiteUrl = (path = "index.html") => {
  const cleanPath = String(path || "index.html").replace(/^\.?\//, "");
  if (window.location.protocol === "file:") {
    return new URL(cleanPath, window.location.href).toString();
  }
  return `${window.location.origin}/${cleanPath}`;
};

const waitForRestoredSession = (timeoutMs = 6000) => new Promise((resolve) => {
  let settled = false;
  let subscription = null;
  const finish = (session = null) => {
    if (settled) return;
    settled = true;
    if (subscription) {
      subscription.unsubscribe();
    }
    resolve(session);
  };

  const timer = window.setTimeout(() => finish(null), timeoutMs);
  const listener = supabase.auth.onAuthStateChange((_event, session) => {
    if (session?.user) {
      window.clearTimeout(timer);
      finish(session);
    }
  });
  subscription = listener?.data?.subscription || null;
});

export const getPersistentSession = async ({ timeoutMs = 6000 } = {}) => {
  const initial = await supabase.auth.getSession();
  if (initial.error) {
    console.warn("Initial session lookup failed:", initial.error);
  }
  if (initial.data?.session?.user) return initial.data.session;

  const restored = await waitForRestoredSession(timeoutMs);
  if (restored?.user) return restored;

  const refreshed = await supabase.auth.refreshSession().catch((error) => {
    console.warn("Session refresh failed:", error);
    return { data: null };
  });
  return refreshed?.data?.session || null;
};

export const loadRoles = async (userId) => {
  const { data, error } = await supabase
    .from("user_roles")
    .select("roles(name)")
    .eq("user_id", userId);

  if (error) throw error;
  return (Array.isArray(data) ? data : [])
    .map((row) => row?.roles?.name)
    .filter(Boolean);
};

export const requireHrAccess = async () => {
  const { data, error } = await supabase.auth.getSession();
  let session = data?.session || null;
  if (!error && !session?.user) {
    session = await waitForRestoredSession();
  }

  if (error || !session?.user) {
    window.location.replace(getSiteUrl("login.html"));
    return null;
  }

  const roles = await loadRoles(session.user.id);
  if (
    !roles.includes("employee")
    && !roles.includes("hr")
    && !roles.includes("hr_admin")
    && !roles.includes("admin")
  ) {
    window.location.replace(getSiteUrl("access-denied.html"));
    return null;
  }

  if (
    session.user.user_metadata?.force_password_change === true
    && !window.location.pathname.endsWith("/change-password.html")
  ) {
    window.location.replace(getSiteUrl("change-password.html"));
    return null;
  }

  return {
    session,
    user: session.user,
    roles
  };
};

export const requireAdminAccess = async () => {
  const access = await requireHrAccess();
  if (!access) return null;

  if (!access.roles.includes("admin") && !access.roles.includes("hr_admin")) {
    window.location.replace(getSiteUrl("access-denied.html"));
    return null;
  }

  return access;
};

export const getAccessToken = async () => {
  const { data, error } = await supabase.auth.getSession();
  if (error || !data?.session?.access_token) {
    throw new Error("Your session has expired. Sign in again.");
  }
  return data.session.access_token;
};

export const signOut = async () => {
  await supabase.auth.signOut({ scope: "local" }).catch(() => {});
  try {
    [window.localStorage, window.sessionStorage].forEach((storage) => {
      Object.keys(storage || {}).forEach((key) => {
        const normalizedKey = key.toLowerCase();
        if (normalizedKey.startsWith("sb-") || normalizedKey.includes("supabase")) {
          storage.removeItem(key);
        }
      });
    });
  } catch (error) {
    console.warn("Unable to clear stored auth session.", error);
  }
  window.location.replace(`${getSiteUrl("login.html")}?signed_out=1`);
};
