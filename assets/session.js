/* Pillar GTM session: whose desk the visitor is looking from. This is a view, not a sign-in: nobody logs in, and every
   screen is open to every role. A role changes the home screen, the questions offered and which leads come first. */
const KEY = 'pillar-role', DEFAULT = 'gtm';
let catalog = null, role = null, loading = null; const subs = new Set();
const stored = () => { try { return new URLSearchParams(location.search).get('role') || localStorage.getItem(KEY); } catch { return null; } };
const shape = r => ({ ...r, level: 'team', co: null, org: 'pillar' });
export const Session = {
  ready: () => (loading ||= fetch(new URL('../data/agent/catalog.json', import.meta.url), { cache: 'no-cache' }).then(r => r.json()).then(c => { catalog = c; role = shape(c.roles.find(r => r.id === stored()) || c.roles.find(r => r.id === DEFAULT)); return Session; })),
  catalog: () => catalog,
  role: () => role || { id: DEFAULT, title: 'GTM lead', level: 'team', co: null, org: 'pillar' },
  roles: () => (catalog ? catalog.roles.map(shape) : []),
  setRole(id) {
    const r = catalog && catalog.roles.find(x => x.id === id); if (!r) return false;
    role = shape(r); try { localStorage.setItem(KEY, id); } catch { /* private mode: the choice lasts for this page */ }
    subs.forEach(f => f(role, 'role')); return true;
  },
  onChange(f) { subs.add(f); return () => subs.delete(f); },
};
