/* EVCNX: connects the pages to Supabase with the same small database API the pages
   were written for (collection/doc/get/set/update/delete/onSnapshot), so the page code
   stays the same. Data lives in one table, public.docs (coll, id, data jsonb).
   window.EV_SITE = 'customer' (anyone, no sign-in) or 'staff' (sign-in required). */
(function () {
  const C = window.EV_CONFIG || {};
  const SITE = window.EV_SITE || 'customer';
  const ok = C.url && C.key && !/YOUR_/.test(C.url + C.key) && window.supabase;
  const sb = ok ? window.supabase.createClient(C.url, C.key, window.EV_AREA === 'partner' ? { auth: { storageKey: 'ev-partner' } } : SITE === 'staff' ? {} : { auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false, storageKey: 'ev-cust' } }) : null;
  window.EV_SB = sb;

  const LS = {
    get(k) { try { return JSON.parse(localStorage.getItem(k) || 'null') } catch (e) { return null } },
    set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)) } catch (e) {} }
  };
  const rid = () => (crypto.randomUUID ? crypto.randomUUID().replace(/-/g, '').slice(0, 20) : Math.random().toString(36).slice(2) + Date.now().toString(36));
  const err = e => { const x = new Error(e && e.message || 'Error'); x.code = (e && (e.code === '42501' || /row-level security|permission/i.test(e.message || ''))) ? 'permission_denied' : (e && e.code) || 'unknown'; return x };
  const split = p => { const a = String(p).split('/'); return { coll: a.slice(0, -1).join('/'), id: a[a.length - 1] } };
  const snapOf = rows => ({ metadata: { fromCache: false }, size: rows.length, empty: !rows.length, docs: rows.map(r => ({ id: r.id, exists: true, data: () => r.data || {} })) });
  const docSnap = r => ({ id: r && r.id, exists: !!r, metadata: { fromCache: false }, data: () => (r && r.data) || undefined });

  /* realtime: one channel, listeners per collection */
  const L = {}; let chan = null;
  const fire = c => { (L[c] || []).forEach(f => f()); };
  function listen(coll, fn) {
    (L[coll] = L[coll] || new Set()).add(fn);
    if (!chan && sb) {
      chan = sb.channel('docs-all').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, p => {
        const c = (p.new && p.new.coll) || (p.old && p.old.coll);
        if (c) fire(c); else Object.keys(L).forEach(fire);
      }).subscribe();
      setInterval(() => Object.keys(L).forEach(fire), 60000); /* safety refresh */
      document.addEventListener('visibilitychange', () => { if (!document.hidden) Object.keys(L).forEach(fire) });
    }
    return () => L[coll].delete(fn);
  }
  const debounce = f => { let t; return () => { clearTimeout(t); t = setTimeout(f, 120) } };

  function query(coll, opt) {
    const q = {
      orderBy(f, dir) { return query(coll, { ...opt, order: [f, dir] }) },
      limit(n) { return query(coll, { ...opt, limit: n }) },
      where() { return q },
      async get() {
        let r = sb.from('docs').select('id,data').eq('coll', coll);
        if (opt.order) r = r.order('data->>' + opt.order[0], { ascending: opt.order[1] !== 'desc' });
        r = r.limit(opt.limit || 5000);
        const { data, error } = await r; if (error) throw err(error); return snapOf(data || []);
      },
      onSnapshot(cb, onErr) {
        const run = debounce(() => q.get().then(cb, e => onErr && onErr(e)));
        run(); return listen(coll, run);
      },
      doc(id) { return docRef(coll + '/' + (id || rid())) }
    };
    return q;
  }

  /* a customer (not signed in) sends requests; reading one back needs its id and phone */
  const anonReq = coll => SITE === 'customer' && coll === 'requests';

  function docRef(path) {
    const { coll, id } = split(path);
    const d = {
      id, path,
      async get() {
        if (anonReq(coll)) {
          const m = LS.get('ev-req'); if (!m) return docSnap(null);
          const { data, error } = await sb.rpc('get_request', { rid: m.id, ph: m.phone });
          if (error) throw err(error); return docSnap(data ? { id: m.id, data } : null);
        }
        const { data, error } = await sb.from('docs').select('id,data').eq('coll', coll).eq('id', id).maybeSingle();
        if (error) throw err(error); return docSnap(data);
      },
      async set(v) {
        if (anonReq(coll)) {
          const nid = rid(); const { error } = await sb.from('docs').insert({ coll, id: nid, data: v });
          if (error) throw err(error); LS.set('ev-req', { id: nid, phone: v.phone || '' }); fire(coll); return;
        }
        const { error } = coll === 'logs' ? await sb.from('docs').insert({ coll, id, data: v }) : await sb.from('docs').upsert({ coll, id, data: v }); if (error) throw err(error); fire(coll);
      },
      async update(v) {
        const { data, error } = await sb.rpc('doc_patch', { c: coll, i: id, patch: v });
        if (error) throw err(error); if (data === false) throw err({ message: 'Not found' }); fire(coll);
      },
      async delete() { const { error } = await sb.from('docs').delete().eq('coll', coll).eq('id', id); if (error) throw err(error); fire(coll); },
      onSnapshot(cb, onErr) {
        const run = debounce(() => d.get().then(cb, e => onErr && onErr(e)));
        run(); const off = listen(coll, run);
        const iv = anonReq(coll) ? setInterval(run, 30000) : null;
        return () => { off(); iv && clearInterval(iv) };
      }
    };
    return d;
  }
  const db = { collection: c => query(c, {}), doc: docRef };

  /* sign-in for staff pages */
  let session = null;
  /* one language choice for every page (localStorage evcnx-lang) */
  const lang = () => { try { return localStorage.getItem('evcnx-lang') || 'th' } catch (e) { return 'th' } };
  const LO = {"เจ้าของรถร่วม": "ເຈົ້າຂອງລົດຮ່ວມ", "เจ้าของร้านต้องอนุมัติและผูกรถของคุณก่อน จึงจะเห็นข้อมูล": "ເຈົ້າຂອງຮ້ານຕ້ອງອະນຸມັດ ແລະ ຜູກລົດຂອງທ່ານກ່ອນ", "เจ้าของรถร่วม (partner)": "ເຈົ້າຂອງລົດຮ່ວມ (partner)", "ทีมงาน": "ທີມງານ", "เข้าสู่ระบบด้วยอีเมลและรหัสของคุณ": "ເຂົ້າລະບົບດ້ວຍອີເມວ ແລະ ລະຫັດຂອງທ່ານ", "ชื่อเล่น / ชื่อที่ทีมเห็น": "ຊື່ຫຼິ້ນ / ຊື່ທີ່ທີມເຫັນ", "ตำแหน่งงานของคุณ": "ຕຳແໜ່ງວຽກຂອງທ່ານ", "— เลือกตำแหน่ง —": "— ເລືອກຕຳແໜ່ງ —", "แอดมิน": "ແອັດມິນ", "ทีมขาย (ฟรีแลนซ์)": "ທີມຂາຍ (ຟຣີແລນ)", "คนขับ / ส่ง-รับรถ": "ຄົນຂັບ / ສົ່ງ-ຮັບລົດ", "บัญชี": "ບັນຊີ", "การตลาด": "ການຕະຫຼາດ", "เจ้าของร้านต้องกดอนุมัติก่อน จึงจะเข้าใช้งานตามตำแหน่งได้": "ເຈົ້າຂອງຮ້ານຕ້ອງອະນຸມັດກ່ອນ ຈຶ່ງໃຊ້ງານຕາມຕຳແໜ່ງໄດ້", "อีเมล": "ອີເມວ", "รหัสผ่าน (อย่างน้อย 6 ตัว)": "ລະຫັດຜ່ານ (ຢ່າງໜ້ອຍ 6 ຕົວ)", "ดูรหัส": "ເບິ່ງລະຫັດ", "ซ่อน": "ເຊື່ອງ", "เข้าสู่ระบบ": "ເຂົ້າລະບົບ", "ยังไม่มีบัญชี? สร้างรหัสของฉัน": "ຍັງບໍ່ມີບັນຊີ? ສ້າງລະຫັດຂອງຂ້ອຍ", "ลืมรหัสผ่าน": "ລືມລະຫັດຜ່ານ", "สร้างบัญชี": "ສ້າງບັນຊີ", "มีบัญชีแล้ว? เข้าสู่ระบบ": "ມີບັນຊີແລ້ວ? ເຂົ້າລະບົບ", "ใส่อีเมลก่อน": "ໃສ່ອີເມວກ່ອນ", "ส่งลิงก์ตั้งรหัสใหม่ไปที่อีเมลแล้ว": "ສົ່ງລິ້ງຕັ້ງລະຫັດໃໝ່ໄປທີ່ອີເມວແລ້ວ", "เลือกตำแหน่งงานก่อน": "ເລືອກຕຳແໜ່ງວຽກກ່ອນ", "สร้างบัญชีแล้ว เปิดอีเมลเพื่อยืนยัน แล้วกลับมาเข้าสู่ระบบ": "ສ້າງບັນຊີແລ້ວ ເປີດອີເມວເພື່ອຢືນຢັນ ແລ້ວກັບມາເຂົ້າລະບົບ", "ตั้งรหัสผ่านใหม่ (อย่างน้อย 6 ตัว)": "ຕັ້ງລະຫັດຜ່ານໃໝ່ (ຢ່າງໜ້ອຍ 6 ຕົວ)", "ตั้งรหัสใหม่แล้ว": "ຕັ້ງລະຫັດໃໝ່ແລ້ວ"};
  const T = (th, en) => (lang() === 'en' ? en : lang() === 'lo' ? (LO[th] || th) : th);
  function thai(m) {
    m = String(m || ''); if (lang() === 'en') return m;
    if (lang() === 'lo') {
      const r = [[/only request this after|rate limit/i, 'ລໍຖ້າຈັກໜ້ອຍ ແລ້ວລອງໃໝ່'], [/invalid login credentials/i, 'ອີເມວ ຫຼື ລະຫັດຜ່ານບໍ່ຖືກຕ້ອງ'], [/email not confirmed/i, 'ຍັງບໍ່ໄດ້ຢືນຢັນອີເມວ ເປີດອີເມວ ແລ້ວກົດລິ້ງຢືນຢັນກ່ອນ'], [/already registered|already been registered|already exists/i, 'ອີເມວນີ້ມີບັນຊີແລ້ວ'], [/password should be at least|weak password/i, 'ລະຫັດຜ່ານສັ້ນເກີນໄປ ໃຊ້ຢ່າງໜ້ອຍ 6 ຕົວ'], [/invalid format|invalid email|validate email/i, 'ຮູບແບບອີເມວບໍ່ຖືກຕ້ອງ'], [/signups not allowed|signup.*disabled/i, 'ຕອນນີ້ປິດການສະໝັກໃໝ່ ຕິດຕໍ່ເຈົ້າຂອງຮ້ານ'], [/fetch|network/i, 'ເຊື່ອມຕໍ່ອິນເຕີເນັດບໍ່ໄດ້ ລອງໃໝ່']].find(x => x[0].test(m));
      return r ? r[1] : m;
    }
    let x;
    if ((x = m.match(/only request this after (\d+) seconds?/i))) return `เพื่อความปลอดภัย รอ ${x[1]} วินาทีแล้วกดใหม่อีกครั้ง`;
    if (/rate limit/i.test(m)) return 'ส่งอีเมลบ่อยเกินไป ระบบให้ส่งได้ไม่กี่ครั้งต่อชั่วโมง รอสักพักแล้วลองใหม่';
    if (/invalid login credentials/i.test(m)) return 'อีเมลหรือรหัสผ่านไม่ถูกต้อง';
    if (/email not confirmed/i.test(m)) return 'ยังไม่ได้ยืนยันอีเมล เปิดอีเมลแล้วกดลิงก์ยืนยันก่อน';
    if (/already registered|already been registered|already exists/i.test(m)) return 'อีเมลนี้มีบัญชีแล้ว กด "มีบัญชีแล้ว? เข้าสู่ระบบ"';
    if (/password should be at least|weak password/i.test(m)) return 'รหัสผ่านสั้นเกินไป ใช้อย่างน้อย 6 ตัว';
    if (/invalid format|invalid email|validate email/i.test(m)) return 'รูปแบบอีเมลไม่ถูกต้อง';
    if (/signups not allowed|signup.*disabled/i.test(m)) return 'ตอนนี้ปิดการสมัครใหม่อยู่ ติดต่อเจ้าของร้าน';
    if (/fetch|network/i.test(m)) return 'เชื่อมต่ออินเทอร์เน็ตไม่ได้ ลองใหม่อีกครั้ง';
    return m;
  }
  function loginBox() {
    return new Promise(done => {
      const w = document.createElement('div');
      w.id = 'evLogin';
      w.innerHTML = `<style>#evLogin,#evLogin *{color-scheme:light}#evLogin{position:fixed;inset:0;z-index:50;background:#0b0d0c;display:grid;place-items:center;padding:20px;font:16px/1.5 "Noto Sans Thai","Noto Sans Lao",system-ui,sans-serif;overflow:auto}
#evLogin form{background:#fff;color:#0e1220;border-radius:24px;padding:26px 22px;width:100%;max-width:380px;box-shadow:0 20px 60px rgba(0,0,0,.25)}
#evLogin h1{font:700 26px "Prompt","Noto Sans Thai",sans-serif;margin:8px 0 2px}#evLogin p{color:#5c6478;margin:0 0 14px;font-size:15px}
#evLogin label{display:block;font-size:14px;font-weight:600;color:#5c6478;margin:12px 0 5px}
#evLogin input{width:100%;box-sizing:border-box;font:inherit;min-height:48px;padding:10px 14px;border-radius:14px;border:1.5px solid #e2e6ef;background:#f3f5fa;color:#0e1220;-webkit-text-fill-color:#0e1220;caret-color:#0b0d0c}
#evLogin input::placeholder{color:#8a91a3;-webkit-text-fill-color:#8a91a3}#evLogin input:focus{outline:3px solid #7ed957;border-color:#0b0d0c;background:#fff}
#evLogin input:-webkit-autofill,#evLogin input:-webkit-autofill:focus{-webkit-box-shadow:0 0 0 40px #eef2ff inset;-webkit-text-fill-color:#0e1220}
#evLogin .pw{position:relative}#evLogin .pw input{padding-right:64px}#evLogin .pw button{position:absolute;right:6px;top:6px;width:auto;min-height:36px;margin:0;padding:0 10px;background:#e4e9ff;color:#0b0d0c;font-size:13px;border-radius:10px}
#evLogin button{width:100%;justify-content:center;margin-top:16px;min-height:50px;border:0;border-radius:14px;background:#0b0d0c;color:#fff;font:600 16px inherit;cursor:pointer}
#evLogin .alt{background:#f3f5fa;color:#0e1220;margin-top:10px}#evLogin .msg{min-height:22px;margin-top:10px;font-size:14px;color:#c4202a}
#evLogin i{width:max-content;padding:10px 16px;border-radius:14px;background:#000;display:grid;place-items:center}</style>
<form><select id="evLang" aria-label="Language" style="float:right;font:inherit;font-size:14px;padding:6px 8px;border-radius:10px;border:1.5px solid #e2e6ef;background:#f3f5fa;color:#0e1220"><option value="th">ไทย</option><option value="lo">ລາວ</option><option value="en">English</option></select><i><img src="logo-wide.png" alt="EVCNX Vientiane" height="40"></i>
<h1>EVCNX ${window.EV_AREA === 'partner' ? T('เจ้าของรถร่วม', 'Partner') : T('ทีมงาน', 'Team')}</h1><p id="evLT">${T('เข้าสู่ระบบด้วยอีเมลและรหัสของคุณ', 'Sign in with your email and password')}</p>
<div id="evNameW" hidden><label for="evName">${T('ชื่อเล่น / ชื่อที่ทีมเห็น', 'Your name')}</label><input id="evName" autocomplete="name"><label for="evRole">${T('ตำแหน่งงานของคุณ', 'Your job')}</label><select id="evRole" style="width:100%;min-height:48px;font:inherit;padding:10px 14px;border-radius:14px;border:1.5px solid #e2e6ef;background:#f3f5fa;color:#0e1220"><option value="">${T('— เลือกตำแหน่ง —', '— choose —')}</option><option value="admin">${T('แอดมิน', 'Admin')}</option><option value="sales">${T('ทีมขาย (ฟรีแลนซ์)', 'Sales (freelance)')}</option><option value="driver">${T('คนขับ / ส่ง-รับรถ', 'Driver')}</option><option value="account">${T('บัญชี', 'Accounts')}</option><option value="marketing">${T('การตลาด', 'Marketing')}</option><option value="partner">${T('เจ้าของรถร่วม (partner)', 'Car partner')}</option></select><p style="margin:6px 0 0;font-size:13px">${T('เจ้าของร้านต้องกดอนุมัติก่อน จึงจะเข้าใช้งานตามตำแหน่งได้', 'The owner approves your job before you can use it')}</p></div>
<label for="evEmail">${T('อีเมล', 'Email')}</label><input id="evEmail" type="email" autocomplete="email" required>
<label for="evPass">${T('รหัสผ่าน (อย่างน้อย 6 ตัว)', 'Password (6+ characters)')}</label><div class="pw"><input id="evPass" type="password" autocomplete="current-password" minlength="6" required><button type="button" id="evEye">${T('ดูรหัส', 'Show')}</button></div>
<button type="submit" id="evGo">${T('เข้าสู่ระบบ', 'Sign in')}</button><button type="button" class="alt" id="evSw">${T('ยังไม่มีบัญชี? สร้างรหัสของฉัน', 'No account? Create mine')}</button>
<button type="button" class="alt" id="evFg">${T('ลืมรหัสผ่าน', 'Forgot password')}</button><div class="msg" id="evMsg" role="status"></div></form>`;
      document.body.appendChild(w);
      if (window.EV_AREA === 'partner') { const s = w.querySelector('#evRole'); s.value = 'partner'; s.hidden = true; s.style.display = 'none'; s.previousElementSibling.style.display = 'none'; s.nextElementSibling.textContent = T('เจ้าของร้านต้องอนุมัติและผูกรถของคุณก่อน จึงจะเห็นข้อมูล', 'The owner approves you and links your cars before you see anything') }
      let up = false; const $ = i => w.querySelector('#' + i), msg = (m, ok) => { $('evMsg').textContent = ok ? m : thai(m); $('evMsg').style.color = ok ? '#0b7a43' : '#c4202a' };
      $('evLang').value = lang(); $('evLang').onchange = () => { try { localStorage.setItem('evcnx-lang', $('evLang').value) } catch (e) {} location.reload() };
      $('evEye').onclick = () => { const p = $('evPass'), h = p.type === 'password'; p.type = h ? 'text' : 'password'; $('evEye').textContent = h ? T('ซ่อน', 'Hide') : T('ดูรหัส', 'Show') };
      $('evSw').onclick = () => { up = !up; $('evNameW').hidden = !up; if (/sales\.html/.test(location.pathname) && !$('evRole').value) $('evRole').value = 'sales'; if (/partner\.html/.test(location.pathname) && !$('evRole').value) $('evRole').value = 'partner'; $('evGo').textContent = up ? T('สร้างบัญชี', 'Create account') : T('เข้าสู่ระบบ', 'Sign in'); $('evSw').textContent = up ? T('มีบัญชีแล้ว? เข้าสู่ระบบ', 'Have an account? Sign in') : T('ยังไม่มีบัญชี? สร้างรหัสของฉัน', 'No account? Create mine'); $('evPass').autocomplete = up ? 'new-password' : 'current-password'; msg('') };
      $('evFg').onclick = async () => { const e = $('evEmail').value.trim(); if (!e) return msg(T('ใส่อีเมลก่อน', 'Enter your email first'));
        const { error } = await sb.auth.resetPasswordForEmail(e, { redirectTo: location.href.split('#')[0] }); msg(error ? error.message : T('ส่งลิงก์ตั้งรหัสใหม่ไปที่อีเมลแล้ว', 'Reset link sent to your email'), !error) };
      w.querySelector('form').onsubmit = async e => {
        e.preventDefault(); $('evGo').disabled = true; msg('');
        const email = $('evEmail').value.trim(), password = $('evPass').value;
        if (up && !$('evRole').value) { $('evGo').disabled = false; return msg(T('เลือกตำแหน่งงานก่อน', 'Choose your job first')) }
        const r = up ? await sb.auth.signUp({ email, password, options: { emailRedirectTo: location.href.split('#')[0].split('?')[0], data: { name: $('evName').value.trim(), wantRole: $('evRole').value } } }) : await sb.auth.signInWithPassword({ email, password });
        $('evGo').disabled = false;
        if (r.error) return msg(r.error.message);
        if (!r.data.session) return msg(T('สร้างบัญชีแล้ว เปิดอีเมลเพื่อยืนยัน แล้วกลับมาเข้าสู่ระบบ', 'Account created. Confirm from your email, then sign in'), 1);
        session = r.data.session; w.remove(); done();
      };
    });
  }
  async function ensureSession() {
    if (SITE !== 'staff') return;
    const { data } = await sb.auth.getSession(); session = data.session;
    if (!session) await loginBox();
    sb.auth.onAuthStateChange((ev, s) => { if (ev === 'SIGNED_OUT') location.reload(); if (ev === 'PASSWORD_RECOVERY') { const np = window.prompt(T('ตั้งรหัสผ่านใหม่ (อย่างน้อย 6 ตัว)', 'New password (6+ characters)')); if (np) sb.auth.updateUser({ password: np }).then(r => alert(r.error ? r.error.message : T('ตั้งรหัสใหม่แล้ว', 'Password updated'))) } if (s) session = s });
  }
  window.EV_SIGNOUT = () => sb && sb.auth.signOut();

  const user = {
    async id() {
      if (!session && SITE === 'staff') { try { const { data } = await sb.auth.getSession(); session = data.session } catch (e) {} }
      if (!session && SITE === 'staff') { try { const { data } = await sb.auth.getUser(); if (data && data.user) session = { user: data.user } } catch (e) {} }
      if (!session && SITE === 'staff') { await loginBox() }
      if (SITE === 'staff') return session ? session.user.id : null;
      return session ? session.user.id : (LS.get('ev-anon') || (LS.set('ev-anon', rid()), LS.get('ev-anon')))
    },
    want() { return (session && session.user && session.user.user_metadata && session.user.user_metadata.wantRole) || '' },
    async profiles(ids) {
      const out = {}; if (!session) { return out }
      const { data } = await sb.from('docs').select('id,data').eq('coll', 'team').in('id', ids);
      (data || []).forEach(r => out[r.id] = { name: (r.data && r.data.name) || '' });
      ids.forEach(i => { if (!out[i] && i === session.user.id) out[i] = { name: (session.user.user_metadata && session.user.user_metadata.name) || session.user.email.split('@')[0] } });
      return out;
    }
  };

  let ready = null;
  const boot = () => ready || (ready = (async () => { if (!sb) return false; await ensureSession(); return true })());
  window.claude = {
    async use(name) {
      if (!(await boot())) return null;
      if (name === 'db') return db;
      if (name === 'user') return user;
      return null;
    }
  };
})();
