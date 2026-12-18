#!/usr/bin/env python3
"""
SyncOS - Interactive OS Concurrency Visualizer (Producer-Consumer, bounded buffer)
Operating Systems II - 2026/2027 - Home Work

* Python 3.8+, standard library only (no pip install).
* Logic: real threads + real threading.Semaphore (mutex, empty, full).
* Interface: served by this program and opened in your browser.
Run:  python main.py        (add --no-browser to skip opening the browser)
"""
import inspect, json, re, sys, threading, time, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# =====================================================================
# 1. SYNCHRONIZATION CORE (semaphores + threads)
# =====================================================================
class Sem:
    """Counting semaphore: a real threading.Semaphore + a mirrored value for display."""
    def __init__(self, name, n):
        self.name, self.value = name, n
        self._s, self._l = threading.Semaphore(n), threading.Lock()

    def try_acquire(self, timeout=None):
        ok = self._s.acquire(blocking=False) if timeout is None else self._s.acquire(timeout=timeout)
        if ok:
            with self._l: self.value -= 1
        return ok

    def release(self):
        with self._l: self.value += 1
        self._s.release()


class Stop(Exception):
    pass


class Sim:
    STEP = 0.3  # visual pause between atomic operations (running mode only)

    def __init__(self, c):
        self.c, self.lock, self.stop = c, threading.RLock(), threading.Event()
        self.running, self.permits, self.speed = False, threading.Semaphore(0), c['speed']
        self.acc, self.tp = 0.0, 0.0
        self.mutex, self.empty, self.full = Sem('mutex', 1), Sem('empty', c['cap']), Sem('full', 0)
        self.slots = [{'item': None, 'ver': 0} for _ in range(c['cap'])]
        self.inp = self.outp = 0
        self.holder = None
        self.events, self.eid, self.nxt, self.made, self.used = [], 0, 1, 0, 0
        self.procs = {}
        for k, n, d in (('P', c['np'], c['pd']), ('C', c['nc'], c['cd'])):
            for i in range(n):
                self.procs['%s%d' % (k, i + 1)] = dict(kind=k, state='Ready', msg='Ready for next operation',
                                                      count=0, item=None, delay=d, wait=None)
        self.log('SYS', 'Simulation initialized. All semaphores are ready.')
        for n, p in self.procs.items():
            fn = self.producer_loop if p['kind'] == 'P' else self.consumer_loop
            threading.Thread(target=self.run, args=(fn, n), daemon=True).start()

    # ---- helpers -----------------------------------------------------
    def simtime(self):
        return self.acc + (time.time() - self.tp if self.running else 0)

    def log(self, proc, text):
        with self.lock:
            self.eid += 1
            self.events.append(dict(id=self.eid, t=round(self.simtime(), 1), p=proc, m=text))
            del self.events[:-300]

    def set(self, me, state, msg, **kw):
        with self.lock:
            self.procs[me].update(state=state, msg=msg, wait=None)
            self.procs[me].update(kw)

    def run(self, fn, me):
        try: fn(me)
        except Stop: pass

    def gate(self):
        """Run mode: pass freely. Pause mode: block until the user presses Step."""
        while not self.stop.is_set():
            if self.running or self.permits.acquire(timeout=0.05): return
        raise Stop()

    def nap(self, sec):
        end = time.time() + sec / self.speed
        while self.running and not self.stop.is_set() and time.time() < end:
            time.sleep(0.02)

    # ---- semaphore operations ---------------------------------------
    def P(self, me, sem):  # wait(sem)
        if sem.try_acquire():
            self.log(me, 'wait(%s) passed -> %s = %d' % (sem.name, sem.name, sem.value))
        else:
            self.set(me, 'Waiting', 'Waiting on ' + sem.name, wait=sem.name)
            self.log(me, 'wait(%s): value is 0 -> process BLOCKED' % sem.name)
            while not sem.try_acquire(0.05):
                if self.stop.is_set(): raise Stop()
            self.log(me, 'woken up, %s acquired' % sem.name)
        if sem is self.mutex: self.holder = me
        self.set(me, 'Running', 'wait(%s) done' % sem.name)
        self.nap(self.STEP)

    def V(self, me, sem):  # signal(sem)
        if sem is self.mutex: self.holder = None
        sem.release()
        self.log(me, 'signal(%s) -> %s = %d' % (sem.name, sem.name, sem.value))
        self.set(me, 'Running', 'signal(%s) done' % sem.name)
        self.nap(self.STEP)

    # ---- critical section (buffer access) ----------------------------
    def put(self, me, item):
        with self.lock:
            i = self.inp
            self.slots[i]['item'] = item; self.slots[i]['ver'] += 1
            self.inp = (i + 1) % len(self.slots)
            self.made += 1; self.procs[me]['count'] += 1
        self.log(me, 'CRITICAL SECTION: added item #%d to slot %02d' % (item, i))
        self.set(me, 'Running', 'Writing item #%d to slot %02d' % (item, i))
        self.nap(self.STEP)

    def take(self, me):
        with self.lock:
            i = self.outp
            item = self.slots[i]['item']
            self.slots[i]['item'] = None; self.slots[i]['ver'] += 1
            self.outp = (i + 1) % len(self.slots)
            self.used += 1; self.procs[me]['count'] += 1
        self.log(me, 'CRITICAL SECTION: removed item #%d from slot %02d' % (item, i))
        self.set(me, 'Running', 'Reading item #%d from slot %02d' % (item, i), item=item)
        self.nap(self.STEP)
        return item

    # ---- the two process bodies -------------------------------------
    def producer_loop(self, me):
        while True:
            self.gate()
            with self.lock:
                item = self.nxt; self.nxt += 1
            self.set(me, 'Running', 'Creating item #%d' % item, item=item)
            self.nap(self.procs[me]['delay'])
            self.gate(); self.P(me, self.empty)      # wait(empty)  : free slot
            self.gate(); self.P(me, self.mutex)      # wait(mutex)  : enter critical section
            self.gate(); self.put(me, item)          # buffer.append(item)
            self.gate(); self.V(me, self.mutex)      # signal(mutex): leave critical section
            self.gate(); self.V(me, self.full)       # signal(full) : one more item
            self.set(me, 'Running', 'Item #%d delivered' % item, item=None)

    def consumer_loop(self, me):
        while True:
            self.gate(); self.P(me, self.full)       # wait(full)   : an item is available
            self.gate(); self.P(me, self.mutex)      # wait(mutex)  : enter critical section
            self.gate(); item = self.take(me)        # item = buffer.pop(0)
            self.gate(); self.V(me, self.mutex)      # signal(mutex): leave critical section
            self.gate(); self.V(me, self.empty)      # signal(empty): one more free slot
            self.gate()
            self.set(me, 'Running', 'Processing item #%d' % item, item=item)
            self.nap(self.procs[me]['delay'])
            self.set(me, 'Running', 'Finished item #%d' % item, item=None)

    # ---- controls ---------------------------------------------------
    def play(self):
        with self.lock:
            if self.running: return
            while self.permits.acquire(blocking=False): pass
            self.tp, self.running = time.time(), True
        self.log('SYS', 'Simulation running')

    def pause(self):
        with self.lock:
            if not self.running: return
            self.acc += time.time() - self.tp; self.running = False
        self.log('SYS', 'Simulation paused')

    def step(self):
        if self.running: self.pause()
        self.acc += self.STEP
        self.permits.release()  # lets exactly ONE atomic operation (of any process) execute

    def snapshot(self):
        with self.lock:
            return dict(
                running=self.running, t=round(self.simtime(), 1), speed=self.speed,
                cfg=dict(self.c), procs={n: dict(p) for n, p in self.procs.items()},
                slots=[dict(s) for s in self.slots], inp=self.inp, outp=self.outp,
                sem=dict(mutex=self.mutex.value, empty=self.empty.value, full=self.full.value),
                holder=self.holder, made=self.made, used=self.used,
                occ=sum(1 for s in self.slots if s['item'] is not None), events=self.events[-80:])


CFG = dict(np=2, nc=2, cap=5, pd=1.5, cd=2.0, speed=1.0)
SIM, GL = Sim(CFG), threading.Lock()


def clamp(v, a, b): return max(a, min(b, v))


def new_sim(**kw):
    """Start a fresh simulation (needed when thread counts / capacity change)."""
    global SIM
    with GL:
        SIM.stop.set(); SIM.running = False
        for k, lo, hi in (('np', 1, 5), ('nc', 1, 5), ('cap', 1, 10), ('pd', .2, 10), ('cd', .2, 10), ('speed', .25, 8)):
            if k in kw: kw[k] = clamp(type(CFG[k])(kw[k]), lo, hi)
        CFG.update(kw)
        SIM = Sim(dict(CFG))


# =====================================================================
# 2. CHATBOT (offline, rule-based natural-language understanding)
# =====================================================================
AR = re.compile('[\u0600-\u06FF]')
SLOW = {'slow', 'slower', 'slowly', 'xslow', 'decelerate', 'ralentis', 'ralentir', 'ralenti', 'ابطي', 'ابطا', 'بطي', 'بطء'}
FAST = {'fast', 'faster', 'quicker', 'quick', 'xfast', 'accelerate', 'accelere', 'accelerer', 'سرع', 'اسرع', 'عجل'}
ALLW = {'all', 'both', 'everything', 'everyone', 'الكل', 'الجميع', 'كلا', 'كلاهما', 'tous', 'tout'}
PRODS, CONSS = ('producer', 'producteur', 'منتج'), ('consumer', 'consommateur', 'مستهلك')
PLAYW = {'play', 'start', 'run', 'resume', 'continue', 'go', 'begin', 'شغل', 'ابدا', 'تشغيل', 'استئناف', 'كمل', 'واصل', 'demarre', 'demarrer', 'lance', 'commence'}
PAUSEW = {'pause', 'stop', 'halt', 'freeze', 'وقف', 'اوقف', 'ايقاف', 'توقف', 'قف', 'بوز', 'arrete', 'arreter'}
STEPW = {'step', 'next', 'خطوه', 'suivant', 'pas'}
RESETW = {'reset', 'restart', 'اعاده', 'اعد', 'ريست', 'reinitialiser', 'recommence'}
ADDW = {'add', 'create', 'spawn', 'new', 'اضف', 'زد', 'اضافه', 'انشي', 'ضيف', 'ajoute', 'ajouter'}
REMW = {'remove', 'delete', 'kill', 'احذف', 'ازل', 'شيل', 'حذف', 'supprime', 'supprimer', 'enleve'}
QWORDS = {'how', 'what', 'why', 'when', 'explain', 'كيف', 'لماذا', 'ما', 'ماذا', 'اشرح', 'pourquoi', 'comment', 'quoi', 'ليش', 'شرح'}


def norm(s):
    s = re.sub('[\u064b-\u0652\u0640]', '', s.lower())
    s = s.translate(str.maketrans('أإآىئؤة٠١٢٣٤٥٦٧٨٩', 'اااييوه0123456789'))
    s = re.sub(r'(increase|raise|boost|improve)\s+(the\s+)?speed(\s+of)?', ' xfast ', s)
    s = re.sub(r'(decrease|reduce|lower|cut)\s+(the\s+)?speed(\s+of)?', ' xslow ', s)
    s = re.sub(r'speed\s+up|go\s+faster', ' xfast ', s)
    s = re.sub(r'slow\s+down', ' xslow ', s)
    s = re.sub(r'(زد|زيد|ارفع)\s+(من\s+)?(ال)?سرعه', ' xfast ', s)
    s = re.sub(r'(قلل|خفف|انقص|اخفض)\s+(من\s+)?(ال)?سرعه', ' xslow ', s)
    return s


def kind(t):
    c = {t}
    if len(t) > 3 and t[0] in 'وف': c.add(t[1:])
    for x in c:
        if x in SLOW: return 'S'
        if x in FAST: return 'F'
        if x in ALLW: return 'A'
        if re.fullmatch(r'[pc]\d', x): return x.upper()
        if any(w in x for w in PRODS): return 'P'
        if any(w in x for w in CONSS): return 'C'
    return None


def has(tokens, words):
    return any(t in words or (len(t) > 3 and t[0] in 'وف' and t[1:] in words) for t in tokens)


def clauses(ev):
    out, cur = [], {'v': None, 't': []}
    for j, k in enumerate(ev):
        if k in 'SF':
            if cur['v']: out.append(cur); cur = {'v': None, 't': []}
            cur['v'] = k
        else:
            if cur['v'] and cur['t'] and any(x in 'SF' for x in ev[j + 1:]):
                out.append(cur); cur = {'v': None, 't': []}
            cur['t'].append(k)
    out.append(cur)
    return [c for c in out if c['v']]


def names_for(kinds):
    sim, res = SIM, set()
    for k in (kinds or ['A']):
        if k == 'A': res |= set(sim.procs)
        elif k in 'PC' and len(k) == 1: res |= {n for n in sim.procs if n[0] == k}
        elif k in sim.procs: res.add(k)
    return sorted(res)


def sync_cfg():
    for g, key in (('P', 'pd'), ('C', 'cd')):
        d = {round(p['delay'], 3) for n, p in SIM.procs.items() if n[0] == g}
        if len(d) == 1: CFG[key] = SIM.c[key] = d.pop()


def chat(msg):
    ar = bool(AR.search(msg))
    T = lambda en, a: a if ar else en
    s = norm(msg)
    tk = re.findall(r'\w+', s)
    sim = SIM
    ev = [kind(t) for t in tk]; ev = [k for k in ev if k]
    isq = bool(tk) and tk[0] in QWORDS
    nums = [float(x) for x in re.findall(r'\d+(?:\.\d+)?', s)]
    grp = [k for k in ev if k in ('P', 'C') or k in sim.procs]

    # --- 1) speed commands: "slow down the producers and speed up the consumers"
    cls = clauses(ev)
    if cls and not isq:
        f = 2.0 if re.search(r'much|lot|very|extreme|جدا|كثير|beaucoup|tres', s) else 1.5
        rep = []
        for c in cls:
            for n in names_for(c['t']):
                p = sim.procs[n]; old = p['delay']
                p['delay'] = round(clamp(old * f if c['v'] == 'S' else old / f, 0.2, 10), 2)
                rep.append('%s: %.2fs → %.2fs' % (n, old, p['delay']))
        sync_cfg()
        return T('Done. New work delay per cycle (lower = faster):\n', 'تم. زمن العمل الجديد لكل دورة (الأقل = الأسرع):\n') + '\n'.join(rep), True

    # --- 2) simulation controls
    if not isq and len(tk) <= 6:
        if has(tk, RESETW): new_sim(); return T('Simulation reset.', 'تمت إعادة تشغيل المحاكاة من الصفر.'), True
        if has(tk, STEPW): sim.step(); return T('One step executed.', 'تم تنفيذ خطوة واحدة.'), True
        if has(tk, PAUSEW): sim.pause(); return T('Paused.', 'تم الإيقاف المؤقت.'), True
        if has(tk, PLAYW): sim.play(); return T('Running.', 'المحاكاة تعمل الآن.'), True

    # --- 3) configuration commands
    if not isq:
        if nums and re.search(r'buffer|capacity|size|slots?|مخزن|سعه|حجم|taille|capacit', s):
            new_sim(cap=int(nums[0])); return T('Buffer capacity set to %d (fresh simulation).' % CFG['cap'], 'تم ضبط حجم المخزن إلى %d (محاكاة جديدة).' % CFG['cap']), True
        if nums and re.search(r'delay|second|\bsec\b|ثانيه|ثواني|ثانيتين|interval|delai|seconde', s):
            for n in names_for(grp):
                sim.procs[n]['delay'] = round(clamp(nums[0], 0.2, 10), 2)
            sync_cfg()
            return T('Delay set to %.2fs for %s.' % (clamp(nums[0], .2, 10), ', '.join(names_for(grp))), 'تم ضبط الزمن إلى %.2f ثانية لـ %s.' % (clamp(nums[0], .2, 10), ', '.join(names_for(grp)))), True
        if nums and not grp and re.search(r'speed|سرعه|vitesse', s):
            v = clamp(nums[0], .25, 8); sim.speed = CFG['speed'] = v
            return T('Global speed set to %gx.' % v, 'تم ضبط السرعة العامة إلى %gx.' % v), True
        g = [k for k in grp if len(k) == 1]
        if g and (nums or has(tk, ADDW) or has(tk, REMW)):
            key = 'np' if g[0] == 'P' else 'nc'
            v = int(nums[0]) if nums else CFG[key] + (1 if has(tk, ADDW) else -1)
            new_sim(**{key: v})
            return T('%s count is now %d (fresh simulation).' % ('Producer' if key == 'np' else 'Consumer', CFG[key]),
                     'عدد %s أصبح %d (محاكاة جديدة).' % ('المنتجين' if key == 'np' else 'المستهلكين', CFG[key])), True

    # --- 4) questions about the simulation (dynamic)
    if re.search(r'waiting|blocked|stuck|انتظار|ينتظر|منتظر|عالق|يتوقف|متوقف|attend|bloqu', s):
        with sim.lock:
            w = [(n, p['wait']) for n, p in sim.procs.items() if p['state'] == 'Waiting']
            if not w: return T('Nobody is waiting right now: every process is running or ready.', 'لا توجد عملية منتظرة الآن: كل العمليات تعمل أو جاهزة.'), False
            out = []
            for n, r in w:
                if r == 'full': out.append(T('%s waits on full: the buffer has no item (full = 0). It resumes when a producer executes signal(full).', '%s ينتظر على full: لا توجد عناصر في المخزن (full = 0). يستأنف عندما ينفذ منتج signal(full).') % n)
                elif r == 'empty': out.append(T('%s waits on empty: the buffer is full (empty = 0). It resumes when a consumer executes signal(empty).', '%s ينتظر على empty: المخزن ممتلئ (empty = 0). يستأنف عندما ينفذ مستهلك signal(empty).') % n)
                else: out.append(T('%s waits on mutex: %s is inside the critical section.', '%s ينتظر على mutex: %s داخل القسم الحرج.') % (n, sim.holder))
            return '\n'.join(out), False
    if re.search(r'status|happening|current state|حاله|ماذا يحدث|الوضع الحالي|etat', s):
        d = sim.snapshot()
        return T('%s. Buffer %d/%d, produced %d, consumed %d. Semaphores: mutex=%d, empty=%d, full=%d.',
                 '%s. المخزن %d/%d، أُنتج %d، استُهلك %d. الـ semaphores: mutex=%d, empty=%d, full=%d.') % (
            T('Running', 'تعمل') if d['running'] else T('Paused', 'متوقفة'), d['occ'], len(d['slots']), d['made'], d['used'],
            d['sem']['mutex'], d['sem']['empty'], d['sem']['full']), False

    # --- 5) concept questions (knowledge base)
    KB = [
        (r'deadlock|interblocage|جمود|انسداد', 'Deadlock: processes wait for each other forever. Here it is avoided by the order wait(empty/full) THEN wait(mutex). If a producer took mutex first and then blocked on empty, no consumer could ever enter to free a slot.', 'الجمود (Deadlock): عمليات تنتظر بعضها للأبد. نتجنبه بالترتيب: wait(empty/full) ثم wait(mutex). لو أخذ المنتج mutex أولًا ثم انتظر على empty فلن يستطيع أي مستهلك الدخول لتحرير خانة.'),
        (r'race|course critique|تسابق|سباق', 'A race condition happens when several processes modify shared data at the same time and the result depends on timing. Here mutex makes buffer access mutually exclusive, so it cannot happen.', 'حالة التسابق (Race condition): عدة عمليات تعدّل بيانات مشتركة في نفس الوقت فتتوقف النتيجة على التوقيت. هنا يمنعها mutex لأن الوصول للمخزن يصبح حصريًا.'),
        (r'overflow|underflow|débord|فيض|طفح|امتلاء', 'Overflow (writing into a full buffer) is prevented by empty; underflow (reading from an empty buffer) is prevented by full.', 'تجاوز الامتلاء (Overflow) يمنعه empty، ونقص العناصر (Underflow: القراءة من مخزن فارغ) يمنعه full.'),
        (r'\bwait\b|signal|\bp\(|\bv\(|acquire|release', 'wait(S) (P/down): if S > 0 then S = S - 1, otherwise the process blocks. signal(S) (V/up): S = S + 1 and wakes a blocked process if any. Both are atomic.', 'wait(S) (P/down): إذا S > 0 تنقص S بواحد وإلا تُحجب العملية. signal(S) (V/up): تزيد S بواحد وتوقظ عملية محجوبة إن وجدت. كلتاهما ذرّية (atomic).'),
        (r'three|\b3\b|semaphores|الثلاث|سيمافور|سيمفور|sémaphore', 'mutex = 1: mutual exclusion on the buffer. empty = N: number of free slots (producers wait when 0). full = 0: number of items (consumers wait when 0).', 'mutex = 1: استبعاد متبادل على المخزن. empty = N: عدد الخانات الفارغة (ينتظر المنتج عندما تكون 0). full = 0: عدد العناصر (ينتظر المستهلك عندما تكون 0).'),
        (r'mutex|mutual|exclusion|استبعاد|حصري|اقصاء', 'mutex starts at 1. A process does wait(mutex) before touching the buffer and signal(mutex) after, so only one process is in the critical section at a time.', 'يبدأ mutex بالقيمة 1. تنفذ العملية wait(mutex) قبل لمس المخزن وsignal(mutex) بعده، فتوجد عملية واحدة فقط في القسم الحرج.'),
        (r'critical|critique|حرج', 'The critical section is the code that accesses the shared resource (here: adding or removing an item in the buffer). Only one process may execute it at a time.', 'القسم الحرج هو الجزء من الكود الذي يصل إلى المورد المشترك (هنا: إضافة أو إزالة عنصر من المخزن). يجب أن تنفذه عملية واحدة فقط في كل لحظة.'),
        (r'shared|resource|buffer|مشترك|مورد|مخزن|tampon|ressource', 'The shared resource is the bounded buffer (fixed number of slots) used by all producers and consumers. Access must be synchronized to keep it consistent.', 'المورد المشترك هو المخزن المحدود (عدد ثابت من الخانات) الذي يستخدمه كل المنتجين والمستهلكين. يجب مزامنة الوصول إليه ليبقى متسقًا.'),
        (r'producer.*consumer|producteur|منتج|مستهلك', 'Producer-Consumer: producers create items and put them in a bounded buffer; consumers remove and process them. Semaphores make producers wait when it is full and consumers wait when it is empty.', 'مسألة المنتج والمستهلك: المنتجون يصنعون عناصر ويضعونها في مخزن محدود والمستهلكون يأخذونها ويعالجونها. تجعل الـ semaphores المنتج ينتظر عند الامتلاء والمستهلك عند الفراغ.'),
        (r'synchroni|تزامن|مزامنه', 'Process synchronization coordinates concurrent processes so they access shared resources in a correct, predictable order (no race conditions, no overflow/underflow, no deadlock).', 'مزامنة العمليات هي تنسيق العمليات المتزامنة لتصل إلى الموارد المشتركة بترتيب صحيح (بلا race condition ولا overflow/underflow ولا deadlock).'),
        (r'color|colour|green|yellow|couleur|لون|اخضر|اصفر', 'Green = Running, yellow = Waiting (blocked on a semaphore), gray = Ready (not started). A green frame + "in critical section" marks the mutex holder.', 'الأخضر = يعمل (Running)، الأصفر = منتظر (Waiting: محجوب على semaphore)، الرمادي = جاهز (Ready). الإطار الأخضر مع "in critical section" يعني أنها تمسك mutex.'),
    ]
    for rx, en, a in KB:
        if re.search(rx, s): return T(en, a), False
    return T('I can explain: critical section, shared resource, semaphores (mutex/empty/full), wait/signal, race condition, deadlock, overflow/underflow. I can also control the simulation, e.g. "Slow down the producers and speed up the consumers", "pause", "step", "set buffer size to 8", "add a consumer", "set producer delay to 3".',
             'أستطيع شرح: القسم الحرج، المورد المشترك، الـ semaphores، wait/signal، race condition، deadlock، overflow/underflow. وأستطيع التحكم بالمحاكاة، مثل: "أبطئ المنتجين وسرّع المستهلكين"، "أوقف"، "خطوة"، "اجعل حجم المخزن 8"، "أضف مستهلكا"، "اجعل زمن المنتج 3 ثواني".'), False


# =====================================================================
# 3. WEB SERVER
# =====================================================================
def source_code():
    parts = [Sim.P, Sim.V, Sim.producer_loop, Sim.consumer_loop]
    return '\n'.join(inspect.cleandoc('\n' + inspect.getsource(f)) + '\n' for f in parts)


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def out(self, body, ctype='application/json'):
        b = body.encode('utf-8') if isinstance(body, str) else body
        self.send_response(200); self.send_header('Content-Type', ctype + '; charset=utf-8')
        self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)

    def do_GET(self):
        if self.path.startswith('/api/state'): self.out(json.dumps(SIM.snapshot()))
        elif self.path.startswith('/api/code'): self.out(json.dumps(dict(code=source_code())))
        else: self.out(PAGE, 'text/html')

    def do_POST(self):
        try: d = json.loads(self.rfile.read(int(self.headers.get('Content-Length', 0))) or b'{}')
        except Exception: d = {}
        r = {}
        if self.path == '/api/control':
            a = d.get('a')
            if a == 'reset': new_sim()
            else: getattr(SIM, a)() if a in ('play', 'pause', 'step') else None
        elif self.path == '/api/config':
            if 'speed' in d: SIM.speed = CFG['speed'] = clamp(float(d['speed']), .25, 8)
            kw = {k: d[k] for k in ('np', 'nc', 'cap', 'pd', 'cd') if k in d}
            if kw: new_sim(**kw)
        elif self.path == '/api/chat':
            reply, changed = chat(str(d.get('msg', ''))[:300])
            r = dict(reply=reply, changed=changed)
        self.out(json.dumps(r))


def main():
    for port in range(8000, 8030):
        try: srv = ThreadingHTTPServer(('127.0.0.1', port), H); break
        except OSError: continue
    else:
        sys.exit('No free port between 8000 and 8029.')
    srv.daemon_threads = True
    url = 'http://127.0.0.1:%d' % port
    print('SyncOS running at', url, '(Ctrl+C to quit)')
    if '--no-browser' not in sys.argv: threading.Timer(0.8, webbrowser.open, (url,)).start()
    try: srv.serve_forever()
    except KeyboardInterrupt: print('\nBye.')


# =====================================================================
# 4. USER INTERFACE (HTML/CSS/JS served by the program)
# =====================================================================
PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SyncOS - Producer-Consumer Lab</title><style>
:root{--bg:#f5f6fb;--ink:#13152b;--mut:#6a6f8e;--line:#e5e7f2;--pri:#4f52c9;--pb:#eceefe;--g:#16895a;--gb:#dff5ea;--y:#a56a00;--yb:#fdf1cd;--gr:#6f7591;--grb:#eceef5}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 Inter,"Segoe UI",system-ui,sans-serif}
.app{display:flex;min-height:100vh}.side{width:72px;background:#fff;border-right:1px solid var(--line);display:flex;flex-direction:column;align-items:center;padding:18px 0;gap:10px;position:sticky;top:0;height:100vh}
.logo{width:42px;height:42px;border-radius:12px;background:var(--pri);color:#fff;display:grid;place-items:center;margin-bottom:14px}
.nb{width:44px;height:44px;border-radius:12px;border:0;background:none;color:var(--mut);cursor:pointer;display:grid;place-items:center}.nb.on{background:var(--pb);color:var(--pri)}.nb:hover{background:var(--pb)}
.main{flex:1;min-width:0;padding:24px 34px 40px}svg{width:20px;height:20px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.top{display:flex;justify-content:space-between;align-items:center}.brand{font-size:26px;font-weight:700;letter-spacing:-.5px}.sub{color:var(--mut);font-size:12px;letter-spacing:.14em;margin-left:14px}
.eb{margin-top:38px;color:var(--pri);font-size:12px;font-weight:700;letter-spacing:.16em}h1{margin:6px 0 4px;font-size:44px;letter-spacing:-1.5px;line-height:1.1}.lead{color:var(--mut);margin:0 0 18px;font-size:15px}
.tabs{display:flex;gap:26px;border-bottom:1px solid var(--line);margin-bottom:22px}.tab{background:none;border:0;padding:10px 2px;font:inherit;font-weight:600;color:var(--mut);cursor:pointer;border-bottom:2px solid transparent;margin-bottom:-1px}.tab.on{color:var(--ink);border-color:var(--pri)}
.grid{display:grid;grid-template-columns:minmax(0,1fr) 360px;gap:22px;align-items:start}.card{background:#fff;border:1px solid var(--line);border-radius:18px;box-shadow:0 1px 2px rgba(20,22,60,.04)}
.hd{padding:16px 22px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;align-items:center}.hd b{font-size:16px}.hd small{color:var(--mut);margin-left:6px}
.ctl{display:flex;gap:10px;align-items:center;padding:16px 22px;border-bottom:1px solid var(--line);flex-wrap:wrap}
.btn{border:1px solid var(--line);background:#fff;border-radius:11px;padding:9px 16px;font:inherit;font-weight:600;cursor:pointer;display:inline-flex;gap:7px;align-items:center;color:var(--ink)}.btn:hover{background:var(--pb)}.btn.p{background:var(--pri);color:#fff;border-color:var(--pri)}.btn.p:hover{background:#4144b3}.btn:disabled{opacity:.45;cursor:default}
select{border:1px solid var(--line);border-radius:10px;padding:7px 10px;font:inherit;background:#fff}.sp{flex:1}.st{font-weight:600;display:flex;gap:6px;align-items:center}.dot{width:8px;height:8px;border-radius:50%;background:var(--y)}.st.run .dot{background:#22c55e;box-shadow:0 0 0 4px #22c55e33}
.sim{padding:22px}.cols{display:grid;grid-template-columns:1fr 70px 1fr;gap:10px}.lbl{font-size:12px;font-weight:700;letter-spacing:.14em;color:var(--mut);margin-bottom:10px;display:flex;justify-content:space-between}
.pc{border:1.5px solid var(--line);border-radius:14px;padding:12px 14px;margin-bottom:10px;background:#fff;transition:.25s}.pc.running{border-color:#8fd6b3;background:#f4fcf8}.pc.waiting{border-color:#f0cf74;background:#fffaea}.pc.cs{box-shadow:0 0 0 3px #22c55e44}
.ph{display:flex;align-items:center;gap:10px}.ci{width:34px;height:34px;border-radius:10px;background:var(--pb);color:var(--pri);display:grid;place-items:center}.ph b{font-size:16px;flex:1}
.pill{font-size:12px;font-weight:700;padding:2px 10px;border-radius:99px;background:var(--grb);color:var(--gr)}.pill.running{background:var(--gb);color:var(--g)}.pill.waiting{background:var(--yb);color:var(--y)}
.pm{color:var(--mut);font-size:12.5px;margin:6px 0 2px;min-height:19px}.pn{display:flex;justify-content:space-between;align-items:center;color:var(--mut);font-size:12.5px}.chip{background:var(--pb);color:var(--pri);border-radius:8px;padding:1px 9px;font-weight:700}
.csb{margin-top:6px;font-size:11.5px;font-weight:700;color:var(--g)}.mid{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:6px;color:var(--mut);font-size:11px;text-align:center}.mid svg{width:26px;height:26px}.mid.held{color:var(--y)}
.buf{margin-top:14px;border-top:1px solid var(--line);padding-top:16px}.slots{display:grid;gap:10px;margin:6px 0 4px}.slw{text-align:center}.sl{height:62px;border-radius:12px;border:1.5px dashed #d3d6e6;background:#f8f9fd;display:grid;place-items:center;font-weight:700;font-size:16px;color:#fff;transition:.2s}
.sl.f{background:var(--pri);border:1.5px solid var(--pri)}.sl.pop{animation:pop .55s ease}.sl.gone{animation:gone .5s ease}@keyframes pop{0%{transform:scale(.3) translateY(-22px);opacity:0}60%{transform:scale(1.12)}100%{transform:none;opacity:1}}@keyframes gone{0%{background:#f59e0b;transform:scale(1.1)}100%{transform:none}}
.ix{font:11px ui-monospace,Consolas,monospace;color:var(--mut);margin-top:4px}.ptr{font-size:10.5px;font-weight:700;color:var(--pri)}.ptr.o{color:#b45309}.note{display:flex;justify-content:space-between;color:var(--mut);font-size:12px;margin-top:8px}
.sems{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:14px}.sem{border:1px solid var(--line);border-radius:14px;padding:12px 14px;display:flex;justify-content:space-between;align-items:center}.sem b{font:600 15px ui-monospace,Consolas,monospace}.sem small{display:block;color:var(--mut);font-size:11.5px}.sem i{font:700 30px/1 Inter,sans-serif;font-style:normal}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:14px}.stat{border:1px solid var(--line);border-radius:14px;padding:12px 16px}.stat small{color:var(--mut)}.stat b{display:block;font-size:30px;line-height:1.2}
.foot{display:flex;justify-content:space-between;color:var(--mut);font-size:12px;margin-top:14px;gap:10px}.ok{color:var(--g);font-weight:600}
.log{margin-top:22px}.log table{width:100%;border-collapse:collapse;font-size:13px}.log th{text-align:left;color:var(--mut);font-size:11px;letter-spacing:.1em;padding:8px 22px;background:#fafbfe}.log td{padding:7px 22px;border-top:1px solid var(--line)}.log .t{font:12px ui-monospace,Consolas,monospace;color:var(--mut);width:80px}.log .pp{width:90px;font-weight:700}.lw{max-height:300px;overflow:auto}
.chat{display:flex;flex-direction:column;height:calc(100vh - 60px);position:sticky;top:20px;min-height:520px}.msgs{flex:1;overflow:auto;padding:16px;display:flex;flex-direction:column;gap:10px}
.m{max-width:92%;padding:10px 13px;border-radius:14px;white-space:pre-wrap;font-size:13.5px}.m.b{background:var(--pb);align-self:flex-start}.m.u{background:var(--pri);color:#fff;align-self:flex-end}
.try{padding:0 16px 8px}.try small{letter-spacing:.14em;font-size:11px;color:var(--mut);font-weight:700}.sg{display:block;width:100%;text-align:left;margin-top:7px;border:1px solid var(--line);background:#fff;border-radius:11px;padding:8px 12px;font:inherit;font-size:13px;cursor:pointer}.sg:hover{background:var(--pb)}
.inp{display:flex;gap:8px;padding:12px 16px;border-top:1px solid var(--line)}.inp input{flex:1;border:1px solid var(--line);border-radius:11px;padding:9px 12px;font:inherit}
.pg{padding:26px}.cc{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;margin:16px 0}.cc div{border:1px solid var(--line);border-radius:14px;padding:16px}.cc h3{margin:6px 0}.cc p{margin:0;color:var(--mut)}
pre{background:#14162b;color:#e6e8ff;padding:16px;border-radius:14px;overflow:auto;font:12.5px/1.6 ui-monospace,Consolas,monospace}.two{display:grid;grid-template-columns:1fr 1fr;gap:14px}.two pre{margin:0}.nt{background:var(--gb);color:#14532d;border-radius:12px;padding:12px 16px;margin:16px 0}
.mo{position:fixed;inset:0;background:#0007;display:none;place-items:center;z-index:9}.mo.on{display:grid}.md{background:#fff;border-radius:18px;padding:24px;width:min(440px,92vw)}.md label{display:flex;justify-content:space-between;margin-top:14px;font-weight:600}.md input[type=range]{width:100%;accent-color:var(--pri)}
.pa .pc,.pa .sl.f{filter:saturate(.8)}[hidden]{display:none!important}
@media(max-width:1000px){.grid{grid-template-columns:1fr}.chat{height:560px;position:static}.cc,.two,.sems,.stats{grid-template-columns:1fr}.main{padding:16px}.side{display:none}}
</style></head><body><div class="app">
<aside class="side"><div class="logo" id="lg"></div><button class="nb on" data-t="sim" id="n1"></button><button class="nb" data-t="guide" id="n2"></button><button class="nb" data-t="code" id="n3"></button><div style="flex:1"></div><button class="nb" id="n4" title="Settings"></button></aside>
<main class="main">
<div class="top"><div><span class="brand">SyncOS</span><span class="sub">OPERATING SYSTEMS LAB</span></div><span class="sub">OS II · 2026–2027</span></div>
<div class="eb">● UNDERSTAND BY DOING</div><h1>Make concurrency click.</h1><p class="lead">A shared buffer. Multiple processes. One synchronized system.</p>
<div class="tabs"><button class="tab on" data-t="sim">Simulation</button><button class="tab" data-t="guide">Concept guide</button><button class="tab" data-t="code">Python implementation</button></div>

<section id="sim" class="grid"><div>
<div class="card"><div class="hd"><span><b>01 Producer–Consumer</b><small>/ Bounded buffer</small></span><button class="btn" id="cfg">Settings</button></div>
<div class="ctl"><button class="btn p" id="bplay">▶ Play</button><button class="btn" id="bpause">❚❚ Pause</button><button class="btn" id="bstep">⏭ Step</button><button class="btn" id="breset">↺ Reset</button><span class="sp"></span>
<label>Speed <select id="spd"><option value=".5">0.5x</option><option value="1" selected>1x</option><option value="2">2x</option><option value="4">4x</option></select></label><span class="st" id="st"><span class="dot"></span><span id="stt">Paused</span></span></div>
<div class="sim"><div class="cols"><div><div class="lbl"><span>● PRODUCERS</span><span id="np"></span></div><div id="pl"></div></div><div class="mid" id="mid"></div><div><div class="lbl"><span>● CONSUMERS</span><span id="nc"></span></div><div id="cl"></div></div></div>
<div class="buf"><div class="lbl"><span>SHARED BUFFER <small>(FIFO · circular)</small></span><span id="occ"></span></div><div class="slots" id="sl"></div><div class="note"><span>■ Filled &nbsp; □ Empty &nbsp; ▲in = next write &nbsp; ▲out = next read</span><span>Items added and removed with animation</span></div></div>
<div class="lbl" style="margin-top:20px">SEMAPHORES</div><div class="sems" id="sems"></div><div class="stats" id="stats"></div>
<div class="foot"><span class="ok">✔ Mutual exclusion is enforced</span><span>Simulation time <b id="tm">0.0s</b></span></div></div></div>
<div class="card log"><div class="hd"><b>Event log</b><span><select id="flt"><option value="all">All processes</option></select> <button class="btn" id="clr">Clear log</button></span></div><div class="lw"><table><thead><tr><th>TIME</th><th>PROCESS</th><th>EVENT</th></tr></thead><tbody id="lg2"></tbody></table></div></div></div>
<aside class="card chat"><div class="hd"><b>✦ SyncOS Assistant</b><small>offline · connected to your simulation</small></div><div class="msgs" id="msgs"><div class="m b">Hi! Let's explore process synchronization together. Ask me a question, or tell me how you'd like to change the simulation. (English / العربية / Français)</div></div>
<div class="try"><small>TRY ASKING</small><button class="sg">Why is the consumer waiting?</button><button class="sg">Explain the three semaphores</button><button class="sg">Slow down producers, speed up consumers</button><button class="sg" dir="rtl">أبطئ المنتجين وسرّع المستهلكين</button></div>
<div class="inp"><input id="ci" placeholder="Ask a question or give a command…" autocomplete="off"><button class="btn p" id="cs">Send</button></div></aside></section>

<section id="guide" hidden><div class="card pg"><div class="eb" style="margin:0">THE IDEAS BEHIND THE ANIMATION</div><h2 style="font-size:30px;margin:6px 0">Different processes. Shared ground.</h2><p class="lead">Producers create items, consumers use them, and a bounded buffer connects the two. Semaphores make sure they take turns safely.</p>
<div class="cc"><div><h3>One critical section</h3><p>mutex starts at 1. A process acquires it before touching the buffer and releases it afterwards. Only one process can modify the shared resource at a time.</p></div><div><h3>Never too full</h3><p>empty starts at the buffer capacity. A producer reserves one empty slot before entering. If empty is 0, the producer waits until a consumer frees a slot.</p></div><div><h3>Never too empty</h3><p>full starts at 0. A consumer reserves an available item before entering. If full is 0, it waits until a producer makes an item available.</p></div></div>
<div class="two"><pre>Producer
  wait(empty)
  wait(mutex)
    buffer.append(item)
  signal(mutex)
  signal(full)</pre><pre>Consumer
  wait(full)
  wait(mutex)
    item = buffer.pop(0)
  signal(mutex)
  signal(empty)</pre></div><div class="nt">While a process is inside the critical section, its reserved slot or item is not counted in the available semaphore value, so empty + full can temporarily be less than the buffer capacity.</div><button class="btn p" id="try">▶ Try it in the simulation</button></div></section>
<section id="code" hidden><div class="card pg"><div class="eb" style="margin:0">FROM CONCEPT TO CODE</div><h2 style="font-size:30px;margin:6px 0">Your Python learning lab.</h2><p class="lead">Real threads and real threading.Semaphore objects. Below: the actual functions running this simulation (from main.py).</p><pre id="src">Loading…</pre></div></section>
</main></div>
<div class="mo" id="mo"><div class="md"><h3 style="margin:0">Simulation settings</h3><p style="color:var(--mut);margin:4px 0 0">Changing thread counts or buffer capacity starts a fresh simulation.</p>
<label>Producer threads <span id="v1"></span></label><input type="range" id="r1" min="1" max="5"><label>Consumer threads <span id="v2"></span></label><input type="range" id="r2" min="1" max="5"><label>Buffer capacity <span id="v3"></span></label><input type="range" id="r3" min="1" max="10">
<label>Producer delay (seconds) <span id="v4"></span></label><input type="range" id="r4" min="0.2" max="5" step="0.1"><label>Consumer delay (seconds) <span id="v5"></span></label><input type="range" id="r5" min="0.2" max="5" step="0.1">
<div style="display:flex;gap:10px;margin-top:20px"><button class="btn p" id="ap" style="flex:1;justify-content:center">Apply settings</button><button class="btn" id="cl2">Close</button></div></div></div>
<script>
const $=s=>document.querySelector(s),$$=s=>[...document.querySelectorAll(s)];
const IC={st:'<path d="m12 3 9 5-9 5-9-5z"/><path d="m3 13 9 5 9-5"/>',fl:'<path d="M10 3v6L4 19a2 2 0 0 0 2 3h12a2 2 0 0 0 2-3l-6-10V3"/><path d="M8 3h8"/>',bk:'<path d="M2 4h7a3 3 0 0 1 3 3v14a2 2 0 0 0-2-2H2z"/><path d="M22 4h-7a3 3 0 0 0-3 3v14a2 2 0 0 1 2-2h8z"/>',cd:'<path d="m16 18 6-6-6-6"/><path d="m8 6-6 6 6 6"/>',sl:'<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12M20 18h0"/><circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>',cpu:'<rect x="5" y="5" width="14" height="14" rx="2"/><rect x="9" y="9" width="6" height="6"/><path d="M9 2v3M15 2v3M9 19v3M15 19v3M2 9h3M2 15h3M19 9h3M19 15h3"/>',lk:'<rect x="4" y="11" width="16" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>'};
const ic=n=>'<svg viewBox="0 0 24 24">'+IC[n]+'</svg>';
$('#lg').innerHTML=ic('st');$('#n1').innerHTML=ic('fl');$('#n2').innerHTML=ic('bk');$('#n3').innerHTML=ic('cd');$('#n4').innerHTML=ic('sl');
let S=null,prev={},flt='all',lastKey='',codeLoaded=false;
const api=(u,b)=>fetch(u,b?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}:{}).then(r=>r.json());
const ctl=a=>api('/api/control',{a}).then(poll1);
function tab(t){['sim','guide','code'].forEach(x=>$('#'+x).hidden=x!==t);$$('.tab,.nb[data-t]').forEach(b=>b.classList.toggle('on',b.dataset.t===t));
 if(t==='code'&&!codeLoaded){api('/api/code').then(d=>{$('#src').textContent=d.code;codeLoaded=true})}}
$$('.tab,.nb[data-t]').forEach(b=>b.onclick=()=>tab(b.dataset.t));$('#try').onclick=()=>tab('sim');
$('#bplay').onclick=()=>ctl('play');$('#bpause').onclick=()=>ctl('pause');$('#bstep').onclick=()=>ctl('step');$('#breset').onclick=()=>{ctl('reset');prev={};lastKey=''};
$('#spd').onchange=e=>api('/api/config',{speed:+e.target.value});
$('#clr').onclick=()=>{lastKey='';$('#lg2').innerHTML='';hide=S?S.events.length?S.events[S.events.length-1].id:0:0};let hide=0;
$('#flt').onchange=e=>{flt=e.target.value;lastKey=''};
const card=(n,p)=>{const st=p.state.toLowerCase();return `<div class="pc ${st} ${S.holder==n?'cs':''}"><div class="ph"><span class="ci">${ic('cpu')}</span><b>${n}</b><span class="pill ${st}">${p.state}</span></div><div class="pm">${p.msg}</div><div class="pn"><span>${p.item!=null?'<span class="chip">item #'+p.item+'</span>':''}</span><span>${p.count} ${p.kind=='P'?'produced':'consumed'}</span></div>${S.holder==n?'<div class="csb">● in critical section</div>':''}</div>`};
function render(){const d=S,P=Object.entries(d.procs);
 document.body.classList.toggle('pa',!d.running);$('#st').classList.toggle('run',d.running);$('#stt').textContent=d.running?'Running':'Paused';
 $('#bplay').disabled=d.running;$('#bpause').disabled=!d.running;$('#spd').value=String(d.speed);
 const k1=JSON.stringify([P,d.holder]);if(k1!==prev.k1){prev.k1=k1;$('#pl').innerHTML=P.filter(x=>x[1].kind=='P').map(x=>card(...x)).join('');$('#cl').innerHTML=P.filter(x=>x[1].kind=='C').map(x=>card(...x)).join('');
  $('#np').textContent=d.cfg.np+' threads';$('#nc').textContent=d.cfg.nc+' threads';
  $('#mid').className='mid'+(d.holder?' held':'');$('#mid').innerHTML=ic('lk')+'<span>mutex<br>'+(d.holder?'held by<br><b>'+d.holder+'</b>':'free')+'</span>';
  const o=$('#flt'),cur=o.value;if(o.options.length!=P.length+1){o.innerHTML='<option value="all">All processes</option>'+P.map(x=>`<option>${x[0]}</option>`).join('');o.value=cur in d.procs?cur:'all'}}
 const n=d.slots.length,k2=JSON.stringify([d.slots,d.inp,d.outp]);if(k2!==prev.k2){const pv=prev.v||{};
  $('#sl').style.gridTemplateColumns=`repeat(${n},1fr)`;
  $('#sl').innerHTML=d.slots.map((s,i)=>{const ch=pv[i]!==undefined&&pv[i]!==s.ver;return `<div class="slw"><div class="sl ${s.item!=null?'f':''} ${ch?(s.item!=null?'pop':'gone'):''}">${s.item!=null?'#'+s.item:''}</div><div class="ix">${String(i).padStart(2,'0')}</div><div class="ptr">${i==d.inp?'▲in':''}</div><div class="ptr o">${i==d.outp?'▲out':''}</div></div>`}).join('');
  prev.k2=k2;prev.v=Object.fromEntries(d.slots.map((s,i)=>[i,s.ver]))}
 $('#occ').textContent=d.occ+' / '+n+' slots occupied';
 $('#sems').innerHTML=[['mutex','Mutual exclusion',d.sem.mutex,d.sem.mutex?'Unlocked':'Locked'],['empty','Available slots',d.sem.empty,''],['full','Available items',d.sem.full,'']].map(s=>`<div class="sem"><span><b>${s[0]}</b><small>${s[1]}</small></span><span style="text-align:right"><i>${s[2]}</i><small>${s[3]}</small></span></div>`).join('');
 $('#stats').innerHTML=`<div class="stat"><small>Items produced</small><b>${d.made}</b><small>Added to the shared buffer</small></div><div class="stat"><small>Items consumed</small><b>${d.used}</b><small>Removed from the buffer</small></div><div class="stat"><small>Buffer utilization</small><b>${Math.round(100*d.occ/n)}%</b><small>${d.occ} of ${n} slots in use</small></div>`;
 $('#tm').textContent=d.t.toFixed(1)+'s';
 const ev=d.events.filter(e=>e.id>hide&&(flt=='all'||e.p==flt)),key=flt+ev.length+(ev.length?ev[ev.length-1].id:0);
 if(key!==lastKey){lastKey=key;$('#lg2').innerHTML=ev.slice().reverse().map(e=>`<tr><td class="t">${e.t.toFixed(1)}s</td><td class="pp">${e.p}</td><td>${e.m}</td></tr>`).join('')}}
async function poll1(){try{S=await api('/api/state');render()}catch(e){}}
(async function loop(){await poll1();setTimeout(loop,200)})();
// chat
function add(t,c){const m=document.createElement('div');m.className='m '+c;m.dir='auto';m.textContent=t;$('#msgs').append(m);$('#msgs').scrollTop=1e9}
async function send(t){t=t.trim();if(!t)return;add(t,'u');$('#ci').value='';const r=await api('/api/chat',{msg:t});add(r.reply,'b');if(r.changed){prev={};lastKey=''}poll1()}
$('#cs').onclick=()=>send($('#ci').value);$('#ci').onkeydown=e=>{if(e.key==='Enter')send(e.target.value)};$$('.sg').forEach(b=>b.onclick=()=>send(b.textContent));
// settings
const R=['r1','r2','r3','r4','r5'];function sv(){R.forEach((r,i)=>$('#v'+(i+1)).textContent=$('#'+r).value)}R.forEach(r=>$('#'+r).oninput=sv);
const openS=()=>{const c=S.cfg;[c.np,c.nc,c.cap,c.pd,c.cd].forEach((v,i)=>$('#'+R[i]).value=v);sv();$('#mo').classList.add('on')};
$('#cfg').onclick=openS;$('#n4').onclick=openS;$('#cl2').onclick=()=>$('#mo').classList.remove('on');
$('#ap').onclick=async()=>{await api('/api/config',{np:+$('#r1').value,nc:+$('#r2').value,cap:+$('#r3').value,pd:+$('#r4').value,cd:+$('#r5').value});$('#mo').classList.remove('on');prev={};lastKey='';poll1()};
</script></body></html>"""

if __name__ == '__main__':
    main()
