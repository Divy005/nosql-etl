// 3D view of one ETL run: NASA logs -> controller -> engine -> PostgreSQL -> report.
// It only animates what the controller reports (new rows in etl_batches, phases); it never
// processes data itself.
import * as THREE from 'three';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';
import { CSS2DRenderer, CSS2DObject } from 'three/addons/renderers/CSS2DRenderer.js';

export const ENGINE_COLORS = {
  mongodb: 0x34d98a, hive: 0xffc43d, pig: 0xff6fae, mapreduce: 0x5b9dff,
};
const ENGINE_LABELS = {
  mongodb: ['MongoDB', 'aggregation pipeline'],
  hive: ['Hive', 'HiveQL · ORC on HDFS'],
  pig: ['Pig', 'Pig Latin on HDFS'],
  mapreduce: ['MapReduce', 'Streaming jobs on HDFS'],
};
const ENGINE_ORDER = ['mongodb', 'hive', 'pig', 'mapreduce'];
const PG_COLOR = 0x7cb7ff;
const CTRL_COLOR = 0x43e0ff;

function label(title, sub, cls = '') {
  const el = document.createElement('div');
  el.className = 'label3d ' + cls;
  const inner = `<b>${title}</b>${sub ? `<small>${sub}</small>` : ''}`;
  // left-aligned labels start at the anchor instead of being centred on it
  el.innerHTML = cls.includes('left') ? `<div class="lft">${inner}</div>` : inner;
  return new CSS2DObject(el);
}

function glowMat(color, intensity = 1.2, opacity = 1) {
  return new THREE.MeshStandardMaterial({
    color, emissive: color, emissiveIntensity: intensity, roughness: 0.35, metalness: 0.2,
    transparent: opacity < 1, opacity,
  });
}

export class PipelineScene {
  constructor(container, { onEngineClick } = {}) {
    this.container = container;
    this.onEngineClick = onEngineClick;
    this.engine = 'mongodb';
    this.phase = 'idle';
    this.available = {};
    this.packets = [];
    this.waves = [];
    this.pending = [];
    this.flow = 0.25;          // speed of the ambient particles on the tubes
    this.clock = new THREE.Clock();
    this.pgGlow = 0;
    this.reportLevel = 0;
    this.failFlash = 0;

    this._initRenderer();
    this._build();
    this._initInteraction();
    this.setEngine('mongodb');
    this._loop();
  }

  // -------------------------------------------------------------------- setup
  _initRenderer() {
    const w = this.container.clientWidth || 800, h = this.container.clientHeight || 500;
    this.scene = new THREE.Scene();
    this.scene.fog = new THREE.FogExp2(0x060912, 0.018);
    this.camera = new THREE.PerspectiveCamera(38, w / h, 0.1, 400);
    this.camera.position.set(1.5, 6.5, 25);

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, powerPreference: 'high-performance' });
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, 1.25));
    this.renderer.setSize(w, h);
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    this.renderer.toneMappingExposure = 1.05;
    this.container.appendChild(this.renderer.domElement);

    this.labels = new CSS2DRenderer();
    this.labels.setSize(w, h);
    Object.assign(this.labels.domElement.style, { position: 'absolute', inset: '0', pointerEvents: 'none' });
    this.container.appendChild(this.labels.domElement);


    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.enableDamping = true;
    this.controls.dampingFactor = 0.06;
    this.controls.target.set(0.5, 0, 0);
    this.controls.minDistance = 10;
    this.controls.maxDistance = 45;
    this.controls.maxPolarAngle = Math.PI * 0.58;

    new ResizeObserver(() => this._resize()).observe(this.container);
  }

  _resize() {
    const w = this.container.clientWidth, h = this.container.clientHeight;
    if (!w || !h) return;
    this.camera.aspect = w / h;
    // keep the whole pipeline (about 25 units wide) in view at any aspect ratio
    const dist = Math.max(20, 38.5 / Math.pow(this.camera.aspect, 0.8));
    const dir = this.camera.position.clone().sub(this.controls.target).normalize();
    this.camera.position.copy(this.controls.target).addScaledVector(dir, dist);
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(w, h);
    this.labels.setSize(w, h);
  }

  _build() {
    const s = this.scene;
    s.add(new THREE.AmbientLight(0x6070a0, 0.6));
    const key = new THREE.DirectionalLight(0xffffff, 1.2);
    key.position.set(5, 12, 10);
    s.add(key);
    const rim = new THREE.PointLight(0x8b5cff, 40, 60);
    rim.position.set(-8, 6, -8);
    s.add(rim);

    // stars
    const starGeo = new THREE.BufferGeometry();
    const n = 450, pos = new Float32Array(n * 3);
    for (let i = 0; i < n; i++) {
      const r = 60 + Math.random() * 110, t = Math.random() * Math.PI * 2, p = Math.acos(2 * Math.random() - 1);
      pos.set([r * Math.sin(p) * Math.cos(t), r * Math.cos(p) * 0.6 + 10, r * Math.sin(p) * Math.sin(t)], i * 3);
    }
    starGeo.setAttribute('position', new THREE.BufferAttribute(pos, 3));
    this.stars = new THREE.Points(starGeo, new THREE.PointsMaterial({ color: 0x9fb5ff, size: 0.35, transparent: true, opacity: 0.7 }));
    s.add(this.stars);

    // floor
    const grid = new THREE.GridHelper(70, 70, 0x1d2a55, 0x111a36);
    grid.position.y = -5.2;
    grid.material.transparent = true; grid.material.opacity = 0.55;
    s.add(grid);
    const disc = new THREE.Mesh(new THREE.CircleGeometry(16, 64),
      new THREE.MeshBasicMaterial({ color: 0x1b3a8a, transparent: true, opacity: 0.12 }));
    disc.rotation.x = -Math.PI / 2; disc.position.y = -5.15;
    s.add(disc);

    this.nodes = {};
    this.root = new THREE.Group();
    s.add(this.root);

    // --- source: two log files as stacks of sheets
    const src = new THREE.Group();
    src.position.set(-11, 0, 0);
    ['Jul95', 'Aug95'].forEach((m, k) => {
      const stack = new THREE.Group();
      for (let i = 0; i < 6; i++) {
        const sheet = new THREE.Mesh(new THREE.BoxGeometry(1.5, 0.09, 1.9),
          new THREE.MeshStandardMaterial({ color: 0x1a2550, emissive: 0x43e0ff, emissiveIntensity: 0.12 + i * 0.03, roughness: 0.6 }));
        sheet.position.y = i * 0.17;
        stack.add(sheet);
        const edge = new THREE.LineSegments(new THREE.EdgesGeometry(sheet.geometry),
          new THREE.LineBasicMaterial({ color: 0x5fe3ff, transparent: true, opacity: 0.55 }));
        edge.position.copy(sheet.position);
        stack.add(edge);
      }
      stack.position.set(0, k === 0 ? 0.55 : -1.55, k === 0 ? -0.35 : 0.35);
      src.add(stack);
    });
    const srcLabel = label('NASA HTTP logs', 'Jul95 + Aug95 · raw');
    srcLabel.position.set(0, 2.25, 0);
    src.add(srcLabel);
    this.root.add(src);
    this.nodes.source = src;

    // --- controller
    const ctrl = new THREE.Group();
    ctrl.position.set(-5.5, 0, 0);
    const shell = new THREE.LineSegments(new THREE.EdgesGeometry(new THREE.IcosahedronGeometry(1.35, 1)),
      new THREE.LineBasicMaterial({ color: CTRL_COLOR, transparent: true, opacity: 0.8 }));
    const core = new THREE.Mesh(new THREE.IcosahedronGeometry(0.62, 2), glowMat(CTRL_COLOR, 1.8));
    const halo = new THREE.Mesh(new THREE.TorusGeometry(1.75, 0.025, 8, 96), glowMat(CTRL_COLOR, 1.2, 0.7));
    halo.rotation.x = Math.PI / 2;
    ctrl.add(shell, core, halo);
    const ctrlLabel = label('Controller', 'menu · batcher · timer');
    ctrlLabel.position.set(0, 2.3, 0);
    ctrl.add(ctrlLabel);
    this.root.add(ctrl);
    Object.assign(ctrl.userData, { shell, core, halo });
    this.nodes.controller = ctrl;

    // --- engine interface plane (where the plug-ins sit)
    const iface = new THREE.Mesh(new THREE.BoxGeometry(0.08, 9.6, 2.6),
      new THREE.MeshStandardMaterial({ color: 0x14213d, emissive: 0x2b3f80, emissiveIntensity: 0.6, transparent: true, opacity: 0.55 }));
    iface.position.set(-1.6, 0, 0);
    this.root.add(iface);
    const ifLabel = label('Engine interface', 'setup · process_batch · finalize');
    ifLabel.position.set(-1.6, -5.55, 0);
    this.root.add(ifLabel);

    // --- four engines
    this.engines = {};
    const ys = [3.45, 1.15, -1.15, -3.45];
    ENGINE_ORDER.forEach((name, i) => {
      const color = ENGINE_COLORS[name];
      const g = new THREE.Group();
      g.position.set(2.2, ys[i], 0);
      let body;
      if (name === 'mongodb') {
        body = new THREE.Mesh(new THREE.OctahedronGeometry(0.72, 0), glowMat(color, 0.9));
        body.scale.set(0.8, 1.25, 0.8);
      } else if (name === 'hive') {
        body = new THREE.Mesh(new THREE.CylinderGeometry(0.72, 0.72, 0.62, 6), glowMat(color, 0.9));
        body.rotation.x = Math.PI / 2;
      } else if (name === 'pig') {
        body = new THREE.Mesh(new THREE.TorusKnotGeometry(0.42, 0.14, 96, 12), glowMat(color, 0.9));
      } else {
        body = new THREE.Group();
        for (let a = -1; a <= 1; a++) for (let b = -1; b <= 1; b++) {
          const c = new THREE.Mesh(new THREE.BoxGeometry(0.34, 0.34, 0.34), glowMat(color, 0.9));
          c.position.set(a * 0.42, b * 0.42, 0);
          body.add(c);
        }
      }
      const ring = new THREE.Mesh(new THREE.TorusGeometry(1.05, 0.03, 8, 80), glowMat(color, 1.6, 0.9));
      const hit = new THREE.Mesh(new THREE.SphereGeometry(1.1, 12, 12),
        new THREE.MeshBasicMaterial({ visible: false }));
      hit.userData.engine = name;
      g.add(body, ring, hit);
      const [t, sub] = ENGINE_LABELS[name];
      const lab = label(t, sub, 'left');
      lab.position.set(1.3, 0.05, 0);
      g.add(lab);
      this.root.add(g);
      this.engines[name] = { group: g, body, ring, hit, label: lab, color, pulse: 0, spin: 0 };
    });

    // query satellites (shown while finalize runs)
    this.sats = ['Q1', 'Q2', 'Q3'].map((q, i) => {
      const m = new THREE.Mesh(new THREE.SphereGeometry(0.16, 16, 16), glowMat(0xffffff, 2.2));
      const l = label(q, '', 'q');
      l.position.set(0, 0.42, 0);
      m.add(l);
      m.visible = false;
      m.userData.phase = (i / 3) * Math.PI * 2;
      this.root.add(m);
      return m;
    });

    // --- PostgreSQL
    const pg = new THREE.Group();
    pg.position.set(7.4, -0.2, 0);
    this.pgDisks = [];
    for (let i = 0; i < 3; i++) {
      const d = new THREE.Mesh(new THREE.CylinderGeometry(1.05, 1.05, 0.55, 48),
        new THREE.MeshStandardMaterial({ color: 0x173462, emissive: PG_COLOR, emissiveIntensity: 0.25, roughness: 0.4, metalness: 0.3 }));
      d.position.y = i * 0.72 - 0.72;
      const rim = new THREE.Mesh(new THREE.TorusGeometry(1.05, 0.035, 8, 64), glowMat(PG_COLOR, 1.4));
      rim.rotation.x = Math.PI / 2;
      rim.position.y = d.position.y + 0.28;
      pg.add(d, rim);
      this.pgDisks.push(d);
    }
    const pgLabel = label('PostgreSQL', '7 tables · results + run metadata');
    pgLabel.position.set(0, -1.75, 0);
    pg.add(pgLabel);
    this.root.add(pg);
    this.nodes.pg = pg;

    // --- report panel
    const rep = new THREE.Group();
    rep.position.set(12, 0, 0);
    const board = new THREE.Mesh(new THREE.BoxGeometry(2.3, 2.6, 0.08),
      new THREE.MeshStandardMaterial({ color: 0x0f1630, emissive: 0x1a2b5c, emissiveIntensity: 0.5, transparent: true, opacity: 0.85 }));
    const frame = new THREE.LineSegments(new THREE.EdgesGeometry(board.geometry),
      new THREE.LineBasicMaterial({ color: 0x8b5cff }));
    rep.add(board, frame);
    this.repBars = [0xff6fae, 0x43e0ff, 0xffc43d].map((c, i) => {
      const b = new THREE.Mesh(new THREE.BoxGeometry(0.42, 1, 0.12), glowMat(c, 1.3));
      b.position.set(-0.62 + i * 0.62, -0.95, 0.08);
      b.scale.y = 0.08;
      rep.add(b);
      return b;
    });
    const repLabel = label('report.py', 'runtime · batches · Q1–Q3');
    repLabel.position.set(0, 1.95, 0);
    rep.add(repLabel);
    this.root.add(rep);
    this.nodes.report = rep;

    // --- connections
    this.curves = {};
    const P = (o) => o.position.clone();
    const tube = (curve, color, opacity) => {
      const m = new THREE.Mesh(new THREE.TubeGeometry(curve, 64, 0.035, 8, false),
        new THREE.MeshBasicMaterial({ color, transparent: true, opacity }));
      this.root.add(m);
      return m;
    };
    const srcOut = P(src).add(new THREE.Vector3(0.9, 0, 0));
    const ctrlIn = P(ctrl).add(new THREE.Vector3(-1.4, 0, 0));
    const ctrlOut = P(ctrl).add(new THREE.Vector3(1.4, 0, 0));
    this.curves.srcCtrl = new THREE.CatmullRomCurve3([srcOut, P(src).add(new THREE.Vector3(2.6, 0.5, 0)), ctrlIn]);
    this.tubeSrc = tube(this.curves.srcCtrl, CTRL_COLOR, 0.35);
    this.engineTubes = {};
    ENGINE_ORDER.forEach((name) => {
      const e = this.engines[name];
      const ein = P(e.group).add(new THREE.Vector3(-1.1, 0, 0));
      const eout = P(e.group).add(new THREE.Vector3(1.1, 0, 0));
      const inC = new THREE.QuadraticBezierCurve3(ctrlOut, new THREE.Vector3(-1.6, e.group.position.y * 0.85, 0), ein);
      const pgIn = P(pg).add(new THREE.Vector3(-1.1, 0, 0));
      const outC = new THREE.QuadraticBezierCurve3(eout, new THREE.Vector3(5.2, e.group.position.y * 0.6, 0), pgIn);
      e.inCurve = inC; e.outCurve = outC;
      this.engineTubes[name] = [tube(inC, e.color, 0.12), tube(outC, e.color, 0.12)];
    });
    this.curves.pgRep = new THREE.CatmullRomCurve3([P(pg).add(new THREE.Vector3(1.15, 0.2, 0)), new THREE.Vector3(9.7, 0.6, 0), P(rep).add(new THREE.Vector3(-1.2, 0, 0))]);
    this.tubeRep = tube(this.curves.pgRep, 0x8b5cff, 0.3);

    // ambient flow particles along the active path
    this.flowDots = [];
    const dotGeo = new THREE.SphereGeometry(0.06, 8, 8);
    for (let i = 0; i < 26; i++) {
      const m = new THREE.Mesh(dotGeo, new THREE.MeshBasicMaterial({ color: 0xbfefff, transparent: true, opacity: 0.85 }));
      m.userData.t = Math.random();
      m.userData.seg = i % 4;
      this.root.add(m);
      this.flowDots.push(m);
    }
  }

  _initInteraction() {
    const ray = new THREE.Raycaster();
    const v = new THREE.Vector2();
    let down = null;
    const el = this.renderer.domElement;
    el.addEventListener('pointerdown', (e) => { down = [e.clientX, e.clientY]; });
    el.addEventListener('pointerup', (e) => {
      if (!down || Math.hypot(e.clientX - down[0], e.clientY - down[1]) > 5) return;
      const r = el.getBoundingClientRect();
      v.set(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1);
      ray.setFromCamera(v, this.camera);
      const hits = ray.intersectObjects(Object.values(this.engines).map((x) => x.hit));
      if (hits.length && this.onEngineClick) this.onEngineClick(hits[0].object.userData.engine);
    });
    el.addEventListener('pointermove', (e) => {
      const r = el.getBoundingClientRect();
      v.set(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1);
      ray.setFromCamera(v, this.camera);
      el.style.cursor = ray.intersectObjects(Object.values(this.engines).map((x) => x.hit)).length ? 'pointer' : 'grab';
    });
  }

  // -------------------------------------------------------------------- API
  setAvailability(map) { this.available = map || {}; this._refreshEngines(); }

  setEngine(name) {
    if (!this.engines[name]) return;
    this.engine = name;
    this._refreshEngines();
    for (const d of this.flowDots) d.material.color.setHex(0xbfefff);
  }

  _refreshEngines() {
    for (const [name, e] of Object.entries(this.engines)) {
      const on = name === this.engine;
      const avail = this.available[name] !== false;
      e.label.element.classList.toggle('dim', !on);
      const k = on ? 1 : avail ? 0.28 : 0.12;
      e.group.traverse((o) => {
        if (o.material && o.material.emissive && o !== e.hit) o.material.emissiveIntensity = on ? 1.25 : 0.25 * k + 0.05;
      });
      e.ring.material.opacity = on ? 0.95 : 0.18 * (avail ? 1 : 0.5);
      e.targetScale = on ? 1.18 : 0.9;
      this.engineTubes[name].forEach((t) => (t.material.opacity = on ? 0.55 : 0.07));
    }
  }

  reset() {
    for (const p of this.packets) this.root.remove(p.mesh);
    this.packets = []; this.pending = [];
    this.reportLevel = 0; this.pgGlow = 0; this.failFlash = 0;
    this.sats.forEach((s) => (s.visible = false));
    this.repBars.forEach((b) => (b.scale.y = 0.08));
    this.setPhase('idle');
  }

  setPhase(phase) {
    this.phase = phase;
    this.flow = { idle: 0.25, setup: 0.4, ingest: 1.2, aggregate: 0.5, load: 0.9, done: 0.3, failed: 0.1 }[phase] ?? 0.25;
    const showSats = phase === 'aggregate';
    this.sats.forEach((s) => (s.visible = showSats));
    if (phase === 'load') this._burstToPg();
    if (phase === 'done') { this.pgGlow = 1.6; this.reportLevel = 1; }
    if (phase === 'failed') this.failFlash = 1.5;
  }

  addBatches(n) {
    const k = Math.min(n, 12);
    for (let i = 0; i < k; i++) this.pending.push(performance.now() + i * 140);
  }

  // -------------------------------------------------------------------- animation
  _spawnPacket() {
    const e = this.engines[this.engine];
    const mesh = new THREE.Mesh(new THREE.BoxGeometry(0.3, 0.3, 0.3), glowMat(e.color, 2.4));
    this.root.add(mesh);
    this.packets.push({ mesh, stage: 0, t: 0, kind: 'batch' });
  }

  _burstToPg() {
    const e = this.engines[this.engine];
    for (let i = 0; i < 7; i++) {
      const mesh = new THREE.Mesh(new THREE.SphereGeometry(0.15, 12, 12), glowMat(e.color, 2.4));
      mesh.visible = false;
      this.root.add(mesh);
      this.packets.push({ mesh, stage: 2, t: -i * 0.12, kind: 'result' });
    }
  }

  _wave(at, color) {
    const m = new THREE.Mesh(new THREE.TorusGeometry(0.9, 0.04, 8, 64),
      new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.9 }));
    m.position.copy(at);
    m.rotation.y = Math.PI / 2;
    this.root.add(m);
    this.waves.push({ m, t: 0 });
  }

  setEnabled(on) {
    this.enabled = on;
    this.renderer.domElement.style.display = on ? '' : 'none';
    this.labels.domElement.style.display = on ? '' : 'none';
  }

  _loop() {
    requestAnimationFrame(() => this._loop());
    // draw nothing while the 3D view is switched off, the tab is hidden or the Run view is not shown
    if (this.enabled === false || document.hidden || !this.container.offsetParent) { this.clock.getDelta(); return; }
    // when nothing is moving, 30 fps is plenty
    const busy = this.packets.length || this.waves.length || this.phase === 'ingest' || this.phase === 'aggregate' || this.phase === 'load';
    this._skip = !busy && !this._skip;
    if (this._skip) return;
    const dt = Math.min(this.clock.getDelta(), 0.05);
    const time = this.clock.elapsedTime;
    const now = performance.now();

    while (this.pending.length && this.pending[0] <= now) { this.pending.shift(); this._spawnPacket(); }

    const ctrl = this.nodes.controller.userData;
    const spinning = this.phase === 'ingest' || this.phase === 'setup';
    ctrl.shell.rotation.y += dt * (spinning ? 1.4 : 0.35);
    ctrl.shell.rotation.x += dt * 0.2;
    ctrl.halo.rotation.z += dt * (spinning ? 1.2 : 0.3);
    ctrl.core.scale.setScalar(1 + Math.sin(time * (spinning ? 7 : 2)) * 0.06);

    // engines
    for (const [name, e] of Object.entries(this.engines)) {
      const on = name === this.engine;
      const spinRate = on ? (this.phase === 'aggregate' ? 3.2 : this.phase === 'ingest' ? 1.4 : 0.5) : 0.15;
      e.body.rotation.y += dt * spinRate;
      if (name === 'pig') e.body.rotation.x += dt * spinRate * 0.4;
      e.ring.rotation.x = Math.PI / 2 + Math.sin(time * 0.7 + e.group.position.y) * 0.25;
      e.ring.rotation.y += dt * 0.4;
      e.pulse = Math.max(0, e.pulse - dt * 2.2);
      const target = (e.targetScale || 1) + e.pulse * 0.35;
      const sc = e.group.scale.x + (target - e.group.scale.x) * Math.min(1, dt * 8);
      e.group.scale.setScalar(sc);
      e.group.position.x = 2.2 + Math.sin(time * 0.9 + e.group.position.y) * 0.04;
      if (on && this.failFlash > 0) {
        e.body.traverse((o) => o.material && o.material.emissive && o.material.emissive.setHex(Math.sin(time * 20) > 0 ? 0xff3355 : e.color));
      }
    }
    if (this.failFlash > 0) {
      this.failFlash -= dt;
      if (this.failFlash <= 0) { const e = this.engines[this.engine]; e.body.traverse((o) => o.material && o.material.emissive && o.material.emissive.setHex(e.color)); }
    }

    // query satellites
    const eg = this.engines[this.engine].group;
    this.sats.forEach((s, i) => {
      if (!s.visible) return;
      const a = time * 2.4 + s.userData.phase;
      s.position.set(eg.position.x + Math.cos(a) * 1.55, eg.position.y + Math.sin(a * 1.3) * 0.35, Math.sin(a) * 1.55);
    });

    // packets
    const e = this.engines[this.engine];
    for (let i = this.packets.length - 1; i >= 0; i--) {
      const p = this.packets[i];
      const speed = p.stage === 0 ? 1.6 : p.stage === 1 ? 1.25 : 1.1;
      p.t += dt * speed;
      if (p.t < 0) continue;
      p.mesh.visible = true;
      let curve = p.stage === 0 ? this.curves.srcCtrl : p.stage === 1 ? e.inCurve : p.stage === 2 ? e.outCurve : this.curves.pgRep;
      const t = Math.min(p.t, 1);
      p.mesh.position.copy(curve.getPointAt(t));
      p.mesh.rotation.x += dt * 4; p.mesh.rotation.y += dt * 3;
      if (p.t >= 1) {
        if (p.kind === 'batch' && p.stage === 0) { p.stage = 1; p.t = 0; ctrl.core.scale.setScalar(1.35); }
        else if (p.kind === 'batch' && p.stage === 1) {
          e.pulse = 1; this._wave(e.group.position, e.color);
          this.root.remove(p.mesh); this.packets.splice(i, 1);
        } else if (p.kind === 'result' && p.stage === 2) {
          this.pgGlow = 1.6; this._wave(this.nodes.pg.position, PG_COLOR);
          p.stage = 3; p.t = 0;
        } else {
          this.reportLevel = Math.max(this.reportLevel, 0.6);
          this.root.remove(p.mesh); this.packets.splice(i, 1);
        }
      }
    }

    // waves
    for (let i = this.waves.length - 1; i >= 0; i--) {
      const w = this.waves[i];
      w.t += dt * 1.6;
      w.m.scale.setScalar(1 + w.t * 1.6);
      w.m.material.opacity = Math.max(0, 0.9 - w.t);
      if (w.t >= 0.9) { this.root.remove(w.m); this.waves.splice(i, 1); }
    }

    // PostgreSQL glow + report bars
    this.pgGlow = Math.max(this.phase === 'done' ? 0.55 : 0.25, this.pgGlow - dt * 0.8);
    this.pgDisks.forEach((d, i) => (d.material.emissiveIntensity = this.pgGlow * (0.6 + 0.2 * Math.sin(time * 3 + i))));
    const heights = [0.95, 1.6, 1.25];
    this.repBars.forEach((b, i) => {
      const target = this.reportLevel ? heights[i] * this.reportLevel : 0.08;
      b.scale.y += (target - b.scale.y) * Math.min(1, dt * 3);
      b.position.y = -1.0 + b.scale.y / 2;
    });

    // ambient flow along the active path (4 segments)
    const segs = [this.curves.srcCtrl, e.inCurve, e.outCurve, this.curves.pgRep];
    for (const d of this.flowDots) {
      d.userData.t += dt * this.flow * (0.6 + (d.userData.seg % 2) * 0.2);
      if (d.userData.t > 1) d.userData.t -= 1;
      d.position.copy(segs[d.userData.seg].getPointAt(d.userData.t));
      d.material.opacity = 0.25 + 0.6 * Math.sin(d.userData.t * Math.PI);
    }

    // nodes float
    this.nodes.source.position.y = Math.sin(time * 0.8) * 0.08;
    this.nodes.pg.position.y = -0.2 + Math.sin(time * 0.8 + 1.4) * 0.08;
    this.nodes.report.position.y = Math.sin(time * 0.8 + 2.1) * 0.1;
    this.nodes.report.rotation.y = Math.sin(time * 0.5) * 0.18;
    this.stars.rotation.y += dt * 0.004;

    this.controls.update();
    this.renderer.render(this.scene, this.camera);
    this.labels.render(this.scene, this.camera);
  }
}
