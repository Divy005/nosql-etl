// 3D bar chart of stored runtimes: batch size (x) × engine (z), height = seconds.
import * as THREE from 'three';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';
import { CSS2DRenderer, CSS2DObject } from 'three/addons/renderers/CSS2DRenderer.js';
import { ENGINE_COLORS } from './scene.js';

const ENGINES = ['mongodb', 'hive', 'pig', 'mapreduce'];
const NAMES = { mongodb: 'MongoDB', hive: 'Hive', pig: 'Pig', mapreduce: 'MapReduce' };

function tag(html, cls = 'label3d') {
  const el = document.createElement('div');
  el.className = cls;
  el.innerHTML = html;
  return new CSS2DObject(el);
}

export class Bars3D {
  constructor(container, { onHover, legend } = {}) {
    this.container = container;
    this.legend = legend;
    this.onHover = onHover;
    this.bars = [];
    this.clock = new THREE.Clock();
    const w = container.clientWidth || 800, h = container.clientHeight || 400;

    this.scene = new THREE.Scene();
    this.camera = new THREE.PerspectiveCamera(40, w / h, 0.1, 300);
    this.camera.position.set(0, 6.2, 16.5);
    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true });
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, 1.25));
    this.renderer.setSize(w, h);
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    container.appendChild(this.renderer.domElement);
    this.labels = new CSS2DRenderer();
    this.labels.setSize(w, h);
    Object.assign(this.labels.domElement.style, { position: 'absolute', top: '0', left: '0', pointerEvents: 'none', zIndex: '1' });
    container.style.position = 'relative';
    container.appendChild(this.labels.domElement);


    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.enableDamping = true;
    this.controls.target.set(0, 2.4, 0);
    // draw only when something changes (camera moved, bars growing, hover)
    this.dirty = 30;
    this.controls.addEventListener('change', () => { this.dirty = Math.max(this.dirty, 2); });
    this.controls.maxPolarAngle = Math.PI * 0.49;
    this.controls.minDistance = 8; this.controls.maxDistance = 40;

    this.scene.add(new THREE.AmbientLight(0x8090c0, 0.8));
    const d = new THREE.DirectionalLight(0xffffff, 1.4); d.position.set(6, 14, 8); this.scene.add(d);
    const grid = new THREE.GridHelper(30, 30, 0x24336b, 0x141d3d); this.scene.add(grid);
    this.group = new THREE.Group(); this.scene.add(this.group);

    this.ray = new THREE.Raycaster();
    this.mouse = new THREE.Vector2(9, 9);
    this.renderer.domElement.addEventListener('pointermove', (e) => {
      const r = this.renderer.domElement.getBoundingClientRect();
      this.mouse.set(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1);
      this.mousePx = [e.clientX - r.left, e.clientY - r.top];
      this.pick = true;
    });
    this.renderer.domElement.addEventListener('pointerleave', () => { this.mouse.set(9, 9); this._hover(null); });

    new ResizeObserver(() => {
      const W = container.clientWidth, H = container.clientHeight;
      if (!W || !H) return;
      this.camera.aspect = W / H; this.camera.updateProjectionMatrix();
      this.renderer.setSize(W, H); this.labels.setSize(W, H); this.dirty = 2;
    }).observe(container);
    this._loop();
  }

  setData(rows, metric) {
    this.group.clear();
    this.bars = [];
    const sizes = [...new Set(rows.map((r) => r.batch_size))].sort((a, b) => a - b);
    const engines = ENGINES.filter((e) => rows.some((r) => r.pipeline === e));
    if (!rows.length) {
      const t = tag('<b>No full-data runs stored yet</b><small>run the pipelines on the NASA files</small>');
      t.position.set(0, 2, 0); this.group.add(t); this.dirty = 5; return;
    }
    // clustered bars: one group per batch size, one bar per engine inside it
    const max = Math.max(...rows.map((r) => Number(r[metric]) || 0), 1);
    const step = 1.35, gap = engines.length * step + 1.6;
    const gx0 = -((sizes.length - 1) * gap) / 2;
    const best = {};
    for (const r of rows) {
      const v = Number(r[metric]) || 0;
      if (!(r.batch_size in best) || v < best[r.batch_size]) best[r.batch_size] = v;
    }
    sizes.forEach((bs, i) => {
      const t = tag(`<b>${bs.toLocaleString()}</b><small>batch size</small>`);
      t.position.set(gx0 + i * gap, -0.55, 1.4);
      this.group.add(t);
      const plate = new THREE.Mesh(new THREE.BoxGeometry(engines.length * step + 0.6, 0.06, 2.0),
        new THREE.MeshStandardMaterial({ color: 0x18224a, emissive: 0x24336b, emissiveIntensity: 0.4, transparent: true, opacity: 0.8 }));
      plate.position.set(gx0 + i * gap, 0.01, 0);
      this.group.add(plate);
    });
    for (const r of rows) {
      const i = sizes.indexOf(r.batch_size), j = engines.indexOf(r.pipeline);
      if (i < 0 || j < 0) continue;
      const v = Number(r[metric]) || 0;
      const h = Math.max(0.05, (v / max) * 7);
      const color = ENGINE_COLORS[r.pipeline] ?? 0xffffff;
      const mat = new THREE.MeshStandardMaterial({ color, emissive: color, emissiveIntensity: 0.22, roughness: 0.35, metalness: 0.15, transparent: true, opacity: 0.95 });
      const mesh = new THREE.Mesh(new THREE.BoxGeometry(1.0, 1, 1.0), mat);
      mesh.position.set(gx0 + i * gap + (j - (engines.length - 1) / 2) * step, 0, 0);
      mesh.scale.y = 0.001;
      const edges = new THREE.LineSegments(new THREE.EdgesGeometry(mesh.geometry), new THREE.LineBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.25 }));
      mesh.add(edges);
      const isBest = v === best[r.batch_size];
      const lab = tag(`<b>${v >= 100 ? v.toFixed(0) : v.toFixed(1)}</b>${isBest ? '<small style="color:#3ef0a1">★</small>' : ''}`);
      this.group.add(mesh, lab);
      this.bars.push({ mesh, lab, h, row: r, delay: (i * engines.length + j) * 0.06, t: 0 });
    }
    this.dirty = 120;
    this.legend?.(engines);
  }

  _hover(bar) {
    if (bar === this.hovered) return;
    if (this.hovered) this.hovered.mesh.material.emissiveIntensity = 0.22;
    this.hovered = bar;
    if (bar) bar.mesh.material.emissiveIntensity = 0.75;
    this.dirty = Math.max(this.dirty, 2);
    if (this.onHover) this.onHover(bar ? bar.row : null, this.mousePx);
  }

  _loop() {
    requestAnimationFrame(() => this._loop());
    const dt = Math.min(this.clock.getDelta(), 0.05);
    if (document.hidden || !this.container.offsetParent) return;
    this.controls.update();
    for (const b of this.bars) {
      b.t += dt;
      const k = Math.min(1, Math.max(0, (b.t - b.delay) / 0.9));
      const e = 1 - Math.pow(1 - k, 3);
      const h = Math.max(0.001, b.h * e);
      b.mesh.scale.y = h; b.mesh.position.y = h / 2;
      b.lab.position.set(b.mesh.position.x, h + 0.45, b.mesh.position.z);
      b.lab.element.style.opacity = k;
    }
    if (this.pick) {
      this.pick = false;
      this.ray.setFromCamera(this.mouse, this.camera);
      const hit = this.ray.intersectObjects(this.bars.map((b) => b.mesh), false)[0];
      this._hover(hit ? this.bars.find((b) => b.mesh === hit.object) : null);
    }
    if (this.dirty > 0) {
      this.dirty -= 1;
      this.renderer.render(this.scene, this.camera);
      this.labels.render(this.scene, this.camera);
    }
  }
}
