import * as THREE from 'three';
import { EffectComposer } from 'three/examples/jsm/postprocessing/EffectComposer.js';
import { RenderPass } from 'three/examples/jsm/postprocessing/RenderPass.js';
import { UnrealBloomPass } from 'three/examples/jsm/postprocessing/UnrealBloomPass.js';
import { OutputPass } from 'three/examples/jsm/postprocessing/OutputPass.js';

export const PALETTE = {
  bg: 0x04060e,
  cyan: 0x00f0ff,
  gold: 0xffb800,
  goldWarm: 0xff8c00,
  emerald: 0x00ff9d,
  violet: 0xa855f7,
  crimson: 0xff3358,
  slateMetal: 0x0d1424,
  darkChassis: 0x090e1a,
  edgeDim: 0x263859,
} as const;

export interface LabelSpec {
  id: string;
  anchor: THREE.Vector3;
  title: string;
  subtitle: string;
  badge?: string;
  accent: string;
  align?: 'center' | 'left' | 'right';
}

export interface ManagedLabel {
  spec: LabelSpec;
  el: HTMLDivElement;
  titleEl: HTMLSpanElement;
  subEl: HTMLSpanElement;
  badgeEl: HTMLSpanElement;
}

export interface NodeRig {
  group: THREE.Group;
  emissiveMats: THREE.MeshStandardMaterial[];
  edgeMat: THREE.LineBasicMaterial;
  beacon: THREE.Mesh;
  shockwave: THREE.Mesh;
  baseColor: THREE.Color;
  orbiters: THREE.Object3D[];
  setHealth: (state: 'healthy' | 'warning' | 'offline' | 'boost', t: number) => void;
}

export interface ConduitRig {
  group: THREE.Group;
  curve: THREE.CatmullRomCurve3;
  tubeMat: THREE.MeshBasicMaterial;
  glowMat: THREE.MeshBasicMaterial;
  particles: THREE.InstancedMesh;
  particleMat: THREE.MeshBasicMaterial;
  count: number;
  offsets: Float32Array;
  speeds: Float32Array;
  direction: 1 | -1;
  bidirectional: boolean;
  baseColor: THREE.Color;
  activeOpacity: number;
  speedMult: number;
  update: (t: number) => void;
  setVisual: (colorHex: number, opacity: number, speedMult: number) => void;
}

export interface CyberStage {
  scene: THREE.Scene;
  camera: THREE.PerspectiveCamera;
  renderer: THREE.WebGLRenderer;
  composer: EffectComposer;
  bloomPass: UnrealBloomPass;
  gridUniforms: { uTime: { value: number }; uPulseColor: { value: THREE.Color } };
  starfield: THREE.Points;
  resize: (width: number, height: number, dpr?: number) => void;
  render: (t: number) => void;
  dispose: () => void;
}

export function createCyberStage(canvas: HTMLCanvasElement, width: number, height: number, dpr = 2): CyberStage {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color(PALETTE.bg);
  scene.fog = new THREE.FogExp2(PALETTE.bg, 0.022);

  const camera = new THREE.PerspectiveCamera(38, width / Math.max(height, 1), 0.1, 160);
  camera.position.set(0, 7.2, 16.5);

  const renderer = new THREE.WebGLRenderer({
    canvas,
    antialias: true,
    alpha: false,
    powerPreference: 'high-performance',
    preserveDrawingBuffer: true,
  });
  renderer.setPixelRatio(Math.min(dpr, 2));
  renderer.setSize(width, height, false);
  renderer.toneMapping = THREE.ACESFilmicToneMapping;
  renderer.toneMappingExposure = 1.15;

  const composer = new EffectComposer(renderer);
  const renderPass = new RenderPass(scene, camera);
  const bloomPass = new UnrealBloomPass(
    new THREE.Vector2(Math.max(1, Math.floor(width / 2)), Math.max(1, Math.floor(height / 2))),
    0.46,
    0.44,
    0.36,
  );
  const outputPass = new OutputPass();
  composer.addPass(renderPass);
  composer.addPass(bloomPass);
  composer.addPass(outputPass);

  // Studio cyber-gold 4-point lighting
  scene.add(new THREE.AmbientLight(0x223456, 1.15));

  const keyLight = new THREE.DirectionalLight(0xe0f2fe, 1.45);
  keyLight.position.set(-6, 16, 12);
  scene.add(keyLight);

  const goldCoreLight = new THREE.PointLight(PALETTE.gold, 4.2, 24, 1.4);
  goldCoreLight.position.set(0, 4.5, 2.5);
  scene.add(goldCoreLight);

  const cyanLight = new THREE.PointLight(PALETTE.cyan, 3.0, 22, 1.5);
  cyanLight.position.set(-9, 3.5, 4);
  scene.add(cyanLight);

  const emeraldLight = new THREE.PointLight(PALETTE.emerald, 3.0, 22, 1.5);
  emeraldLight.position.set(9, 3.5, 4);
  scene.add(emeraldLight);

  // Custom GLSL cyber floor grid with radial sonar pulse
  const gridUniforms = {
    uTime: { value: 0 },
    uPulseColor: { value: new THREE.Color(PALETTE.gold) },
  };
  const gridMat = new THREE.ShaderMaterial({
    transparent: true,
    depthWrite: false,
    uniforms: gridUniforms,
    vertexShader: `
      varying vec3 vWorld;
      void main() {
        vec4 wp = modelMatrix * vec4(position, 1.0);
        vWorld = wp.xyz;
        gl_Position = projectionMatrix * viewMatrix * wp;
      }
    `,
    fragmentShader: `
      uniform float uTime;
      uniform vec3 uPulseColor;
      varying vec3 vWorld;

      float gridLine(vec2 p, float spacing, float width) {
        vec2 g = abs(fract(p / spacing - 0.5) - 0.5) / (fwidth(p / spacing) + 0.0001);
        return 1.0 - min(min(g.x, g.y), 1.0);
      }

      void main() {
        float dist = length(vWorld.xz);
        float fade = smoothstep(26.0, 4.0, dist);
        float minor = gridLine(vWorld.xz, 1.0, 1.0) * 0.22;
        float major = gridLine(vWorld.xz, 4.0, 1.4) * 0.48;

        float waveRadius = mod(uTime * 3.8, 22.0);
        float wave = exp(-abs(dist - waveRadius) * 1.15) * 0.65;

        vec3 baseCol = mix(vec3(0.05, 0.14, 0.28), vec3(0.0, 0.65, 0.85), major);
        vec3 col = baseCol * (minor + major) + uPulseColor * wave * (0.25 + major);
        float alpha = (minor + major + wave * 0.45) * fade * 0.85;
        gl_FragColor = vec4(col, alpha);
      }
    `,
  });
  const gridPlane = new THREE.Mesh(new THREE.PlaneGeometry(60, 60), gridMat);
  gridPlane.rotation.x = -Math.PI / 2;
  gridPlane.position.y = -2.25;
  scene.add(gridPlane);

  // Subtle ambient cyber dust / starfield
  const starCount = 260;
  const starPos = new Float32Array(starCount * 3);
  const starCol = new Float32Array(starCount * 3);
  const c1 = new THREE.Color(PALETTE.cyan);
  const c2 = new THREE.Color(PALETTE.gold);
  const c3 = new THREE.Color(PALETTE.emerald);
  for (let i = 0; i < starCount; i++) {
    // Deterministic pseudo-random distribution so every render matches
    const s1 = Math.sin(i * 12.9898) * 43758.5453;
    const s2 = Math.sin(i * 78.233 + 1.7) * 43758.5453;
    const s3 = Math.sin(i * 39.425 + 4.1) * 43758.5453;
    const r1 = s1 - Math.floor(s1);
    const r2 = s2 - Math.floor(s2);
    const r3 = s3 - Math.floor(s3);
    starPos[i * 3] = (r1 - 0.5) * 42;
    starPos[i * 3 + 1] = -1.8 + r2 * 14;
    starPos[i * 3 + 2] = (r3 - 0.5) * 28 - 4;
    const pick = i % 3 === 0 ? c2 : i % 3 === 1 ? c1 : c3;
    starCol[i * 3] = pick.r;
    starCol[i * 3 + 1] = pick.g;
    starCol[i * 3 + 2] = pick.b;
  }
  const starGeo = new THREE.BufferGeometry();
  starGeo.setAttribute('position', new THREE.BufferAttribute(starPos, 3));
  starGeo.setAttribute('color', new THREE.BufferAttribute(starCol, 3));
  const starMat = new THREE.PointsMaterial({
    size: 0.08,
    vertexColors: true,
    transparent: true,
    opacity: 0.55,
    blending: THREE.AdditiveBlending,
    depthWrite: false,
  });
  const starfield = new THREE.Points(starGeo, starMat);
  scene.add(starfield);

  return {
    scene,
    camera,
    renderer,
    composer,
    bloomPass,
    gridUniforms,
    starfield,
    resize(w: number, h: number, nextDpr = dpr) {
      const safeW = Math.max(1, Math.floor(w));
      const safeH = Math.max(1, Math.floor(h));
      camera.aspect = safeW / safeH;
      camera.updateProjectionMatrix();
      renderer.setPixelRatio(Math.min(nextDpr, 2));
      renderer.setSize(safeW, safeH, false);
      composer.setSize(safeW, safeH);
      bloomPass.resolution.set(Math.max(1, Math.floor(safeW / 2)), Math.max(1, Math.floor(safeH / 2)));
    },
    render(t: number) {
      gridUniforms.uTime.value = t;
      starfield.rotation.y = t * 0.015;
      composer.render();
    },
    dispose() {
      composer.dispose();
      renderer.dispose();
      gridGeoDispose(scene);
    },
  };
}

function gridGeoDispose(scene: THREE.Scene) {
  scene.traverse((obj) => {
    if (obj instanceof THREE.Mesh || obj instanceof THREE.LineSegments || obj instanceof THREE.Points) {
      obj.geometry.dispose();
      if (Array.isArray(obj.material)) {
        obj.material.forEach((m) => m.dispose());
      } else {
        obj.material.dispose();
      }
    }
  });
}

function addWireEdge(parent: THREE.Object3D, geo: THREE.BufferGeometry, edgeMat: THREE.LineBasicMaterial) {
  const edges = new THREE.EdgesGeometry(geo);
  const line = new THREE.LineSegments(edges, edgeMat);
  parent.add(line);
}

export function createHardwareNode(
  accentHex: number,
  kind: 'gpu' | 'mac' | 'robot' | 'client' | 'gateway' | 'shard',
): NodeRig {
  const group = new THREE.Group();
  const baseColor = new THREE.Color(accentHex);
  const emissiveMats: THREE.MeshStandardMaterial[] = [];
  const orbiters: THREE.Object3D[] = [];

  const metalMat = new THREE.MeshStandardMaterial({
    color: PALETTE.slateMetal,
    metalness: 0.85,
    roughness: 0.25,
  });
  const darkMat = new THREE.MeshStandardMaterial({
    color: PALETTE.darkChassis,
    metalness: 0.78,
    roughness: 0.35,
  });
  const edgeMat = new THREE.LineBasicMaterial({
    color: accentHex,
    transparent: true,
    opacity: 0.85,
  });
  const glowMat = new THREE.MeshStandardMaterial({
    color: accentHex,
    emissive: accentHex,
    emissiveIntensity: 1.8,
    metalness: 0.2,
    roughness: 0.15,
  });
  emissiveMats.push(glowMat);

  if (kind === 'gpu') {
    const baseGeo = new THREE.BoxGeometry(1.75, 0.38, 1.15);
    const base = new THREE.Mesh(baseGeo, metalMat);
    addWireEdge(base, baseGeo, edgeMat);
    group.add(base);

    const shroudGeo = new THREE.BoxGeometry(1.55, 0.34, 0.92);
    const shroud = new THREE.Mesh(shroudGeo, darkMat);
    shroud.position.y = 0.34;
    addWireEdge(shroud, shroudGeo, edgeMat);
    group.add(shroud);

    // Dual glowing GPU rotor rings
    for (const dx of [-0.4, 0.4]) {
      const ring = new THREE.Mesh(new THREE.TorusGeometry(0.24, 0.032, 12, 28), glowMat);
      ring.rotation.x = Math.PI / 2;
      ring.position.set(dx, 0.54, 0);
      group.add(ring);
      orbiters.push(ring);
    }
    // Heatsink light bar
    const bar = new THREE.Mesh(new THREE.BoxGeometry(1.42, 0.06, 0.08), glowMat);
    bar.position.set(0, 0.36, 0.48);
    group.add(bar);
  } else if (kind === 'mac') {
    const baseGeo = new THREE.CylinderGeometry(0.76, 0.82, 0.56, 8);
    const base = new THREE.Mesh(baseGeo, metalMat);
    base.position.y = 0.22;
    addWireEdge(base, baseGeo, edgeMat);
    group.add(base);

    const halo = new THREE.Mesh(new THREE.TorusGeometry(0.56, 0.035, 12, 32), glowMat);
    halo.rotation.x = Math.PI / 2;
    halo.position.y = 0.54;
    group.add(halo);
    orbiters.push(halo);
  } else if (kind === 'robot') {
    const baseGeo = new THREE.BoxGeometry(1.28, 0.48, 1.12);
    const base = new THREE.Mesh(baseGeo, metalMat);
    base.position.y = 0.18;
    addWireEdge(base, baseGeo, edgeMat);
    group.add(base);

    const cap = new THREE.Mesh(new THREE.BoxGeometry(0.9, 0.14, 0.78), darkMat);
    cap.position.y = 0.48;
    group.add(cap);

    // Dual edge telemetry masts
    for (const dx of [-0.38, 0.38]) {
      const mast = new THREE.Mesh(new THREE.CylinderGeometry(0.025, 0.025, 0.55, 8), metalMat);
      mast.position.set(dx, 0.75, -0.25);
      group.add(mast);
      const tip = new THREE.Mesh(new THREE.SphereGeometry(0.06, 12, 12), glowMat);
      tip.position.set(dx, 1.03, -0.25);
      group.add(tip);
    }
    const strip = new THREE.Mesh(new THREE.BoxGeometry(1.1, 0.06, 0.07), glowMat);
    strip.position.set(0, 0.24, 0.57);
    group.add(strip);
  } else if (kind === 'client') {
    const padGeo = new THREE.CylinderGeometry(0.62, 0.72, 0.22, 6);
    const pad = new THREE.Mesh(padGeo, metalMat);
    addWireEdge(pad, padGeo, edgeMat);
    group.add(pad);

    const crystal = new THREE.Mesh(new THREE.OctahedronGeometry(0.28, 0), glowMat);
    crystal.position.y = 0.56;
    group.add(crystal);
    orbiters.push(crystal);
  } else if (kind === 'gateway') {
    const bodyGeo = new THREE.CylinderGeometry(0.68, 0.78, 1.15, 6);
    const body = new THREE.Mesh(bodyGeo, metalMat);
    body.position.y = 0.45;
    addWireEdge(body, bodyGeo, edgeMat);
    group.add(body);

    const ring1 = new THREE.Mesh(new THREE.TorusGeometry(0.88, 0.032, 12, 36), glowMat);
    ring1.rotation.x = Math.PI / 2;
    ring1.position.y = 0.72;
    group.add(ring1);
    orbiters.push(ring1);
  } else {
    // shard pod
    const bodyGeo = new THREE.CylinderGeometry(0.82, 0.92, 0.72, 6);
    const body = new THREE.Mesh(bodyGeo, metalMat);
    body.position.y = 0.25;
    addWireEdge(body, bodyGeo, edgeMat);
    group.add(body);

    const core = new THREE.Mesh(new THREE.CylinderGeometry(0.45, 0.45, 0.84, 6), glowMat);
    core.position.y = 0.3;
    group.add(core);
  }

  // Status beacon orb
  const beacon = new THREE.Mesh(new THREE.SphereGeometry(0.09, 14, 14), glowMat);
  beacon.position.set(0, 0.92, 0);
  if (kind === 'gpu' || kind === 'mac' || kind === 'robot') {
    beacon.position.set(0, 0.78, 0);
  }
  group.add(beacon);

  // Expanding floor shockwave ring (hidden until failover/boost)
  const shockMat = new THREE.MeshBasicMaterial({
    color: accentHex,
    transparent: true,
    opacity: 0,
    blending: THREE.AdditiveBlending,
    side: THREE.DoubleSide,
    depthWrite: false,
  });
  const shockwave = new THREE.Mesh(new THREE.RingGeometry(0.75, 0.96, 36), shockMat);
  shockwave.rotation.x = -Math.PI / 2;
  shockwave.position.y = -0.18;
  group.add(shockwave);

  const tmpCol = new THREE.Color();

  return {
    group,
    emissiveMats,
    edgeMat,
    beacon,
    shockwave,
    baseColor,
    orbiters,
    setHealth(state, t) {
      if (state === 'offline') {
        tmpCol.setHex(PALETTE.crimson);
        const pulse = 0.35 + 0.65 * Math.abs(Math.sin(t * 7.5));
        glowMat.color.copy(tmpCol);
        glowMat.emissive.copy(tmpCol);
        glowMat.emissiveIntensity = 0.9 + pulse * 1.4;
        edgeMat.color.copy(tmpCol);
        edgeMat.opacity = 0.45 + pulse * 0.45;
        const s = 1 + ((t * 1.35) % 1) * 2.1;
        shockwave.scale.set(s, s, 1);
        shockMat.color.setHex(PALETTE.crimson);
        shockMat.opacity = (1 - ((t * 1.35) % 1)) * 0.72;
      } else if (state === 'boost') {
        tmpCol.setHex(PALETTE.gold);
        const pulse = 0.5 + 0.5 * Math.sin(t * 6.0);
        glowMat.color.copy(tmpCol);
        glowMat.emissive.copy(tmpCol);
        glowMat.emissiveIntensity = 2.4 + pulse * 1.2;
        edgeMat.color.copy(tmpCol);
        edgeMat.opacity = 1.0;
        const s = 1 + ((t * 0.9) % 1) * 1.7;
        shockwave.scale.set(s, s, 1);
        shockMat.color.setHex(PALETTE.gold);
        shockMat.opacity = (1 - ((t * 0.9) % 1)) * 0.55;
      } else if (state === 'warning') {
        tmpCol.setHex(PALETTE.goldWarm);
        glowMat.color.copy(tmpCol);
        glowMat.emissive.copy(tmpCol);
        glowMat.emissiveIntensity = 1.6;
        edgeMat.color.copy(tmpCol);
        edgeMat.opacity = 0.85;
        shockMat.opacity = 0;
      } else {
        glowMat.color.copy(baseColor);
        glowMat.emissive.copy(baseColor);
        glowMat.emissiveIntensity = 1.65 + 0.3 * Math.sin(t * 2.8);
        edgeMat.color.copy(baseColor);
        edgeMat.opacity = 0.82;
        shockMat.opacity = 0;
      }
    },
  };
}

export function createMonolithCore() {
  const group = new THREE.Group();

  const plinthGeo = new THREE.CylinderGeometry(1.75, 2.05, 0.42, 8);
  const plinthMat = new THREE.MeshStandardMaterial({
    color: PALETTE.darkChassis,
    metalness: 0.88,
    roughness: 0.22,
  });
  const plinth = new THREE.Mesh(plinthGeo, plinthMat);
  plinth.position.y = -0.32;
  addWireEdge(plinth, plinthGeo, new THREE.LineBasicMaterial({ color: PALETTE.gold, transparent: true, opacity: 0.8 }));
  group.add(plinth);

  // Sculpted central Rust Control Plane monolith
  const coreGeo = new THREE.CylinderGeometry(1.12, 1.28, 2.55, 8);
  const coreMat = new THREE.MeshStandardMaterial({
    color: 0x0a1120,
    metalness: 0.9,
    roughness: 0.2,
  });
  const core = new THREE.Mesh(coreGeo, coreMat);
  core.position.y = 1.15;
  addWireEdge(core, coreGeo, new THREE.LineBasicMaterial({ color: PALETTE.cyan, transparent: true, opacity: 0.75 }));
  group.add(core);

  // 8 vertical glowing cyber-gold energy slits around the monolith
  const slitMat = new THREE.MeshStandardMaterial({
    color: PALETTE.gold,
    emissive: PALETTE.gold,
    emissiveIntensity: 2.2,
    roughness: 0.1,
  });
  for (let i = 0; i < 8; i++) {
    const a = (i / 8) * Math.PI * 2 + Math.PI / 8;
    const slit = new THREE.Mesh(new THREE.BoxGeometry(0.08, 1.85, 0.08), slitMat);
    slit.position.set(Math.cos(a) * 1.18, 1.15, Math.sin(a) * 1.18);
    slit.rotation.y = -a;
    group.add(slit);
  }

  // Floating electric-cyan crown octahedron
  const crownMat = new THREE.MeshStandardMaterial({
    color: PALETTE.cyan,
    emissive: PALETTE.cyan,
    emissiveIntensity: 2.3,
    roughness: 0.1,
  });
  const crown = new THREE.Mesh(new THREE.OctahedronGeometry(0.42, 0), crownMat);
  crown.position.y = 3.05;
  group.add(crown);

  // Dual counter-rotating gyroscopic cyber-gold + cyan energy rings
  const ringGoldMat = new THREE.MeshStandardMaterial({
    color: PALETTE.gold,
    emissive: PALETTE.gold,
    emissiveIntensity: 2.1,
    roughness: 0.15,
  });
  const ringGold = new THREE.Mesh(new THREE.TorusGeometry(1.92, 0.04, 16, 64), ringGoldMat);
  ringGold.position.y = 1.35;
  group.add(ringGold);

  const ringCyanMat = new THREE.MeshStandardMaterial({
    color: PALETTE.cyan,
    emissive: PALETTE.cyan,
    emissiveIntensity: 2.0,
    roughness: 0.15,
  });
  const ringCyan = new THREE.Mesh(new THREE.TorusGeometry(2.22, 0.032, 16, 64), ringCyanMat);
  ringCyan.position.y = 1.35;
  group.add(ringCyan);

  // Bottom Durable Journal Ring (SQLite WAL / PostgreSQL v6 / Cloudflare DO)
  const journalGroup = new THREE.Group();
  journalGroup.position.y = -1.65;
  const journalBaseGeo = new THREE.CylinderGeometry(1.55, 1.65, 0.34, 8);
  const journalBase = new THREE.Mesh(journalBaseGeo, plinthMat);
  const journalEdgeMat = new THREE.LineBasicMaterial({ color: PALETTE.violet, transparent: true, opacity: 0.9 });
  addWireEdge(journalBase, journalBaseGeo, journalEdgeMat);
  journalGroup.add(journalBase);

  const journalHaloMat = new THREE.MeshStandardMaterial({
    color: PALETTE.violet,
    emissive: PALETTE.violet,
    emissiveIntensity: 1.9,
    roughness: 0.15,
  });
  const journalHalo = new THREE.Mesh(new THREE.TorusGeometry(1.78, 0.048, 14, 48), journalHaloMat);
  journalHalo.rotation.x = Math.PI / 2;
  journalGroup.add(journalHalo);
  group.add(journalGroup);

  return {
    group,
    crown,
    ringGold,
    ringCyan,
    slitMat,
    journalHalo,
    journalHaloMat,
    journalEdgeMat,
    update(t: number, durableBoost = false) {
      crown.rotation.y = t * 1.25;
      crown.position.y = 3.05 + Math.sin(t * 2.4) * 0.14;
      ringGold.rotation.x = Math.PI / 2 + Math.sin(t * 0.7) * 0.24;
      ringGold.rotation.y = t * 0.55;
      ringCyan.rotation.x = Math.PI / 2 - Math.cos(t * 0.6) * 0.28;
      ringCyan.rotation.z = -t * 0.42;
      slitMat.emissiveIntensity = 1.85 + 0.55 * Math.sin(t * 3.5);
      journalHalo.rotation.z = t * (durableBoost ? 1.8 : 0.45);
      if (durableBoost) {
        const flash = 0.5 + 0.5 * Math.sin(t * 8.0);
        journalHaloMat.color.setHex(PALETTE.gold);
        journalHaloMat.emissive.setHex(PALETTE.gold);
        journalHaloMat.emissiveIntensity = 2.5 + flash * 1.6;
        journalEdgeMat.color.setHex(PALETTE.gold);
      } else {
        journalHaloMat.color.setHex(PALETTE.violet);
        journalHaloMat.emissive.setHex(PALETTE.violet);
        journalHaloMat.emissiveIntensity = 1.65 + 0.35 * Math.sin(t * 2.6);
        journalEdgeMat.color.setHex(PALETTE.violet);
      }
    },
  };
}

export function createNatFirewallWall(xPos: number, height = 5.4, depth = 9.8) {
  const group = new THREE.Group();
  group.position.set(xPos, 0.55, 0);

  const uniforms = {
    uTime: { value: 0 },
  };
  const wallMat = new THREE.ShaderMaterial({
    transparent: true,
    side: THREE.DoubleSide,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
    uniforms,
    vertexShader: `
      varying vec2 vUv;
      void main() {
        vUv = uv;
        gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
      }
    `,
    fragmentShader: `
      uniform float uTime;
      varying vec2 vUv;

      void main() {
        float edgeX = min(vUv.x, 1.0 - vUv.x);
        float edgeY = min(vUv.y, 1.0 - vUv.y);
        float border = smoothstep(0.025, 0.0, min(edgeX, edgeY));

        float scan = sin((vUv.y * 58.0) - uTime * 3.2) * 0.5 + 0.5;
        float sweep = exp(-abs(vUv.y - fract(uTime * 0.22)) * 18.0);
        float gridX = smoothstep(0.92, 1.0, abs(sin(vUv.x * 34.0)));
        float gridY = smoothstep(0.92, 1.0, abs(sin(vUv.y * 22.0)));
        float grid = max(gridX, gridY) * 0.28;

        vec3 gold = vec3(1.0, 0.72, 0.0);
        vec3 warm = vec3(1.0, 0.42, 0.08);
        vec3 col = mix(gold, warm, vUv.y * 0.45);

        float body = 0.065 + scan * 0.045 + grid + sweep * 0.26;
        float alpha = clamp(body + border * 0.88, 0.0, 0.92);
        gl_FragColor = vec4(col * (1.0 + border * 0.9 + sweep * 0.8), alpha);
      }
    `,
  });

  const plane = new THREE.Mesh(new THREE.PlaneGeometry(depth, height), wallMat);
  plane.rotation.y = Math.PI / 2;
  group.add(plane);

  // Glowing perimeter cyber-gold laser rails
  const railMat = new THREE.MeshBasicMaterial({
    color: PALETTE.gold,
    transparent: true,
    opacity: 0.95,
  });
  const topRail = new THREE.Mesh(new THREE.BoxGeometry(0.06, 0.06, depth), railMat);
  topRail.position.y = height / 2;
  group.add(topRail);
  const botRail = new THREE.Mesh(new THREE.BoxGeometry(0.06, 0.06, depth), railMat);
  botRail.position.y = -height / 2;
  group.add(botRail);

  const portals: THREE.Mesh[] = [];
  const portalMat = new THREE.MeshBasicMaterial({
    color: PALETTE.emerald,
    transparent: true,
    opacity: 0.9,
    blending: THREE.AdditiveBlending,
    side: THREE.DoubleSide,
  });

  return {
    group,
    uniforms,
    addPortal(yLocal: number, zLocal: number) {
      const ring = new THREE.Mesh(new THREE.RingGeometry(0.18, 0.28, 28), portalMat.clone());
      ring.rotation.y = Math.PI / 2;
      ring.position.set(0.02, yLocal, zLocal);
      group.add(ring);
      portals.push(ring);
      return ring;
    },
    update(t: number) {
      uniforms.uTime.value = t;
      for (let i = 0; i < portals.length; i++) {
        const s = 0.94 + 0.14 * Math.sin(t * 4.5 + i * 1.4);
        portals[i].scale.set(s, s, 1);
      }
    },
  };
}

export function createEnergyConduit(
  points: THREE.Vector3[],
  colorHex: number,
  options: {
    particleCount?: number;
    direction?: 1 | -1;
    bidirectional?: boolean;
    radius?: number;
    speed?: number;
  } = {},
): ConduitRig {
  const {
    particleCount = 9,
    direction = 1,
    bidirectional = false,
    radius = 0.032,
    speed = 0.36,
  } = options;

  const group = new THREE.Group();
  const curve = new THREE.CatmullRomCurve3(points);
  const baseColor = new THREE.Color(colorHex);

  const tubeGeo = new THREE.TubeGeometry(curve, 48, radius, 8, false);
  const tubeMat = new THREE.MeshBasicMaterial({
    color: colorHex,
    transparent: true,
    opacity: 0.42,
    blending: THREE.AdditiveBlending,
    depthWrite: false,
  });
  group.add(new THREE.Mesh(tubeGeo, tubeMat));

  const glowGeo = new THREE.TubeGeometry(curve, 48, radius * 2.4, 8, false);
  const glowMat = new THREE.MeshBasicMaterial({
    color: colorHex,
    transparent: true,
    opacity: 0.14,
    blending: THREE.AdditiveBlending,
    depthWrite: false,
  });
  group.add(new THREE.Mesh(glowGeo, glowMat));

  // Stretched neon packet streak geometry aligned along +Z (for lookAt)
  const pGeo = new THREE.CapsuleGeometry(0.058, 0.28, 6, 10);
  pGeo.rotateX(Math.PI / 2);
  const particleMat = new THREE.MeshBasicMaterial({
    color: colorHex,
    transparent: true,
    opacity: 0.98,
    blending: THREE.AdditiveBlending,
    depthWrite: false,
  });
  const particles = new THREE.InstancedMesh(pGeo, particleMat, particleCount);
  particles.instanceMatrix.setUsage(THREE.DynamicDrawUsage);
  group.add(particles);

  const offsets = new Float32Array(particleCount);
  const speeds = new Float32Array(particleCount);
  for (let i = 0; i < particleCount; i++) {
    offsets[i] = i / particleCount;
    speeds[i] = speed * (0.85 + 0.3 * ((i * 37) % 10) / 10);
  }

  const dummy = new THREE.Object3D();
  const pos = new THREE.Vector3();
  const nextPos = new THREE.Vector3();

  let activeOpacity = 1.0;
  let speedMult = 1.0;

  return {
    group,
    curve,
    tubeMat,
    glowMat,
    particles,
    particleMat,
    count: particleCount,
    offsets,
    speeds,
    direction,
    bidirectional,
    baseColor,
    activeOpacity,
    speedMult,
    setVisual(nextColorHex: number, opacity: number, nextSpeedMult: number) {
      activeOpacity = opacity;
      speedMult = nextSpeedMult;
      tubeMat.color.setHex(nextColorHex);
      glowMat.color.setHex(nextColorHex);
      particleMat.color.setHex(nextColorHex);
      tubeMat.opacity = 0.42 * opacity;
      glowMat.opacity = 0.14 * opacity;
      particleMat.opacity = Math.min(1, 0.98 * opacity);
      particles.visible = opacity > 0.04;
    },
    update(t: number) {
      if (!particles.visible) return;
      for (let i = 0; i < particleCount; i++) {
        const dir = bidirectional ? (i % 2 === 0 ? 1 : -1) : direction;
        const raw = (offsets[i] + t * speeds[i] * speedMult * dir) % 1;
        const u = raw < 0 ? raw + 1 : raw;
        const uNext = Math.min(0.999, Math.max(0.001, u + 0.015 * dir));
        curve.getPointAt(u, pos);
        curve.getPointAt(uNext, nextPos);
        dummy.position.copy(pos);
        dummy.lookAt(nextPos);
        const edgeScale = Math.sin(u * Math.PI);
        const s = 0.65 + 0.55 * edgeScale;
        dummy.scale.set(s, s, s * (0.9 + speedMult * 0.25));
        dummy.updateMatrix();
        particles.setMatrixAt(i, dummy.matrix);
      }
      particles.instanceMatrix.needsUpdate = true;
    },
  };
}

export function createLabelOverlay(container: HTMLElement, specs: LabelSpec[]): ManagedLabel[] {
  container.innerHTML = '';
  return specs.map((spec) => {
    const el = document.createElement('div');
    el.className = `cyber3d-label align-${spec.align ?? 'center'}`;
    el.style.setProperty('--accent', spec.accent);

    const head = document.createElement('div');
    head.className = 'cyber3d-label-head';

    const dot = document.createElement('span');
    dot.className = 'cyber3d-dot';
    head.appendChild(dot);

    const titleEl = document.createElement('span');
    titleEl.className = 'cyber3d-title';
    titleEl.textContent = spec.title;
    head.appendChild(titleEl);

    const badgeEl = document.createElement('span');
    badgeEl.className = 'cyber3d-badge';
    badgeEl.textContent = spec.badge ?? '';
    badgeEl.style.display = spec.badge ? 'inline-block' : 'none';
    head.appendChild(badgeEl);

    const subEl = document.createElement('span');
    subEl.className = 'cyber3d-sub';
    subEl.textContent = spec.subtitle;

    el.appendChild(head);
    el.appendChild(subEl);
    container.appendChild(el);
    return { spec, el, titleEl, subEl, badgeEl };
  });
}

const _proj = new THREE.Vector3();

export function syncLabelOverlay(
  labels: ManagedLabel[],
  camera: THREE.Camera,
  width: number,
  height: number,
) {
  const placed: Array<{ item: ManagedLabel; x: number; y: number; w: number; h: number }> = [];
  for (const item of labels) {
    _proj.copy(item.spec.anchor).project(camera);
    const visible = _proj.z > -1 && _proj.z < 1;
    item.el.style.opacity = visible ? '1' : '0';
    if (!visible) continue;
    const x = (_proj.x * 0.5 + 0.5) * width;
    const y = (-_proj.y * 0.5 + 0.5) * height;
    const rect = item.el.getBoundingClientRect();
    const w = rect.width || 190;
    const h = rect.height || 44;
    placed.push({ item, x, y, w, h });
  }

  // Deterministic 2D vertical de-overlap so projected HUD cards never collide
  placed.sort((a, b) => a.y - b.y);
  for (let pass = 0; pass < 4; pass++) {
    for (let i = 0; i < placed.length; i++) {
      for (let j = i + 1; j < placed.length; j++) {
        const a = placed[i];
        const b = placed[j];
        const overlapX = (a.w + b.w) * 0.5 + 10 - Math.abs(a.x - b.x);
        const overlapY = (a.h + b.h) * 0.5 + 8 - Math.abs(a.y - b.y);
        if (overlapX > 0 && overlapY > 0) {
          const push = overlapY * 0.52;
          a.y -= push;
          b.y += push;
        }
      }
    }
  }

  const padX = 10;
  const minY = 28;
  const maxY = height - 28;
  for (const p of placed) {
    const cx = Math.max(p.w * 0.5 + padX, Math.min(width - p.w * 0.5 - padX, p.x));
    const cy = Math.max(minY, Math.min(maxY, p.y));
    p.item.el.style.transform = `translate3d(${cx.toFixed(1)}px, ${cy.toFixed(1)}px, 0) translate(-50%, -50%)`;
  }
}
