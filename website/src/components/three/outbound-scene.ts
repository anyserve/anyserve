import * as THREE from 'three';
import {
  PALETTE,
  createCyberStage,
  createEnergyConduit,
  createHardwareNode,
  createLabelOverlay,
  createMonolithCore,
  createNatFirewallWall,
  syncLabelOverlay,
  type ConduitRig,
  type ManagedLabel,
  type NodeRig,
} from './primitives';

export type OutboundMode = 'outbound' | 'failover' | 'durable';

export interface OutboundSceneController {
  setMode: (mode: OutboundMode) => void;
  setPointer: (nx: number, ny: number) => void;
  setCameraPose: (pos: [number, number, number], target: [number, number, number]) => void;
  clearCameraOverride: () => void;
  resize: (width: number, height: number, dpr?: number) => void;
  renderAt: (t: number) => void;
  dispose: () => void;
}

export function mountOutboundScene(
  canvas: HTMLCanvasElement,
  labelLayer: HTMLElement,
  width: number,
  height: number,
  dpr = 2,
): OutboundSceneController {
  const stage = createCyberStage(canvas, width, height, dpr);
  const { scene, camera } = stage;

  const monolith = createMonolithCore();
  monolith.group.position.set(-0.35, -0.35, 0);
  scene.add(monolith.group);

  // Holographic Cyber-Gold NAT / Firewall glass wall between Control Plane and Outbound Workers
  const natWall = createNatFirewallWall(3.25, 5.4, 12.2);
  scene.add(natWall.group);

  // Left flank: 4 Client entry points
  const clientSpecs: Array<{
    id: string;
    pos: [number, number, number];
    title: string;
    subtitle: string;
  }> = [
    { id: 'cli', pos: [-7.1, -0.3, -4.35], title: 'CLI & Apps', subtitle: 'anyserve invoke / submit' },
    { id: 'sdk', pos: [-7.75, -0.3, -1.45], title: 'Python & Rust SDK', subtitle: 'gRPC / wss:// duplex' },
    { id: 'openai', pos: [-7.75, -0.3, 1.45], title: 'OpenAI & ComfyUI', subtitle: 'HTTP proxy & studio' },
    { id: 'ros2', pos: [-7.1, -0.3, 4.35], title: 'ROS 2 & Browser', subtitle: 'wss:// + WebRTC P2P' },
  ];

  const clientNodes: NodeRig[] = [];
  const clientConduits: ConduitRig[] = [];

  for (const c of clientSpecs) {
    const node = createHardwareNode(PALETTE.cyan, 'client');
    node.group.position.set(...c.pos);
    scene.add(node.group);
    clientNodes.push(node);

    const start = new THREE.Vector3(c.pos[0] + 0.55, c.pos[1] + 0.42, c.pos[2]);
    const mid = new THREE.Vector3((c.pos[0] - 0.35) * 0.52, 0.95, c.pos[2] * 0.48);
    const end = new THREE.Vector3(-1.55, 0.72, c.pos[2] * 0.24);
    const conduit = createEnergyConduit([start, mid, end], PALETTE.cyan, {
      particleCount: 8,
      bidirectional: true,
      speed: 0.42,
    });
    scene.add(conduit.group);
    clientConduits.push(conduit);
  }

  // Right flank (behind NAT): 4 heterogeneous workers dialing OUT
  const workerSpecs: Array<{
    id: 'rtx' | 'mac' | 'jetson' | 'spot';
    kind: 'gpu' | 'mac' | 'robot';
    accent: number;
    pos: [number, number, number];
    title: string;
    subtitle: string;
    badge: string;
  }> = [
    {
      id: 'rtx',
      kind: 'gpu',
      accent: PALETTE.emerald,
      pos: [7.2, -0.25, -4.4],
      title: 'Home RTX 4090',
      subtitle: 'local-gpu · 24 GB · vLLM',
      badge: 'HEALTHY',
    },
    {
      id: 'mac',
      kind: 'mac',
      accent: PALETTE.emerald,
      pos: [7.85, -0.25, -1.45],
      title: 'Mac Studio M4',
      subtitle: 'local-gpu · 128 GB · MLX',
      badge: 'HEALTHY',
    },
    {
      id: 'jetson',
      kind: 'robot',
      accent: PALETTE.emerald,
      pos: [7.85, -0.25, 1.45],
      title: 'Jetson Orin Arm',
      subtitle: 'edge-robotics · SmolVLA',
      badge: 'HEALTHY',
    },
    {
      id: 'spot',
      kind: 'gpu',
      accent: PALETTE.gold,
      pos: [7.2, -0.25, 4.4],
      title: 'Cloud Spot A100',
      subtitle: 'cloud-spot · auto spillover',
      badge: 'STANDBY',
    },
  ];

  const workerNodes: Record<string, NodeRig> = {};
  const workerConduits: Record<string, ConduitRig> = {};
  const workerPortals: Record<string, THREE.Mesh> = {};

  for (const w of workerSpecs) {
    const node = createHardwareNode(w.accent, w.kind);
    node.group.position.set(...w.pos);
    scene.add(node.group);
    workerNodes[w.id] = node;

    const wallZ = w.pos[2] * 0.72;
    const wallY = 0.65;
    workerPortals[w.id] = natWall.addPortal(wallY - 0.55, wallZ);

    // Outbound direction: Worker (right) -> NAT Portal -> Control Plane (center)
    const pWorker = new THREE.Vector3(w.pos[0] - 0.78, w.pos[1] + 0.44, w.pos[2]);
    const pWall = new THREE.Vector3(3.15, wallY, wallZ);
    const pCore = new THREE.Vector3(0.95, 0.78, w.pos[2] * 0.24);
    const conduit = createEnergyConduit([pWorker, pWall, pCore], w.accent, {
      particleCount: 10,
      direction: 1, // flows right -> left (outbound dial-out!)
      speed: w.id === 'spot' ? 0.22 : 0.44,
    });
    scene.add(conduit.group);
    workerConduits[w.id] = conduit;
  }

  // Dedicated durable commit vertical conduit (Control Plane -> SQLite WAL / PG Journal Ring)
  const journalConduit = createEnergyConduit(
    [
      new THREE.Vector3(-0.35, 0.4, 0.55),
      new THREE.Vector3(-0.35, -0.75, 0.85),
      new THREE.Vector3(-0.35, -1.78, 0.55),
    ],
    PALETTE.violet,
    { particleCount: 7, bidirectional: true, radius: 0.036, speed: 0.55 },
  );
  scene.add(journalConduit.group);

  // Projected 2D crisp HTML labels
  const labels: ManagedLabel[] = createLabelOverlay(labelLayer, [
    {
      id: 'core',
      anchor: new THREE.Vector3(-1.85, 3.85, 0.2),
      title: 'AnyServe Control Plane',
      subtitle: 'Single Rust Binary · gRPC :50052 · WSS :3001',
      badge: 'v0.8.0',
      accent: '#ffb800',
    },
    {
      id: 'journal',
      anchor: new THREE.Vector3(-0.35, -2.35, 1.9),
      title: 'Durable Journal Ring',
      subtitle: 'SQLite WAL FULL (2 fsyncs) · PG v6 · Cloudflare DO',
      accent: '#a855f7',
    },
    {
      id: 'nat',
      anchor: new THREE.Vector3(3.85, 4.15, -2.4),
      title: 'NAT / FIREWALL',
      subtitle: 'Outbound Tunnels · 0 Inbound Ports',
      accent: '#ffb800',
    },
    ...clientSpecs.map((c) => ({
      id: c.id,
      anchor: new THREE.Vector3(c.pos[0] - 1.1, c.pos[1] + 1.05, c.pos[2]),
      title: c.title,
      subtitle: c.subtitle,
      accent: '#00f0ff',
    })),
    ...workerSpecs.map((w) => ({
      id: w.id,
      anchor: new THREE.Vector3(w.pos[0] + 1.15, w.pos[1] + 1.15, w.pos[2]),
      title: w.title,
      subtitle: w.subtitle,
      badge: w.badge,
      accent: w.id === 'spot' ? '#ffb800' : '#00ff9d',
    })),
  ]);
  const labelMap = new Map(labels.map((l) => [l.spec.id, l]));

  let mode: OutboundMode = 'outbound';
  let pointerX = 0;
  let pointerY = 0;
  let curW = width;
  let curH = height;
  let camOverride: { pos: THREE.Vector3; target: THREE.Vector3 } | null = null;
  const lookTarget = new THREE.Vector3(0.2, 0.35, 0);

  function applyModeLabels() {
    const rtxLabel = labelMap.get('rtx');
    const macLabel = labelMap.get('mac');
    const spotLabel = labelMap.get('spot');
    const journalLabel = labelMap.get('journal');
    const natLabel = labelMap.get('nat');

    if (mode === 'failover') {
      if (rtxLabel) {
        rtxLabel.badgeEl.textContent = 'OFFLINE';
        rtxLabel.el.style.setProperty('--accent', '#ff3358');
        rtxLabel.subEl.textContent = 'disconnected · 0 jobs dropped';
      }
      if (macLabel) {
        macLabel.badgeEl.textContent = 'ABSORBING';
        macLabel.el.style.setProperty('--accent', '#00ff9d');
        macLabel.subEl.textContent = 'local-gpu · taking primary load';
      }
      if (spotLabel) {
        spotLabel.badgeEl.textContent = 'SPILLOVER';
        spotLabel.el.style.setProperty('--accent', '#ffb800');
        spotLabel.subEl.textContent = 'cloud-spot · active burst';
      }
      if (journalLabel) {
        journalLabel.el.style.setProperty('--accent', '#a855f7');
        journalLabel.subEl.textContent = 'SQLite WAL FULL · lease recovery ready';
      }
      if (natLabel) {
        natLabel.subEl.textContent = 'Failover <12ms · 0 Open Inbound Ports';
      }
    } else if (mode === 'durable') {
      if (rtxLabel) {
        rtxLabel.badgeEl.textContent = 'HEALTHY';
        rtxLabel.el.style.setProperty('--accent', '#00ff9d');
        rtxLabel.subEl.textContent = 'Invoke 16,896 req/s (0 fsync)';
      }
      if (macLabel) {
        macLabel.badgeEl.textContent = 'DURABLE';
        macLabel.el.style.setProperty('--accent', '#ffb800');
        macLabel.subEl.textContent = 'Submit AcceptAndStart (2 fsyncs)';
      }
      if (spotLabel) {
        spotLabel.badgeEl.textContent = 'STANDBY';
        spotLabel.el.style.setProperty('--accent', '#ffb800');
        spotLabel.subEl.textContent = 'cloud-spot · auto spillover';
      }
      if (journalLabel) {
        journalLabel.el.style.setProperty('--accent', '#ffb800');
        journalLabel.subEl.textContent = 'AcceptAndStart · 1,175 req/s · 13.58 ms p50';
      }
      if (natLabel) {
        natLabel.subEl.textContent = 'Cyan: Ephemeral Invoke · Gold: Durable Submit';
      }
    } else {
      if (rtxLabel) {
        rtxLabel.badgeEl.textContent = 'HEALTHY';
        rtxLabel.el.style.setProperty('--accent', '#00ff9d');
        rtxLabel.subEl.textContent = 'local-gpu · 24 GB · vLLM';
      }
      if (macLabel) {
        macLabel.badgeEl.textContent = 'HEALTHY';
        macLabel.el.style.setProperty('--accent', '#00ff9d');
        macLabel.subEl.textContent = 'local-gpu · 128 GB · MLX';
      }
      if (spotLabel) {
        spotLabel.badgeEl.textContent = 'STANDBY';
        spotLabel.el.style.setProperty('--accent', '#ffb800');
        spotLabel.subEl.textContent = 'cloud-spot · auto spillover';
      }
      if (journalLabel) {
        journalLabel.el.style.setProperty('--accent', '#a855f7');
        journalLabel.subEl.textContent = 'SQLite WAL FULL (2 fsyncs) · PG v6 · Cloudflare DO';
      }
      if (natLabel) {
        natLabel.subEl.textContent = 'Outbound-Only Tunnels · 0 Open Inbound Ports';
      }
    }
  }

  applyModeLabels();

  return {
    setMode(next: OutboundMode) {
      mode = next;
      applyModeLabels();
    },
    setPointer(nx: number, ny: number) {
      pointerX = Math.max(-1, Math.min(1, nx));
      pointerY = Math.max(-1, Math.min(1, ny));
    },
    setCameraPose(pos, target) {
      camOverride = {
        pos: new THREE.Vector3(...pos),
        target: new THREE.Vector3(...target),
      };
    },
    clearCameraOverride() {
      camOverride = null;
    },
    resize(w: number, h: number, nextDpr = dpr) {
      curW = w;
      curH = h;
      stage.resize(w, h, nextDpr);
    },
    renderAt(t: number) {
      if (camOverride) {
        camera.position.copy(camOverride.pos);
        camera.lookAt(camOverride.target);
      } else {
        const aspect = curW / Math.max(curH, 1);
        const zoomOut = Math.max(1, Math.min(1.42, 1.72 / Math.max(aspect, 0.9)));
        const swayX = Math.sin(t * 0.24) * 0.85 + pointerX * 1.45;
        const swayY = 8.45 * zoomOut + Math.cos(t * 0.18) * 0.25 - pointerY * 0.8;
        camera.position.set(0.35 + swayX, swayY, 19.2 * zoomOut);
        camera.lookAt(lookTarget);
      }

      const isDurable = mode === 'durable';
      const isFailover = mode === 'failover';

      stage.gridUniforms.uPulseColor.value.setHex(
        isFailover ? PALETTE.crimson : isDurable ? PALETTE.gold : PALETTE.gold,
      );

      monolith.update(t, isDurable);
      natWall.update(t);

      // Animate clients
      for (let i = 0; i < clientNodes.length; i++) {
        clientNodes[i].setHealth('healthy', t + i * 0.5);
        clientNodes[i].orbiters.forEach((o) => {
          o.rotation.y = t * 1.1 + i;
        });
        const col = isDurable && i % 2 === 1 ? PALETTE.gold : PALETTE.cyan;
        clientConduits[i].setVisual(col, 1.0, isDurable ? 1.2 : 1.0);
        clientConduits[i].update(t);
      }

      // Animate workers based on active scenario
      workerNodes.rtx.setHealth(isFailover ? 'offline' : 'healthy', t);
      workerNodes.mac.setHealth(isFailover ? 'healthy' : isDurable ? 'boost' : 'healthy', t + 0.6);
      workerNodes.jetson.setHealth('healthy', t + 1.2);
      workerNodes.spot.setHealth(isFailover ? 'boost' : 'healthy', t + 1.8);

      for (const n of Object.values(workerNodes)) {
        n.orbiters.forEach((o) => {
          o.rotation.z = t * 2.1;
        });
      }

      // Worker conduits & NAT portals
      const rtxPortalMat = workerPortals.rtx.material as THREE.MeshBasicMaterial;
      const spotPortalMat = workerPortals.spot.material as THREE.MeshBasicMaterial;

      if (isFailover) {
        workerConduits.rtx.setVisual(PALETTE.crimson, 0.16, 0.08);
        rtxPortalMat.color.setHex(PALETTE.crimson);
        rtxPortalMat.opacity = 0.25 + 0.2 * Math.abs(Math.sin(t * 7));

        workerConduits.mac.setVisual(PALETTE.emerald, 1.25, 1.85);
        workerConduits.jetson.setVisual(PALETTE.emerald, 0.9, 1.0);
        workerConduits.spot.setVisual(PALETTE.gold, 1.35, 2.1);
        spotPortalMat.color.setHex(PALETTE.gold);
        spotPortalMat.opacity = 1.0;
      } else if (isDurable) {
        workerConduits.rtx.setVisual(PALETTE.cyan, 1.1, 1.75);
        rtxPortalMat.color.setHex(PALETTE.cyan);
        rtxPortalMat.opacity = 0.9;

        workerConduits.mac.setVisual(PALETTE.gold, 1.25, 1.35);
        workerConduits.jetson.setVisual(PALETTE.emerald, 0.95, 1.0);
        workerConduits.spot.setVisual(PALETTE.gold, 0.4, 0.45);
        spotPortalMat.color.setHex(PALETTE.gold);
        spotPortalMat.opacity = 0.55;
      } else {
        workerConduits.rtx.setVisual(PALETTE.emerald, 1.05, 1.15);
        rtxPortalMat.color.setHex(PALETTE.emerald);
        rtxPortalMat.opacity = 0.92;

        workerConduits.mac.setVisual(PALETTE.emerald, 1.05, 1.05);
        workerConduits.jetson.setVisual(PALETTE.emerald, 1.0, 0.95);
        workerConduits.spot.setVisual(PALETTE.gold, 0.35, 0.42);
        spotPortalMat.color.setHex(PALETTE.gold);
        spotPortalMat.opacity = 0.45;
      }

      for (const c of Object.values(workerConduits)) {
        c.update(t);
      }

      journalConduit.setVisual(
        isDurable ? PALETTE.gold : PALETTE.violet,
        isDurable ? 1.35 : 0.72,
        isDurable ? 1.9 : 0.85,
      );
      journalConduit.update(t);

      stage.render(t);
      syncLabelOverlay(labels, camera, curW, curH);
    },
    dispose() {
      stage.dispose();
    },
  };
}
