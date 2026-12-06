import * as THREE from 'three';
import {
  PALETTE,
  createCyberStage,
  createEnergyConduit,
  createHardwareNode,
  createLabelOverlay,
  syncLabelOverlay,
  type ConduitRig,
  type ManagedLabel,
  type NodeRig,
} from './primitives';

export type ShardingMode = 'steady' | 'failover';

export interface ShardingSceneController {
  setMode: (mode: ShardingMode) => void;
  setPointer: (nx: number, ny: number) => void;
  setCameraPose: (pos: [number, number, number], target: [number, number, number]) => void;
  clearCameraOverride: () => void;
  resize: (width: number, height: number, dpr?: number) => void;
  renderAt: (t: number) => void;
  dispose: () => void;
}

export function mountShardingScene(
  canvas: HTMLCanvasElement,
  labelLayer: HTMLElement,
  width: number,
  height: number,
  dpr = 2,
): ShardingSceneController {
  const stage = createCyberStage(canvas, width, height, dpr);
  const { scene, camera } = stage;

  // Left: 2 Stateless anyserve gateway routers
  const gwPos: [number, number, number][] = [
    [-6.6, 0.1, -1.55],
    [-6.6, 0.1, 1.55],
  ];
  const gateways = gwPos.map((p) => {
    const n = createHardwareNode(PALETTE.cyan, 'gateway');
    n.group.position.set(...p);
    scene.add(n.group);
    return n;
  });

  // Center: 3 Virtual Shards (Active Leader + Warm Standby)
  const shardZ = [-4.15, 0.0, 4.15];
  const shardColors = [PALETTE.emerald, PALETTE.cyan, PALETTE.gold];
  const leaders: NodeRig[] = [];
  const standbys: NodeRig[] = [];
  const gwToLeader: ConduitRig[] = [];
  const gwToStandby0 = createEnergyConduit(
    [new THREE.Vector3(-5.8, 0.65, -1.4), new THREE.Vector3(-2.1, 1.55, -3.55), new THREE.Vector3(2.8, 0.65, -4.15)],
    PALETTE.gold,
    { particleCount: 9, direction: 1, speed: 0.55 },
  );
  scene.add(gwToStandby0.group);

  const leaderToPg: ConduitRig[] = [];
  const standby0ToPg = createEnergyConduit(
    [new THREE.Vector3(3.4, 0.1, -4.15), new THREE.Vector3(3.3, -1.0, -2.6), new THREE.Vector3(1.6, -1.75, -1.2)],
    PALETTE.gold,
    { particleCount: 8, bidirectional: true, radius: 0.036, speed: 0.62 },
  );
  scene.add(standby0ToPg.group);

  for (let i = 0; i < 3; i++) {
    const z = shardZ[i];
    const col = shardColors[i];

    const leader = createHardwareNode(col, 'shard');
    leader.group.position.set(-1.1, 0.05, z);
    scene.add(leader.group);
    leaders.push(leader);

    const standby = createHardwareNode(0x3b82f6, 'shard');
    standby.group.position.set(3.5, 0.05, z);
    standby.group.scale.set(0.84, 0.84, 0.84);
    scene.add(standby.group);
    standbys.push(standby);

    // Gateway -> Leader conduit
    const gwSrc = gwPos[i < 2 ? 0 : 1];
    const cGw = createEnergyConduit(
      [
        new THREE.Vector3(gwSrc[0] + 0.72, 0.68, gwSrc[2]),
        new THREE.Vector3(-4.0, 1.25, (gwSrc[2] + z) * 0.5),
        new THREE.Vector3(-1.95, 0.58, z),
      ],
      col,
      { particleCount: 9, bidirectional: true, speed: 0.45 },
    );
    scene.add(cGw.group);
    gwToLeader.push(cGw);

    // Leader -> PostgreSQL v6 Fenced Ring conduit
    const cPg = createEnergyConduit(
      [
        new THREE.Vector3(-1.1, -0.1, z),
        new THREE.Vector3(0.05, -1.05, z * 0.55),
        new THREE.Vector3(0.95, -1.78, z * 0.28),
      ],
      PALETTE.gold,
      { particleCount: 7, bidirectional: true, radius: 0.032, speed: 0.44 },
    );
    scene.add(cPg.group);
    leaderToPg.push(cPg);
  }

  // Bottom monumental PostgreSQL v6 Fenced Lease Ring
  const pgGroup = new THREE.Group();
  pgGroup.position.set(1.15, -1.9, 0);
  const pgDiskGeo = new THREE.CylinderGeometry(2.55, 2.75, 0.36, 12);
  const pgDisk = new THREE.Mesh(
    pgDiskGeo,
    new THREE.MeshStandardMaterial({ color: PALETTE.darkChassis, metalness: 0.9, roughness: 0.22 }),
  );
  pgDisk.add(
    new THREE.LineSegments(
      new THREE.EdgesGeometry(pgDiskGeo),
      new THREE.LineBasicMaterial({ color: PALETTE.gold, transparent: true, opacity: 0.9 }),
    ),
  );
  pgGroup.add(pgDisk);

  const pgRingMat = new THREE.MeshStandardMaterial({
    color: PALETTE.gold,
    emissive: PALETTE.gold,
    emissiveIntensity: 2.2,
    roughness: 0.12,
  });
  const pgRing = new THREE.Mesh(new THREE.TorusGeometry(2.92, 0.055, 16, 64), pgRingMat);
  pgRing.rotation.x = Math.PI / 2;
  pgGroup.add(pgRing);

  const pgInnerRing = new THREE.Mesh(
    new THREE.TorusGeometry(1.92, 0.032, 12, 48),
    new THREE.MeshStandardMaterial({ color: PALETTE.violet, emissive: PALETTE.violet, emissiveIntensity: 1.9 }),
  );
  pgInnerRing.rotation.x = Math.PI / 2;
  pgInnerRing.position.y = 0.22;
  pgGroup.add(pgInnerRing);
  scene.add(pgGroup);

  // Far right: Optional Redis / NATS Watch Fan-out Relay
  const relayNode = createHardwareNode(PALETTE.violet, 'gateway');
  relayNode.group.position.set(6.95, 0.2, 0);
  scene.add(relayNode.group);

  const relayConduit = createEnergyConduit(
    [new THREE.Vector3(3.8, 0.55, 0), new THREE.Vector3(5.4, 1.15, 0), new THREE.Vector3(6.2, 0.65, 0)],
    PALETTE.violet,
    { particleCount: 7, direction: 1, speed: 0.42 },
  );
  scene.add(relayConduit.group);

  const labels: ManagedLabel[] = createLabelOverlay(labelLayer, [
    {
      id: 'gw',
      anchor: new THREE.Vector3(-6.9, 2.25, 0),
      title: 'Stateless Gateway',
      subtitle: 'anyserve gateway · xxhash3_64(ns) % S',
      badge: 'L7 POOL',
      accent: '#00f0ff',
    },
    {
      id: 's0',
      anchor: new THREE.Vector3(-1.6, 1.45, -4.15),
      title: 'Shard 0 Leader',
      subtitle: 'ns: prod-llm · gen #41 · FOR KEY SHARE',
      badge: 'ACTIVE',
      accent: '#00ff9d',
    },
    {
      id: 's0-stby',
      anchor: new THREE.Vector3(4.15, 1.45, -4.15),
      title: 'Shard 0 Standby',
      subtitle: 'warm replica · /readyz 503',
      badge: 'STANDBY',
      accent: '#3b82f6',
    },
    {
      id: 's1',
      anchor: new THREE.Vector3(-1.6, 1.45, 0.0),
      title: 'Shard 1 Leader',
      subtitle: 'ns: robotics · gen #18 · independent lock',
      badge: 'ACTIVE',
      accent: '#00f0ff',
    },
    {
      id: 's2',
      anchor: new THREE.Vector3(-1.6, 1.45, 4.15),
      title: 'Shard 2 Leader',
      subtitle: 'ns: studio-fx · gen #27 · independent lock',
      badge: 'ACTIVE',
      accent: '#ffb800',
    },
    {
      id: 'pg',
      anchor: new THREE.Vector3(2.3, -2.55, 3.2),
      title: 'PostgreSQL v6 Fenced Lease Ring',
      subtitle: 'FOR UPDATE acquire · FOR NO KEY UPDATE renew · FOR KEY SHARE writes',
      badge: 'RPO = 0',
      accent: '#ffb800',
    },
    {
      id: 'relay',
      anchor: new THREE.Vector3(7.2, 2.0, 0),
      title: 'Watch Relay (Opt)',
      subtitle: 'Redis Streams / NATS fan-out',
      accent: '#a855f7',
    },
  ]);
  const labelMap = new Map(labels.map((l) => [l.spec.id, l]));

  let mode: ShardingMode = 'steady';
  let pointerX = 0;
  let pointerY = 0;
  let curW = width;
  let curH = height;
  let camOverride: { pos: THREE.Vector3; target: THREE.Vector3 } | null = null;
  const lookTarget = new THREE.Vector3(0.4, -0.1, 0);

  function applyModeLabels() {
    const s0 = labelMap.get('s0');
    const stby = labelMap.get('s0-stby');
    const pg = labelMap.get('pg');
    if (mode === 'failover') {
      if (s0) {
        s0.badgeEl.textContent = 'FENCED';
        s0.el.style.setProperty('--accent', '#ff3358');
        s0.subEl.textContent = 'LeaseDeadline self-fenced · gen #41 rejected';
      }
      if (stby) {
        stby.badgeEl.textContent = 'LEADER #42';
        stby.el.style.setProperty('--accent', '#ffb800');
        stby.subEl.textContent = 'FOR UPDATE promoted · serving traffic';
      }
      if (pg) {
        pg.badgeEl.textContent = 'GEN #42';
      }
    } else {
      if (s0) {
        s0.badgeEl.textContent = 'ACTIVE';
        s0.el.style.setProperty('--accent', '#00ff9d');
        s0.subEl.textContent = 'ns: prod-llm · gen #41 · FOR KEY SHARE';
      }
      if (stby) {
        stby.badgeEl.textContent = 'STANDBY';
        stby.el.style.setProperty('--accent', '#3b82f6');
        stby.subEl.textContent = 'warm replica · /readyz 503';
      }
      if (pg) {
        pg.badgeEl.textContent = 'RPO = 0';
      }
    }
  }
  applyModeLabels();

  return {
    setMode(next: ShardingMode) {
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
        const swayX = Math.sin(t * 0.22) * 0.8 + pointerX * 1.4;
        const swayY = 8.6 * zoomOut + Math.cos(t * 0.17) * 0.25 - pointerY * 0.75;
        camera.position.set(0.4 + swayX, swayY, 19.2 * zoomOut);
        camera.lookAt(lookTarget);
      }

      const isFail = mode === 'failover';
      stage.gridUniforms.uPulseColor.value.setHex(isFail ? PALETTE.gold : PALETTE.cyan);

      gateways.forEach((g, i) => {
        g.setHealth('healthy', t + i);
        g.orbiters.forEach((o) => {
          o.rotation.z = t * 1.5;
        });
      });

      leaders[0].setHealth(isFail ? 'offline' : 'healthy', t);
      leaders[1].setHealth('healthy', t + 0.7);
      leaders[2].setHealth('healthy', t + 1.4);

      standbys[0].setHealth(isFail ? 'boost' : 'healthy', t + 0.3);
      standbys[1].setHealth('healthy', t + 1.1);
      standbys[2].setHealth('healthy', t + 1.9);

      if (isFail) {
        gwToLeader[0].setVisual(PALETTE.crimson, 0.14, 0.05);
        leaderToPg[0].setVisual(PALETTE.crimson, 0.12, 0.05);
        gwToStandby0.setVisual(PALETTE.gold, 1.35, 1.95);
        standby0ToPg.setVisual(PALETTE.gold, 1.35, 1.85);
      } else {
        gwToLeader[0].setVisual(PALETTE.emerald, 1.05, 1.1);
        leaderToPg[0].setVisual(PALETTE.gold, 0.9, 1.0);
        gwToStandby0.setVisual(PALETTE.gold, 0.0, 0.1);
        standby0ToPg.setVisual(PALETTE.gold, 0.0, 0.1);
      }

      gwToLeader[1].setVisual(PALETTE.cyan, 1.05, 1.1);
      gwToLeader[2].setVisual(PALETTE.gold, 1.05, 1.0);
      leaderToPg[1].setVisual(PALETTE.gold, 0.9, 0.95);
      leaderToPg[2].setVisual(PALETTE.gold, 0.9, 0.95);

      gwToLeader.forEach((c) => c.update(t));
      leaderToPg.forEach((c) => c.update(t));
      gwToStandby0.update(t);
      standby0ToPg.update(t);

      relayNode.setHealth('healthy', t);
      relayNode.orbiters.forEach((o) => {
        o.rotation.z = -t * 1.4;
      });
      relayConduit.update(t);

      pgRing.rotation.z = t * (isFail ? 1.5 : 0.4);
      pgInnerRing.rotation.z = -t * 0.75;
      pgRingMat.emissiveIntensity = isFail ? 2.6 + 1.1 * Math.sin(t * 8) : 2.0 + 0.3 * Math.sin(t * 2.5);

      stage.render(t);
      syncLabelOverlay(labels, camera, curW, curH);
    },
    dispose() {
      stage.dispose();
    },
  };
}
