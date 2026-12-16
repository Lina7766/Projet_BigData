const cameras = [
  { id: 'cam-1', priority: 'primary', bitrate: 4000 },
  { id: 'cam-2', priority: 'secondary', bitrate: 3000 },
  { id: 'cam-3', priority: 'secondary', bitrate: 3000 },
];

const scenario = process.argv[2] ?? 'baseline';
if (!['baseline', 'mitigated'].includes(scenario)) {
  console.error('Usage: node simulate.mjs [baseline|mitigated]');
  process.exit(1);
}

const buffers = cameras.map(() => 2000);
for (let second = 0; second < 120; second++) {
  const capacityKbps = second >= 40 && second < 70 ? 6000 : 12000;
  const targets = cameras.map(camera =>
    scenario === 'mitigated' && capacityKbps === 6000 && camera.priority === 'secondary'
      ? 1000
      : camera.bitrate
  );
  const demand = targets.reduce((sum, target) => sum + target, 0);
  const deliveryRatio = Math.min(1, capacityKbps / demand);

  for (const [index, camera] of cameras.entries()) {
    const targetKbps = targets[index];
    const receivedKbps = Math.round(targetKbps * deliveryRatio);
    const availableMs = buffers[index] + 1000 * receivedKbps / targetKbps;
    // A freeze means the receiver cannot play the full second of video.
    const freezeMs = Math.max(0, Math.round(1000 - availableMs));
    const bufferMs = Math.max(0, Math.min(2000, Math.round(availableMs - 1000)));
    buffers[index] = bufferMs;

    console.log(JSON.stringify({
      broadcast_id: `demo-${scenario}`,
      stream_id: camera.id,
      priority: camera.priority,
      elapsed_s: second,
      link_capacity_kbps: capacityKbps,
      target_kbps: targetKbps,
      received_kbps: receivedKbps,
      packet_loss_ratio: 1 - deliveryRatio,
      buffer_ms: bufferMs,
      freeze_ms: freezeMs,
    }));
  }
}
