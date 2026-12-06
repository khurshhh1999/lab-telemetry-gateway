// TypeScript port of src/labgw/simulator.py: the same first-order thermal model and fault set,
// so the demo behaves like the real simulator. Unseeded, because nobody replays a web page.

export type Kind = "ult" | "frz" | "ref" | "inc";
export type FaultName = "compressor_fail" | "heater_fail" | "door_ajar" | "sensor_dropout" | "power_loss";

export const KINDS: Record<Kind, { label: string; setpoint: number; low: number; high: number }> = {
  ult: { label: "ULT freezer", setpoint: -80, low: -86, high: -70 },
  frz: { label: "Freezer", setpoint: -20, low: -25, high: -15 },
  ref: { label: "Refrigerator", setpoint: 4, low: 2, high: 8 },
  inc: { label: "CO2 incubator", setpoint: 37, low: 36, high: 38 },
};

const MIX: [Kind, number][] = [["ult", 60], ["frz", 50], ["ref", 40], ["inc", 50]];
const AMBIENT_C = 22;
const FAULTS_PER_DEVICE_HOUR = 0.5;
const SILENT_AFTER_S = 10;

export type Device = {
  id: string;
  kind: Kind;
  temp: number;
  door: boolean;
  doorUntil: number;
  fault: FaultName | null;
  faultStart: number;
  faultEnd: number;
  inRange: boolean;
  lastOk: number;
  lastSeen: number;
  lastTemp: number;
};

export type DeviceState = "ok" | "door" | "excursion" | "silent";

const uniform = (a: number, b: number) => a + Math.random() * (b - a);
// Sum of uniforms: close enough to a unit normal for sensor noise.
const noise = () => (Math.random() + Math.random() + Math.random() + Math.random() - 2) * 0.87;

export function createFleet(): Device[] {
  const devices: Device[] = [];
  for (const [kind, count] of MIX) {
    for (let i = 1; i <= count; i++) {
      const setpoint = KINDS[kind].setpoint;
      devices.push({
        id: `${kind}-${String(i).padStart(3, "0")}`,
        kind,
        temp: setpoint + noise() * 0.15,
        door: false,
        doorUntil: 0,
        fault: null,
        faultStart: 0,
        faultEnd: 0,
        inRange: true,
        lastOk: 0,
        lastSeen: 0,
        lastTemp: setpoint,
      });
    }
  }
  return devices;
}

// A visitor who breaks a unit should always see the consequence. The slowest case is a
// refrigerator door left open, which takes about four simulated minutes to leave its limits.
const VISIBLE_FAULT_S: [number, number] = [300, 420];

/** Starts a fault on a device. `visible` makes it last long enough to cause an excursion. */
export function inject(device: Device, now: number, fault?: FaultName, visible = false): FaultName {
  const thermal: FaultName = device.kind === "inc" ? "heater_fail" : "compressor_fail";
  const choices: FaultName[] = [thermal, thermal, "door_ajar", "door_ajar", "sensor_dropout", "power_loss"];
  let name = fault ?? choices[Math.floor(Math.random() * choices.length)];
  if (name === "compressor_fail" || name === "heater_fail") name = thermal;
  device.fault = name;
  device.faultStart = now;
  device.faultEnd = now + (visible ? uniform(...VISIBLE_FAULT_S) : uniform(60, 300));
  return name;
}

export function faultNotice(fault: FaultName, id: string): string {
  switch (fault) {
    case "compressor_fail":
      return `Compressor failed on ${id}. It warms up and leaves its limits within a few minutes.`;
    case "heater_fail":
      return `Heater failed on ${id}. It cools down and leaves its limits within a minute or two.`;
    case "door_ajar":
      return `Door left open on ${id}. The temperature drifts for as long as it stays open.`;
    case "power_loss":
      return `Power cut to ${id}. It stops reporting, so it shows up as silent, not as a fault.`;
    case "sensor_dropout":
      return `Sensor dropped out on ${id}. It stops reporting and shows up as silent.`;
  }
}

export function step(device: Device, now: number, dt: number) {
  const { setpoint, low, high } = KINDS[device.kind];
  if (device.fault && now >= device.faultEnd) device.fault = null;
  if (!device.fault && Math.random() < (FAULTS_PER_DEVICE_HOUR * dt) / 3600) inject(device, now);
  if (now >= device.doorUntil && Math.random() < (4 * dt) / 3600) device.doorUntil = now + uniform(5, 20);

  const fault = device.fault;
  device.door = now < device.doorUntil || fault === "door_ajar";
  let target = setpoint;
  let tau = 90;
  if (fault === "compressor_fail" || fault === "heater_fail" || fault === "power_loss") {
    target = AMBIENT_C;
    tau = 900;
  } else if (device.door) {
    target = setpoint + 0.35 * (AMBIENT_C - setpoint);
    tau = 240;
  }
  device.temp += (target - device.temp) * (1 - Math.exp(-dt / tau)) + noise() * 0.04;

  if (fault === "sensor_dropout" || fault === "power_loss") return; // no report this tick
  device.lastSeen = now;
  device.lastTemp = device.temp;
  device.inRange = device.temp >= low && device.temp <= high;
  if (device.inRange) device.lastOk = now;
}

const FAULT_CODES: Partial<Record<FaultName, string>> = { compressor_fail: "E21", heater_fail: "E31" };

/** The code the unit's own controller reports, once it has noticed (about 15 s in). */
export function faultCode(device: Device, now: number): string {
  if (!device.fault || now - device.faultStart < 15) return "";
  return FAULT_CODES[device.fault] ?? "";
}

export function stateOf(device: Device, now: number): DeviceState {
  if (now - device.lastSeen > SILENT_AFTER_S) return "silent";
  if (!device.inRange) return "excursion";
  return device.door ? "door" : "ok";
}

export function formatAge(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m ${String(s % 60).padStart(2, "0")}s`;
}
