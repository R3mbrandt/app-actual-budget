import * as actual from '@actual-app/api';
import mqtt from 'mqtt';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const interval = 300_000;

function deviceIdentifier(syncId) {
  return 'actual_' + createHash('sha256').update(syncId).digest('hex').slice(0, 16);
}

export function currentMonth(now, timeZone) {
  const parts = new Intl.DateTimeFormat('en', {
    timeZone, year: 'numeric', month: '2-digit',
  }).formatToParts(now);
  return parts.find(p => p.type === 'year').value + '-' +
    parts.find(p => p.type === 'month').value;
}

export function snapshot(budget, deviceId, now) {
  const components = {};
  const state = { month: budget.month, updated: now.toISOString(), spent: {} };
  function add(id, name, device_class) {
    if (!/^[a-zA-Z0-9_]+$/.test(id)) throw new Error('Invalid sensor ID');
    components[id] = {
      p: 'sensor', unique_id: deviceId + '_' + id, name, device_class,
      value_template: '{{ value_json.' + id + ' }}',
      expire_after: 2 * interval / 1000,
    };
  }
  function money(id, name, cents, spent) {
    if (!Number.isSafeInteger(cents)) throw new Error('Invalid budget amount');
    add(id, name, 'monetary');
    components[id].unit_of_measurement = 'EUR';
    components[id].suggested_display_precision = 2;
    state[id] = (cents / 100).toFixed(2);
    if (spent !== undefined) {
      if (!Number.isSafeInteger(spent)) throw new Error('Invalid spending amount');
      // Actual reports debits as negative cents. Show net spending as positive EUR.
      state.spent[id] = -spent / 100;
      components[id].json_attributes_topic = deviceId + '/state';
      components[id].json_attributes_template =
        '{{ {"spent": value_json.spent.' + id + '} | to_json }}';
    }
  }

  money('to_budget', 'Noch zu verteilen', budget.toBudget);
  add('month', 'Budgetmonat');
  add('updated', 'Letzte Aktualisierung', 'timestamp');
  for (const group of budget.categoryGroups) {
    if (group.hidden || group.is_income) continue;
    money('group_' + group.id.replaceAll('-', '_'), 'Gruppe ' + group.name, group.balance, group.spent);
    for (const category of group.categories) {
      if (category.hidden || category.is_income) continue;
      money('category_' + category.id.replaceAll('-', '_'), category.name, category.balance, category.spent);
    }
  }
  return { components, state };
}

export async function publishBudget(client, api, syncId, signal) {
  const deviceId = deviceIdentifier(syncId);
  const discovery = 'homeassistant/device/' + deviceId + '/config';
  const stateTopic = deviceId + '/state';
  const availability = deviceId + '/availability';
  let previous = {};
  let announce = true;
  let loaded = false;
  let wake;
  client.on('message', (topic, message) => {
    if (topic === 'homeassistant/status' && message.toString() === 'online') {
      announce = true;
      wake?.abort();
    }
  });
  await client.subscribeAsync('homeassistant/status');

  while (!signal.aborted) {
    try {
      if (!loaded) {
        await api.downloadBudget(syncId);
        loaded = true;
      }
      await api.sync();
      const now = new Date();
      const month = currentMonth(now, process.env.TZ);
      const budget = await api.getBudgetMonth(month);
      if (budget.month !== month) throw new Error('Unexpected budget month');
      const { components, state } = snapshot(budget, deviceId, now);
      if (signal.aborted) break;

      const config = JSON.stringify(components);
      if (announce || config !== JSON.stringify(previous)) {
        announce = false;
        // MQTT device discovery needs explicit removal markers for obsolete sensors.
        const changes = { ...components };
        for (const id of Object.keys(previous)) {
          if (!(id in components)) changes[id] = { p: 'sensor' };
        }
        await client.publishAsync(discovery, JSON.stringify({
          device: { identifiers: [deviceId], name: 'Actual Budget' },
          origin: { name: 'Actual Budget' },
          state_topic: stateTopic, availability: [{ topic: availability }], components: changes,
        }), { qos: 1 });
        previous = components;
      }
      await client.publishAsync(stateTopic, JSON.stringify(state), { qos: 1 });
      await client.publishAsync(availability, 'online', { qos: 1 });
    } catch {
      console.error('Budget sensors could not refresh. Check MQTT and Actual credentials.');
      await client.publishAsync(availability, 'offline', { qos: 1 });
      loaded = false;
    }
    if (announce && loaded) continue;
    wake = new AbortController();
    try {
      await delay(interval, undefined, { signal: AbortSignal.any([signal, wake.signal]) });
    } catch (error) {
      if (signal.aborted || error.name !== 'AbortError') throw error;
    }
  }
}

async function main() {
  const options = JSON.parse(await readFile('/data/options.json', 'utf8'));
  const syncId = options.budget_sync_id;
  const topic = deviceIdentifier(syncId) + '/availability';
  const controller = new AbortController();
  process.once('SIGTERM', () => controller.abort());
  const dataDir = await mkdtemp(join('/run', 'actual-sensors-'));
  let client;
  try {
    client = await mqtt.connectAsync({
      host: process.env.MQTT_HOST, port: Number(process.env.MQTT_PORT),
      username: process.env.MQTT_USERNAME, password: process.env.MQTT_PASSWORD,
      protocol: 'mqtt', reconnectPeriod: 0,
      will: { topic, payload: 'offline', qos: 1 },
    });
    client.on('error', () => controller.abort());
    client.on('close', () => controller.abort());
    await actual.init({
      dataDir, serverURL: 'http://127.0.0.1:49000', sessionToken: options.budget_api_key,
    });
    await publishBudget(client, actual, syncId, controller.signal);
  } finally {
    try {
      if (client?.connected) {
        await client.publishAsync(topic, 'offline', { qos: 1 });
        await client.endAsync();
      }
    } finally {
      try {
        await actual.shutdown();
      } finally {
        await rm(dataDir, { recursive: true, force: true });
      }
    }
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    if (error.name !== 'AbortError') {
      console.error('Budget sensor service stopped. Check MQTT and Actual configuration.');
      process.exitCode = 1;
    }
  });
}
