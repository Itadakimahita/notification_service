// SIS #4 load test: open-loop step ramp over gRPC CreateNotification (optionally mixed with GetNotification).
// Run: k6 run -o experimental-prometheus-rw --summary-export loadtest/results/sis4-ramp.json loadtest/k6/grpc-ramp.js
// Env: ADDR (localhost:50051), API_KEY, USERS (seeded lt-NNNN users), STAGES ("50,100,..."), STAGE_DURATION,
//      RATE + DURATION (fixed rate instead of a ramp), GET_RATIO (0..1), MARKETING_PCT, TAG (variant label).
import grpc from 'k6/net/grpc';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const ADDR = __ENV.ADDR || 'localhost:50051';
const KEY = __ENV.API_KEY || 'demo-key';
const USERS = Number(__ENV.USERS || 10000);
const MARKETING_PCT = Number(__ENV.MARKETING_PCT || 10);
const GET_RATIO = Number(__ENV.GET_RATIO || 0);
const STAGE_DURATION = __ENV.STAGE_DURATION || '60s';
const STAGES = (__ENV.STAGES || '50,100,200,300,400,600').split(',').map(Number);

const created = new Counter('notif_created');
const rejected = new Counter('notif_rejected');

function ramp() {
  const stages = [];
  for (const target of STAGES) {
    stages.push({ target, duration: '10s' });
    stages.push({ target, duration: STAGE_DURATION });
  }
  return {
    executor: 'ramping-arrival-rate',
    startRate: STAGES[0], timeUnit: '1s',
    preAllocatedVUs: 50, maxVUs: 300,
    stages,
  };
}

function fixed() {
  return {
    executor: 'constant-arrival-rate',
    rate: Number(__ENV.RATE), timeUnit: '1s', duration: __ENV.DURATION || '60s',
    preAllocatedVUs: 50, maxVUs: 300,
  };
}

export const options = {
  scenarios: { notify: __ENV.RATE ? fixed() : ramp() },
  tags: { variant: __ENV.TAG || 'default' },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const client = new grpc.Client();
client.load(['../../proto'], 'notification/api/v1/notification_service.proto');

let connected = false;
const recent = [];

function userID() {
  return 'lt-' + String(Math.floor(Math.random() * USERS)).padStart(4, '0');
}

export default function () {
  if (!connected) {
    client.connect(ADDR, { plaintext: true, timeout: '5s' });
    connected = true;
  }
  const params = { metadata: { authorization: 'ApiKey ' + KEY }, timeout: '5s' };

  if (GET_RATIO > 0 && recent.length > 0 && Math.random() < GET_RATIO) {
    const id = recent[Math.floor(Math.random() * recent.length)];
    const res = client.invoke('notification.api.v1.NotificationService/GetNotification', { notification_id: id }, params);
    check(res, { 'get ok': (r) => r && r.status === grpc.StatusOK });
    return;
  }

  const marketing = Math.random() * 100 < MARKETING_PCT;
  const res = client.invoke('notification.api.v1.NotificationService/CreateNotification', {
    user_id: userID(),
    template_id: 'loadtest',
    category: marketing ? 'marketing' : 'transactional',
    channels: ['push', 'inapp'],
    data: { n: String(__ITER) },
  }, params);

  const ok = res && res.status === grpc.StatusOK;
  check(res, { 'created': () => ok });
  if (ok) {
    created.add(1, { category: marketing ? 'marketing' : 'transactional' });
    recent.push(res.message.notificationId);
    if (recent.length > 200) recent.shift();
  } else if (res && res.status === grpc.StatusResourceExhausted) {
    rejected.add(1, { category: marketing ? 'marketing' : 'transactional' });
  }
}

export function teardown() {
  client.close();
}
