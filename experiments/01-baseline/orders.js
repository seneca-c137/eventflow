import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const url = (__ENV.BASE_URL || 'http://localhost:8080') + '/api/events';
const run = __ENV.RUN_ID;
const vus = Number(__ENV.VUS || 100);
if (!run || !/^[A-Za-z0-9_-]+$/.test(run)) {
    throw new Error('Supply a unique RUN_ID containing letters, digits, underscores or hyphens.');
}
if (!Number.isInteger(vus) || vus < 1) {
    throw new Error('VUS must be a positive integer.');
}

const accepted = new Counter('accepted_orders');
const completed = new Counter('completed_orders');
const receipt = new Trend('receipt_ms', true);
const observed = new Trend('observed_completion_ms', true);

export const options = {
    scenarios: {
        orders: {
            executor: 'constant-arrival-rate',
            rate: Number(__ENV.RATE || 20),
            timeUnit: '1s',
            duration: __ENV.DURATION || '60s',
            preAllocatedVUs: vus,
            gracefulStop: '35s',
        },
    },
    summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
    thresholds: {
        checks: ['rate==1'],
        dropped_iterations: ['count==0'],
        http_req_failed: ['rate==0'],
    },
};

export default function () {
    const index = exec.scenario.iterationInTest;
    const id = run + '-' + index;
    const order = {
        eventId: id,
        eventType: 'ORDER_CREATED',
        userId: 'user-' + (index % 100),
        timestamp: '2026-12-13T10:30:00Z',
        priority: 'NORMAL',
        payload: { orderId: 'order-' + index, amountMinor: 250000, currency: 'INR' },
    };
    const start = Date.now();
    const response = http.post(url, JSON.stringify(order), {
        headers: { 'Content-Type': 'application/json' },
        timeout: '5s',
    });
    receipt.add(Date.now() - start);
    if (!check(response, { admitted: r => r.status === 202 && r.json('eventId') === id })) {
        return;
    }
    if (__ENV.RECORD_ACCEPTED_IDS === 'true') {
        accepted.add(1, { event_id: id });
    } else {
        accepted.add(1);
    }
    let done = false;
    while (Date.now() - start < 25000) {
        sleep(0.25);
        const result = http.get(url + '/' + id, { tags: { name: 'GET status' }, timeout: '5s' });
        if (result.status !== 200 || result.json('eventId') !== id) {
            break;
        }
        if (result.json('status') === 'COMPLETED') {
            done = true;
            completed.add(1);
            observed.add(Date.now() - start);
            break;
        }
    }
    check(done, { 'observed completion': value => value });
}
