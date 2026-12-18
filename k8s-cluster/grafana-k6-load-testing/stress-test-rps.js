import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    step_rps: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 100,    // Ready for higher RPS without mid-ramp allocation jitter
      maxVUs: 500,             // Headroom for queuing near 140–180 RPS before abort
      gracefulStop: '30s',
      stages: [
        // Step 1: 60 RPS
        { duration: '15s', target: 60 },
        { duration: '2m',  target: 60 },

        // Step 2: 80 RPS
        { duration: '15s', target: 80 },
        { duration: '2m',  target: 80 },

        // Step 3: 100 RPS
        { duration: '15s', target: 100 },
        { duration: '2m',  target: 100 },

        // Step 4: 120 RPS
        { duration: '15s', target: 120 },
        { duration: '2m',  target: 120 },

        // Step 5: 140 RPS
        { duration: '15s', target: 140 },
        { duration: '2m',  target: 140 },
      
        // Step 6: 160 RPS
        { duration: '15s', target: 160 },
        { duration: '2m',  target: 160 },

        // Step 6: 180 RPS
        { duration: '15s', target: 180 },
        { duration: '2m',  target: 180 },
      ],
    },
  },

  thresholds: {
    http_req_duration: [
      { threshold: 'p(95)<2000', abortOnFail: true, delayAbortEval: '30s' },
    ],
    http_req_failed: [
      { threshold: 'rate<0.01', abortOnFail: true, delayAbortEval: '30s' },
    ],
  },
};

export default function () {
  const BASE_URL = 'http://ca-crs-bak-hipolito-01:31964';
  const playerId = `player_${Math.floor(Math.random() * 5000) + 1}`;
  const rand = Math.random();

  if (rand < 0.20) {
    const payload = JSON.stringify({ score: Math.random() * 10000 });
    const res = http.post(`${BASE_URL}/player/${playerId}/score`, payload, {
      headers: { 'Content-Type': 'application/json' },
      timeout: '5s',
      tags: { endpoint: 'write_score', name: '/player/{id}/score' },
    });
    check(res, { 'write status is 200': (r) => r.status === 200 });

  } else if (rand < 0.90) {
    const res = http.get(`${BASE_URL}/player/${playerId}/rank`, {
      timeout: '5s',
      tags: { endpoint: 'read_rank', name: '/player/{id}/rank' },
    });
    check(res, { 'rank status is 200 or 404': (r) => r.status === 200 || r.status === 404 });

  } else {
    const res = http.get(`${BASE_URL}/leaderboard?top=100`, {
      timeout: '5s',
      tags: { endpoint: 'read_leaderboard', name: '/leaderboard' },
    });
    check(res, { 'leaderboard status is 200': (r) => r.status === 200 });
  }
}