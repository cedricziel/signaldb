import { expect, test } from '@grafana/plugin-e2e';

test('Grafana forwards tenant credentials to Tempo, Loki and Prometheus', async ({ request }) => {
  const start = BigInt(process.env.JOURNEY_NS!);
  const seconds = Number(start / BigInt(1000000000));
  const proxy = '/api/datasources/proxy/uid/journey-';
  const trace = await request.get(proxy + 'tempo/api/traces/' + process.env.JOURNEY_TRACE, {
    headers: { Accept: 'application/json' },
  });
  await expect(trace).toBeOK();
  expect(await trace.text()).toContain('order-11');
  const logs = await request.get(proxy + 'loki/loki/api/v1/query_range', {
    params: {
      query: '{service_name="checkout"}',
      start: String(start - BigInt(1e9)),
      end: String(start + BigInt(1e10)),
    },
  });
  await expect(logs).toBeOK();
  expect(await logs.text()).toContain('http-11');
  const metrics = await request.get(proxy + 'prometheus/api/v1/query_range', {
    params: { query: 'http_orders', start: seconds - 1, end: seconds + 10, step: 1 },
  });
  await expect(metrics).toBeOK();
  expect(Number((await metrics.json()).data.result[0].values[0][1])).toBe(11);
});
