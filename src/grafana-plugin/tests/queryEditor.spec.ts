import { test, expect } from '@grafana/plugin-e2e';

test('should trigger new query when Limit field is changed', async ({ panelEditPage, readProvisionedDataSource }) => {
  const ds = await readProvisionedDataSource({ fileName: 'datasources.yml' });
  await panelEditPage.datasource.set(ds.name);
  await panelEditPage.getQueryEditorRow('A').locator('#query-editor-query-text').fill('{}');
  const limit = panelEditPage.getQueryEditorRow('A').locator('#query-editor-limit');
  await limit.fill('10');
  // Leaving the query textbox also triggers a request with the previous limit.
  const updated = panelEditPage.waitForQueryDataRequest((request) =>
    request
      .postDataJSON()
      .queries.some((query: { refId: string; limit: number }) => query.refId === 'A' && query.limit === 10)
  );
  await limit.blur();
  await updated;
});

test('a valid TraceQL query round-trips through the live backend', async ({
  panelEditPage,
  readProvisionedDataSource,
}) => {
  const ds = await readProvisionedDataSource({ fileName: 'datasources.yml' });
  await panelEditPage.datasource.set(ds.name);
  await panelEditPage.setVisualization('Table');
  const row = panelEditPage.getQueryEditorRow('A');
  await row.locator('#query-editor-query-text').fill('{ name = "order-11" }');
  const response = await panelEditPage.refreshPanel();
  expect(response.ok(), await response.text()).toBeTruthy();
  const result = (await response.json()).results.A;
  expect(result.error).toBeUndefined();
  expect(result.frames[0].data.values.flat()).toContain('order-11');
});
